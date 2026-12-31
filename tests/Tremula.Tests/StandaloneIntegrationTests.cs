using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text.Json.Serialization;
using Xunit;

namespace Tremula.Tests;

internal static class TestServerHelper
{
    // The server is expected in a checkout next to this one.
    public static readonly string DefaultBinaryPath =
        Path.GetFullPath(Path.Combine(SourceDirectory(), "../../../tremula/bin/tremula"));

    private static string SourceDirectory([CallerFilePath] string file = "") => Path.GetDirectoryName(file)!;

    public static string? ResolveBinary()
    {
        var path = Environment.GetEnvironmentVariable("TREMULA_BIN") ?? DefaultBinaryPath;
        return File.Exists(path) ? path : null;
    }

    public static string? SkipReason =>
        ResolveBinary() is null ? "There is no server: TREMULA_BIN has to be the path of its binary" : null;

    public static int GetFreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    public static Process StartServer(string binaryPath, string arguments, string? workingDir = null)
    {
        var psi = new ProcessStartInfo
        {
            FileName = binaryPath,
            Arguments = arguments,
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true,
        };
        if (workingDir is not null)
            psi.WorkingDirectory = workingDir;

        var proc = Process.Start(psi) ?? throw new InvalidOperationException($"Failed to start {binaryPath}");
        // Drain stdout/stderr asynchronously so buffers never block the child process
        proc.BeginOutputReadLine();
        proc.BeginErrorReadLine();
        return proc;
    }

    public static async Task WaitForPortAsync(int port, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            try
            {
                using var tcp = new TcpClient();
                await tcp.ConnectAsync(IPAddress.Loopback, port);
                return;
            }
            catch
            {
                await Task.Delay(50);
            }
        }
        throw new TimeoutException($"Timed out waiting for Tremula server on port {port}");
    }

    public static void StopProcess(Process? proc)
    {
        if (proc is null) return;
        try
        {
            if (!proc.HasExited)
            {
                proc.Kill(entireProcessTree: true);
                proc.WaitForExit(5000);
            }
        }
        catch
        {
            // Ignore cleanup race
        }
        finally
        {
            proc.Dispose();
        }
    }

    public static void SafeDeleteDir(string? dir)
    {
        if (dir is null || !Directory.Exists(dir)) return;
        try { Directory.Delete(dir, recursive: true); }
        catch { /* ignore */ }
    }
}

public sealed class StandaloneIntegrationTests
{
    [ServerFact]
    public async Task FullStandaloneFeatureSuite()
    {
        var bin = TestServerHelper.ResolveBinary()!;

        int port = TestServerHelper.GetFreePort();
        Process? server = null;
        try
        {
            server = TestServerHelper.StartServer(bin, $"--host=127.0.0.1 --port={port} --workers=2 --allow-unauthenticated");
            await TestServerHelper.WaitForPortAsync(port, TimeSpan.FromSeconds(10));

            await using var client = await TremulaClient.ConnectAsync("127.0.0.1", port);

            // Connection & Admin
            Assert.Equal("pong", await client.PingAsync());
            Assert.Equal("hello", await client.PingAsync("hello"));
            var hello = await client.HelloAsync();
            Assert.Equal("tremula", hello["server"]);
            Assert.Equal(1L, hello["wire_version"]);
            Assert.Equal("cbor", hello["encoding"]);
            Assert.NotNull(await client.InfoAsync());
            Assert.NotNull(await client.MetricsAsync());

            // Tree CRUD, merge, get_meta, children, type, exists, del
            Assert.True(await client.SetAsync("user", new Dictionary<string, object?> { ["name"] = "Alice", ["age"] = 30L }));
            Assert.Equal("Alice", await client.GetAsync("user.name"));
            Assert.True(await client.ExistsAsync("user.name"));
            Assert.Equal("string", await client.TypeAsync("user.name"));

            var meta = await client.GetMetaAsync("user.name");
            Assert.NotNull(meta);
            Assert.Equal("Alice", meta!["value"]);
            long version = Assert.IsType<long>(meta["version"]);
            Assert.True(await client.SetAsync("user.name", "Alicia", ifVersion: version));
            Assert.False(await client.SetAsync("user.name", "Stale", ifVersion: version));

            Assert.True(await client.MergeAsync("user", new Dictionary<string, object?> { ["role"] = "admin" }));
            Assert.Equal("admin", await client.GetAsync("user.role"));
            var kids = await client.ChildrenAsync("user");
            Assert.Contains("name", kids);
            Assert.Contains("role", kids);
            Assert.Equal(1L, await client.DelAsync("user.role"));
            Assert.False(await client.ExistsAsync("user.role"));

            // Filter query: cart[?(@.qty > 1)].sku
            await client.SetAsync("cart", new List<object?>
            {
                new Dictionary<string, object?> { ["sku"] = "A1", ["qty"] = 1L },
                new Dictionary<string, object?> { ["sku"] = "B2", ["qty"] = 3L },
                new Dictionary<string, object?> { ["sku"] = "C3", ["qty"] = 5L },
            });
            var filtered = Assert.IsType<List<object?>>(await client.GetAsync("cart[?(@.qty > 1)].sku"));
            Assert.Equal(["B2", "C3"], filtered);

            // Numeric & bool
            Assert.Equal(1L, await client.IncrAsync("stats.hits"));
            Assert.Equal(6L, await client.IncrAsync("stats.hits", 5));
            Assert.Equal(4L, await client.DecrAsync("stats.hits", 2));
            Assert.Equal(2.5, await client.IncrFloatAsync("stats.score", 2.5));
            Assert.True(await client.ToggleAsync("stats.enabled"));
            Assert.False(await client.ToggleAsync("stats.enabled"));

            // Expiry: expire, pttl, ttl, touch, persist
            await client.SetAsync("ephemeral.k", "v", idleTtlMs: 30_000);
            Assert.True(await client.TouchAsync("ephemeral.k"));
            Assert.True(await client.ExpireAsync("ephemeral.k", ttlMs: 20_000));
            long pttl = await client.PttlAsync("ephemeral.k");
            Assert.InRange(pttl, 1000, 20_000);
            Assert.True(await client.TtlAsync("ephemeral.k") >= 1);
            Assert.True(await client.PersistAsync("ephemeral.k"));
            Assert.Equal(-1L, await client.PttlAsync("ephemeral.k"));

            // Batch with passing & failing guards
            await client.SetAsync("acct.bal", 100L);
            var passBatch = await client.BatchAsync(
                ops: [
                    new TremulaRequest("decr", "acct.bal", 25L),
                    new TremulaRequest("set", "acct.last", "ok"),
                ],
                guards: [
                    new Dictionary<string, object?> { ["path"] = "acct.bal", ["op"] = ">=", ["value"] = 50L },
                ]);
            Assert.Equal(true, passBatch["committed"]);
            Assert.Equal(75L, await client.GetAsync("acct.bal"));

            var failBatch = await client.BatchAsync(
                ops: [new TremulaRequest("decr", "acct.bal", 200L)],
                guards: [new Dictionary<string, object?> { ["path"] = "acct.bal", ["op"] = ">=", ["value"] = 200L }]);
            Assert.Equal(false, failBatch["committed"]);
            Assert.Equal(0L, failBatch["failed_guard"]);
            Assert.Equal(75L, await client.GetAsync("acct.bal"));

            // Leases
            var lease = await client.LeaseAcquireAsync("locks.job1", ttlMs: 10_000, owner: "worker-1");
            Assert.Equal(true, lease["acquired"]);
            long fence1 = Assert.IsType<long>(lease["fence"]);
            var renewed = await client.LeaseRenewAsync("locks.job1", fence1, ttlMs: 15_000);
            Assert.Equal(true, renewed["renewed"]);
            long fence2 = Assert.IsType<long>(renewed["fence"]);
            Assert.True(await client.LeaseReleaseAsync("locks.job1", fence2));

            // Lists
            Assert.Equal(3L, await client.ListPushAsync("queue.items", ["a", "b", "c"]));
            Assert.Equal(4L, await client.ListPushAsync("queue.items", ["z"], left: true));
            Assert.Equal(4L, await client.ListLenAsync("queue.items"));
            Assert.Equal(["z", "a", "b", "c"], await client.ListRangeAsync("queue.items", 0, -1));
            Assert.Equal("z", await client.ListPopAsync("queue.items", left: true));
            Assert.Equal("c", await client.ListPopAsync("queue.items", left: false));

            // Sets (CBOR Tag 258 TremulaSet)
            Assert.Equal(2L, await client.SetAddAsync("tags.post1", ["csharp", "dotnet"]));
            Assert.Equal(2L, await client.SetCardAsync("tags.post1"));
            Assert.True(await client.SetIsMemberAsync("tags.post1", "dotnet"));
            var members = await client.SetMembersAsync("tags.post1");
            Assert.True(members.Contains("csharp"));
            Assert.True(members.Contains("dotnet"));
            Assert.Equal(1L, await client.SetRemAsync("tags.post1", ["csharp"]));
            Assert.Equal(1L, await client.SetCardAsync("tags.post1"));

            // Sorted Sets
            Assert.Equal(2L, await client.ZSetAddAsync("lb.scores", [("alice", 10.0), ("bob", 25.0)]));
            Assert.Equal(1L, await client.ZSetAddAsync("lb.scores", "carol", 15.0));
            Assert.Equal(3L, await client.ZSetCardAsync("lb.scores"));
            Assert.Equal(25.0, await client.ZSetScoreAsync("lb.scores", "bob"));
            Assert.Equal(0L, await client.ZSetRankAsync("lb.scores", "bob", reverse: true));
            Assert.Equal(20.0, await client.ZSetIncrAsync("lb.scores", "alice", 10.0));
            var zrange = await client.ZSetRangeAsync("lb.scores", 0, -1, reverse: true);
            Assert.Equal(3, zrange.Count);
            var byScore = await client.ZSetRangeByScoreAsync("lb.scores", min: 15.0, max: 25.0);
            Assert.Equal(3, byScore.Count);
            var poppedMin = await client.ZSetPopMinAsync("lb.scores", 1);
            Assert.Single(poppedMin);
            var poppedMax = await client.ZSetPopMaxAsync("lb.scores", 1);
            Assert.Single(poppedMax);
            Assert.Equal(1L, await client.ZSetRemAsync("lb.scores", ["alice"]));

            // Streams + consumer groups
            string s1 = await client.StreamAddAsync("events.orders", new Dictionary<string, object?> { ["id"] = 1L });
            string s2 = await client.StreamAddAsync("events.orders", new Dictionary<string, object?> { ["id"] = 2L });
            Assert.Equal(2L, await client.StreamLenAsync("events.orders"));
            Assert.Equal(2, (await client.StreamRangeAsync("events.orders")).Count);
            Assert.True(await client.StreamGroupCreateAsync("events.orders", "workers", start: "0-0"));
            var readEntries = await client.StreamGroupReadAsync("events.orders", "workers", "c1", count: 2);
            Assert.Equal(2, readEntries.Count);
            var pending = await client.StreamGroupPendingAsync("events.orders", "workers");
            Assert.Equal(2, pending.Count);
            Assert.Equal(2L, await client.StreamGroupAckAsync("events.orders", "workers", [s1, s2]));
            Assert.Empty(await client.StreamGroupPendingAsync("events.orders", "workers"));
            Assert.Equal(1L, await client.StreamTrimAsync("events.orders", maxLen: 1));

            // Bloom, HLL, Time Series + Aggregate, Bitmaps
            Assert.Equal(2L, await client.BloomAddAsync("bf.seen", ["u1", "u2"], capacity: 1000, errorRate: 0.01));
            Assert.True(await client.BloomExistsAsync("bf.seen", "u1"));
            Assert.False(await client.BloomExistsAsync("bf.seen", "u999"));
            Assert.NotNull(await client.BloomInfoAsync("bf.seen"));

            Assert.True(await client.HllAddAsync("hll.a", ["x", "y", "z"]));
            Assert.True(await client.HllAddAsync("hll.b", ["z", "w"]));
            Assert.True(await client.HllCountAsync("hll.a") >= 3);
            Assert.True(await client.HllMergeAsync("hll.merged", ["hll.a", "hll.b"]) >= 4);

            await client.TsAddAsync("ts.cpu", 10.0, timestampMs: 1000);
            await client.TsAddAsync("ts.cpu", 20.0, timestampMs: 1500);
            await client.TsAddAsync("ts.cpu", 30.0, timestampMs: 2500);
            Assert.Equal(3L, await client.TsLenAsync("ts.cpu"));
            Assert.Equal(3, (await client.TsRangeAsync("ts.cpu", fromMs: 1000, toMs: 3000)).Count);
            var latest = await client.TsLatestAsync("ts.cpu");
            Assert.NotNull(latest);
            Assert.Equal(30.0, latest![1]);
            var agg = await client.TsAggregateAsync("ts.cpu", "avg", bucketMs: 1000);
            Assert.Equal(2, agg.Count);

            Assert.Equal(0L, await client.BitSetAsync("bits.a", 1, 1));
            Assert.Equal(1L, await client.BitGetAsync("bits.a", 1));
            Assert.Equal(1L, await client.BitCountAsync("bits.a"));
            await client.BitSetAsync("bits.b", 2, 1);
            Assert.True(await client.BitOpAsync("bits.or", "or", ["bits.a", "bits.b"]) >= 1);
            Assert.Equal(2L, await client.BitCountAsync("bits.or"));

            // Secondary indexes
            await client.IndexCreateAsync("idx_email", "profiles", "email");
            await client.SetAsync("profiles.p1", new Dictionary<string, object?> { ["email"] = "a@example.com" });
            await client.SetAsync("profiles.p2", new Dictionary<string, object?> { ["email"] = "b@example.com" });
            var idxList = await client.IndexListAsync();
            Assert.NotEmpty(idxList);
            var idxMatches = Assert.IsType<List<object?>>(await client.IndexQueryAsync("idx_email", "a@example.com"));
            Assert.Contains("profiles.p1", idxMatches);
            Assert.True(await client.IndexDropAsync("idx_email"));

            // PreparePathAsync ("PH" 6-byte handle)
            byte[] handle = await client.PreparePathAsync("prepared.item");
            Assert.Equal(6, handle.Length);
            Assert.Equal((byte)'P', handle[0]);
            Assert.Equal((byte)'H', handle[1]);
            Assert.True(await client.SetAsync(handle, "fast-value"));
            Assert.Equal("fast-value", await client.GetAsync(handle));

            // PipelineAsync
            var pipeResults = await client.PipelineAsync([
                new TremulaRequest("set", "pipe.a", 10L),
                new TremulaRequest("set", "pipe.b", 20L),
                new TremulaRequest("get", "pipe.a"),
                new TremulaRequest("get", "pipe.b"),
            ]);
            Assert.Equal([true, true, 10L, 20L], pipeResults);

            // SendNoReplyAsync
            await client.SendNoReplyAsync("incr", "noreply.counter");
            await client.SendNoReplyAsync("incr", "noreply.counter");
            Assert.Equal(2L, await client.GetAsync("noreply.counter"));

            // Subscriptions: WatchAsync, StreamFollowAsync, LiveQueryAsync, UnsubscribeAsync
            var watchSub = await client.WatchAsync("watched");
            await client.SetAsync("watched.k", "hello-watch");
            var watchEvt = Assert.IsType<Dictionary<string, object?>>(await watchSub.ReceiveAsync(TimeSpan.FromSeconds(3)));
            Assert.Equal("watch", watchEvt["kind"]);
            Assert.Equal("change", watchEvt["event"]);
            Assert.Equal("hello-watch", watchEvt["value"]);
            Assert.True(await client.UnsubscribeAsync(watchSub));
            Assert.True(watchSub.IsClosed);

            var streamSub = await client.StreamFollowAsync("live_stream", after: "$");
            await client.StreamAddAsync("live_stream", new Dictionary<string, object?> { ["msg"] = "hi" });
            var streamEvt = Assert.IsType<Dictionary<string, object?>>(await streamSub.ReceiveAsync(TimeSpan.FromSeconds(3)));
            Assert.Equal("stream", streamEvt["kind"]);
            Assert.Equal("entry", streamEvt["event"]);
            Assert.True(await client.UnsubscribeAsync(streamSub));

            await client.SetAsync("lq.a", 1L);
            var lqSub = await client.LiveQueryAsync("lq.a");
            var initialEvt = Assert.IsType<Dictionary<string, object?>>(await lqSub.ReceiveAsync(TimeSpan.FromSeconds(3)));
            Assert.Equal("live_query", initialEvt["kind"]);
            Assert.Equal("initial", initialEvt["event"]);
            Assert.Equal(1L, initialEvt["value"]);
            await client.SetAsync("lq.a", 2L);
            var updateEvt = Assert.IsType<Dictionary<string, object?>>(await lqSub.ReceiveAsync(TimeSpan.FromSeconds(3)));
            Assert.Equal("update", updateEvt["event"]);
            Assert.Equal(2L, updateEvt["value"]);
            Assert.True(await client.UnsubscribeAsync(lqSub));

            // Error handling: WRONGTYPE & INVALIDPATH
            await client.SetAsync("err.str", "not-a-list");
            var wtEx = await Assert.ThrowsAsync<WrongTypeException>(() => client.ListPushAsync("err.str", ["x"]));
            Assert.Equal("WRONGTYPE", wtEx.Code);

            var ipEx = await Assert.ThrowsAsync<InvalidPathException>(() => client.SetAsync("bad..path", 1L));
            Assert.Equal("INVALIDPATH", ipEx.Code);

            Assert.True(await client.DbSizeAsync() > 0);
        }
        finally
        {
            TestServerHelper.StopProcess(server);
        }
    }

    [ServerFact]
    public async Task AclAuthenticationEnforced()
    {
        var bin = TestServerHelper.ResolveBinary()!;

        int port = TestServerHelper.GetFreePort();
        Process? server = null;
        try
        {
            server = TestServerHelper.StartServer(bin, $"--host=127.0.0.1 --port={port} --workers=2 --acl=secret:admin:*=rwsa");
            await TestServerHelper.WaitForPortAsync(port, TimeSpan.FromSeconds(10));

            // Unauthenticated client gets NOAUTH on data commands
            await using (var unauth = await TremulaClient.ConnectAsync("127.0.0.1", port))
            {
                Assert.Equal("pong", await unauth.PingAsync());
                var noAuth = await Assert.ThrowsAsync<TremulaClientException>(() => unauth.GetAsync("k"));
                Assert.Equal("NOAUTH", noAuth.Code);

                var authResp = await unauth.AuthAsync("secret");
                Assert.Equal(true, authResp["authenticated"]);
                Assert.Equal("admin", authResp["name"]);
                Assert.True(await unauth.SetAsync("auth.ok", 1L));
            }

            // Auto-authenticating ConnectAsync with token succeeds immediately
            await using var authed = await TremulaClient.ConnectAsync("127.0.0.1", port, token: "secret");
            Assert.Equal(1L, await authed.GetAsync("auth.ok"));
        }
        finally
        {
            TestServerHelper.StopProcess(server);
        }
    }

    public enum SessionStatus
    {
        Active,
        Expired,
    }

    public sealed record CartItem(
        [property: JsonPropertyName("sku")] string Sku,
        [property: JsonPropertyName("qty")] int Qty,
        [property: JsonPropertyName("price")] decimal Price);

    public sealed record Session(
        [property: JsonPropertyName("user_id")] string UserId,
        [property: JsonPropertyName("views")] long Views,
        [property: JsonPropertyName("cart")] List<CartItem> Cart,
        [property: JsonPropertyName("tags")] HashSet<string> Tags,
        [property: JsonPropertyName("status")] SessionStatus Status,
        [property: JsonPropertyName("created_at")] DateTimeOffset CreatedAt,
        [property: JsonPropertyName("token")] byte[] Token,
        [property: JsonPropertyName("note")] string? Note = null);

    public sealed record SessionPatch(
        [property: JsonPropertyName("note")] string Note);

    [ServerFact]
    public async Task ObjectMapping_SetSurgicalIncrMergeAndHydrate()
    {
        var bin = TestServerHelper.ResolveBinary()!;

        int port = TestServerHelper.GetFreePort();
        Process? server = null;
        try
        {
            server = TestServerHelper.StartServer(bin, $"--host=127.0.0.1 --port={port} --workers=2 --allow-unauthenticated");
            await TestServerHelper.WaitForPortAsync(port, TimeSpan.FromSeconds(10));

            await using var client = await TremulaClient.ConnectAsync("127.0.0.1", port);

            var created = new DateTimeOffset(2026, 7, 4, 12, 0, 0, TimeSpan.Zero);
            var session = new Session(
                UserId: "alice",
                Views: 0,
                Cart: [new CartItem("BOOK-1", 2, 14.50m), new CartItem("PEN-9", 5, 1.25m)],
                Tags: ["pro", "early-access"],
                Status: SessionStatus.Active,
                CreatedAt: created,
                Token: [1, 2, 3, 4]);

            Assert.True(await client.SetObjectAsync("sessions.s1", session));

            // Surgically increment a nested counter field in-place
            Assert.Equal(1L, await client.IncrAsync("sessions.s1.views"));

            // Merge a typed patch object
            Assert.True(await client.MergeObjectAsync("sessions.s1", new SessionPatch("upgraded")));

            // Hydrate full typed record back
            var hydrated = await client.GetAsync<Session>("sessions.s1");
            Assert.NotNull(hydrated);
            Assert.Equal("alice", hydrated!.UserId);
            Assert.Equal(1L, hydrated.Views);
            Assert.Equal(2, hydrated.Cart.Count);
            Assert.Equal(new CartItem("BOOK-1", 2, 14.50m), hydrated.Cart[0]);
            Assert.Equal(new CartItem("PEN-9", 5, 1.25m), hydrated.Cart[1]);
            Assert.True(hydrated.Tags.SetEquals(["pro", "early-access"]));
            Assert.Equal(SessionStatus.Active, hydrated.Status);
            Assert.Equal(created, hydrated.CreatedAt);
            Assert.Equal(new byte[] { 1, 2, 3, 4 }, hydrated.Token);
            Assert.Equal("upgraded", hydrated.Note);

            // Missing path returns null
            Assert.Null(await client.GetAsync<Session>("sessions.missing"));
        }
        finally
        {
            TestServerHelper.StopProcess(server);
        }
    }
}
