using System.Diagnostics;
using Xunit;

namespace Tremula.Tests;

public sealed class ClusterIntegrationTests
{
    [ServerFact]
    public async Task ThreeNodeCluster_RoutingConsistencyPipelineAndFailover()
    {
        var bin = TestServerHelper.ResolveBinary()!;

        string tmpDir = Path.Combine(Path.GetTempPath(), $"tremula-dotnet-cluster-{Guid.NewGuid():N}");
        string storeDir = Path.Combine(tmpDir, "store");
        Directory.CreateDirectory(storeDir);

        int[] ports =
        [
            TestServerHelper.GetFreePort(),
            TestServerHelper.GetFreePort(),
            TestServerHelper.GetFreePort(),
        ];

        var procs = new Process?[3];
        try
        {
            for (int i = 0; i < 3; i++)
            {
                string journalDir = Path.Combine(tmpDir, $"journal-n{i + 1}");
                string args =
                    $"--host=127.0.0.1 --port={ports[i]} --workers=2 " +
                    $"--node-name=n{i + 1} --store=file://{storeDir} --journal={journalDir} " +
                    $"--shard-depth=sessions=2 --failover-timeout=150 --allow-unauthenticated";
                procs[i] = TestServerHelper.StartServer(bin, args, tmpDir);
            }

            foreach (int p in ports)
                await TestServerHelper.WaitForPortAsync(p, TimeSpan.FromSeconds(15));

            var seeds = ports.Select(p => ("127.0.0.1", p)).ToArray();
            await using var cluster = await TremulaClusterClient.ConnectAsync(seeds, writeTimeout: TimeSpan.FromSeconds(15));

            // Wait until all 3 nodes have joined topology
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(15);
            while (cluster.Nodes.Count < 3 && DateTime.UtcNow < deadline)
            {
                await Task.Delay(150);
                await cluster.RefreshAsync();
            }
            Assert.Equal(3, cluster.Nodes.Count);
            Assert.True(cluster.Epoch >= 1);

            // Verify shard-depth routing from cluster topology matches official vectors
            Assert.Equal(140, cluster.Router.SlotForPath("sessions.s1.user"));
            Assert.Equal(165, cluster.Router.SlotForPath("sessions.s2.user"));

            // Durable and replicated writes + read-your-writes stickiness
            Assert.True(await cluster.SetAsync("sessions.s1.user", "alice", consistency: "durable"));
            Assert.Equal("alice", await cluster.GetAsync("sessions.s1.user"));

            Assert.True(await cluster.SetAsync("sessions.s2.user", "bob", consistency: "replicated"));
            Assert.Equal("bob", await cluster.GetAsync("sessions.s2.user"));

            // Multi-slot pipeline spanning different slots/nodes
            var pipeResults = await cluster.PipelineAsync([
                new TremulaRequest("set", "sessions.s1.step", 1L, new Dictionary<string, object?> { ["consistency"] = "durable" }),
                new TremulaRequest("set", "sessions.s2.step", 2L, new Dictionary<string, object?> { ["consistency"] = "durable" }),
                new TremulaRequest("set", "counter", 10L, new Dictionary<string, object?> { ["consistency"] = "durable" }),
                new TremulaRequest("get", "sessions.s1.step"),
                new TremulaRequest("get", "sessions.s2.step"),
                new TremulaRequest("get", "counter"),
            ]);
            Assert.Equal([true, true, true, 1L, 2L, 10L], pipeResults);

            // Typed Object Mapping on TremulaClusterClient + surgical IncrAsync + MergeObjectAsync
            var createdAt = new DateTimeOffset(2026, 8, 10, 9, 15, 0, TimeSpan.Zero);
            var mappedSession = new StandaloneIntegrationTests.Session(
                UserId: "cluster-user",
                Views: 0,
                Cart: [new StandaloneIntegrationTests.CartItem("SKU-CL1", 3, 29.99m)],
                Tags: ["cluster", "durable"],
                Status: StandaloneIntegrationTests.SessionStatus.Active,
                CreatedAt: createdAt,
                Token: [0xCA, 0xFE]);

            Assert.True(await cluster.SetObjectAsync("sessions.obj1", mappedSession, consistency: "durable"));
            Assert.Equal(1L, await cluster.IncrAsync("sessions.obj1.views", consistency: "durable"));
            Assert.True(await cluster.MergeObjectAsync("sessions.obj1", new StandaloneIntegrationTests.SessionPatch("cluster-note"), consistency: "durable"));

            var hydrated = await cluster.GetAsync<StandaloneIntegrationTests.Session>("sessions.obj1");
            Assert.NotNull(hydrated);
            Assert.Equal("cluster-user", hydrated!.UserId);
            Assert.Equal(1L, hydrated.Views);
            Assert.Single(hydrated.Cart);
            Assert.Equal(new StandaloneIntegrationTests.CartItem("SKU-CL1", 3, 29.99m), hydrated.Cart[0]);
            Assert.True(hydrated.Tags.SetEquals(["cluster", "durable"]));
            Assert.Equal(StandaloneIntegrationTests.SessionStatus.Active, hydrated.Status);
            Assert.Equal(createdAt, hydrated.CreatedAt);
            Assert.Equal(new byte[] { 0xCA, 0xFE }, hydrated.Token);
            Assert.Equal("cluster-note", hydrated.Note);
            Assert.Null(await cluster.GetAsync<StandaloneIntegrationTests.Session>("sessions.nonexistent"));

            // Cluster client parity operations: admin, memory, shard, and data structures
            Assert.Equal("pong", await cluster.PingAsync());
            Assert.NotNull(await cluster.InfoAsync());
            Assert.NotNull(await cluster.MetricsAsync());
            Assert.True(await cluster.DbSizeAsync() > 0);
            Assert.True((await cluster.MemoryUsageAsync("sessions.obj1")) > 0);
            Assert.NotNull(await cluster.MemoryStatsAsync());
            Assert.NotNull(await cluster.MemoryTopAsync(5));

            var shardRules = await cluster.ShardRulesAsync();
            Assert.Equal(2L, shardRules["sessions"]);
            var route = await cluster.ShardRouteAsync("sessions.s1.user");
            Assert.Equal(140L, route["slot"]);
            Assert.NotNull(await cluster.ShardStatsAsync());
            Assert.True(await cluster.ShardSetDepthAsync("customns", 2));
            // It can go to another node, which doesn't know the rule yet.
            bool isDeleted = false;
            for (int i = 0; !isDeleted && i < 100; i++)
            {
                isDeleted = await cluster.ShardDelDepthAsync("customns");
                if (!isDeleted) await Task.Delay(50);
            }
            Assert.True(isDeleted);

            // Data structures & atomic ops via TremulaClusterClient
            Assert.True(await cluster.ToggleAsync("sessions.s1.flag", consistency: "durable"));
            Assert.Equal(2.5, await cluster.IncrFloatAsync("sessions.s1.rating", 2.5, consistency: "durable"));
            Assert.Equal(2L, await cluster.ListPushAsync("sessions.s1.list", ["a", "b"], consistency: "durable"));
            Assert.Equal(["a", "b"], await cluster.ListRangeAsync("sessions.s1.list"));
            Assert.Equal(2L, await cluster.SetAddAsync("sessions.s1.set", ["x", "y"], consistency: "durable"));
            Assert.True((await cluster.SetMembersAsync("sessions.s1.set")).Contains("x"));
            Assert.Equal(1L, await cluster.ZSetAddAsync("sessions.s1.zset", "m1", 10.0, consistency: "durable"));
            Assert.Equal(10.0, await cluster.ZSetScoreAsync("sessions.s1.zset", "m1"));
            var streamId = await cluster.StreamAddAsync("sessions.s1.stream", new Dictionary<string, object?> { ["k"] = "v" }, consistency: "durable");
            Assert.False(string.IsNullOrEmpty(streamId));
            Assert.Equal(1L, await cluster.StreamLenAsync("sessions.s1.stream"));
            Assert.Equal(1L, await cluster.BloomAddAsync("sessions.s1.bf", "item1", consistency: "durable"));
            Assert.True(await cluster.BloomExistsAsync("sessions.s1.bf", "item1"));
            Assert.True(await cluster.HllAddAsync("sessions.s1.hll", ["u1", "u2"], consistency: "durable"));
            Assert.True(await cluster.HllCountAsync("sessions.s1.hll") >= 2);
            await cluster.TsAddAsync("sessions.s1.ts", 42.0, timestampMs: 1000, consistency: "durable");
            Assert.Equal(1L, await cluster.TsLenAsync("sessions.s1.ts"));
            Assert.Equal(0L, await cluster.BitSetAsync("sessions.s1.bits", 3, 1, consistency: "durable"));
            Assert.Equal(1L, await cluster.BitGetAsync("sessions.s1.bits", 3));

            // Kill node 0 (1 of 3 nodes) and verify automatic failover + idempotent write retry
            TestServerHelper.StopProcess(procs[0]);
            procs[0] = null;

            // Writes & reads across multiple slots should succeed automatically after failover
            for (int i = 0; i < 10; i++)
            {
                string key = $"sessions.failover_{i}.val";
                Assert.True(await cluster.SetAsync(key, (long)i, consistency: "durable"));
                Assert.Equal((long)i, await cluster.GetAsync(key));
            }

            // Previously written durable data remains readable
            Assert.Equal("alice", await cluster.GetAsync("sessions.s1.user"));
            Assert.Equal("bob", await cluster.GetAsync("sessions.s2.user"));
            Assert.Equal(10L, await cluster.GetAsync("counter"));
        }
        finally
        {
            foreach (var proc in procs)
                TestServerHelper.StopProcess(proc);
            TestServerHelper.SafeDeleteDir(tmpDir);
        }
    }
}
