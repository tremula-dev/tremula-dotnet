using System.Diagnostics;
using Xunit;

namespace Tremula.Tests;

/// <summary>
/// A cluster of two nodes with a gate for orders and a class with methods.
/// </summary>
public sealed class PluginsFixture : IAsyncLifetime
{
    private readonly string _directory = Path.Combine(Path.GetTempPath(), $"tremula-dotnet-plugins-{Guid.NewGuid():N}");
    private readonly List<Process> _nodes = [];

    public TremulaClient? Client { get; private set; }
    public TremulaClusterClient? Cluster { get; private set; }
    public string Gatekeeper { get; private set; } = "";

    public static byte[] Component(string name) => File.ReadAllBytes(Path.Combine(AppContext.BaseDirectory, "objects", name));

    public async Task InitializeAsync()
    {
        var bin = TestServerHelper.ResolveBinary();
        if (bin is null) return;

        try
        {
            Directory.CreateDirectory(_directory);
            var seeds = new List<(string, int)>();
            for (int i = 0; i < 2; i++)
            {
                int port = TestServerHelper.GetFreePort();
                seeds.Add(("127.0.0.1", port));
                _nodes.Add(TestServerHelper.StartServer(bin,
                    $"--port={port} --workers=2 --slots=16 --store=file://{_directory}/store --no-journal " +
                    "--shard-depth=orders=2 --shard-depth=probe=2 --shard-depth=users=2 --allow-unauthenticated", _directory));
                await TestServerHelper.WaitForPortAsync(port, TimeSpan.FromSeconds(15));
            }
            Client = await TremulaClient.ConnectAsync("127.0.0.1", seeds[0].Item2);
            Cluster = await TremulaClusterClient.ConnectAsync(seeds);
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(15);
            while (Cluster.Nodes.Count < 2 && DateTime.UtcNow < deadline)
            {
                await Task.Delay(100);
                await Cluster.RefreshAsync();
            }
            Assert.Equal(2, Cluster.Nodes.Count);
            Assert.Equal(2L, (await Client.ClusterUpgradeAsync())["format"]);

            Gatekeeper = await Client.PluginPutAsync(Component("gatekeeper.wasm"));
            await Client.PluginAttachAsync("orders.*", "rules", Gatekeeper, await Client.PluginPutAsync("rules"u8.ToArray()));
            await Client.PluginAttachAsync("probe.*", "probe", await Client.PluginPutAsync(Component("probe.wasm")));
        }
        catch
        {
            await DisposeAsync();
            throw;
        }
    }

    public async Task DisposeAsync()
    {
        if (Client is not null) await Client.DisposeAsync();
        if (Cluster is not null) await Cluster.DisposeAsync();
        foreach (var node in _nodes)
            TestServerHelper.StopProcess(node);
        TestServerHelper.SafeDeleteDir(_directory);
    }
}

/// <summary>
/// Gates, methods and plugins, by a connection to one of the nodes and by the cluster client.
/// </summary>
public sealed class PluginsIntegrationTests(PluginsFixture fixture) : IClassFixture<PluginsFixture>
{
    private TremulaOperations App(string kind) => kind == "client" ? fixture.Client! : fixture.Cluster!;

    private TremulaOperations User(string kind, string name) =>
        kind == "client" ? fixture.Client!.WithIdentity(name) : fixture.Cluster!.WithIdentity(name);

    private static async Task<TremulaClientException> AssertCodeAsync(string code, Func<Task> action)
    {
        var error = await Assert.ThrowsAnyAsync<TremulaClientException>(action);
        Assert.Equal(code, error.Code);
        Assert.NotEmpty(error.Detail);
        return error;
    }

    private static Dictionary<string, object?> Map(params (string Key, object? Value)[] pairs) => pairs.ToDictionary(p => p.Key, p => p.Value);

    [Theory]
    [InlineData("client")]
    [InlineData("cluster")]
    public async Task GatesDecideAboutUsersButNotTheApplication(string kind)
    {
        if (fixture.Client is null) return;
        var (app, ann, bob) = (App(kind), User(kind, "ann"), User(kind, "bob"));
        for (int i = 0; i < 6; i++)
        {
            string path = $"orders.{kind}{i}";
            Assert.True(await app.SetAsync(path, Map(("state", "new"), ("owner", "ann"), ("secret", 7L))));
            Assert.Equal(7L, await ann.GetAsync($"{path}.secret", "primary"));
            Assert.Equal(7L, await app.GetAsync($"{path}.secret", "primary"));
            Assert.True(await ann.SetAsync($"{path}.note", "mine"));

            await AssertCodeAsync("DENIED", () => bob.GetAsync($"{path}.secret", "primary"));
            await AssertCodeAsync("DENIED", () => bob.SetAsync($"{path}.note", "his"));
            TremulaRequest[] ops = [new("set", $"{path}.note", "his")];
            await AssertCodeAsync("DENIED", () => bob.BatchAsync(ops));
            await AssertCodeAsync("DENIED", () => bob.PipelineAsync(ops));
            // An identity of a single request doesn't help.
            await AssertCodeAsync("DENIED", () => bob.CallAsync("set", $"{path}.note", "his", Map(("identity", "ann"))));

            Assert.Equal("mine", await app.GetAsync($"{path}.note", "primary"));
            Assert.Equal(true, (await ann.BatchAsync(ops))["committed"]);
            Assert.Equal([true], await ann.PipelineAsync(ops));
            var refused = await AssertCodeAsync("REFUSED", () => app.SetAsync($"{path}.state", "sent"));
            Assert.StartsWith("transition", refused.Detail);
        }
        await AssertCodeAsync("NOPERM", () => ann.PluginListAsync());
    }

    [Theory]
    [InlineData("client")]
    [InlineData("cluster")]
    public async Task MethodsAreCalled(string kind)
    {
        if (fixture.Client is null) return;
        var app = App(kind);
        Assert.Equal(1L, await app.CallMethodAsync($"probe.{kind}.incr"));
        Assert.Equal(2L, await app.CallMethodAsync($"probe.{kind}.incr", consistency: "eventual"));
        Assert.Equal(2L, await app.GetAsync($"probe.{kind}.number", "primary"));
        Assert.Equal(Map(("a", 1L)), await app.CallMethodAsync($"probe.{kind}.echo", Map(("a", 1L))));
        Assert.Null(await app.CallMethodAsync($"probe.{kind}.who"));
        Assert.Equal("bob", await User(kind, "bob").CallMethodAsync($"probe.{kind}.who"));
        Assert.Equal([3L, 4L], await app.PipelineAsync([new("call", $"probe.{kind}.incr"), new("call", $"probe.{kind}.incr")]));
    }

    [Theory]
    [InlineData("watch")]
    [InlineData("live_query")]
    [InlineData("stream")]
    public async Task SubscriptionsOnlyShowWhatIsAllowed(string kind)
    {
        if (fixture.Client is null) return;
        var client = fixture.Client;
        var (ann, bob) = (client.WithIdentity("ann"), client.WithIdentity("bob"));
        string path = $"orders.sub_{kind}", secret = $"{path}.secret";
        await client.SetAsync(path, Map(("state", "new"), ("owner", "ann")));
        await client.StreamAddAsync(secret, "first");

        await AssertCodeAsync("DENIED", () => OpenAsync(bob, kind, secret));
        var sub = await OpenAsync(ann, kind, secret);
        if (kind == "live_query")
            Assert.Equal("initial", (await EventAsync(sub))["event"]);
        await client.StreamAddAsync(secret, "second");
        await EventAsync(sub);
        Assert.True(await ann.UnsubscribeAsync(sub));

        if (kind != "watch") return;
        // Changes that somebody may not see are left out.
        sub = await bob.WatchAsync("orders");
        await client.SetAsync(secret, "third");
        await client.SetAsync("orders.sub_public", Map(("state", "new")));
        Assert.Equal("orders.sub_public", (await EventAsync(sub, "orders.sub_"))["path"]);
        Assert.True(await bob.UnsubscribeAsync(sub));
    }

    private static Task<TremulaSubscription> OpenAsync(IdentifiedClient view, string kind, string path) => kind switch
    {
        "watch" => view.WatchAsync(path),
        "live_query" => view.LiveQueryAsync(path),
        _ => view.StreamFollowAsync(path),
    };

    private static async Task<Dictionary<string, object?>> EventAsync(TremulaSubscription sub, string prefix = "")
    {
        while (true)
        {
            var received = Assert.IsType<Dictionary<string, object?>>(await sub.ReceiveAsync(TimeSpan.FromSeconds(5)));
            if (((string)received["path"]!).StartsWith(prefix, StringComparison.Ordinal))
                return received;
        }
    }

    [Theory]
    [InlineData("client")]
    [InlineData("cluster")]
    public async Task PluginsAreAttachedAndDetached(string kind)
    {
        if (fixture.Client is null) return;
        var app = App(kind);
        string name = $"users.{kind}.name";
        await app.SetAsync($"users.{kind}", Map(("name", 1L)));
        var component = await app.PluginPutAsync(PluginsFixture.Component("gatekeeper.wasm"));
        Assert.Equal(fixture.Gatekeeper, component);
        var settings = await app.PluginPutAsync("name"u8.ToArray());

        await AssertCodeAsync("BADPLUGIN", () => app.PluginAttachAsync("users.*", "names", component));
        await AssertCodeAsync("INVALIDDATA", () => app.PluginAttachAsync("users.*", "names", component, settings));
        Assert.Equal(true, (await app.PluginAttachAsync("users.*", "names", component, settings, report: true))["changed"]);
        Assert.True(await app.SetAsync(name, 2L));

        var check = await app.GateCheckAsync("users", 5);
        Assert.Equal(1L, check["refused"]);
        var problem = Assert.IsType<Dictionary<string, object?>>(Assert.Single((List<object?>)check["problems"]!));
        Assert.Equal($"users.{kind}", problem["path"]);
        Assert.Empty((List<object?>)(await app.GateCheckAsync(examples: 0))["problems"]!);

        await app.PluginAttachAsync("users.*", "names", report: false, force: true);
        await AssertCodeAsync("REFUSED", () => app.SetAsync(name, 3L));
        Assert.Contains("names", await PluginNamesAsync(app));
        Assert.Equal(true, (await app.PluginRollBackAsync("users.*", "names"))["changed"]);
        Assert.True(await app.SetAsync(name, 3L));

        Assert.Equal(true, (await app.PluginDetachAsync("users.*", "names"))["changed"]);
        Assert.DoesNotContain("names", await PluginNamesAsync(app));
        Assert.Equal([settings], await app.PluginPruneAsync());
        await app.DelAsync($"users.{kind}");
    }

    private static async Task<List<object?>> PluginNamesAsync(TremulaOperations app) =>
        ((List<object?>)(await app.PluginListAsync())["plugins"]!).Select(p => ((Dictionary<string, object?>)p!)["name"]).ToList();
}
