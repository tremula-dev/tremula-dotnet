using System.Reflection;
using Xunit;

namespace Tremula.Tests;

public sealed class IdentityTests : IAsyncLifetime
{
    private static readonly Dictionary<string, object?> Ann = new() { ["user"] = 17L };

    /// <summary>A request with an identity of its own, which must not get through.</summary>
    private static readonly TremulaRequest Other = new("get", "a.b", opts: new Dictionary<string, object?> { ["identity"] = "eve" });

    private readonly FakeServer _server = new();
    private TremulaClient _client = null!;
    private TremulaClusterClient _cluster = null!;

    public async Task InitializeAsync()
    {
        _client = await TremulaClient.ConnectAsync("127.0.0.1", _server.Port);
        _cluster = await TremulaClusterClient.ConnectAsync("127.0.0.1", _server.Port);
    }

    public async Task DisposeAsync()
    {
        await _client.DisposeAsync();
        await _cluster.DisposeAsync();
        _server.Dispose();
    }

    [Fact]
    public async Task EveryMethodOfAViewSendsTheIdentity()
    {
        Assert.True(await CallAllAsync(_client.WithIdentity(Ann)) > 100);
        Assert.True(await CallAllAsync(_cluster.WithIdentity(Ann)) > 90);
    }

    /// <summary>Calls all that there is, so that this fails for a new operation that forgets the identity.</summary>
    private async Task<int> CallAllAsync(object view)
    {
        int count = 0;
        foreach (var found in view.GetType().GetMethods(BindingFlags.Public | BindingFlags.Instance))
        {
            if (found.DeclaringType == typeof(object) || found.Name == "UnsubscribeAsync")
                continue;
            var method = found.IsGenericMethodDefinition ? found.MakeGenericMethod(typeof(string)) : found;
            var arguments = method.GetParameters().Select(Argument).ToArray();
            try
            {
                await (Task)method.Invoke(view, arguments)!;
            }
            catch (TremulaProtocolException)
            {
                // The fake server only replies with null, which many operations don't expect.
            }
            for (int i = 0; i < 5000 && _server.IsEmpty; i++)
                await Task.Delay(1);
            var sent = _server.Take();
            Assert.True(sent.Count > 0, $"{method} sent nothing");
            foreach (var request in sent)
                Assert.Equal(Ann, FakeServer.Opts(request).GetValueOrDefault("identity"));
            count++;
        }
        return count;
    }

    private static object? Argument(ParameterInfo parameter)
    {
        var type = parameter.ParameterType;
        if (type == typeof(string)) return "a.b";
        if (type == typeof(IDictionary<string, object?>)) return new Dictionary<string, object?> { ["identity"] = "eve" };
        if (type == typeof(CancellationToken)) return CancellationToken.None;
        if (type == typeof(TremulaRequest)) return Other;
        if (type.IsAssignableFrom(typeof(List<TremulaRequest>)) && type != typeof(object)
            && type.GenericTypeArguments is [var item] && item == typeof(TremulaRequest)) return new List<TremulaRequest> { Other };
        if (type == typeof(byte[])) return new byte[] { 0x50, 0x48, 0, 0, 0, 1 };
        if (parameter.HasDefaultValue) return parameter.DefaultValue;
        if (type == typeof(int)) return 1;
        if (type == typeof(long)) return 1L;
        if (type == typeof(double)) return 1.0;
        if (type == typeof(object)) return "value";
        if (type == typeof(IEnumerable<object?>)) return new List<object?> { "x" };
        if (type == typeof(IEnumerable<string>)) return new List<string> { "a.c" };
        if (type == typeof(IEnumerable<(object?, double)>)) return new List<(object?, double)> { ("x", 1.0) };
        throw new InvalidOperationException($"What to pass as {parameter}?");
    }

    [Fact]
    public async Task ABatchHasTheIdentityAsAWhole()
    {
        foreach (TremulaOperations view in new TremulaOperations[] { _client.WithIdentity("ann"), _cluster.WithIdentity("ann") })
        {
            await Assert.ThrowsAsync<TremulaProtocolException>(() => view.BatchAsync([new("set", "a.b", 1L), new("get", "a.b")]));
            var sent = Assert.Single(_server.Take());
            Assert.Equal("ann", FakeServer.Opts(sent)["identity"]);
            Assert.Equal(new List<object?> { new List<object?> { "set", "a.b", 1L }, new List<object?> { "get", "a.b" } }, sent[2]);
        }
    }

    [Fact]
    public void NobodyIsRefused()
    {
        Assert.Throws<ArgumentNullException>(() => _client.WithIdentity(null!));
        Assert.Throws<ArgumentNullException>(() => _cluster.WithIdentity(null!));
        Assert.Throws<ArgumentNullException>(() => _client.WithIdentity((int?)null!));
        foreach (var nobody in new[] { DBNull.Value, new object(), default(System.Text.Json.JsonElement) })
        {
            Assert.Throws<TremulaProtocolException>(() => _client.WithIdentity(nobody));
            Assert.Throws<TremulaProtocolException>(() => _cluster.WithIdentity(nobody));
        }
    }

    [Fact]
    public async Task FalsyIdentitiesAreSomebody()
    {
        foreach (var value in new object[] { false, 0L, "", new List<object?>(), new Dictionary<string, object?>() })
        {
            await _client.WithIdentity(value).GetAsync("a");
            Assert.Equal(value, FakeServer.Opts(Assert.Single(_server.Take()))["identity"]);
        }
    }

    [Fact]
    public async Task TheIdentityCannotChangeAfterwards()
    {
        var user = new Dictionary<string, object?> { ["role"] = "reader" };
        var view = _client.WithIdentity(user);
        user["role"] = "admin";
        await view.GetAsync("a");
        Assert.Equal(new Dictionary<string, object?> { ["role"] = "reader" }, FakeServer.Opts(Assert.Single(_server.Take()))["identity"]);
    }

    [Fact]
    public async Task TheClientItselfStaysTheApplication()
    {
        await Task.WhenAll(Enumerable.Range(0, 8).Select(i => Task.Run(async () =>
        {
            TremulaOperations app = i % 2 == 0 ? _client : _cluster;
            TremulaOperations view = i % 2 == 0 ? _client.WithIdentity($"u{i}") : _cluster.WithIdentity($"u{i}");
            for (int j = 0; j < 100; j++)
            {
                await app.GetAsync("app.x");
                await view.GetAsync($"u{i}.x");
            }
        })));
        var sent = _server.Take();
        Assert.Equal(1600, sent.Count);
        foreach (var request in sent)
        {
            var root = ((string)request[1]!).Split('.')[0];
            Assert.Equal(root == "app" ? null : root, FakeServer.Opts(request).GetValueOrDefault("identity"));
        }
    }

    [Fact]
    public async Task RepeatedRequestsKeepIdentityAndWriteId()
    {
        var view = _cluster.WithIdentity(Ann);
        foreach (var failure in new[] { FakeServer.Failure.TryAgain, FakeServer.Failure.Disconnect })
        {
            _server.Failures.Enqueue(failure);
            await view.CallMethodAsync("sales.shoes.reserve", new Dictionary<string, object?> { ["quantity"] = 2L });
            var sent = _server.Take();
            Assert.Equal(2, sent.Count);
            Assert.Equal(sent[0], sent[1]);
            Assert.Equal(Ann, FakeServer.Opts(sent[1])["identity"]);
            Assert.NotNull(FakeServer.Opts(sent[1])["write_id"]);

            _server.Failures.Enqueue(failure);
            await view.PipelineAsync([new("get", "a"), new("call", "b.run")]);
            foreach (var request in _server.Take())
            {
                Assert.Equal(Ann, FakeServer.Opts(request)["identity"]);
                Assert.Equal((string)request[0]! == "call", FakeServer.Opts(request).ContainsKey("write_id"));
            }
        }
    }

    [Fact]
    public async Task ARollBackIsNotRepeated()
    {
        var rollBack = new TremulaRequest("plugin.attach", opts: new Dictionary<string, object?> { ["pattern"] = "a.*", ["name"] = "g", ["former"] = true });
        foreach (var failure in new[] { FakeServer.Failure.TryAgain, FakeServer.Failure.Disconnect })
        {
            _server.Failures.Enqueue(failure);
            await Assert.ThrowsAnyAsync<Exception>(() => _cluster.PluginRollBackAsync("a.*", "g"));
            Assert.Single(_server.Take());
            _server.Failures.Enqueue(failure);
            await Assert.ThrowsAnyAsync<Exception>(() => _cluster.PipelineAsync([rollBack]));
            Assert.Single(_server.Take());

            _server.Failures.Enqueue(failure);
            await Assert.ThrowsAsync<TremulaProtocolException>(() => _cluster.PluginAttachAsync("a.*", "g"));
            Assert.Equal(2, _server.Take().Count);
        }
    }

    [Fact]
    public async Task AnAnsweredRollBackIsKeptWhileTheOthersAreRepeated()
    {
        var rollBack = new TremulaRequest("plugin.attach", value: "done", opts: new Dictionary<string, object?> { ["former"] = true });
        var set = new TremulaRequest("set", "a", 1L);
        const FakeServer.Failure tryAgain = FakeServer.Failure.TryAgain;

        foreach (var failure in new[] { FakeServer.Failure.TryAgain, FakeServer.Failure.Disconnect })
        {
            Fail(null, failure);
            Assert.Equal(["done", null], await _cluster.PipelineAsync([rollBack, set]));
            Assert.Equal(["plugin.attach", "set", "set"], TakeOps());
        }
        Fail(tryAgain, null);
        Assert.Equal([null, "done"], await _cluster.PipelineAsync([set, rollBack]));
        Assert.Equal(["set", "plugin.attach", "set"], TakeOps());

        // Its own error is final, whatever happens to the others.
        foreach (var other in new FakeServer.Failure?[] { null, tryAgain })
        {
            Fail(tryAgain, other);
            await Assert.ThrowsAsync<TremulaClientException>(() => _cluster.PipelineAsync([rollBack, set]));
            Assert.Equal(other is null ? ["plugin.attach", "set"] : ["plugin.attach", "set", "set"], TakeOps());
            Fail(other, tryAgain);
            await Assert.ThrowsAsync<TremulaClientException>(() => _cluster.PipelineAsync([set, rollBack]));
            Assert.Equal(other is null ? ["set", "plugin.attach"] : ["set", "plugin.attach", "set"], TakeOps());
        }
        Fail(FakeServer.Failure.Disconnect);
        await Assert.ThrowsAnyAsync<IOException>(() => _cluster.PipelineAsync([rollBack, set]));
        Assert.Equal(["plugin.attach"], TakeOps());

        // It wasn't sent the first time.
        Fail(tryAgain);
        var results = await _cluster.PipelineAsync([.. Enumerable.Repeat(set, TremulaClient.MaxPipelineBatch), rollBack]);
        Assert.Equal("done", results[^1]);
        Assert.Single(TakeOps(), "plugin.attach");
    }

    /// <summary>Otherwise, an earlier change could undo a later one.</summary>
    [Fact]
    public async Task APipelineRepeatsNoChangeOfPlugins()
    {
        const FakeServer.Failure tryAgain = FakeServer.Failure.TryAgain;
        var rollBack = new TremulaRequest("plugin.attach", opts: new Dictionary<string, object?> { ["former"] = true });
        var set = new TremulaRequest("set", "a", 1L);
        foreach (string op in new[] { "plugin.attach", "plugin.detach", "plugin.prune" })
        {
            Fail(tryAgain, null, tryAgain);
            await Assert.ThrowsAsync<TremulaClientException>(() => _cluster.PipelineAsync([new(op), rollBack, set]));
            Assert.Equal([op, "plugin.attach", "set", "set"], TakeOps());

            Fail(null, null, tryAgain);
            await _cluster.PipelineAsync([new(op), rollBack, set]);
            Assert.Equal([op, "plugin.attach", "set", "set"], TakeOps());

            Fail(FakeServer.Failure.Disconnect);
            await Assert.ThrowsAnyAsync<IOException>(() => _cluster.PipelineAsync([new(op), set]));
            Assert.Equal([op], TakeOps());
        }
    }

    [Fact]
    public async Task ThePluginRequestsOfAPipelineGoToOneNodeInTheirOrder()
    {
        using var other = new FakeServer();
        _server.Nodes = other.Nodes = [_server, other];
        await using var two = await TremulaClusterClient.ConnectAsync("127.0.0.1", _server.Port);
        string[] ops = ["plugin.put", "plugin.attach", "plugin.detach", "plugin.list", "plugin.prune"];
        var requests = Enumerable.Range(0, 20).SelectMany(i => new TremulaRequest[]
        {
            new(ops[i % ops.Length], value: (long)i),
            new("get", KeyOf(two, i % 2)),
        }).ToList();
        await two.PipelineAsync(requests);
        var sent = _server.Nodes.Select(node => node.Take().Where(request => ((string)request[0]!).StartsWith("plugin.")).ToList())
            .Where(ofNode => ofNode.Count > 0).ToList();
        Assert.Equal(Enumerable.Range(0, 20).Select(i => (object?)(long)i), Assert.Single(sent).Select(request => request[2]));
    }

    private void Fail(params FakeServer.Failure?[] failures)
    {
        foreach (var failure in failures) _server.Failures.Enqueue(failure);
    }

    private string[] TakeOps() => _server.Take().Select(request => (string)request[0]!).ToArray();

    /// <summary>It is closed while its second attempt is encoded.</summary>
    [Theory]
    [InlineData("get")]
    [InlineData("set")]
    [InlineData("pipeline")]
    public async Task OnlyWhatCertainlyWasNotSentClaimsThat(string op)
    {
        bool isArmed = false;
        _server.Hooks.Enqueue(() => Volatile.Write(ref isArmed, true));
        Fail(FakeServer.Failure.TryAgain);
        var value = new HookedCollection(() =>
        {
            if (Volatile.Read(ref isArmed)) _cluster.Dispose();
        });
        var request = new TremulaRequest(op == "get" ? "get" : "set", "a", value);
        var error = await Assert.ThrowsAsync<IOException>(() => op == "pipeline" ? _cluster.PipelineAsync([request]) : _cluster.CallAsync(request));
        Assert.IsType<NotSentException>(error.InnerException);
        await Assert.ThrowsAsync<NotSentException>(() => _cluster.CallAsync(request));
        await Assert.ThrowsAsync<NotSentException>(() => _cluster.PipelineAsync([request]));
    }

    [Fact]
    public async Task WhatWasSentToAnotherNodeCountsToo()
    {
        using var other = new FakeServer();
        _server.Nodes = other.Nodes = [_server, other];
        await using var two = await TremulaClusterClient.ConnectAsync("127.0.0.1", _server.Port);
        TremulaRequest here = new("get", KeyOf(two, 0)), there = new("get", KeyOf(two, 1));
        await two.PipelineAsync([here, there]);
        _server.Take();
        var value = new HookedCollection(() =>
        {
            while (_server.IsEmpty) Thread.Sleep(1);
            two.Dispose();
        });
        var error = await Assert.ThrowsAsync<IOException>(() => two.PipelineAsync([here, new("set", there.Path, value)]));
        Assert.IsType<NotSentException>(error.InnerException);
        await Assert.ThrowsAsync<NotSentException>(() => two.PipelineAsync([here, there]));
    }

    private static string KeyOf(TremulaClusterClient client, int node) =>
        Enumerable.Range(0, 100).Select(i => $"k{i}").First(key => client.Router.SlotForPath(key) % 2 == node);

    [Fact]
    public async Task NothingConnectsAgainAfterClose()
    {
        Func<TremulaClusterClient, Task>[] all =
        [
            c => c.CallAsync(new TremulaRequest("get", "a")),
            c => c.CallAsync(new TremulaRequest("set", "a", 1L)),
            c => c.PipelineAsync([new("get", "a"), new("set", "a", 1L)]),
            c => c.RefreshAsync(),
        ];
        foreach (var action in all[..3])
        {
            var closing = await TremulaClusterClient.ConnectAsync("127.0.0.1", _server.Port);
            await closing.CallAsync(new TremulaRequest("get", "a"));
            int before = _server.ConnectionCount;
            _server.Hooks.Enqueue(closing.Dispose);
            _server.Failures.Enqueue(FakeServer.Failure.TryAgain);
            await Assert.ThrowsAnyAsync<Exception>(() => action(closing));
            foreach (var later in all)
                await Assert.ThrowsAnyAsync<Exception>(() => later(closing));
            await Task.Delay(100);
            Assert.Equal(before, _server.ConnectionCount);
        }
    }

    /// <summary>The other node certainly hasn't got its request, but that says nothing about the roll back.</summary>
    [Fact]
    public async Task ARollBackIsNotRepeatedBecauseOfAnotherNode()
    {
        using var other = new FakeServer();
        _server.Nodes = other.Nodes = [_server, other];
        await using var two = await TremulaClusterClient.ConnectAsync("127.0.0.1", _server.Port);
        string here = KeyOf(two, 0), there = KeyOf(two, 1);
        await two.PipelineAsync([new("get", here), new("get", there)]);
        _server.Take();

        // Encoded after the connection was chosen, and before it is used.
        var value = new HookedCollection(() =>
        {
            other.Disconnect();
            Thread.Sleep(200);
        });
        _server.Failures.Enqueue(FakeServer.Failure.Disconnect);
        // The path only decides where it goes.
        var rollBack = new TremulaRequest("plugin.attach", here, opts: new Dictionary<string, object?> { ["former"] = true });
        await Assert.ThrowsAnyAsync<IOException>(() => two.PipelineAsync([rollBack, new("set", there, value)]));
        Assert.True(value.IsEncoded);
        Assert.Single(_server.Take(), request => (string)request[0]! == "plugin.attach");
    }

    [Fact]
    public async Task APipelineOfWhichSomethingWasSentDoesNotClaimOtherwise()
    {
        var error = await Assert.ThrowsAnyAsync<IOException>(() => _client.PipelineAsync(new ClosingList(_client)));
        Assert.IsNotType<NotSentException>(error);
        Assert.Equal(TremulaClient.MaxPipelineBatch, _server.Take().Count);
        await Assert.ThrowsAsync<NotSentException>(() => _client.PipelineAsync([new("get", "a")]));
    }

    /// <summary>Closes the client once the first part of the pipeline was sent.</summary>
    private sealed class ClosingList(TremulaClient client) : IReadOnlyList<TremulaRequest>
    {
        private bool _isSent;

        public int Count
        {
            get
            {
                if (_isSent) client.Close();
                return TremulaClient.MaxPipelineBatch + 1;
            }
        }

        public TremulaRequest this[int index]
        {
            get
            {
                _isSent |= index == TremulaClient.MaxPipelineBatch - 1;
                return new TremulaRequest("get", "a");
            }
        }

        public IEnumerator<TremulaRequest> GetEnumerator() => throw new NotSupportedException();
        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => throw new NotSupportedException();
    }

    [Fact]
    public async Task OnlyWhatIsGivenIsSent()
    {
        await Assert.ThrowsAsync<TremulaProtocolException>(() => _client.PluginAttachAsync("a.*", "g"));
        Assert.Equal(new Dictionary<string, object?> { ["pattern"] = "a.*", ["name"] = "g" }, FakeServer.Opts(Assert.Single(_server.Take())));
        await Assert.ThrowsAsync<TremulaProtocolException>(() => _client.PluginAttachAsync("a.*", "g", "c", "s", report: false, instructions: 5, isolated: false, force: true));
        Assert.Equal(new Dictionary<string, object?>
        {
            ["pattern"] = "a.*",
            ["name"] = "g",
            ["component"] = "c",
            ["settings"] = "s",
            ["mode"] = "enforce",
            ["instructions"] = 5L,
            ["isolated"] = false,
            ["force"] = true,
        }, FakeServer.Opts(Assert.Single(_server.Take())));

        await _client.CallMethodAsync("a.run");
        Assert.Equal(["call", "a.run"], Assert.Single(_server.Take()));
    }
}
