using Xunit;

namespace Tremula.Tests;

public sealed class RequestBugsTests : IAsyncLifetime
{
    private readonly FakeServer _server = new();
    private TremulaClient _client = null!;

    public async Task InitializeAsync() => _client = await TremulaClient.ConnectAsync("127.0.0.1", _server.Port);

    public async Task DisposeAsync()
    {
        await _client.DisposeAsync();
        _server.Dispose();
    }

    [Fact]
    public async Task AValueThatCannotBeEncodedOnlyAffectsItsPipeline()
    {
        List<TremulaRequest> requests = [.. Enumerable.Repeat(new TremulaRequest("get", "a"), TremulaClient.MaxPipelineBatch - 1), new("set", "a", new object())];
        // All of these would need more ids than there are.
        for (int i = 0; i < ushort.MaxValue / TremulaClient.MaxPipelineBatch + 1; i++)
            await Assert.ThrowsAsync<TremulaProtocolException>(() => _client.PipelineAsync(requests));
        await Assert.ThrowsAsync<TremulaProtocolException>(() => _client.CallAsync("set", "a", new object()));
        await Assert.ThrowsAsync<TremulaProtocolException>(() => _client.CallAsync("set", "a", new byte[Frame.MaxPayloadBytes]));
        Assert.True(_server.IsEmpty);
        Assert.Null(await _client.GetAsync("a"));
    }

    [Theory]
    [InlineData("call")]
    [InlineData("pipeline")]
    public async Task TheIdOfACancelledRequestIsNotReusedBeforeItsReply(string kind)
    {
        _server.Failures.Enqueue(FakeServer.Failure.Late);
        using var cts = new CancellationTokenSource();
        Task first = kind == "call" ? _client.CallAsync(Echo("first"), ct: cts.Token) : _client.PipelineAsync([Echo("first")], cts.Token);
        await UntilAsync(() => !_server.IsEmpty);
        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first);

        UseIdsFromTheStart();
        Assert.Equal("second", await _client.CallAsync(Echo("second")));
        // Now it is free.
        UseIdsFromTheStart();
        Assert.Equal("third", await _client.CallAsync(Echo("third")));
        Assert.Equal(2, NextId);
    }

    [Fact]
    public async Task ACancelledSubscriptionIsEndedOnceItHasStarted()
    {
        _server.Failures.Enqueue(FakeServer.Failure.Late);
        using var cts = new CancellationTokenSource();
        var watching = _client.WatchAsync("a", ct: cts.Token);
        await UntilAsync(() => !_server.IsEmpty);
        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => watching);
        _server.Take();

        UseIdsFromTheStart();
        Assert.Equal("second", await _client.CallAsync(Echo("second")));
        _server.Take();
        await UntilAsync(() => !_server.IsEmpty);
        Assert.Equal(["unsubscribe", null, 1L], _server.Take().Single());
    }

    [Fact]
    public async Task NothingIsWrittenBehindAPartOfAFrame()
    {
        using var stream = new StuckStream();
        await using var client = TremulaClient.FromStream(stream);
        using var cts = new CancellationTokenSource();
        var first = client.CallAsync(Echo("first"), ct: cts.Token);
        var second = client.CallAsync(Echo("second"));
        var third = client.PipelineAsync([Echo("third")]);
        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first);
        await Assert.ThrowsAsync<NotSentException>(() => second.WaitAsync(TimeSpan.FromSeconds(5)));
        await Assert.ThrowsAsync<NotSentException>(() => third.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.True(client.IsClosed);
        Assert.Equal(1, stream.WriteCount);
    }

    [Fact]
    public async Task ARequestThatIsCancelledBeforeItIsWrittenOnlyAffectsItself()
    {
        using var stream = new StuckStream();
        await using var client = TremulaClient.FromStream(stream);
        var first = client.CallAsync(Echo("first"));
        using var cts = new CancellationTokenSource();
        var second = client.CallAsync(Echo("second"), ct: cts.Token);
        var third = client.PipelineAsync([Echo("third")], cts.Token);
        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => second);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => third);
        Assert.False(client.IsClosed);
        client.Close();
        await Assert.ThrowsAnyAsync<IOException>(() => first.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [Fact]
    public async Task BloomAddTakesEachItemOfACollection()
    {
        async Task<object?> SentAsync(Func<Task<long>> add)
        {
            await Assert.ThrowsAsync<TremulaProtocolException>(add);
            return _server.Take().Single()[2];
        }
        List<object?> numbers = [1L, 2L];
        Assert.Equal(numbers, await SentAsync(() => _client.BloomAddAsync("a", new List<long> { 1, 2 })));
        Assert.Equal(numbers, await SentAsync(() => _client.BloomAddAsync("a", new[] { 1, 2 })));
        Assert.Equal(numbers, await SentAsync(() => _client.BloomAddAsync("a", numbers)));
        Assert.Equal(new List<object?> { "xy" }, await SentAsync(() => _client.BloomAddAsync("a", "xy")));
        Assert.Equal(new List<object?> { 1L }, await SentAsync(() => _client.BloomAddAsync("a", 1)));
        Assert.Equal(new List<object?> { "xy"u8.ToArray() }, await SentAsync(() => _client.BloomAddAsync("a", "xy"u8.ToArray())));
        var map = new Dictionary<string, object?> { ["x"] = 1L };
        Assert.Equal(new List<object?> { map }, await SentAsync(() => _client.BloomAddAsync("a", map)));
    }

    /// <summary>The fake server replies with its value.</summary>
    private static TremulaRequest Echo(string value) => new("plugin.attach", value: value);

    private static readonly System.Reflection.FieldInfo NextIdField =
        typeof(TremulaClient).GetField("_nextId", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;

    private int NextId => (int)NextIdField.GetValue(_client)!;

    /// <summary>As if all other ids had been used in the meantime.</summary>
    private void UseIdsFromTheStart() => NextIdField.SetValue(_client, 1);

    private static async Task UntilAsync(Func<bool> condition)
    {
        for (int i = 0; !condition() && i < 500; i++) await Task.Delay(10);
        Assert.True(condition());
    }

    /// <summary>Takes a part of what is written, and gets stuck until it is cancelled or closed.</summary>
    private sealed class StuckStream : Stream
    {
        private readonly CancellationTokenSource _closed = new();

        public int WriteCount { get; private set; }

        public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            WriteCount++;
            await StayStuckAsync(cancellationToken);
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            await StayStuckAsync(cancellationToken);
            return 0;
        }

        private async Task StayStuckAsync(CancellationToken ct)
        {
            using var either = CancellationTokenSource.CreateLinkedTokenSource(ct, _closed.Token);
            try
            {
                await Task.Delay(Timeout.Infinite, either.Token);
            }
            catch (OperationCanceledException) when (_closed.IsCancellationRequested)
            {
                throw new IOException("closed");
            }
        }

        protected override void Dispose(bool disposing) => _closed.Cancel();

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
