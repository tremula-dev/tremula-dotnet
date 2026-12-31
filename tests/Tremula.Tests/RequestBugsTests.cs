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
}
