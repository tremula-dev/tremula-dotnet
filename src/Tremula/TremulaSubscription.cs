using System.Threading.Channels;

namespace Tremula;

/// <summary>
/// A live push subscription opened by <see cref="TremulaClient.WatchAsync"/>,
/// <see cref="TremulaClient.StreamFollowAsync"/>, or <see cref="TremulaClient.LiveQueryAsync"/>.
/// </summary>
public sealed class TremulaSubscription : IAsyncEnumerable<object?>
{
    private readonly Channel<object?> _channel;
    private volatile bool _closed;
    private volatile bool _lagged;

    public ushort Id { get; }
    public string Path { get; }
    public object? Ack { get; internal set; }
    public bool IsClosed => _closed;
    public bool IsLagged => _lagged;

    internal TremulaSubscription(ushort id, string path, int bufferSize)
    {
        Id = id;
        Path = path;
        _channel = Channel.CreateBounded<object?>(new BoundedChannelOptions(Math.Max(1, bufferSize))
        {
            SingleWriter = true,
            SingleReader = false,
            FullMode = BoundedChannelFullMode.Wait,
        });
    }

    /// <summary>
    /// Waits for the next push event, returning <c>null</c> once the subscription has closed
    /// or when <paramref name="timeout"/> elapses.
    /// </summary>
    public async ValueTask<object?> ReceiveAsync(TimeSpan? timeout = null, CancellationToken ct = default)
    {
        if (timeout is null)
        {
            if (await _channel.Reader.WaitToReadAsync(ct).ConfigureAwait(false) &&
                _channel.Reader.TryRead(out var item))
            {
                return item;
            }
            return null;
        }

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct);
        linked.CancelAfter(timeout.Value);
        try
        {
            if (await _channel.Reader.WaitToReadAsync(linked.Token).ConfigureAwait(false) &&
                _channel.Reader.TryRead(out var item))
            {
                return item;
            }
            return null;
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            return null;
        }
    }

    public async IAsyncEnumerator<object?> GetAsyncEnumerator(CancellationToken cancellationToken = default)
    {
        await foreach (var item in _channel.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
        {
            yield return item;
        }
    }

    internal bool Deliver(object? evt)
    {
        if (_closed) return true;
        if (_channel.Writer.TryWrite(evt))
            return true;

        _lagged = true;
        Complete();
        return false;
    }

    internal void Complete()
    {
        _closed = true;
        _channel.Writer.TryComplete();
    }
}
