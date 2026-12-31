namespace Tremula;

/// <summary>
/// What a single connection can do besides <see cref="TremulaOperations"/>: compiled paths, requests without a reply, and
/// subscriptions.
/// </summary>
/// <remarks>
/// Everything here is sent by one of the abstract methods, so that <see cref="IdentifiedClient"/> can't miss any of it.
/// </remarks>
public abstract class TremulaConnection : TremulaOperations
{
    private protected TremulaConnection()
    {
    }

    /// <summary>
    /// <paramref name="forwarded"/> is for cluster nodes. Without a reply within <paramref name="timeout"/>, the connection is
    /// taken to be broken and closed.
    /// </summary>
    public abstract Task<object?> CallAsync(
        TremulaRequest request,
        bool forwarded = false,
        TimeSpan? timeout = null,
        CancellationToken ct = default);

    /// <summary>
    /// Cancels an active subscription. Returns <c>false</c> if the subscription had already ended.
    /// </summary>
    public abstract Task<bool> UnsubscribeAsync(TremulaSubscription sub, CancellationToken ct = default);

    internal abstract Task SendNoReplyAsync(TremulaRequest request, CancellationToken ct);

    internal abstract Task<TremulaSubscription> SubscribeAsync(
        TremulaRequest request,
        int bufferSize = 64,
        bool forwarded = false,
        CancellationToken ct = default);

    public sealed override Task<object?> CallAsync(TremulaRequest request, CancellationToken ct = default) =>
        CallAsync(request, forwarded: false, timeout: null, ct);

    public async Task<object?> CallAsync(
        string op,
        string? path = null,
        object? value = null,
        IDictionary<string, object?>? opts = null,
        bool forwarded = false,
        TimeSpan? timeout = null,
        CancellationToken ct = default)
    {
        return await CallAsync(new TremulaRequest(op, path, value, opts), forwarded, timeout, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Executes a command using a pre-compiled binary path plan (<c>"PI"</c>) or prepared handle (<c>"PH"</c>).
    /// </summary>
    public async Task<object?> CallAsync(
        string op,
        byte[] planBytes,
        object? value = null,
        IDictionary<string, object?>? opts = null,
        IList<object?>? @params = null,
        bool forwarded = false,
        TimeSpan? timeout = null,
        CancellationToken ct = default)
    {
        IDictionary<string, object?>? mergedOpts = opts;
        if (@params is not null)
        {
            mergedOpts = opts is not null
                ? new Dictionary<string, object?>(opts, StringComparer.Ordinal)
                : new Dictionary<string, object?>(1, StringComparer.Ordinal);
            mergedOpts["params"] = @params;
        }
        var request = new TremulaRequest(op, path: null, value: value, opts: mergedOpts, planBytes: planBytes);
        return await CallAsync(request, forwarded, timeout, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Prepares a path expression on this connection and returns a compact 6-byte <c>"PH"</c> handle.
    /// </summary>
    public async Task<byte[]> PreparePathAsync(string path, CancellationToken ct = default)
    {
        var result = await CallAsync(new TremulaRequest("path.prepare", path), ct: ct).ConfigureAwait(false);
        return ExpectBytes(result, "path.prepare");
    }

    /// <summary>
    /// Prepares a binary path plan (<c>"PI"</c>) on this connection and returns a compact 6-byte <c>"PH"</c> handle.
    /// </summary>
    public async Task<byte[]> PreparePathAsync(byte[] planBytes, CancellationToken ct = default)
    {
        var result = await CallAsync(new TremulaRequest("path.prepare", planBytes: planBytes), ct: ct).ConfigureAwait(false);
        return ExpectBytes(result, "path.prepare");
    }

    /// <summary>
    /// Sends a fire-and-forget request (<see cref="FrameFlags.NoReply"/>, id 0).
    /// </summary>
    public Task SendNoReplyAsync(
        string op,
        string? path = null,
        object? value = null,
        IDictionary<string, object?>? opts = null,
        CancellationToken ct = default) =>
        SendNoReplyAsync(new TremulaRequest(op, path, value, opts), ct);

    // --- Live Push Subscriptions ---

    public Task<TremulaSubscription> WatchAsync(string path = ".", int bufferSize = 64, CancellationToken ct = default) =>
        SubscribeAsync(new TremulaRequest("watch", path), bufferSize, forwarded: false, ct);

    public Task<TremulaSubscription> StreamFollowAsync(string path, string after = "$", int bufferSize = 64, CancellationToken ct = default) =>
        SubscribeAsync(new TremulaRequest("stream.follow", path, opts: new Dictionary<string, object?> { ["after"] = after }), bufferSize, forwarded: false, ct);

    public Task<TremulaSubscription> LiveQueryAsync(string queryPath, int bufferSize = 64, CancellationToken ct = default) =>
        SubscribeAsync(new TremulaRequest("live_query", queryPath), bufferSize, forwarded: false, ct);

    // --- Compiled Paths ---

    public Task<object?> GetAsync(byte[] planBytes, IList<object?>? @params = null, string? consistency = null, CancellationToken ct = default) =>
        CallAsync("get", planBytes, opts: BuildOpts(consistency: consistency), @params: @params, ct: ct);

    public async Task<T?> GetAsync<T>(byte[] planBytes, IList<object?>? @params = null, string? consistency = null, CancellationToken ct = default)
    {
        var raw = await GetAsync(planBytes, @params, consistency, ct).ConfigureAwait(false);
        return raw is null ? default : TremulaMapper.FromValue<T>(raw);
    }

    public async Task<bool> SetAsync(
        byte[] planBytes,
        object? value,
        IList<object?>? @params = null,
        long? ttlMs = null,
        long? ttlS = null,
        long? idleTtlMs = null,
        DateTimeOffset? expiresAt = null,
        bool nx = false,
        bool xx = false,
        bool keepTtl = false,
        long? ifVersion = null,
        string? consistency = null,
        CancellationToken ct = default)
    {
        var opts = BuildOpts(ttlMs, ttlS, idleTtlMs, expiresAt, nx, xx, keepTtl, ifVersion, consistency);
        return ExpectBool(await CallAsync("set", planBytes, value: value, opts: opts, @params: @params, ct: ct).ConfigureAwait(false), "set");
    }

    public Task<bool> SetObjectAsync<T>(
        byte[] planBytes,
        T value,
        IList<object?>? @params = null,
        long? ttlMs = null,
        long? ttlS = null,
        long? idleTtlMs = null,
        DateTimeOffset? expiresAt = null,
        bool nx = false,
        bool xx = false,
        bool keepTtl = false,
        long? ifVersion = null,
        string? consistency = null,
        CancellationToken ct = default) =>
        SetAsync(planBytes, TremulaMapper.ToValue(value), @params, ttlMs, ttlS, idleTtlMs, expiresAt, nx, xx, keepTtl, ifVersion, consistency, ct);

    public async Task<long> DelAsync(byte[] planBytes, IList<object?>? @params = null, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("del", planBytes, opts: BuildOpts(consistency: consistency), @params: @params, ct: ct).ConfigureAwait(false), "del");

    public async Task<bool> ExistsAsync(byte[] planBytes, IList<object?>? @params = null, string? consistency = null, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("exists", planBytes, opts: BuildOpts(consistency: consistency), @params: @params, ct: ct).ConfigureAwait(false), "exists");

    public async Task<long> IncrAsync(byte[] planBytes, long delta = 1, IList<object?>? @params = null, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("incr", planBytes, value: delta == 1 ? null : delta, opts: BuildOpts(consistency: consistency), @params: @params, ct: ct).ConfigureAwait(false), "incr");
}
