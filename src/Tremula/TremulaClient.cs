using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;

namespace Tremula;

/// <summary>
/// Async multiplexed binary CBOR client for Tremula supporting TCP, TLS, and Unix domain sockets.
/// </summary>
public sealed class TremulaClient : IAsyncDisposable, IDisposable
{
    public const int DefaultPort = 7420;
    public const int MaxPipelineBatch = 16_384;

    private readonly Stream _stream;
    private readonly SemaphoreSlim _writeLock = new(1, 1);
    private readonly object _stateLock = new();
    private readonly Dictionary<ushort, TaskCompletionSource<Frame>> _pending = new();
    private readonly List<PipelineBatch> _batches = new();
    private readonly Dictionary<ushort, TremulaSubscription> _subscriptions = new();
    private readonly Task _readerTask;

    private int _nextId = 1;
    private volatile bool _closed;
    private string? _closeReason;
    private int _disposed;

    public bool IsClosed => _closed;

    private sealed class PipelineBatch
    {
        public ushort BaseId { get; }
        public int Count { get; }
        public Frame[] Frames { get; }
        public TaskCompletionSource<Frame[]> Completion { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        private int _remaining;

        public PipelineBatch(ushort baseId, int count)
        {
            BaseId = baseId;
            Count = count;
            Frames = new Frame[count];
            _remaining = count;
        }

        public bool Covers(ushort id)
        {
            int offset = id - BaseId;
            return offset >= 0 && offset < Count;
        }

        public bool Deliver(Frame frame)
        {
            Frames[frame.Id - BaseId] = frame;
            if (--_remaining == 0)
            {
                Completion.TrySetResult(Frames);
                return true;
            }
            return false;
        }
    }

    internal TremulaClient(Stream stream)
    {
        _stream = stream ?? throw new ArgumentNullException(nameof(stream));
        _readerTask = Task.Run(ReaderLoopAsync);
    }

    public static TremulaClient FromStream(Stream stream) => new(stream);

    /// <summary>
    /// Connects to a Tremula server over TCP (optionally wrapped in TLS).
    /// </summary>
    public static async Task<TremulaClient> ConnectAsync(
        string host = "127.0.0.1",
        int port = DefaultPort,
        string? token = null,
        bool useTls = false,
        string? tlsName = null,
        X509Certificate2Collection? customCaCertificates = null,
        RemoteCertificateValidationCallback? certificateValidationCallback = null,
        TimeSpan? connectTimeout = null,
        CancellationToken ct = default)
    {
        var socket = new Socket(SocketType.Stream, ProtocolType.Tcp)
        {
            NoDelay = true,
        };

        Stream? stream = null;
        try
        {
            using var timeoutCts = connectTimeout.HasValue
                ? CancellationTokenSource.CreateLinkedTokenSource(ct)
                : null;
            if (timeoutCts is not null && connectTimeout.HasValue)
                timeoutCts.CancelAfter(connectTimeout.Value);
            var effectiveCt = timeoutCts?.Token ?? ct;

            await socket.ConnectAsync(host, port, effectiveCt).ConfigureAwait(false);
            var netStream = new NetworkStream(socket, ownsSocket: true);
            stream = netStream;

            if (useTls)
            {
                var callback = certificateValidationCallback ?? BuildCustomCaCallback(customCaCertificates);
                var sslStream = new SslStream(netStream, leaveInnerStreamOpen: false, callback);
                stream = sslStream;
                var sslOptions = new SslClientAuthenticationOptions
                {
                    TargetHost = tlsName ?? host,
                };
                await sslStream.AuthenticateAsClientAsync(sslOptions, effectiveCt).ConfigureAwait(false);
            }

            var client = new TremulaClient(stream);
            if (!string.IsNullOrEmpty(token))
            {
                try
                {
                    await client.AuthAsync(token, ct).ConfigureAwait(false);
                }
                catch
                {
                    await client.DisposeAsync().ConfigureAwait(false);
                    throw;
                }
            }
            return client;
        }
        catch
        {
            if (stream is not null)
                await stream.DisposeAsync().ConfigureAwait(false);
            else
                socket.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Connects to a Tremula server over a Unix domain socket.
    /// </summary>
    public static async Task<TremulaClient> ConnectUnixAsync(
        string socketPath,
        string? token = null,
        CancellationToken ct = default)
    {
        var socket = new Socket(AddressFamily.Unix, SocketType.Stream, ProtocolType.Unspecified);
        Stream? stream = null;
        try
        {
            await socket.ConnectAsync(new UnixDomainSocketEndPoint(socketPath), ct).ConfigureAwait(false);
            stream = new NetworkStream(socket, ownsSocket: true);
            var client = new TremulaClient(stream);
            if (!string.IsNullOrEmpty(token))
            {
                try
                {
                    await client.AuthAsync(token, ct).ConfigureAwait(false);
                }
                catch
                {
                    await client.DisposeAsync().ConfigureAwait(false);
                    throw;
                }
            }
            return client;
        }
        catch
        {
            if (stream is not null)
                await stream.DisposeAsync().ConfigureAwait(false);
            else
                socket.Dispose();
            throw;
        }
    }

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

    public async Task<object?> CallAsync(
        TremulaRequest request,
        bool forwarded = false,
        TimeSpan? timeout = null,
        CancellationToken ct = default)
    {
        var flags = forwarded ? FrameFlags.Forwarded : FrameFlags.None;
        var tcs = new TaskCompletionSource<Frame>(TaskCreationOptions.RunContinuationsAsynchronously);
        ushort id = Register(1, allocatedId => _pending[allocatedId] = tcs);

        try
        {
            await WriteRequestsAsync(id, flags, [request], 0, 1, ct).ConfigureAwait(false);
            var frame = await AwaitReplyAsync(tcs.Task, timeout, ct).ConfigureAwait(false);
            return UnwrapFrame(frame);
        }
        catch
        {
            lock (_stateLock)
                _pending.Remove(id);
            throw;
        }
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
    /// Sends a fire-and-forget request (<see cref="FrameFlags.NoReply"/>, id 0).
    /// </summary>
    public async Task SendNoReplyAsync(
        string op,
        string? path = null,
        object? value = null,
        IDictionary<string, object?>? opts = null,
        CancellationToken ct = default)
    {
        if (_closed)
            throw new NotSentException(_closeReason ?? "Connection closed");

        var request = new TremulaRequest(op, path, value, opts);
        await WriteRequestsAsync(Frame.ConnectionId, FrameFlags.NoReply, [request], 0, 1, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Pipelines multiple requests in coalesced writes and returns their results in order.
    /// </summary>
    public async Task<List<object?>> PipelineAsync(IReadOnlyList<TremulaRequest> requests, CancellationToken ct = default)
    {
        var results = new List<object?>(requests.Count);
        if (requests.Count == 0)
            return results;

        int offset = 0;
        while (offset < requests.Count)
        {
            int count = Math.Min(MaxPipelineBatch, requests.Count - offset);
            PipelineBatch? batch = null;
            ushort baseId = Register(count, id =>
            {
                batch = new PipelineBatch(id, count);
                _batches.Add(batch);
            });

            try
            {
                await WriteRequestsAsync(baseId, FrameFlags.None, requests, offset, count, ct).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                ShutDown($"Pipeline was interrupted: {ex.Message}", ex);
                throw;
            }

            var frames = await batch!.Completion.Task.WaitAsync(ct).ConfigureAwait(false);
            for (int i = 0; i < frames.Length; i++)
                results.Add(UnwrapFrame(frames[i]));

            offset += count;
        }

        return results;
    }

    // --- Live Push Subscriptions ---

    public Task<TremulaSubscription> WatchAsync(string path = ".", int bufferSize = 64, CancellationToken ct = default) =>
        SubscribeAsync(new TremulaRequest("watch", path), bufferSize, forwarded: false, ct);

    public Task<TremulaSubscription> StreamFollowAsync(string path, string after = "$", int bufferSize = 64, CancellationToken ct = default) =>
        SubscribeAsync(new TremulaRequest("stream.follow", path, opts: new Dictionary<string, object?> { ["after"] = after }), bufferSize, forwarded: false, ct);

    public Task<TremulaSubscription> LiveQueryAsync(string queryPath, int bufferSize = 64, CancellationToken ct = default) =>
        SubscribeAsync(new TremulaRequest("live_query", queryPath), bufferSize, forwarded: false, ct);

    internal async Task<TremulaSubscription> SubscribeAsync(
        TremulaRequest request,
        int bufferSize = 64,
        bool forwarded = false,
        CancellationToken ct = default)
    {
        var flags = forwarded ? FrameFlags.Forwarded : FrameFlags.None;
        var reply = new TaskCompletionSource<Frame>(TaskCreationOptions.RunContinuationsAsynchronously);
        TremulaSubscription? sub = null;
        ushort id = Register(1, allocatedId =>
        {
            _pending[allocatedId] = reply;
            sub = new TremulaSubscription(allocatedId, request.Path ?? ".", bufferSize);
            _subscriptions[allocatedId] = sub;
        });

        try
        {
            await WriteRequestsAsync(id, flags, [request], 0, 1, ct).ConfigureAwait(false);
            var ackFrame = await reply.Task.WaitAsync(ct).ConfigureAwait(false);
            sub!.Ack = UnwrapFrame(ackFrame);
            return sub;
        }
        catch
        {
            lock (_stateLock)
            {
                _pending.Remove(id);
                _subscriptions.Remove(id);
            }
            sub?.Complete();
            throw;
        }
    }

    /// <summary>
    /// Cancels an active subscription. Returns <c>false</c> if the subscription had already ended.
    /// </summary>
    public async Task<bool> UnsubscribeAsync(TremulaSubscription sub, CancellationToken ct = default)
    {
        bool owned;
        lock (_stateLock)
            owned = _subscriptions.TryGetValue(sub.Id, out var existing) && ReferenceEquals(existing, sub);

        if (!owned)
            return false;

        bool wasActive = ExpectBool(await CallAsync("unsubscribe", value: (long)sub.Id, ct: ct).ConfigureAwait(false), "unsubscribe");

        lock (_stateLock)
        {
            if (_subscriptions.TryGetValue(sub.Id, out var existing) && ReferenceEquals(existing, sub))
                _subscriptions.Remove(sub.Id);
        }
        sub.Complete();
        return wasActive;
    }

    // --- Connection & Server Admin ---

    public Task<object?> PingAsync(string? message = null, CancellationToken ct = default) =>
        CallAsync("ping", value: message, ct: ct);

    public async Task<Dictionary<string, object?>> HelloAsync(string? token = null, CancellationToken ct = default)
    {
        var opts = token is not null ? new Dictionary<string, object?> { ["token"] = token } : null;
        return ExpectMap(await CallAsync("hello", opts: opts, ct: ct).ConfigureAwait(false), "hello");
    }

    public async Task<Dictionary<string, object?>> AuthAsync(string token, CancellationToken ct = default) =>
        ExpectMap(await CallAsync("auth", value: token, ct: ct).ConfigureAwait(false), "auth");

    public async Task<Dictionary<string, object?>> InfoAsync(CancellationToken ct = default) =>
        ExpectMap(await CallAsync("info", ct: ct).ConfigureAwait(false), "info");

    public async Task<Dictionary<string, object?>> MetricsAsync(CancellationToken ct = default) =>
        ExpectMap(await CallAsync("metrics", ct: ct).ConfigureAwait(false), "metrics");

    public async Task<long> DbSizeAsync(CancellationToken ct = default) =>
        ExpectLong(await CallAsync("dbsize", ct: ct).ConfigureAwait(false), "dbsize");

    public async Task<bool> FlushAsync(CancellationToken ct = default) =>
        ExpectBool(await CallAsync("flush", ct: ct).ConfigureAwait(false), "flush");

    public async Task<long> SaveAsync(bool all = false, CancellationToken ct = default)
    {
        var opts = all ? new Dictionary<string, object?> { ["all"] = true } : null;
        return ExpectLong(await CallAsync("save", opts: opts, ct: ct).ConfigureAwait(false), "save");
    }

    public async Task<long?> MemoryUsageAsync(string path, CancellationToken ct = default)
    {
        var res = await CallAsync("memory.usage", path: path, ct: ct).ConfigureAwait(false);
        return res is null ? null : ExpectLong(res, "memory.usage");
    }

    public async Task<Dictionary<string, object?>> MemoryStatsAsync(CancellationToken ct = default) =>
        ExpectMap(await CallAsync("memory.stats", ct: ct).ConfigureAwait(false), "memory.stats");

    public async Task<List<object?>> MemoryTopAsync(long limit = 10, CancellationToken ct = default) =>
        ExpectList(await CallAsync("memory.top", opts: new Dictionary<string, object?> { ["limit"] = limit }, ct: ct).ConfigureAwait(false), "memory.top");

    public async Task<bool> ShardSetDepthAsync(string prefix, int depth, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("shard.set_depth", path: prefix, value: (long)depth, ct: ct).ConfigureAwait(false), "shard.set_depth");

    public async Task<bool> ShardDelDepthAsync(string prefix, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("shard.del_depth", path: prefix, ct: ct).ConfigureAwait(false), "shard.del_depth");

    public async Task<Dictionary<string, object?>> ShardRulesAsync(CancellationToken ct = default) =>
        ExpectMap(await CallAsync("shard.rules", ct: ct).ConfigureAwait(false), "shard.rules");

    public async Task<Dictionary<string, object?>> ShardRouteAsync(string path, CancellationToken ct = default) =>
        ExpectMap(await CallAsync("shard.route", path: path, ct: ct).ConfigureAwait(false), "shard.route");

    public async Task<List<object?>> ShardStatsAsync(CancellationToken ct = default) =>
        ExpectList(await CallAsync("shard.stats", ct: ct).ConfigureAwait(false), "shard.stats");

    public async Task<Dictionary<string, object?>> ClusterTopologyAsync(CancellationToken ct = default) =>
        ExpectMap(await CallAsync("cluster.topology", ct: ct).ConfigureAwait(false), "cluster.topology");

    public async Task<Dictionary<string, object?>> ClusterDrainAsync(string? node = null, CancellationToken ct = default) =>
        ExpectMap(await CallAsync("cluster.drain", value: node, ct: ct).ConfigureAwait(false), "cluster.drain");

    public async Task<Dictionary<string, object?>> ClusterUpgradeAsync(CancellationToken ct = default) =>
        ExpectMap(await CallAsync("cluster.upgrade", ct: ct).ConfigureAwait(false), "cluster.upgrade");

    // --- Tree Operations ---

    public Task<object?> GetAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        CallAsync("get", path: path, opts: BuildOpts(consistency: consistency), ct: ct);

    public async Task<T?> GetAsync<T>(string path, string? consistency = null, CancellationToken ct = default)
    {
        var raw = await GetAsync(path, consistency, ct).ConfigureAwait(false);
        return raw is null ? default : TremulaMapper.FromValue<T>(raw);
    }

    public Task<object?> GetAsync(byte[] planBytes, IList<object?>? @params = null, string? consistency = null, CancellationToken ct = default) =>
        CallAsync("get", planBytes, opts: BuildOpts(consistency: consistency), @params: @params, ct: ct);

    public async Task<T?> GetAsync<T>(byte[] planBytes, IList<object?>? @params = null, string? consistency = null, CancellationToken ct = default)
    {
        var raw = await GetAsync(planBytes, @params, consistency, ct).ConfigureAwait(false);
        return raw is null ? default : TremulaMapper.FromValue<T>(raw);
    }

    public async Task<Dictionary<string, object?>?> GetMetaAsync(string path, string? consistency = null, CancellationToken ct = default)
    {
        var res = await CallAsync("get_meta", path: path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false);
        return res is null ? null : ExpectMap(res, "get_meta");
    }

    public async Task<bool> SetAsync(
        string path,
        object? value,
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
        return ExpectBool(await CallAsync("set", path: path, value: value, opts: opts, ct: ct).ConfigureAwait(false), "set");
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
        string path,
        T value,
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
        SetAsync(path, TremulaMapper.ToValue(value), ttlMs, ttlS, idleTtlMs, expiresAt, nx, xx, keepTtl, ifVersion, consistency, ct);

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

    public async Task<bool> MergeAsync(
        string path,
        object? value,
        long? ttlMs = null,
        long? ttlS = null,
        DateTimeOffset? expiresAt = null,
        string? consistency = null,
        CancellationToken ct = default)
    {
        var opts = BuildOpts(ttlMs: ttlMs, ttlS: ttlS, expiresAt: expiresAt, consistency: consistency);
        return ExpectBool(await CallAsync("merge", path: path, value: value, opts: opts, ct: ct).ConfigureAwait(false), "merge");
    }

    public Task<bool> MergeObjectAsync<T>(
        string path,
        T value,
        long? ttlMs = null,
        long? ttlS = null,
        DateTimeOffset? expiresAt = null,
        string? consistency = null,
        CancellationToken ct = default) =>
        MergeAsync(path, TremulaMapper.ToValue(value), ttlMs, ttlS, expiresAt, consistency, ct);

    public async Task<long> DelAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("del", path: path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "del");

    public async Task<long> DelAsync(byte[] planBytes, IList<object?>? @params = null, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("del", planBytes, opts: BuildOpts(consistency: consistency), @params: @params, ct: ct).ConfigureAwait(false), "del");

    public async Task<bool> ExistsAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("exists", path: path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "exists");

    public async Task<bool> ExistsAsync(byte[] planBytes, IList<object?>? @params = null, string? consistency = null, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("exists", planBytes, opts: BuildOpts(consistency: consistency), @params: @params, ct: ct).ConfigureAwait(false), "exists");

    public async Task<string> TypeAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectString(await CallAsync("type", path: path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "type");

    public async Task<List<string>> ChildrenAsync(string path = ".", string? consistency = null, CancellationToken ct = default)
    {
        var list = ExpectList(await CallAsync("children", path: path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "children");
        var result = new List<string>(list.Count);
        foreach (var item in list)
            result.Add(ExpectString(item, "children"));
        return result;
    }

    public async Task<long> IncrAsync(string path, long delta = 1, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("incr", path: path, value: delta == 1 ? null : delta, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "incr");

    public async Task<long> IncrAsync(byte[] planBytes, long delta = 1, IList<object?>? @params = null, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("incr", planBytes, value: delta == 1 ? null : delta, opts: BuildOpts(consistency: consistency), @params: @params, ct: ct).ConfigureAwait(false), "incr");

    public async Task<long> DecrAsync(string path, long delta = 1, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("decr", path: path, value: delta == 1 ? null : delta, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "decr");

    public async Task<double> IncrFloatAsync(string path, double delta, string? consistency = null, CancellationToken ct = default) =>
        ExpectDouble(await CallAsync("incr_float", path: path, value: delta, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "incr_float");

    public async Task<bool> ToggleAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("toggle", path: path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "toggle");

    public async Task<bool> ExpireAsync(
        string path,
        long? ttlMs = null,
        long? ttlS = null,
        long? idleTtlMs = null,
        DateTimeOffset? expiresAt = null,
        string? consistency = null,
        CancellationToken ct = default)
    {
        var opts = BuildOpts(ttlMs: ttlMs, ttlS: ttlS, idleTtlMs: idleTtlMs, expiresAt: expiresAt, consistency: consistency);
        return ExpectBool(await CallAsync("expire", path: path, opts: opts, ct: ct).ConfigureAwait(false), "expire");
    }

    public async Task<bool> PersistAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("persist", path: path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "persist");

    public async Task<bool> TouchAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("touch", path: path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "touch");

    public async Task<long> PttlAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("pttl", path: path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "pttl");

    public async Task<long> TtlAsync(string path, string? consistency = null, CancellationToken ct = default)
    {
        long ms = await PttlAsync(path, consistency, ct).ConfigureAwait(false);
        return ms < 0 ? ms : (ms + 500) / 1000;
    }

    public async Task<Dictionary<string, object?>> BatchAsync(
        IEnumerable<TremulaRequest> ops,
        IEnumerable<IDictionary<string, object?>>? guards = null,
        string? path = null,
        string? consistency = null,
        CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency);
        if (guards is not null)
        {
            var guardList = guards.Select(static g => (object?)g).ToList();
            if (guardList.Count > 0)
            {
                opts ??= new Dictionary<string, object?>(StringComparer.Ordinal);
                opts["guards"] = guardList;
            }
        }

        var encodedOps = ops.Select(static r => (object?)r.ToValue()).ToList();
        return ExpectMap(await CallAsync("batch", path: path, value: encodedOps, opts: opts, ct: ct).ConfigureAwait(false), "batch");
    }

    // --- Leases ---

    public async Task<Dictionary<string, object?>> LeaseAcquireAsync(
        string path,
        long ttlMs,
        string owner,
        string? consistency = null,
        CancellationToken ct = default)
    {
        var opts = BuildOpts(ttlMs: ttlMs, consistency: consistency)!;
        return ExpectMap(await CallAsync("lease.acquire", path: path, value: owner, opts: opts, ct: ct).ConfigureAwait(false), "lease.acquire");
    }

    public async Task<Dictionary<string, object?>> LeaseRenewAsync(
        string path,
        long fence,
        long ttlMs,
        string? consistency = null,
        CancellationToken ct = default)
    {
        var opts = BuildOpts(ttlMs: ttlMs, consistency: consistency)!;
        return ExpectMap(await CallAsync("lease.renew", path: path, value: fence, opts: opts, ct: ct).ConfigureAwait(false), "lease.renew");
    }

    public async Task<bool> LeaseReleaseAsync(
        string path,
        long fence,
        string? consistency = null,
        CancellationToken ct = default) =>
        ExpectBool(await CallAsync("lease.release", path: path, value: fence, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "lease.release");

    // --- Lists ---

    public async Task<long> ListPushAsync(string path, IEnumerable<object?> values, bool left = false, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency);
        if (left)
        {
            opts ??= new Dictionary<string, object?>(StringComparer.Ordinal);
            opts["left"] = true;
        }
        return ExpectLong(await CallAsync("list.push", path: path, value: values.ToList(), opts: opts, ct: ct).ConfigureAwait(false), "list.push");
    }

    public Task<object?> ListPopAsync(string path, bool left = false, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency);
        if (left)
        {
            opts ??= new Dictionary<string, object?>(StringComparer.Ordinal);
            opts["left"] = true;
        }
        return CallAsync("list.pop", path: path, opts: opts, ct: ct);
    }

    public async Task<List<object?>> ListRangeAsync(string path, long start = 0, long stop = -1, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["start"] = start;
        opts["stop"] = stop;
        return ExpectList(await CallAsync("list.range", path: path, opts: opts, ct: ct).ConfigureAwait(false), "list.range");
    }

    public async Task<long> ListLenAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("list.len", path: path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "list.len");

    // --- Sets ---

    public async Task<long> SetAddAsync(string path, IEnumerable<object?> members, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("set.add", path: path, value: members.ToList(), opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "set.add");

    public async Task<long> SetRemAsync(string path, IEnumerable<object?> members, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("set.rem", path: path, value: members.ToList(), opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "set.rem");

    public async Task<TremulaSet> SetMembersAsync(string path, string? consistency = null, CancellationToken ct = default)
    {
        var res = await CallAsync("set.members", path: path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false);
        return ExpectSet(res, "set.members");
    }

    public async Task<bool> SetIsMemberAsync(string path, object? member, string? consistency = null, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("set.is_member", path: path, value: member, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "set.is_member");

    public async Task<long> SetCardAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("set.card", path: path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "set.card");

    // --- Sorted Sets ---

    public Task<long> ZSetAddAsync(string path, object? member, double score, string? consistency = null, CancellationToken ct = default) =>
        ZSetAddAsync(path, [(member, score)], consistency, ct);

    public async Task<long> ZSetAddAsync(string path, IEnumerable<(object? Member, double Score)> entries, string? consistency = null, CancellationToken ct = default)
    {
        var pairs = entries.Select(static e => (object?)new List<object?> { e.Member, e.Score }).ToList();
        return ExpectLong(await CallAsync("zset.add", path: path, value: pairs, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "zset.add");
    }

    public async Task<long> ZSetRemAsync(string path, IEnumerable<object?> members, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("zset.rem", path: path, value: members.ToList(), opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "zset.rem");

    public async Task<double?> ZSetScoreAsync(string path, object? member, string? consistency = null, CancellationToken ct = default)
    {
        var res = await CallAsync("zset.score", path: path, value: member, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false);
        return res is null ? null : ExpectDouble(res, "zset.score");
    }

    public async Task<long?> ZSetRankAsync(string path, object? member, bool reverse = false, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["reverse"] = reverse;
        var res = await CallAsync("zset.rank", path: path, value: member, opts: opts, ct: ct).ConfigureAwait(false);
        return res is null ? null : ExpectLong(res, "zset.rank");
    }

    public async Task<List<object?>> ZSetRangeAsync(string path, long start = 0, long stop = -1, bool reverse = false, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["start"] = start;
        opts["stop"] = stop;
        opts["reverse"] = reverse;
        return ExpectList(await CallAsync("zset.range", path: path, opts: opts, ct: ct).ConfigureAwait(false), "zset.range");
    }

    public async Task<List<object?>> ZSetRangeByScoreAsync(
        string path,
        double? min = null,
        double? max = null,
        long? limit = null,
        bool reverse = false,
        string? consistency = null,
        CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (min.HasValue) opts["min"] = min.Value;
        if (max.HasValue) opts["max"] = max.Value;
        if (limit.HasValue) opts["limit"] = limit.Value;
        if (reverse) opts["reverse"] = true;
        return ExpectList(await CallAsync("zset.range_by_score", path: path, opts: opts.Count > 0 ? opts : null, ct: ct).ConfigureAwait(false), "zset.range_by_score");
    }

    public async Task<double> ZSetIncrAsync(string path, object? member, double delta, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["delta"] = delta;
        return ExpectDouble(await CallAsync("zset.incr", path: path, value: member, opts: opts, ct: ct).ConfigureAwait(false), "zset.incr");
    }

    public async Task<long> ZSetCardAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("zset.card", path: path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "zset.card");

    public async Task<List<object?>> ZSetPopMinAsync(string path, long count = 1, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["count"] = count;
        return ExpectList(await CallAsync("zset.pop_min", path: path, opts: opts, ct: ct).ConfigureAwait(false), "zset.pop_min");
    }

    public async Task<List<object?>> ZSetPopMaxAsync(string path, long count = 1, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["count"] = count;
        return ExpectList(await CallAsync("zset.pop_max", path: path, opts: opts, ct: ct).ConfigureAwait(false), "zset.pop_max");
    }

    // --- Streams ---

    public async Task<string> StreamAddAsync(
        string path,
        object? payload,
        long? maxLen = null,
        long? maxAgeMs = null,
        string? id = null,
        string? consistency = null,
        CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (maxLen.HasValue) opts["max_len"] = maxLen.Value;
        if (maxAgeMs.HasValue) opts["max_age_ms"] = maxAgeMs.Value;
        if (id is not null) opts["id"] = id;
        return ExpectString(await CallAsync("stream.add", path: path, value: payload, opts: opts.Count > 0 ? opts : null, ct: ct).ConfigureAwait(false), "stream.add");
    }

    public async Task<List<object?>> StreamRangeAsync(
        string path,
        string start = "-",
        string stop = "+",
        long? count = null,
        string? consistency = null,
        CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["start"] = start;
        opts["end"] = stop;
        if (count.HasValue) opts["count"] = count.Value;
        return ExpectList(await CallAsync("stream.range", path: path, opts: opts, ct: ct).ConfigureAwait(false), "stream.range");
    }

    public async Task<long> StreamLenAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("stream.len", path: path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "stream.len");

    public async Task<long> StreamTrimAsync(string path, long? maxLen = null, long? maxAgeMs = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (maxLen.HasValue) opts["max_len"] = maxLen.Value;
        if (maxAgeMs.HasValue) opts["max_age_ms"] = maxAgeMs.Value;
        return ExpectLong(await CallAsync("stream.trim", path: path, opts: opts.Count > 0 ? opts : null, ct: ct).ConfigureAwait(false), "stream.trim");
    }

    public async Task<bool> StreamGroupCreateAsync(
        string path,
        string group,
        string start = "$",
        bool mkstream = true,
        string? consistency = null,
        CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["group"] = group;
        opts["start"] = start;
        if (!mkstream) opts["mkstream"] = false;
        return ExpectBool(await CallAsync("stream.group.create", path: path, opts: opts, ct: ct).ConfigureAwait(false), "stream.group.create");
    }

    public async Task<List<object?>> StreamGroupReadAsync(
        string path,
        string group,
        string consumer,
        long count = 10,
        string? consistency = null,
        CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["group"] = group;
        opts["consumer"] = consumer;
        opts["count"] = count;
        return ExpectList(await CallAsync("stream.group.read", path: path, opts: opts, ct: ct).ConfigureAwait(false), "stream.group.read");
    }

    public async Task<long> StreamGroupAckAsync(
        string path,
        string group,
        IEnumerable<string> ids,
        string? consistency = null,
        CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["group"] = group;
        var idList = ids.Select(static id => (object?)id).ToList();
        return ExpectLong(await CallAsync("stream.group.ack", path: path, value: idList, opts: opts, ct: ct).ConfigureAwait(false), "stream.group.ack");
    }

    public async Task<List<object?>> StreamGroupPendingAsync(
        string path,
        string group,
        string? consumer = null,
        string? consistency = null,
        CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["group"] = group;
        if (consumer is not null) opts["consumer"] = consumer;
        return ExpectList(await CallAsync("stream.group.pending", path: path, opts: opts, ct: ct).ConfigureAwait(false), "stream.group.pending");
    }

    // --- Bloom, HyperLogLog, Time Series, Bitmaps ---

    public Task<long> BloomAddAsync(
        string path,
        object? item,
        long? capacity = null,
        double? errorRate = null,
        string? consistency = null,
        CancellationToken ct = default) =>
        BloomAddAsync(path, new[] { item }, capacity, errorRate, consistency, ct);

    public async Task<long> BloomAddAsync(
        string path,
        IEnumerable<object?> items,
        long? capacity = null,
        double? errorRate = null,
        string? consistency = null,
        CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (capacity.HasValue) opts["capacity"] = capacity.Value;
        if (errorRate.HasValue) opts["error_rate"] = errorRate.Value;
        return ExpectLong(await CallAsync("bloom.add", path: path, value: items.ToList(), opts: opts.Count > 0 ? opts : null, ct: ct).ConfigureAwait(false), "bloom.add");
    }

    public async Task<bool> BloomExistsAsync(string path, object? item, string? consistency = null, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("bloom.exists", path: path, value: item, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "bloom.exists");

    public async Task<Dictionary<string, object?>?> BloomInfoAsync(string path, string? consistency = null, CancellationToken ct = default)
    {
        var res = await CallAsync("bloom.info", path: path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false);
        return res is null ? null : ExpectMap(res, "bloom.info");
    }

    public async Task<bool> HllAddAsync(string path, IEnumerable<object?> items, string? consistency = null, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("hll.add", path: path, value: items.ToList(), opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "hll.add");

    public async Task<long> HllCountAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("hll.count", path: path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "hll.count");

    public async Task<long> HllMergeAsync(string path, IEnumerable<string> sources, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["sources"] = sources.Select(static s => (object?)s).ToList();
        return ExpectLong(await CallAsync("hll.merge", path: path, opts: opts, ct: ct).ConfigureAwait(false), "hll.merge");
    }

    public async Task<List<object?>> TsAddAsync(
        string path,
        double value,
        long? timestampMs = null,
        long? maxLen = null,
        long? maxAgeMs = null,
        string? consistency = null,
        CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (timestampMs.HasValue) opts["timestamp_ms"] = timestampMs.Value;
        if (maxLen.HasValue) opts["max_len"] = maxLen.Value;
        if (maxAgeMs.HasValue) opts["max_age_ms"] = maxAgeMs.Value;
        return ExpectList(await CallAsync("ts.add", path: path, value: value, opts: opts.Count > 0 ? opts : null, ct: ct).ConfigureAwait(false), "ts.add");
    }

    public async Task<List<object?>> TsRangeAsync(
        string path,
        long? fromMs = null,
        long? toMs = null,
        string? consistency = null,
        CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (fromMs.HasValue) opts["from_ms"] = fromMs.Value;
        if (toMs.HasValue) opts["to_ms"] = toMs.Value;
        return ExpectList(await CallAsync("ts.range", path: path, opts: opts.Count > 0 ? opts : null, ct: ct).ConfigureAwait(false), "ts.range");
    }

    public async Task<List<object?>?> TsLatestAsync(string path, string? consistency = null, CancellationToken ct = default)
    {
        var res = await CallAsync("ts.latest", path: path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false);
        return res is null ? null : ExpectList(res, "ts.latest");
    }

    public async Task<List<object?>> TsAggregateAsync(
        string path,
        string agg,
        long bucketMs,
        long? fromMs = null,
        long? toMs = null,
        string? consistency = null,
        CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["agg"] = agg;
        opts["bucket_ms"] = bucketMs;
        if (fromMs.HasValue) opts["from_ms"] = fromMs.Value;
        if (toMs.HasValue) opts["to_ms"] = toMs.Value;
        return ExpectList(await CallAsync("ts.aggregate", path: path, opts: opts, ct: ct).ConfigureAwait(false), "ts.aggregate");
    }

    public async Task<long> TsLenAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("ts.len", path: path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "ts.len");

    public async Task<long> BitGetAsync(string path, long offset, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["offset"] = offset;
        return ExpectLong(await CallAsync("bit.get", path: path, opts: opts, ct: ct).ConfigureAwait(false), "bit.get");
    }

    public async Task<long> BitSetAsync(string path, long offset, long value, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["offset"] = offset;
        return ExpectLong(await CallAsync("bit.set", path: path, value: value, opts: opts, ct: ct).ConfigureAwait(false), "bit.set");
    }

    public async Task<long> BitCountAsync(string path, long? start = null, long? end = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (start.HasValue) opts["start"] = start.Value;
        if (end.HasValue) opts["end"] = end.Value;
        return ExpectLong(await CallAsync("bit.count", path: path, opts: opts.Count > 0 ? opts : null, ct: ct).ConfigureAwait(false), "bit.count");
    }

    public async Task<long> BitOpAsync(string path, string op, IEnumerable<string> sources, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["op"] = op;
        opts["sources"] = sources.Select(static s => (object?)s).ToList();
        return ExpectLong(await CallAsync("bit.op", path: path, opts: opts, ct: ct).ConfigureAwait(false), "bit.op");
    }

    // --- Secondary Indexes ---

    public async Task<Dictionary<string, object?>> IndexCreateAsync(string name, string prefix, string field, CancellationToken ct = default) =>
        ExpectMap(await CallAsync("index.create", path: prefix, opts: new Dictionary<string, object?> { ["name"] = name, ["field"] = field }, ct: ct).ConfigureAwait(false), "index.create");

    public async Task<bool> IndexDropAsync(string name, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("index.drop", opts: new Dictionary<string, object?> { ["name"] = name }, ct: ct).ConfigureAwait(false), "index.drop");

    public async Task<List<object?>> IndexListAsync(CancellationToken ct = default) =>
        ExpectList(await CallAsync("index.list", ct: ct).ConfigureAwait(false), "index.list");

    public Task<object?> IndexQueryAsync(string name, object? value, bool includeValues = false, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["name"] = name;
        if (includeValues) opts["include_values"] = true;
        return CallAsync("index.query", value: value, opts: opts, ct: ct);
    }

    // --- Disposal ---

    public void Close() => ShutDown("Client is closed");

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;
        ShutDown("Client is closed");
        _writeLock.Dispose();
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;
        ShutDown("Client is closed");
        try
        {
            await _readerTask.ConfigureAwait(false);
        }
        catch
        {
            // Reader loop errors are already surfaced to pending callers.
        }
        _writeLock.Dispose();
    }

    // --- Internals ---

    private ushort Register(int count, Action<ushort> onAllocated)
    {
        lock (_stateLock)
        {
            if (_closed)
                throw new NotSentException(_closeReason ?? "Connection closed");

            int baseId = _nextId;
            bool wrapped = false;
            while (true)
            {
                if (baseId + count - 1 > ushort.MaxValue)
                {
                    if (wrapped)
                        throw new TremulaException("No free request ids on this connection");
                    wrapped = true;
                    baseId = 1;
                }

                int? busy = HighestIdInUseLocked(baseId, count);
                if (!busy.HasValue)
                    break;
                baseId = busy.Value + 1;
            }

            _nextId = baseId + count;
            if (_nextId > ushort.MaxValue)
                _nextId = 1;

            ushort allocated = (ushort)baseId;
            onAllocated(allocated);
            return allocated;
        }
    }

    private int? HighestIdInUseLocked(int baseId, int count)
    {
        int last = baseId + count - 1;
        int? highest = null;

        if (count == 1)
        {
            ushort id = (ushort)baseId;
            if (_pending.ContainsKey(id) || _subscriptions.ContainsKey(id))
                highest = baseId;
        }
        else
        {
            foreach (ushort used in _pending.Keys)
            {
                if (used >= baseId && used <= last)
                    highest = Math.Max(highest ?? 0, used);
            }
            foreach (ushort used in _subscriptions.Keys)
            {
                if (used >= baseId && used <= last)
                    highest = Math.Max(highest ?? 0, used);
            }
        }

        for (int i = 0; i < _batches.Count; i++)
        {
            var batch = _batches[i];
            int batchLast = batch.BaseId + batch.Count - 1;
            if (batch.BaseId <= last && batchLast >= baseId)
                highest = Math.Max(highest ?? 0, batchLast);
        }

        return highest;
    }

    private async Task WriteRequestsAsync(
        ushort startId,
        FrameFlags flags,
        IReadOnlyList<TremulaRequest> requests,
        int offset,
        int count,
        CancellationToken ct)
    {
        await _writeLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_closed)
                throw new NotSentException(_closeReason ?? "Connection closed");

            using var buf = new MemoryStream(Math.Min(count * 64, 32_768));
            using var payloadBuf = new MemoryStream(64);
            ushort id = startId;

            for (int i = 0; i < count; i++)
            {
                payloadBuf.SetLength(0);
                requests[offset + i].EncodePayload(payloadBuf);
                payloadBuf.TryGetBuffer(out var payloadSeg);
                Frame.WriteFrame(buf, FrameType.Request, flags, id, payloadSeg.AsSpan());

                if (buf.Length >= 16_384)
                {
                    buf.TryGetBuffer(out var outSeg);
                    await _stream.WriteAsync(outSeg.AsMemory(), ct).ConfigureAwait(false);
                    buf.SetLength(0);
                }

                if (id != Frame.ConnectionId)
                    id++;
            }

            if (buf.Length > 0)
            {
                buf.TryGetBuffer(out var outSeg);
                await _stream.WriteAsync(outSeg.AsMemory(), ct).ConfigureAwait(false);
            }

            await _stream.FlushAsync(ct).ConfigureAwait(false);
        }
        catch (NotSentException)
        {
            throw;
        }
        catch (Exception ex) when (ex is IOException or SocketException or ObjectDisposedException)
        {
            ShutDown(ex.Message, ex);
            throw ex is IOException ? ex : new IOException(ex.Message, ex);
        }
        finally
        {
            _writeLock.Release();
        }
    }

    private async Task<Frame> AwaitReplyAsync(Task<Frame> replyTask, TimeSpan? timeout, CancellationToken ct)
    {
        if (!timeout.HasValue)
            return await replyTask.WaitAsync(ct).ConfigureAwait(false);

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct);
        linked.CancelAfter(timeout.Value);
        try
        {
            return await replyTask.WaitAsync(linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            ShutDown($"No reply within {timeout.Value.TotalSeconds:0.###} seconds");
            throw new IOException(_closeReason ?? "Request timed out");
        }
    }

    private async Task ReaderLoopAsync()
    {
        try
        {
            while (!_closed)
            {
                var frame = await Frame.ReadAsync(_stream).ConfigureAwait(false);
                switch (frame.Type)
                {
                    case FrameType.Response:
                    case FrameType.Error:
                        if (frame.Id == Frame.ConnectionId)
                        {
                            var err = Cbor.DecodeError(frame.Payload);
                            ShutDown($"Server closed the connection: {err.Message}", err);
                            return;
                        }
                        DeliverReply(frame);
                        break;

                    case FrameType.Push:
                        DeliverPush(frame);
                        break;

                    case FrameType.Request:
                        throw new TremulaProtocolException("Unexpected Request frame from server");
                }
            }
        }
        catch (Exception ex)
        {
            ShutDown(ex.Message, ex);
        }
    }

    private void DeliverReply(Frame frame)
    {
        lock (_stateLock)
        {
            if (_pending.Remove(frame.Id, out var tcs))
            {
                tcs.TrySetResult(frame);
                return;
            }

            for (int i = 0; i < _batches.Count; i++)
            {
                if (_batches[i].Covers(frame.Id))
                {
                    if (_batches[i].Deliver(frame))
                        _batches.RemoveAt(i);
                    return;
                }
            }
        }
    }

    private void DeliverPush(Frame frame)
    {
        bool eos = (frame.Flags & FrameFlags.EndOfStream) != 0;
        TremulaSubscription? sub;
        lock (_stateLock)
        {
            if (eos)
                _subscriptions.Remove(frame.Id, out sub);
            else
                _subscriptions.TryGetValue(frame.Id, out sub);
        }

        if (sub is null)
            return;

        object? payload = Cbor.Decode(frame.Payload);
        bool delivered = sub.Deliver(payload);
        if (eos)
        {
            sub.Complete();
        }
        else if (!delivered)
        {
            _ = Task.Run(async () =>
            {
                try { await UnsubscribeAsync(sub).ConfigureAwait(false); }
                catch { /* best effort */ }
            });
        }
    }

    private void ShutDown(string reason, Exception? cause = null)
    {
        List<TaskCompletionSource<Frame>> pending;
        List<PipelineBatch> batches;
        List<TremulaSubscription> subs;

        lock (_stateLock)
        {
            if (_closed) return;
            _closed = true;
            _closeReason = reason;

            pending = [.. _pending.Values];
            _pending.Clear();
            batches = [.. _batches];
            _batches.Clear();
            subs = [.. _subscriptions.Values];
            _subscriptions.Clear();
        }

        var ioEx = new IOException(reason, cause);
        foreach (var tcs in pending)
            tcs.TrySetException(ioEx);
        foreach (var batch in batches)
            batch.Completion.TrySetException(ioEx);
        foreach (var sub in subs)
            sub.Complete();

        try { _stream.Dispose(); }
        catch { /* ignore */ }
    }

    private static object? UnwrapFrame(Frame frame)
    {
        if (frame.Type == FrameType.Error)
            throw Cbor.DecodeError(frame.Payload);
        return Cbor.Decode(frame.Payload);
    }

    internal static Dictionary<string, object?>? BuildOpts(
        long? ttlMs = null,
        long? ttlS = null,
        long? idleTtlMs = null,
        DateTimeOffset? expiresAt = null,
        bool nx = false,
        bool xx = false,
        bool keepTtl = false,
        long? ifVersion = null,
        string? consistency = null)
    {
        Dictionary<string, object?>? opts = null;
        if (consistency is not null) (opts ??= new(StringComparer.Ordinal))["consistency"] = consistency;
        if (ttlMs.HasValue) (opts ??= new(StringComparer.Ordinal))["ttl_ms"] = ttlMs.Value;
        if (ttlS.HasValue) (opts ??= new(StringComparer.Ordinal))["ttl_ms"] = ttlS.Value * 1000L;
        if (idleTtlMs.HasValue) (opts ??= new(StringComparer.Ordinal))["idle_ttl_ms"] = idleTtlMs.Value;
        if (expiresAt.HasValue) (opts ??= new(StringComparer.Ordinal))["expires_at"] = expiresAt.Value;
        if (nx) (opts ??= new(StringComparer.Ordinal))["nx"] = true;
        if (xx) (opts ??= new(StringComparer.Ordinal))["xx"] = true;
        if (keepTtl) (opts ??= new(StringComparer.Ordinal))["keep_ttl"] = true;
        if (ifVersion.HasValue) (opts ??= new(StringComparer.Ordinal))["if_version"] = ifVersion.Value;
        return opts;
    }

    internal static RemoteCertificateValidationCallback? BuildCustomCaCallback(X509Certificate2Collection? customCas)
    {
        if (customCas is null || customCas.Count == 0)
            return null;

        return (_, certificate, _, sslPolicyErrors) =>
        {
            if (sslPolicyErrors == SslPolicyErrors.None)
                return true;
            if ((sslPolicyErrors & ~SslPolicyErrors.RemoteCertificateChainErrors) != 0)
                return false;
            if (certificate is null)
                return false;

            using var cert2 = certificate as X509Certificate2 ?? new X509Certificate2(certificate);
            using var chain = new X509Chain();
            chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
            chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
            chain.ChainPolicy.CustomTrustStore.AddRange(customCas);
            return chain.Build(cert2);
        };
    }

    internal static bool ExpectBool(object? value, string op) =>
        value is bool b ? b : throw new TremulaProtocolException($"Expected bool result for '{op}', got {value?.GetType().Name ?? "null"}");

    internal static long ExpectLong(object? value, string op) =>
        value is long l ? l : throw new TremulaProtocolException($"Expected int64 result for '{op}', got {value?.GetType().Name ?? "null"}");

    internal static double ExpectDouble(object? value, string op) => value switch
    {
        double d => d,
        long l => l,
        _ => throw new TremulaProtocolException($"Expected float64 result for '{op}', got {value?.GetType().Name ?? "null"}"),
    };

    internal static string ExpectString(object? value, string op) =>
        value is string s ? s : throw new TremulaProtocolException($"Expected string result for '{op}', got {value?.GetType().Name ?? "null"}");

    internal static byte[] ExpectBytes(object? value, string op) =>
        value is byte[] b ? b : throw new TremulaProtocolException($"Expected bytes result for '{op}', got {value?.GetType().Name ?? "null"}");

    internal static List<object?> ExpectList(object? value, string op) =>
        value is List<object?> l ? l : throw new TremulaProtocolException($"Expected list result for '{op}', got {value?.GetType().Name ?? "null"}");

    internal static Dictionary<string, object?> ExpectMap(object? value, string op) =>
        value is Dictionary<string, object?> m ? m : throw new TremulaProtocolException($"Expected map result for '{op}', got {value?.GetType().Name ?? "null"}");

    internal static TremulaSet ExpectSet(object? value, string op) => value switch
    {
        TremulaSet s => s,
        List<object?> l => new TremulaSet(l),
        _ => throw new TremulaProtocolException($"Expected set result for '{op}', got {value?.GetType().Name ?? "null"}"),
    };
}
