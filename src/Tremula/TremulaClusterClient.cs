using System.Collections.Concurrent;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace Tremula;

/// <summary>
/// Metadata describing a node in a Tremula cluster topology.
/// </summary>
public sealed record TremulaNodeInfo(
    string Id,
    string Name,
    string Host,
    int Port,
    bool Leaving = false,
    bool Suspended = false,
    long Since = 0,
    bool Journal = false,
    string Version = "",
    int MinFormat = 1,
    int MaxFormat = 1,
    string? TlsName = null);

/// <summary>
/// Topology-aware Tremula cluster client with automatic slot routing, 1,500 ms read-your-writes
/// stickiness, per-slot <c>write_id</c> idempotency, hedged topology refresh, and failover retries.
/// </summary>
public sealed class TremulaClusterClient : IAsyncDisposable, IDisposable
{
    public const int ReadYourWritesMs = 1500;
    private const int ReadAttempts = 8;
    private const int PatienceMs = 30;
    private const int WatchIntervalMs = 10;
    private const int MaxRefreshBackoffMs = 1000;
    private const int AvoidMs = 1000;
    private const int HedgeMs = 25;

    private readonly record struct SlotPlacement(string? Primary, string[] Copies);

    private sealed class TopologySnapshot
    {
        public long Epoch { get; }
        public ShardRouter Router { get; }
        public Dictionary<string, TremulaNodeInfo> Nodes { get; }
        public TremulaNodeInfo[] NodeList { get; }
        public SlotPlacement[] Slots { get; }
        public long[] WrittenMs { get; }

        public TopologySnapshot(
            long epoch,
            ShardRouter router,
            Dictionary<string, TremulaNodeInfo> nodes,
            SlotPlacement[] slots,
            long[]? writtenMs = null)
        {
            Epoch = epoch;
            Router = router;
            Nodes = nodes;
            NodeList = [.. nodes.Values];
            Slots = slots;
            if (writtenMs is not null && writtenMs.Length == slots.Length)
            {
                WrittenMs = writtenMs;
            }
            else
            {
                WrittenMs = new long[slots.Length];
                Array.Fill(WrittenMs, long.MinValue / 2);
            }
        }

        public void MarkWritten(int slot, long nowMs)
        {
            if ((uint)slot < (uint)WrittenMs.Length)
                Volatile.Write(ref WrittenMs[slot], nowMs);
        }

        public long LastWritten(int slot) =>
            (uint)slot < (uint)WrittenMs.Length ? Volatile.Read(ref WrittenMs[slot]) : long.MinValue / 2;
    }

    private sealed class PeerPool
    {
        private readonly string? _token;
        private readonly bool _useTls;
        private readonly X509Certificate2Collection? _customCa;
        private readonly RemoteCertificateValidationCallback? _certCallback;
        private readonly ConcurrentDictionary<string, Lazy<Task<TremulaClient>>> _clients = new(StringComparer.Ordinal);
        private readonly object _lock = new();

        public PeerPool(
            string? token,
            bool useTls,
            X509Certificate2Collection? customCa,
            RemoteCertificateValidationCallback? certCallback)
        {
            _token = token;
            _useTls = useTls;
            _customCa = customCa;
            _certCallback = certCallback;
        }

        public async Task<TremulaClient> GetAsync(TremulaNodeInfo node, CancellationToken ct)
        {
            while (true)
            {
                Lazy<Task<TremulaClient>> lazy;
                lock (_lock)
                {
                    if (!_clients.TryGetValue(node.Id, out lazy!))
                    {
                        lazy = new Lazy<Task<TremulaClient>>(() => ConnectPeerAsync(node));
                        _clients[node.Id] = lazy;
                    }
                }

                TremulaClient client;
                try
                {
                    client = await lazy.Value.WaitAsync(ct).ConfigureAwait(false);
                }
                catch
                {
                    RemoveIfSame(node.Id, lazy);
                    throw;
                }

                if (!client.IsClosed)
                    return client;

                RemoveIfSame(node.Id, lazy);
            }
        }

        private async Task<TremulaClient> ConnectPeerAsync(TremulaNodeInfo node)
        {
            return await TremulaClient.ConnectAsync(
                host: node.Host,
                port: node.Port,
                token: _token,
                useTls: _useTls,
                tlsName: node.TlsName ?? node.Host,
                customCaCertificates: _customCa,
                certificateValidationCallback: _certCallback,
                connectTimeout: TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        }

        private void RemoveIfSame(string nodeId, Lazy<Task<TremulaClient>> expected)
        {
            lock (_lock)
            {
                if (_clients.TryGetValue(nodeId, out var current) && ReferenceEquals(current, expected))
                    _clients.TryRemove(nodeId, out _);
            }
        }

        public void KeepOnly(ICollection<string> liveNodeIds)
        {
            var live = new HashSet<string>(liveNodeIds, StringComparer.Ordinal);
            List<Lazy<Task<TremulaClient>>> toClose = [];
            lock (_lock)
            {
                foreach (var key in _clients.Keys.ToList())
                {
                    if (!live.Contains(key) && _clients.TryRemove(key, out var removed))
                        toClose.Add(removed);
                }
            }
            CloseClients(toClose);
        }

        public void CloseAll()
        {
            List<Lazy<Task<TremulaClient>>> toClose;
            lock (_lock)
            {
                toClose = [.. _clients.Values];
                _clients.Clear();
            }
            CloseClients(toClose);
        }

        private static void CloseClients(List<Lazy<Task<TremulaClient>>> list)
        {
            foreach (var lazy in list)
            {
                if (!lazy.IsValueCreated) continue;
                var task = lazy.Value;
                if (task.IsCompletedSuccessfully)
                {
                    task.Result.Dispose();
                }
                else
                {
                    _ = task.ContinueWith(static t =>
                    {
                        if (t.IsCompletedSuccessfully)
                            t.Result.Dispose();
                    }, TaskScheduler.Default);
                }
            }
        }
    }

    private readonly (string Host, int Port)[] _seeds;
    private readonly TimeSpan? _writeTimeout;
    private readonly PeerPool _peers;
    private readonly string _runId;
    private readonly WriteIds _nilWriteIds;
    private readonly ConcurrentDictionary<int, WriteIds> _slotWriteIds = new();
    private readonly ConcurrentDictionary<string, long> _failedNodes = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<long, long> _inFlightStartMs = new();
    private readonly object _refreshLock = new();
    private readonly object _topologyLock = new();
    private readonly CancellationTokenSource _shutdownCts = new();
    private readonly Task _watcherTask;

    private volatile TopologySnapshot _snapshot;
    private Task? _inflightRefresh;
    private long _nextInFlightId;
    private volatile bool _closed;
    private int _disposed;

    public long Epoch => _snapshot.Epoch;
    public ShardRouter Router => _snapshot.Router;
    public IReadOnlyList<TremulaNodeInfo> Nodes => _snapshot.NodeList;

    private TremulaClusterClient(
        (string Host, int Port)[] seeds,
        string? token,
        bool useTls,
        X509Certificate2Collection? customCaCertificates,
        RemoteCertificateValidationCallback? certificateValidationCallback,
        TimeSpan? writeTimeout)
    {
        if (seeds.Length == 0)
            throw new ArgumentException("ClusterClient requires at least one seed address", nameof(seeds));

        _seeds = seeds;
        _writeTimeout = writeTimeout;
        _runId = Convert.ToHexString(RandomNumberGenerator.GetBytes(8)).ToLowerInvariant();
        _nilWriteIds = new WriteIds($"{_runId}.all");
        _peers = new PeerPool(token, useTls, customCaCertificates, certificateValidationCallback);
        _snapshot = new TopologySnapshot(0, new ShardRouter(1), new Dictionary<string, TremulaNodeInfo>(StringComparer.Ordinal), []);
        _watcherTask = Task.Run(WatchOutstandingAsync);
    }

    public static async Task<TremulaClusterClient> ConnectAsync(
        IEnumerable<(string Host, int Port)> seeds,
        string? token = null,
        bool useTls = false,
        X509Certificate2Collection? customCaCertificates = null,
        RemoteCertificateValidationCallback? certificateValidationCallback = null,
        TimeSpan? writeTimeout = null,
        CancellationToken ct = default)
    {
        var client = new TremulaClusterClient(
            seeds.ToArray(),
            token,
            useTls,
            customCaCertificates,
            certificateValidationCallback,
            writeTimeout);
        try
        {
            await client.RefreshAsync(ct).ConfigureAwait(false);
            return client;
        }
        catch
        {
            await client.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    public static Task<TremulaClusterClient> ConnectAsync(
        string host,
        int port = TremulaClient.DefaultPort,
        string? token = null,
        bool useTls = false,
        X509Certificate2Collection? customCaCertificates = null,
        RemoteCertificateValidationCallback? certificateValidationCallback = null,
        TimeSpan? writeTimeout = null,
        CancellationToken ct = default) =>
        ConnectAsync([(host, port)], token, useTls, customCaCertificates, certificateValidationCallback, writeTimeout, ct);

    /// <summary>
    /// Refreshes the cluster topology from known healthy nodes or seeds using hedged requests.
    /// </summary>
    public async Task RefreshAsync(CancellationToken ct = default)
    {
        var snap = _snapshot;
        long now = Environment.TickCount64;

        var good = new List<TremulaNodeInfo>();
        var bad = new List<TremulaNodeInfo>();
        foreach (var node in snap.NodeList)
        {
            if (ShouldAvoid(node.Id, now))
                bad.Add(node);
            else
                good.Add(node);
        }

        Shuffle(good);
        Shuffle(bad);

        var candidates = new Queue<TremulaNodeInfo>(good.Count + bad.Count + _seeds.Length);
        foreach (var n in good) candidates.Enqueue(n);
        foreach (var n in bad) candidates.Enqueue(n);
        foreach (var (host, port) in _seeds)
            candidates.Enqueue(new TremulaNodeInfo($"seed {host}:{port}", host, host, port));

        var running = new List<Task<(Dictionary<string, object?>? Topology, Exception? Error)>>();
        Exception? lastError = null;

        while (candidates.Count > 0 || running.Count > 0)
        {
            if (candidates.Count > 0)
            {
                var node = candidates.Dequeue();
                running.Add(QueryTopologyAsync(node, ct));
            }

            if (running.Count == 0)
                break;

            var timeout = candidates.Count == 0 ? TimeSpan.FromSeconds(5) : TimeSpan.FromMilliseconds(HedgeMs);
            var delayTask = Task.Delay(timeout, ct);
            var all = new List<Task>(running.Count + 1);
            all.AddRange(running);
            all.Add(delayTask);

            var completed = await Task.WhenAny(all).ConfigureAwait(false);
            if (ReferenceEquals(completed, delayTask))
            {
                ct.ThrowIfCancellationRequested();
                if (candidates.Count == 0)
                    break;
                continue;
            }

            var finishedTask = (Task<(Dictionary<string, object?>? Topology, Exception? Error)>)completed;
            running.Remove(finishedTask);
            var (topology, error) = await finishedTask.ConfigureAwait(false);
            if (topology is not null)
            {
                ApplyTopology(topology);
                return;
            }
            if (error is not null)
                lastError = error;
        }

        throw lastError ?? new TremulaException("Unable to reach any cluster node");
    }

    public Task<object?> CallAsync(
        string op,
        string? path = null,
        object? value = null,
        IDictionary<string, object?>? opts = null,
        CancellationToken ct = default) =>
        CallAsync(new TremulaRequest(op, path, value, opts), ct);

    public async Task<object?> CallAsync(TremulaRequest request, CancellationToken ct = default)
    {
        if (request.IsWrite)
            return await ExecuteWriteAsync(request, ct).ConfigureAwait(false);

        int attempts = 0;
        while (true)
        {
            attempts++;
            try
            {
                var snap = _snapshot;
                int? slot = SlotOf(request, snap.Router);
                var node = SelectTarget(snap, request, slot, isWrite: false);
                return await SendToAsync(node, c => c.CallAsync(request, ct: ct), ct).ConfigureAwait(false);
            }
            catch (TremulaClientException ex) when (ex.Code == "TRYAGAIN" && attempts < ReadAttempts)
            {
            }
            catch (Exception ex) when (IsTransientIoError(ex) && attempts < ReadAttempts)
            {
            }

            await TryElsewhereAsync(attempts, ct).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Routes a batch of requests to the appropriate slot owners concurrently, preserving
    /// per-slot ordering and automatically retrying temporary failures with idempotent <c>write_id</c>s.
    /// </summary>
    public async Task<List<object?>> PipelineAsync(IReadOnlyList<TremulaRequest> requests, CancellationToken ct = default)
    {
        var results = new List<object?>(requests.Count);
        for (int i = 0; i < requests.Count; i++) results.Add(null);
        if (requests.Count == 0)
            return results;

        var initialSnap = _snapshot;
        var initialSlots = new int?[requests.Count];
        for (int i = 0; i < requests.Count; i++)
            initialSlots[i] = SlotOf(requests[i], initialSnap.Router);

        var (identified, taken) = AttachWriteIds(requests, initialSlots);
        try
        {
            var remaining = Enumerable.Range(0, requests.Count).ToList();
            await RepeatUntilDoneAsync(async () =>
            {
                var curSnap = _snapshot;
                int?[] curSlots;
                if (ReferenceEquals(curSnap.Router, initialSnap.Router))
                {
                    curSlots = initialSlots;
                }
                else
                {
                    curSlots = new int?[requests.Count];
                    for (int i = 0; i < requests.Count; i++)
                        curSlots[i] = SlotOf(requests[i], curSnap.Router);
                }

                var (failed, tempError) = await RunGroupsAsync(curSnap, identified, curSlots, remaining, results, ct).ConfigureAwait(false);
                remaining = failed;
                if (tempError is not null)
                    throw tempError;
            }, ct).ConfigureAwait(false);

            return results;
        }
        finally
        {
            ReleaseWriteIds(taken);
        }
    }

    // --- Convenience Operations (Parity with TremulaClient) ---

    public Task<object?> PingAsync(string? message = null, CancellationToken ct = default) =>
        CallAsync("ping", value: message, ct: ct);

    public async Task<Dictionary<string, object?>> InfoAsync(CancellationToken ct = default) =>
        TremulaClient.ExpectMap(await CallAsync("info", ct: ct).ConfigureAwait(false), "info");

    public async Task<Dictionary<string, object?>> MetricsAsync(CancellationToken ct = default) =>
        TremulaClient.ExpectMap(await CallAsync("metrics", ct: ct).ConfigureAwait(false), "metrics");

    public async Task<long> DbSizeAsync(CancellationToken ct = default) =>
        TremulaClient.ExpectLong(await CallAsync("dbsize", ct: ct).ConfigureAwait(false), "dbsize");

    public async Task<bool> FlushAsync(CancellationToken ct = default) =>
        TremulaClient.ExpectBool(await CallAsync("flush", ct: ct).ConfigureAwait(false), "flush");

    public async Task<long> SaveAsync(bool all = false, CancellationToken ct = default)
    {
        var opts = all ? new Dictionary<string, object?> { ["all"] = true } : null;
        return TremulaClient.ExpectLong(await CallAsync("save", opts: opts, ct: ct).ConfigureAwait(false), "save");
    }

    public async Task<long?> MemoryUsageAsync(string path, CancellationToken ct = default)
    {
        var res = await CallAsync("memory.usage", path, ct: ct).ConfigureAwait(false);
        return res is null ? null : TremulaClient.ExpectLong(res, "memory.usage");
    }

    public async Task<Dictionary<string, object?>> MemoryStatsAsync(CancellationToken ct = default) =>
        TremulaClient.ExpectMap(await CallAsync("memory.stats", ct: ct).ConfigureAwait(false), "memory.stats");

    public async Task<List<object?>> MemoryTopAsync(long limit = 10, CancellationToken ct = default) =>
        TremulaClient.ExpectList(await CallAsync("memory.top", opts: new Dictionary<string, object?> { ["limit"] = limit }, ct: ct).ConfigureAwait(false), "memory.top");

    public async Task<bool> ShardSetDepthAsync(string prefix, int depth, CancellationToken ct = default) =>
        TremulaClient.ExpectBool(await CallAsync("shard.set_depth", prefix, (long)depth, ct: ct).ConfigureAwait(false), "shard.set_depth");

    public async Task<bool> ShardDelDepthAsync(string prefix, CancellationToken ct = default) =>
        TremulaClient.ExpectBool(await CallAsync("shard.del_depth", prefix, ct: ct).ConfigureAwait(false), "shard.del_depth");

    public async Task<Dictionary<string, object?>> ShardRulesAsync(CancellationToken ct = default) =>
        TremulaClient.ExpectMap(await CallAsync("shard.rules", ct: ct).ConfigureAwait(false), "shard.rules");

    public async Task<Dictionary<string, object?>> ShardRouteAsync(string path, CancellationToken ct = default) =>
        TremulaClient.ExpectMap(await CallAsync("shard.route", path, ct: ct).ConfigureAwait(false), "shard.route");

    public async Task<List<object?>> ShardStatsAsync(CancellationToken ct = default) =>
        TremulaClient.ExpectList(await CallAsync("shard.stats", ct: ct).ConfigureAwait(false), "shard.stats");

    public async Task<Dictionary<string, object?>> ClusterTopologyAsync(CancellationToken ct = default) =>
        TremulaClient.ExpectMap(await CallAsync("cluster.topology", ct: ct).ConfigureAwait(false), "cluster.topology");

    public async Task<Dictionary<string, object?>> ClusterDrainAsync(string? node = null, CancellationToken ct = default) =>
        TremulaClient.ExpectMap(await CallAsync("cluster.drain", value: node, ct: ct).ConfigureAwait(false), "cluster.drain");

    public async Task<Dictionary<string, object?>> ClusterUpgradeAsync(CancellationToken ct = default) =>
        TremulaClient.ExpectMap(await CallAsync("cluster.upgrade", ct: ct).ConfigureAwait(false), "cluster.upgrade");

    public Task<object?> GetAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        CallAsync("get", path, opts: TremulaClient.BuildOpts(consistency: consistency), ct: ct);

    public async Task<T?> GetAsync<T>(string path, string? consistency = null, CancellationToken ct = default)
    {
        var raw = await GetAsync(path, consistency, ct).ConfigureAwait(false);
        return raw is null ? default : TremulaMapper.FromValue<T>(raw);
    }

    public async Task<Dictionary<string, object?>?> GetMetaAsync(string path, string? consistency = null, CancellationToken ct = default)
    {
        var res = await CallAsync("get_meta", path, opts: TremulaClient.BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false);
        return res is null ? null : TremulaClient.ExpectMap(res, "get_meta");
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
        var opts = TremulaClient.BuildOpts(ttlMs, ttlS, idleTtlMs, expiresAt, nx, xx, keepTtl, ifVersion, consistency);
        return TremulaClient.ExpectBool(await CallAsync("set", path, value, opts, ct).ConfigureAwait(false), "set");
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

    public async Task<bool> MergeAsync(
        string path,
        object? value,
        long? ttlMs = null,
        long? ttlS = null,
        DateTimeOffset? expiresAt = null,
        string? consistency = null,
        CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(ttlMs: ttlMs, ttlS: ttlS, expiresAt: expiresAt, consistency: consistency);
        return TremulaClient.ExpectBool(await CallAsync("merge", path, value, opts, ct).ConfigureAwait(false), "merge");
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
        TremulaClient.ExpectLong(await CallAsync("del", path, opts: TremulaClient.BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "del");

    public async Task<bool> ExistsAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectBool(await CallAsync("exists", path, opts: TremulaClient.BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "exists");

    public async Task<string> TypeAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectString(await CallAsync("type", path, opts: TremulaClient.BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "type");

    public async Task<List<string>> ChildrenAsync(string path = ".", string? consistency = null, CancellationToken ct = default)
    {
        var list = TremulaClient.ExpectList(await CallAsync("children", path, opts: TremulaClient.BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "children");
        return list.Select(static x => TremulaClient.ExpectString(x, "children")).ToList();
    }

    public async Task<long> IncrAsync(string path, long delta = 1, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectLong(await CallAsync("incr", path, delta == 1 ? null : delta, TremulaClient.BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "incr");

    public async Task<long> DecrAsync(string path, long delta = 1, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectLong(await CallAsync("decr", path, delta == 1 ? null : delta, TremulaClient.BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "decr");

    public async Task<double> IncrFloatAsync(string path, double delta, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectDouble(await CallAsync("incr_float", path, delta, TremulaClient.BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "incr_float");

    public async Task<bool> ToggleAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectBool(await CallAsync("toggle", path, opts: TremulaClient.BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "toggle");

    public async Task<bool> ExpireAsync(
        string path,
        long? ttlMs = null,
        long? ttlS = null,
        long? idleTtlMs = null,
        DateTimeOffset? expiresAt = null,
        string? consistency = null,
        CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(ttlMs: ttlMs, ttlS: ttlS, idleTtlMs: idleTtlMs, expiresAt: expiresAt, consistency: consistency);
        return TremulaClient.ExpectBool(await CallAsync("expire", path, opts: opts, ct: ct).ConfigureAwait(false), "expire");
    }

    public async Task<bool> PersistAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectBool(await CallAsync("persist", path, opts: TremulaClient.BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "persist");

    public async Task<bool> TouchAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectBool(await CallAsync("touch", path, opts: TremulaClient.BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "touch");

    public async Task<long> PttlAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectLong(await CallAsync("pttl", path, opts: TremulaClient.BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "pttl");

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
        var opts = TremulaClient.BuildOpts(consistency: consistency);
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
        return TremulaClient.ExpectMap(await CallAsync("batch", path, encodedOps, opts, ct).ConfigureAwait(false), "batch");
    }

    public async Task<Dictionary<string, object?>> LeaseAcquireAsync(string path, long ttlMs, string owner, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectMap(await CallAsync("lease.acquire", path, owner, TremulaClient.BuildOpts(ttlMs: ttlMs, consistency: consistency), ct).ConfigureAwait(false), "lease.acquire");

    public async Task<Dictionary<string, object?>> LeaseRenewAsync(string path, long fence, long ttlMs, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectMap(await CallAsync("lease.renew", path, fence, TremulaClient.BuildOpts(ttlMs: ttlMs, consistency: consistency), ct).ConfigureAwait(false), "lease.renew");

    public async Task<bool> LeaseReleaseAsync(string path, long fence, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectBool(await CallAsync("lease.release", path, fence, TremulaClient.BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "lease.release");

    public async Task<long> ListPushAsync(string path, IEnumerable<object?> values, bool left = false, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency);
        if (left) (opts ??= new(StringComparer.Ordinal))["left"] = true;
        return TremulaClient.ExpectLong(await CallAsync("list.push", path, values.ToList(), opts, ct).ConfigureAwait(false), "list.push");
    }

    public Task<object?> ListPopAsync(string path, bool left = false, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency);
        if (left) (opts ??= new(StringComparer.Ordinal))["left"] = true;
        return CallAsync("list.pop", path, opts: opts, ct: ct);
    }

    public async Task<List<object?>> ListRangeAsync(string path, long start = 0, long stop = -1, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["start"] = start;
        opts["stop"] = stop;
        return TremulaClient.ExpectList(await CallAsync("list.range", path, opts: opts, ct: ct).ConfigureAwait(false), "list.range");
    }

    public async Task<long> ListLenAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectLong(await CallAsync("list.len", path, opts: TremulaClient.BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "list.len");

    public async Task<long> SetAddAsync(string path, IEnumerable<object?> members, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectLong(await CallAsync("set.add", path, members.ToList(), TremulaClient.BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "set.add");

    public async Task<long> SetRemAsync(string path, IEnumerable<object?> members, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectLong(await CallAsync("set.rem", path, members.ToList(), TremulaClient.BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "set.rem");

    public async Task<TremulaSet> SetMembersAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectSet(await CallAsync("set.members", path, opts: TremulaClient.BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "set.members");

    public async Task<bool> SetIsMemberAsync(string path, object? member, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectBool(await CallAsync("set.is_member", path, member, TremulaClient.BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "set.is_member");

    public async Task<long> SetCardAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectLong(await CallAsync("set.card", path, opts: TremulaClient.BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "set.card");

    public Task<long> ZSetAddAsync(string path, object? member, double score, string? consistency = null, CancellationToken ct = default) =>
        ZSetAddAsync(path, [(member, score)], consistency, ct);

    public async Task<long> ZSetAddAsync(string path, IEnumerable<(object? Member, double Score)> entries, string? consistency = null, CancellationToken ct = default)
    {
        var pairs = entries.Select(static e => (object?)new List<object?> { e.Member, e.Score }).ToList();
        return TremulaClient.ExpectLong(await CallAsync("zset.add", path, pairs, TremulaClient.BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "zset.add");
    }

    public async Task<long> ZSetRemAsync(string path, IEnumerable<object?> members, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectLong(await CallAsync("zset.rem", path, members.ToList(), TremulaClient.BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "zset.rem");

    public async Task<double?> ZSetScoreAsync(string path, object? member, string? consistency = null, CancellationToken ct = default)
    {
        var res = await CallAsync("zset.score", path, member, TremulaClient.BuildOpts(consistency: consistency), ct).ConfigureAwait(false);
        return res is null ? null : TremulaClient.ExpectDouble(res, "zset.score");
    }

    public async Task<long?> ZSetRankAsync(string path, object? member, bool reverse = false, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["reverse"] = reverse;
        var res = await CallAsync("zset.rank", path, member, opts, ct).ConfigureAwait(false);
        return res is null ? null : TremulaClient.ExpectLong(res, "zset.rank");
    }

    public async Task<List<object?>> ZSetRangeAsync(string path, long start = 0, long stop = -1, bool reverse = false, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["start"] = start;
        opts["stop"] = stop;
        opts["reverse"] = reverse;
        return TremulaClient.ExpectList(await CallAsync("zset.range", path, opts: opts, ct: ct).ConfigureAwait(false), "zset.range");
    }

    public async Task<List<object?>> ZSetRangeByScoreAsync(string path, double? min = null, double? max = null, long? limit = null, bool reverse = false, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (min.HasValue) opts["min"] = min.Value;
        if (max.HasValue) opts["max"] = max.Value;
        if (limit.HasValue) opts["limit"] = limit.Value;
        if (reverse) opts["reverse"] = true;
        return TremulaClient.ExpectList(await CallAsync("zset.range_by_score", path, opts: opts.Count > 0 ? opts : null, ct: ct).ConfigureAwait(false), "zset.range_by_score");
    }

    public async Task<double> ZSetIncrAsync(string path, object? member, double delta, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["delta"] = delta;
        return TremulaClient.ExpectDouble(await CallAsync("zset.incr", path, member, opts, ct).ConfigureAwait(false), "zset.incr");
    }

    public async Task<long> ZSetCardAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectLong(await CallAsync("zset.card", path, opts: TremulaClient.BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "zset.card");

    public async Task<List<object?>> ZSetPopMinAsync(string path, long count = 1, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["count"] = count;
        return TremulaClient.ExpectList(await CallAsync("zset.pop_min", path, opts: opts, ct: ct).ConfigureAwait(false), "zset.pop_min");
    }

    public async Task<List<object?>> ZSetPopMaxAsync(string path, long count = 1, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["count"] = count;
        return TremulaClient.ExpectList(await CallAsync("zset.pop_max", path, opts: opts, ct: ct).ConfigureAwait(false), "zset.pop_max");
    }

    public async Task<string> StreamAddAsync(string path, object? payload, long? maxLen = null, long? maxAgeMs = null, string? id = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (maxLen.HasValue) opts["max_len"] = maxLen.Value;
        if (maxAgeMs.HasValue) opts["max_age_ms"] = maxAgeMs.Value;
        if (id is not null) opts["id"] = id;
        return TremulaClient.ExpectString(await CallAsync("stream.add", path, payload, opts.Count > 0 ? opts : null, ct).ConfigureAwait(false), "stream.add");
    }

    public async Task<List<object?>> StreamRangeAsync(string path, string start = "-", string stop = "+", long? count = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["start"] = start;
        opts["end"] = stop;
        if (count.HasValue) opts["count"] = count.Value;
        return TremulaClient.ExpectList(await CallAsync("stream.range", path, opts: opts, ct: ct).ConfigureAwait(false), "stream.range");
    }

    public async Task<long> StreamLenAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectLong(await CallAsync("stream.len", path, opts: TremulaClient.BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "stream.len");

    public async Task<long> StreamTrimAsync(string path, long? maxLen = null, long? maxAgeMs = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (maxLen.HasValue) opts["max_len"] = maxLen.Value;
        if (maxAgeMs.HasValue) opts["max_age_ms"] = maxAgeMs.Value;
        return TremulaClient.ExpectLong(await CallAsync("stream.trim", path, opts: opts.Count > 0 ? opts : null, ct: ct).ConfigureAwait(false), "stream.trim");
    }

    public async Task<bool> StreamGroupCreateAsync(string path, string group, string start = "$", bool mkstream = true, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["group"] = group;
        opts["start"] = start;
        if (!mkstream) opts["mkstream"] = false;
        return TremulaClient.ExpectBool(await CallAsync("stream.group.create", path, opts: opts, ct: ct).ConfigureAwait(false), "stream.group.create");
    }

    public async Task<List<object?>> StreamGroupReadAsync(string path, string group, string consumer, long count = 10, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["group"] = group;
        opts["consumer"] = consumer;
        opts["count"] = count;
        return TremulaClient.ExpectList(await CallAsync("stream.group.read", path, opts: opts, ct: ct).ConfigureAwait(false), "stream.group.read");
    }

    public async Task<long> StreamGroupAckAsync(string path, string group, IEnumerable<string> ids, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["group"] = group;
        return TremulaClient.ExpectLong(await CallAsync("stream.group.ack", path, ids.Select(static x => (object?)x).ToList(), opts, ct).ConfigureAwait(false), "stream.group.ack");
    }

    public async Task<List<object?>> StreamGroupPendingAsync(string path, string group, string? consumer = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["group"] = group;
        if (consumer is not null) opts["consumer"] = consumer;
        return TremulaClient.ExpectList(await CallAsync("stream.group.pending", path, opts: opts, ct: ct).ConfigureAwait(false), "stream.group.pending");
    }

    public Task<long> BloomAddAsync(string path, object? item, long? capacity = null, double? errorRate = null, string? consistency = null, CancellationToken ct = default) =>
        BloomAddAsync(path, new[] { item }, capacity, errorRate, consistency, ct);

    public async Task<long> BloomAddAsync(string path, IEnumerable<object?> items, long? capacity = null, double? errorRate = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (capacity.HasValue) opts["capacity"] = capacity.Value;
        if (errorRate.HasValue) opts["error_rate"] = errorRate.Value;
        return TremulaClient.ExpectLong(await CallAsync("bloom.add", path, items.ToList(), opts.Count > 0 ? opts : null, ct).ConfigureAwait(false), "bloom.add");
    }

    public async Task<bool> BloomExistsAsync(string path, object? item, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectBool(await CallAsync("bloom.exists", path, item, TremulaClient.BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "bloom.exists");

    public async Task<Dictionary<string, object?>?> BloomInfoAsync(string path, string? consistency = null, CancellationToken ct = default)
    {
        var res = await CallAsync("bloom.info", path, opts: TremulaClient.BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false);
        return res is null ? null : TremulaClient.ExpectMap(res, "bloom.info");
    }

    public async Task<bool> HllAddAsync(string path, IEnumerable<object?> items, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectBool(await CallAsync("hll.add", path, items.ToList(), TremulaClient.BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "hll.add");

    public async Task<long> HllCountAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectLong(await CallAsync("hll.count", path, opts: TremulaClient.BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "hll.count");

    public async Task<long> HllMergeAsync(string path, IEnumerable<string> sources, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["sources"] = sources.Select(static s => (object?)s).ToList();
        return TremulaClient.ExpectLong(await CallAsync("hll.merge", path, opts: opts, ct: ct).ConfigureAwait(false), "hll.merge");
    }

    public async Task<List<object?>> TsAddAsync(string path, double value, long? timestampMs = null, long? maxLen = null, long? maxAgeMs = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (timestampMs.HasValue) opts["timestamp_ms"] = timestampMs.Value;
        if (maxLen.HasValue) opts["max_len"] = maxLen.Value;
        if (maxAgeMs.HasValue) opts["max_age_ms"] = maxAgeMs.Value;
        return TremulaClient.ExpectList(await CallAsync("ts.add", path, value, opts.Count > 0 ? opts : null, ct).ConfigureAwait(false), "ts.add");
    }

    public async Task<List<object?>> TsRangeAsync(string path, long? fromMs = null, long? toMs = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (fromMs.HasValue) opts["from_ms"] = fromMs.Value;
        if (toMs.HasValue) opts["to_ms"] = toMs.Value;
        return TremulaClient.ExpectList(await CallAsync("ts.range", path, opts: opts.Count > 0 ? opts : null, ct: ct).ConfigureAwait(false), "ts.range");
    }

    public async Task<List<object?>?> TsLatestAsync(string path, string? consistency = null, CancellationToken ct = default)
    {
        var res = await CallAsync("ts.latest", path, opts: TremulaClient.BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false);
        return res is null ? null : TremulaClient.ExpectList(res, "ts.latest");
    }

    public async Task<List<object?>> TsAggregateAsync(string path, string agg, long bucketMs, long? fromMs = null, long? toMs = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["agg"] = agg;
        opts["bucket_ms"] = bucketMs;
        if (fromMs.HasValue) opts["from_ms"] = fromMs.Value;
        if (toMs.HasValue) opts["to_ms"] = toMs.Value;
        return TremulaClient.ExpectList(await CallAsync("ts.aggregate", path, opts: opts, ct: ct).ConfigureAwait(false), "ts.aggregate");
    }

    public async Task<long> TsLenAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        TremulaClient.ExpectLong(await CallAsync("ts.len", path, opts: TremulaClient.BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "ts.len");

    public async Task<long> BitGetAsync(string path, long offset, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["offset"] = offset;
        return TremulaClient.ExpectLong(await CallAsync("bit.get", path, opts: opts, ct: ct).ConfigureAwait(false), "bit.get");
    }

    public async Task<long> BitSetAsync(string path, long offset, long value, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["offset"] = offset;
        return TremulaClient.ExpectLong(await CallAsync("bit.set", path, value, opts, ct).ConfigureAwait(false), "bit.set");
    }

    public async Task<long> BitCountAsync(string path, long? start = null, long? end = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (start.HasValue) opts["start"] = start.Value;
        if (end.HasValue) opts["end"] = end.Value;
        return TremulaClient.ExpectLong(await CallAsync("bit.count", path, opts: opts.Count > 0 ? opts : null, ct: ct).ConfigureAwait(false), "bit.count");
    }

    public async Task<long> BitOpAsync(string path, string op, IEnumerable<string> sources, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["op"] = op;
        opts["sources"] = sources.Select(static s => (object?)s).ToList();
        return TremulaClient.ExpectLong(await CallAsync("bit.op", path, opts: opts, ct: ct).ConfigureAwait(false), "bit.op");
    }

    public async Task<Dictionary<string, object?>> IndexCreateAsync(string name, string prefix, string field, CancellationToken ct = default) =>
        TremulaClient.ExpectMap(await CallAsync("index.create", prefix, opts: new Dictionary<string, object?> { ["name"] = name, ["field"] = field }, ct: ct).ConfigureAwait(false), "index.create");

    public async Task<bool> IndexDropAsync(string name, CancellationToken ct = default) =>
        TremulaClient.ExpectBool(await CallAsync("index.drop", opts: new Dictionary<string, object?> { ["name"] = name }, ct: ct).ConfigureAwait(false), "index.drop");

    public async Task<List<object?>> IndexListAsync(CancellationToken ct = default) =>
        TremulaClient.ExpectList(await CallAsync("index.list", ct: ct).ConfigureAwait(false), "index.list");

    public Task<object?> IndexQueryAsync(string name, object? value, bool includeValues = false, string? consistency = null, CancellationToken ct = default)
    {
        var opts = TremulaClient.BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["name"] = name;
        if (includeValues) opts["include_values"] = true;
        return CallAsync("index.query", value: value, opts: opts, ct: ct);
    }

    // --- Disposal ---

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;
        _closed = true;
        _shutdownCts.Cancel();
        _peers.CloseAll();
        _shutdownCts.Dispose();
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;
        _closed = true;
        _shutdownCts.Cancel();
        _peers.CloseAll();
        try
        {
            await _watcherTask.ConfigureAwait(false);
        }
        catch
        {
            // Ignore shutdown cancellation
        }
        _shutdownCts.Dispose();
    }

    // --- Internals ---

    private async Task<object?> ExecuteWriteAsync(TremulaRequest request, CancellationToken ct)
    {
        var initialSnap = _snapshot;
        int? initialSlot = SlotOf(request, initialSnap.Router);
        var (identified, taken) = AttachWriteIds([request], [initialSlot]);
        var identifiedReq = identified[0];

        object? result = null;
        try
        {
            await RepeatUntilDoneAsync(async () =>
            {
                var cur = _snapshot;
                int? curSlot = ReferenceEquals(cur.Router, initialSnap.Router)
                    ? initialSlot
                    : SlotOf(request, cur.Router);
                var node = SelectTarget(cur, request, curSlot, isWrite: true);
                result = await SendToAsync(node, c => c.CallAsync(identifiedReq, ct: ct), ct).ConfigureAwait(false);
                if (curSlot.HasValue)
                    cur.MarkWritten(curSlot.Value, Environment.TickCount64);
            }, ct).ConfigureAwait(false);

            return result;
        }
        finally
        {
            ReleaseWriteIds(taken);
        }
    }

    private async Task<(List<int> Failed, Exception? TempError)> RunGroupsAsync(
        TopologySnapshot snap,
        TremulaRequest[] requests,
        int?[] slots,
        List<int> indices,
        List<object?> results,
        CancellationToken ct)
    {
        var groups = GroupByTarget(snap, requests, slots, indices);
        var failed = new List<int>();
        Exception? temporary = null;
        Exception? finalError = null;

        if (groups.Count == 1)
        {
            var kv = groups.First();
            var batch = kv.Value.Select(idx => requests[idx]).ToList();
            var (groupResult, error) = await RunGroupAsync(kv.Key, batch, ct).ConfigureAwait(false);
            if (groupResult is not null)
            {
                for (int i = 0; i < kv.Value.Count; i++)
                    results[kv.Value[i]] = groupResult[i];
            }
            else if (error is not null && IsTemporaryError(error))
            {
                temporary = error;
                failed.AddRange(kv.Value);
            }
            else
            {
                finalError = error;
            }
        }
        else
        {
            var tasks = groups.Select(async kv =>
            {
                var batch = kv.Value.Select(idx => requests[idx]).ToList();
                var (groupResult, error) = await RunGroupAsync(kv.Key, batch, ct).ConfigureAwait(false);
                return (Indices: kv.Value, Result: groupResult, Error: error);
            }).ToArray();

            var outcomes = await Task.WhenAll(tasks).ConfigureAwait(false);
            foreach (var outcome in outcomes)
            {
                if (outcome.Result is not null)
                {
                    for (int i = 0; i < outcome.Indices.Count; i++)
                        results[outcome.Indices[i]] = outcome.Result[i];
                }
                else if (outcome.Error is not null && IsTemporaryError(outcome.Error))
                {
                    temporary = outcome.Error;
                    failed.AddRange(outcome.Indices);
                }
                else if (outcome.Error is not null)
                {
                    finalError ??= outcome.Error;
                }
            }
        }

        long now = Environment.TickCount64;
        foreach (int idx in indices)
        {
            if (requests[idx].IsWrite && slots[idx].HasValue)
                snap.MarkWritten(slots[idx]!.Value, now);
        }

        if (finalError is not null)
            throw finalError;

        failed.Sort();
        return (failed, temporary);
    }

    private Dictionary<TremulaNodeInfo, List<int>> GroupByTarget(
        TopologySnapshot snap,
        TremulaRequest[] requests,
        int?[] slots,
        List<int> indices)
    {
        var writtenSlots = new HashSet<int>();
        bool hasNilSlotWrite = false;
        foreach (int idx in indices)
        {
            if (requests[idx].IsWrite)
            {
                if (slots[idx].HasValue) writtenSlots.Add(slots[idx]!.Value);
                else hasNilSlotWrite = true;
            }
        }

        var slotTargets = new Dictionary<int, TremulaNodeInfo>();
        TremulaNodeInfo? nilTarget = null;
        var groups = new Dictionary<TremulaNodeInfo, List<int>>();

        foreach (int idx in indices)
        {
            int? slot = slots[idx];
            TremulaNodeInfo node;
            if (slot.HasValue && writtenSlots.Contains(slot.Value))
            {
                if (!slotTargets.TryGetValue(slot.Value, out node!))
                {
                    node = SelectTarget(snap, requests[idx], slot, isWrite: true);
                    slotTargets[slot.Value] = node;
                }
            }
            else if (!slot.HasValue && hasNilSlotWrite)
            {
                nilTarget ??= SelectTarget(snap, requests[idx], null, isWrite: true);
                node = nilTarget;
            }
            else
            {
                node = SelectTarget(snap, requests[idx], slot, isWrite: false);
            }

            if (!groups.TryGetValue(node, out var list))
            {
                list = [];
                groups[node] = list;
            }
            list.Add(idx);
        }

        return groups;
    }

    private async Task<(List<object?>? Result, Exception? Error)> RunGroupAsync(
        TremulaNodeInfo node,
        List<TremulaRequest> batch,
        CancellationToken ct)
    {
        try
        {
            var res = await SendToAsync(node, c => c.PipelineAsync(batch, ct), ct).ConfigureAwait(false);
            return (res, null);
        }
        catch (Exception ex)
        {
            return (null, ex);
        }
    }

    private async Task<T> SendToAsync<T>(TremulaNodeInfo node, Func<TremulaClient, Task<T>> action, CancellationToken ct)
    {
        long id = Interlocked.Increment(ref _nextInFlightId);
        _inFlightStartMs[id] = Environment.TickCount64;
        try
        {
            var client = await _peers.GetAsync(node, ct).ConfigureAwait(false);
            return await action(client).ConfigureAwait(false);
        }
        catch (Exception ex) when (IsTransientIoError(ex))
        {
            _failedNodes[node.Id] = Environment.TickCount64;
            throw;
        }
        finally
        {
            _inFlightStartMs.TryRemove(id, out _);
        }
    }

    private async Task RepeatUntilDoneAsync(Func<Task> action, CancellationToken ct)
    {
        long? deadline = _writeTimeout.HasValue
            ? Environment.TickCount64 + (long)_writeTimeout.Value.TotalMilliseconds
            : null;
        int attempts = 0;

        while (true)
        {
            attempts++;
            try
            {
                await action().ConfigureAwait(false);
                return;
            }
            catch (Exception ex) when (IsTemporaryError(ex))
            {
                if (_closed || ct.IsCancellationRequested || (deadline.HasValue && Environment.TickCount64 > deadline.Value))
                    throw;
            }

            await TryElsewhereAsync(attempts, ct).ConfigureAwait(false);
        }
    }

    private async Task TryElsewhereAsync(int attempts, CancellationToken ct)
    {
        if (attempts > 1)
        {
            int maxMs = Math.Min(250, 5 << Math.Min(attempts, 6));
            int delayMs = Random.Shared.Next(1, maxMs + 1);
            await Task.Delay(delayMs, ct).ConfigureAwait(false);
        }
        await RefreshTogetherAsync(ct).ConfigureAwait(false);
    }

    private Task RefreshTogetherAsync(CancellationToken ct)
    {
        Task task;
        lock (_refreshLock)
        {
            if (_inflightRefresh is not null)
            {
                task = _inflightRefresh;
            }
            else
            {
                task = RunSharedRefreshAsync();
                _inflightRefresh = task;
            }
        }
        return task.WaitAsync(ct);
    }

    private async Task RunSharedRefreshAsync()
    {
        try
        {
            await RefreshAsync(_shutdownCts.Token).ConfigureAwait(false);
        }
        catch
        {
            // Next retry will try again
        }
        finally
        {
            lock (_refreshLock)
                _inflightRefresh = null;
        }
    }

    private async Task<(Dictionary<string, object?>? Topology, Exception? Error)> QueryTopologyAsync(TremulaNodeInfo node, CancellationToken ct)
    {
        try
        {
            var client = await _peers.GetAsync(node, ct).ConfigureAwait(false);
            var raw = await client.CallAsync(new TremulaRequest("cluster.topology"), timeout: TimeSpan.FromSeconds(5), ct: ct).ConfigureAwait(false);
            return (TremulaClient.ExpectMap(raw, "cluster.topology"), null);
        }
        catch (Exception ex)
        {
            return (null, ex);
        }
    }

    private async Task WatchOutstandingAsync()
    {
        int backoff = WatchIntervalMs;
        long lastRefresh = 0;

        while (!_closed && !_shutdownCts.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(WatchIntervalMs, _shutdownCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }

            if (_inFlightStartMs.IsEmpty)
            {
                backoff = WatchIntervalMs;
                continue;
            }

            long now = Environment.TickCount64;
            bool late = false;
            foreach (var startMs in _inFlightStartMs.Values)
            {
                if (now - startMs > PatienceMs)
                {
                    late = true;
                    break;
                }
            }

            if (late)
            {
                if (now - lastRefresh >= backoff)
                {
                    lastRefresh = now;
                    _ = RefreshTogetherAsync(_shutdownCts.Token);
                    backoff = Math.Min(backoff * 2, MaxRefreshBackoffMs);
                }
            }
            else
            {
                backoff = WatchIntervalMs;
            }
        }
    }

    private void ApplyTopology(Dictionary<string, object?> topology)
    {
        long epoch = TremulaClient.ExpectLong(topology["epoch"], "cluster.topology.epoch");
        int slotCount = (int)TremulaClient.ExpectLong(topology["slot_count"], "cluster.topology.slot_count");
        int defaultDepth = (int)TremulaClient.ExpectLong(topology["default_depth"], "cluster.topology.default_depth");

        var rulesMap = TremulaClient.ExpectMap(topology["rules"], "cluster.topology.rules");
        var rules = new Dictionary<string, int>(rulesMap.Count, StringComparer.Ordinal);
        foreach (var (prefix, rawDepth) in rulesMap)
            rules[prefix] = (int)TremulaClient.ExpectLong(rawDepth, "cluster.topology.rules");

        var router = new ShardRouter(slotCount, defaultDepth, rules);

        var nodesMap = TremulaClient.ExpectMap(topology["nodes"], "cluster.topology.nodes");
        var nodes = new Dictionary<string, TremulaNodeInfo>(nodesMap.Count, StringComparer.Ordinal);
        foreach (var (id, rawNode) in nodesMap)
        {
            var m = TremulaClient.ExpectMap(rawNode, "cluster.topology.node");
            bool suspended = m.TryGetValue("suspended", out var sObj) && sObj is bool sb && sb;
            if (suspended) continue;

            var formats = m.TryGetValue("formats", out var fObj) && fObj is List<object?> fl && fl.Count >= 2
                ? ((int)TremulaClient.ExpectLong(fl[0], "formats"), (int)TremulaClient.ExpectLong(fl[1], "formats"))
                : (1, 1);

            nodes[id] = new TremulaNodeInfo(
                Id: id,
                Name: TremulaClient.ExpectString(m["name"], "node.name"),
                Host: TremulaClient.ExpectString(m["host"], "node.host"),
                Port: (int)TremulaClient.ExpectLong(m["port"], "node.port"),
                Leaving: m.TryGetValue("leaving", out var lv) && lv is bool lb && lb,
                Suspended: false,
                Since: m.TryGetValue("since", out var sn) && sn is long sl ? sl : 0,
                Journal: m.TryGetValue("journal", out var jn) && jn is bool jb && jb,
                Version: m.TryGetValue("version", out var vr) && vr is string vs ? vs : "",
                MinFormat: formats.Item1,
                MaxFormat: formats.Item2,
                TlsName: m.TryGetValue("tls_name", out var tn) ? tn as string : null);
        }

        var rawSlots = TremulaClient.ExpectList(topology["slots"], "cluster.topology.slots");
        var slots = new SlotPlacement[rawSlots.Count];
        for (int i = 0; i < rawSlots.Count; i++)
        {
            var sm = TremulaClient.ExpectMap(rawSlots[i], "cluster.topology.slot");
            string? primary = sm["primary"] as string;
            var copies = new List<string>();
            if (sm.TryGetValue("in_sync", out var inSyncObj) && inSyncObj is List<object?> inSyncList)
            {
                foreach (var item in inSyncList)
                {
                    if (item is string cid && nodes.ContainsKey(cid))
                        copies.Add(cid);
                }
            }
            if (primary is not null && nodes.ContainsKey(primary) && !copies.Contains(primary, StringComparer.Ordinal))
                copies.Add(primary);

            slots[i] = new SlotPlacement(primary, copies.ToArray());
        }

        lock (_topologyLock)
        {
            var cur = _snapshot;
            if (epoch < cur.Epoch || nodes.Count == 0)
                return;

            foreach (var failedId in _failedNodes.Keys.ToList())
            {
                if (!nodes.ContainsKey(failedId))
                    _failedNodes.TryRemove(failedId, out _);
            }

            long[]? preservedWritten = cur.WrittenMs.Length == slots.Length ? cur.WrittenMs : null;
            _snapshot = new TopologySnapshot(epoch, router, nodes, slots, preservedWritten);
        }

        _peers.KeepOnly(nodes.Keys);
    }

    private TremulaNodeInfo SelectTarget(TopologySnapshot snap, TremulaRequest request, int? slot, bool isWrite)
    {
        bool primaryOnly = isWrite ||
            (request.Opts is not null &&
             request.Opts.TryGetValue("consistency", out var cObj) &&
             string.Equals(cObj as string, "primary", StringComparison.Ordinal));

        long now = Environment.TickCount64;
        if (slot.HasValue && (uint)slot.Value < (uint)snap.Slots.Length)
        {
            var placement = snap.Slots[slot.Value];
            if (!primaryOnly && now - snap.LastWritten(slot.Value) < ReadYourWritesMs)
                primaryOnly = true;

            string? chosenId = primaryOnly
                ? placement.Primary
                : (placement.Copies.Length > 0 ? placement.Copies[Random.Shared.Next(placement.Copies.Length)] : null);

            if (chosenId is not null && snap.Nodes.TryGetValue(chosenId, out var node) && !ShouldAvoid(node.Id, now))
                return node;
        }

        if (snap.NodeList.Length == 0)
            throw new TremulaException("Cluster topology has no active nodes");

        if (_failedNodes.IsEmpty)
            return snap.NodeList[Random.Shared.Next(snap.NodeList.Length)];

        var healthy = snap.NodeList.Where(n => !ShouldAvoid(n.Id, now)).ToArray();
        var pool = healthy.Length > 0 ? healthy : snap.NodeList;
        return pool[Random.Shared.Next(pool.Length)];
    }

    private bool ShouldAvoid(string nodeId, long nowMs) =>
        _failedNodes.TryGetValue(nodeId, out long failedAt) && (nowMs - failedAt) < AvoidMs;

    private (TremulaRequest[] Identified, List<(WriteIds Pool, WriteId Id)> Taken) AttachWriteIds(
        IReadOnlyList<TremulaRequest> requests,
        int?[] slots)
    {
        var identified = new TremulaRequest[requests.Count];
        var taken = new List<(WriteIds, WriteId)>();
        for (int i = 0; i < requests.Count; i++)
        {
            var req = requests[i];
            if (!req.IsWrite || (req.Opts is not null && req.Opts.ContainsKey("write_id")))
            {
                identified[i] = req;
            }
            else
            {
                var pool = GetWriteIds(slots[i]);
                var id = pool.Take();
                taken.Add((pool, id));
                identified[i] = id.Attach(req);
            }
        }
        return (identified, taken);
    }

    private static void ReleaseWriteIds(List<(WriteIds Pool, WriteId Id)> taken)
    {
        foreach (var (pool, id) in taken)
            pool.Answered(id);
    }

    private WriteIds GetWriteIds(int? slot)
    {
        if (!slot.HasValue)
            return _nilWriteIds;
        return _slotWriteIds.GetOrAdd(slot.Value, s => new WriteIds($"{_runId}.{s}"));
    }

    private static int? SlotOf(TremulaRequest request, ShardRouter router)
    {
        if (request.Path is not null && !string.Equals(request.Op, "batch", StringComparison.Ordinal))
            return router.SlotForPath(request.Path);

        foreach (string path in EnumerateRequestPaths(request))
        {
            int? slot = router.SlotForPath(path);
            if (slot.HasValue)
                return slot;
        }
        return null;
    }

    private static IEnumerable<string> EnumerateRequestPaths(TremulaRequest request)
    {
        if (request.Path is not null)
            yield return request.Path;

        if (request.Opts is not null &&
            request.Opts.TryGetValue("sources", out var sourcesObj) &&
            sourcesObj is IList<object?> sources)
        {
            foreach (var s in sources)
            {
                if (s is string sp) yield return sp;
            }
        }

        if (!string.Equals(request.Op, "batch", StringComparison.Ordinal))
            yield break;

        if (request.Opts is not null &&
            request.Opts.TryGetValue("guards", out var guardsObj) &&
            guardsObj is IList<object?> guards)
        {
            foreach (var g in guards)
            {
                if (g is IDictionary<string, object?> gm &&
                    gm.TryGetValue("path", out var gp) &&
                    gp is string gps)
                {
                    yield return gps;
                }
            }
        }

        if (request.Value is IList<object?> ops)
        {
            foreach (var opObj in ops)
            {
                if (opObj is IList<object?> nested && nested.Count >= 2)
                {
                    if (nested[1] is string np) yield return np;
                    if (nested.Count >= 4 &&
                        nested[3] is IDictionary<string, object?> nOpts &&
                        nOpts.TryGetValue("sources", out var nSrc) &&
                        nSrc is IList<object?> nSrcList)
                    {
                        foreach (var s in nSrcList)
                        {
                            if (s is string sp) yield return sp;
                        }
                    }
                }
            }
        }
    }

    private static bool IsTemporaryError(Exception ex) =>
        IsTransientIoError(ex) || (ex is TremulaClientException ce && ce.Code == "TRYAGAIN");

    private static bool IsTransientIoError(Exception ex) =>
        ex is IOException or SocketException or ObjectDisposedException;

    private static void Shuffle<T>(List<T> list)
    {
        for (int i = list.Count - 1; i > 0; i--)
        {
            int j = Random.Shared.Next(i + 1);
            (list[i], list[j]) = (list[j], list[i]);
        }
    }
}
