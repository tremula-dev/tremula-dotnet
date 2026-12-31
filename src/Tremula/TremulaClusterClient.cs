using System.Collections.Concurrent;
using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.ExceptionServices;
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
public sealed class TremulaClusterClient : TremulaOperations, IAsyncDisposable, IDisposable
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
        private volatile bool _closed;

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
                    ThrowIfClosed();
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
            ThrowIfClosed();
            var client = await TremulaClient.ConnectAsync(
                host: node.Host,
                port: node.Port,
                token: _token,
                useTls: _useTls,
                tlsName: node.TlsName ?? node.Host,
                customCaCertificates: _customCa,
                certificateValidationCallback: _certCallback,
                connectTimeout: TimeSpan.FromSeconds(5)).ConfigureAwait(false);
            if (_closed)
            {
                client.Dispose();
                ThrowIfClosed();
            }
            return client;
        }

        private void ThrowIfClosed()
        {
            if (_closed)
                throw new NotSentException("Cluster client is closed");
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
                _closed = true;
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
    /// This client on behalf of somebody who uses the application. See <see cref="TremulaClient.WithIdentity"/>.
    /// </summary>
    public IdentifiedClusterClient WithIdentity(object identity) => new(this, identity);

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

    public override async Task<object?> CallAsync(TremulaRequest request, CancellationToken ct = default)
    {
        if (request.IsWrite)
            return await ExecuteWriteAsync(request, ct).ConfigureAwait(false);

        int attempts = 0;
        bool isSent = false;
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
            catch (Exception ex) when (IsTemporaryError(ex))
            {
                isSent |= ex is not NotSentException;
                if (attempts >= ReadAttempts || _closed || !CanRepeat(request, ex))
                {
                    ThrowIfSentBefore(ex, isSent);
                    throw;
                }
            }

            await TryElsewhereAsync(attempts, ct).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Routes a batch of requests to the appropriate slot owners concurrently, preserving
    /// per-slot ordering and automatically retrying temporary failures with idempotent <c>write_id</c>s.
    /// </summary>
    public override async Task<List<object?>> PipelineAsync(IReadOnlyList<TremulaRequest> requests, CancellationToken ct = default)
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
            Exception? finalError = null;
            // What the server has answered to a request that changes plugins, and that isn't repeated.
            Exception? refused = null;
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

                (var failed, var tempError, finalError, var newlyRefused, bool isSent) = await RunGroupsAsync(curSnap, identified, curSlots, remaining, results, ct).ConfigureAwait(false);
                remaining = failed;
                refused ??= newlyRefused;
                if (finalError is null && tempError is not null)
                {
                    ThrowIfSentBefore(tempError, isSent);
                    throw tempError;
                }
            }, ct).ConfigureAwait(false);

            // Thrown here because it can look temporary, but must not be repeated.
            if ((finalError ?? refused) is { } error)
                ExceptionDispatchInfo.Throw(error);
            return results;
        }
        finally
        {
            ReleaseWriteIds(taken);
        }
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

    private async Task<(List<int> Failed, Exception? TempError, Exception? FinalError, Exception? Refused, bool IsSent)> RunGroupsAsync(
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
        Exception? refused = null;
        bool isSent = false;

        var tasks = groups.Select(async kv => (
            Indices: kv.Value,
            Outcomes: await RunGroupAsync(kv.Key, kv.Value.Select(idx => requests[idx]).ToList(), ct).ConfigureAwait(false))).ToArray();

        foreach (var (group, outcomes) in await Task.WhenAll(tasks).ConfigureAwait(false))
        {
            var first = FirstError(outcomes);
            var groupFinal = first is not null && !IsTemporaryError(first) ? first : null;
            Exception? groupTemporary = null;
            var toRepeat = new List<int>();
            for (int i = 0; i < group.Count; i++)
            {
                var (value, error) = outcomes[i];
                results[group[i]] = value;
                if (ChangesPlugins(requests[group[i]]) && error is not NotSentException)
                {
                    if (error is TremulaClientException)
                        refused ??= error; // That is its answer, but the others can go on.
                    else
                        groupFinal ??= error;
                    continue;
                }
                // What was answered is repeated, too, so that the order within a slot stays the same.
                toRepeat.Add(group[i]);
                groupTemporary ??= error;
            }

            isSent |= outcomes.Exists(outcome => outcome.Error is not NotSentException);
            if (groupFinal is not null)
            {
                finalError ??= groupFinal;
            }
            else if (groupTemporary is not null)
            {
                temporary = groupTemporary;
                failed.AddRange(toRepeat);
            }
        }

        long now = Environment.TickCount64;
        foreach (int idx in indices)
        {
            if (requests[idx].IsWrite && slots[idx].HasValue)
                snap.MarkWritten(slots[idx]!.Value, now);
        }

        failed.Sort();
        return (failed, temporary, finalError, refused, isSent);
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
        TremulaNodeInfo? pluginTarget = null;
        var groups = new Dictionary<TremulaNodeInfo, List<int>>();

        foreach (int idx in indices)
        {
            int? slot = slots[idx];
            TremulaNodeInfo node;
            if (requests[idx].Op.StartsWith("plugin.", StringComparison.Ordinal))
            {
                // One can depend on another, so that they have to be done in their order.
                pluginTarget ??= SelectTarget(snap, requests[idx], slot, isWrite: false);
                node = pluginTarget;
            }
            else if (slot.HasValue && writtenSlots.Contains(slot.Value))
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

    private async Task<List<TremulaClient.Outcome>> RunGroupAsync(
        TremulaNodeInfo node,
        List<TremulaRequest> batch,
        CancellationToken ct)
    {
        try
        {
            var outcomes = await SendToAsync(node, c => c.PipelineOutcomesAsync(batch, ct), ct).ConfigureAwait(false);
            if (FirstError(outcomes) is { } error && IsTransientIoError(error))
                _failedNodes[node.Id] = Environment.TickCount64;
            return outcomes;
        }
        catch (Exception ex)
        {
            return Enumerable.Repeat(new TremulaClient.Outcome(null, ex), batch.Count).ToList();
        }
    }

    private static Exception? FirstError(List<TremulaClient.Outcome> outcomes) =>
        outcomes.Find(outcome => outcome.Error is not null).Error;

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

    /// <summary>
    /// A <see cref="NotSentException"/> only gets out if certainly nothing was sent, not even by another attempt or to another
    /// node.
    /// </summary>
    private static void ThrowIfSentBefore(Exception error, bool isSent)
    {
        if (isSent && error is NotSentException)
            throw new IOException($"Something may have been sent before: {error.Message}", error);
    }

    private async Task RepeatUntilDoneAsync(Func<Task> action, CancellationToken ct)
    {
        long? deadline = _writeTimeout.HasValue
            ? Environment.TickCount64 + (long)_writeTimeout.Value.TotalMilliseconds
            : null;
        int attempts = 0;
        bool isSent = false;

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
                isSent |= ex is not NotSentException;
                if (_closed || ct.IsCancellationRequested || (deadline.HasValue && Environment.TickCount64 > deadline.Value))
                {
                    ThrowIfSentBefore(ex, isSent);
                    throw;
                }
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

    /// <summary>
    /// Rolling back a plugin twice leads back to where it was, so it must not be sent again if it may have been sent. After
    /// <c>TRYAGAIN</c>, it isn't known either whether it has happened.
    /// </summary>
    private static bool CanRepeat(TremulaRequest request, Exception error) =>
        error is NotSentException || !RollsBack(request);

    /// <summary>
    /// In a pipeline, these are never repeated if they may have been sent: another change of the same plugin can follow, which
    /// an earlier one must not undo.
    /// </summary>
    private static bool ChangesPlugins(TremulaRequest request) =>
        request.Op is "plugin.attach" or "plugin.detach" or "plugin.prune";

    private static bool RollsBack(TremulaRequest request) =>
        request.Op == "plugin.attach" &&
        request.Opts is not null &&
        request.Opts.TryGetValue("former", out var former) &&
        former is true;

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
