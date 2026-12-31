namespace Tremula;

/// <summary>
/// All operations that <see cref="TremulaClient"/>, <see cref="TremulaClusterClient"/>, and what their
/// <c>WithIdentity</c> returns have in common.
/// </summary>
/// <remarks>
/// Each of them sends its request with <see cref="CallAsync(TremulaRequest, CancellationToken)"/>, so that a derived class
/// can add something to all of them.
/// </remarks>
public abstract class TremulaOperations
{
    private protected TremulaOperations()
    {
    }

    public abstract Task<object?> CallAsync(TremulaRequest request, CancellationToken ct = default);

    /// <summary>
    /// Sends several requests at once and returns their results in order.
    /// </summary>
    public abstract Task<List<object?>> PipelineAsync(IReadOnlyList<TremulaRequest> requests, CancellationToken ct = default);

    public Task<object?> CallAsync(
        string op,
        string? path = null,
        object? value = null,
        IDictionary<string, object?>? opts = null,
        CancellationToken ct = default) =>
        CallAsync(new TremulaRequest(op, path, value, opts), ct);

    public Task<object?> PingAsync(string? message = null, CancellationToken ct = default) =>
        CallAsync("ping", value: message, ct: ct);

    public async Task<Dictionary<string, object?>> HelloAsync(CancellationToken ct = default) =>
        ExpectMap(await CallAsync("hello", ct: ct).ConfigureAwait(false), "hello");

    public async Task<Dictionary<string, object?>> InfoAsync(CancellationToken ct = default) =>
        ExpectMap(await CallAsync("info", ct: ct).ConfigureAwait(false), "info");

    public async Task<Dictionary<string, object?>> MetricsAsync(CancellationToken ct = default) =>
        ExpectMap(await CallAsync("metrics", ct: ct).ConfigureAwait(false), "metrics");

    public async Task<long> DbSizeAsync(CancellationToken ct = default) =>
        ExpectLong(await CallAsync("dbsize", ct: ct).ConfigureAwait(false), "dbsize");

    public async Task<bool> FlushAsync(string? consistency = null, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("flush", opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "flush");

    public Task<bool> FlushAsync(CancellationToken ct) => FlushAsync(null, ct);

    public async Task<long> SaveAsync(bool all = false, CancellationToken ct = default)
    {
        var opts = all ? new Dictionary<string, object?> { ["all"] = true } : null;
        return ExpectLong(await CallAsync("save", opts: opts, ct: ct).ConfigureAwait(false), "save");
    }

    public async Task<long?> MemoryUsageAsync(string path, CancellationToken ct = default)
    {
        var res = await CallAsync("memory.usage", path, ct: ct).ConfigureAwait(false);
        return res is null ? null : ExpectLong(res, "memory.usage");
    }

    public async Task<Dictionary<string, object?>> MemoryStatsAsync(CancellationToken ct = default) =>
        ExpectMap(await CallAsync("memory.stats", ct: ct).ConfigureAwait(false), "memory.stats");

    public async Task<List<object?>> MemoryTopAsync(long limit = 10, CancellationToken ct = default) =>
        ExpectList(await CallAsync("memory.top", opts: new Dictionary<string, object?> { ["limit"] = limit }, ct: ct).ConfigureAwait(false), "memory.top");

    public async Task<bool> ShardSetDepthAsync(string prefix, int depth, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("shard.set_depth", prefix, (long)depth, ct: ct).ConfigureAwait(false), "shard.set_depth");

    public async Task<bool> ShardDelDepthAsync(string prefix, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("shard.del_depth", prefix, ct: ct).ConfigureAwait(false), "shard.del_depth");

    public async Task<Dictionary<string, object?>> ShardRulesAsync(CancellationToken ct = default) =>
        ExpectMap(await CallAsync("shard.rules", ct: ct).ConfigureAwait(false), "shard.rules");

    public async Task<Dictionary<string, object?>> ShardRouteAsync(string path, CancellationToken ct = default) =>
        ExpectMap(await CallAsync("shard.route", path, ct: ct).ConfigureAwait(false), "shard.route");

    public async Task<List<object?>> ShardStatsAsync(CancellationToken ct = default) =>
        ExpectList(await CallAsync("shard.stats", ct: ct).ConfigureAwait(false), "shard.stats");

    public async Task<Dictionary<string, object?>> ClusterTopologyAsync(CancellationToken ct = default) =>
        ExpectMap(await CallAsync("cluster.topology", ct: ct).ConfigureAwait(false), "cluster.topology");

    public async Task<Dictionary<string, object?>> ClusterDrainAsync(string? node = null, CancellationToken ct = default) =>
        ExpectMap(await CallAsync("cluster.drain", value: node, ct: ct).ConfigureAwait(false), "cluster.drain");

    public async Task<Dictionary<string, object?>> ClusterUpgradeAsync(CancellationToken ct = default) =>
        ExpectMap(await CallAsync("cluster.upgrade", ct: ct).ConfigureAwait(false), "cluster.upgrade");

    public Task<object?> GetAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        CallAsync("get", path, opts: BuildOpts(consistency: consistency), ct: ct);

    public async Task<T?> GetAsync<T>(string path, string? consistency = null, CancellationToken ct = default)
    {
        var raw = await GetAsync(path, consistency, ct).ConfigureAwait(false);
        return raw is null ? default : TremulaMapper.FromValue<T>(raw);
    }

    public async Task<Dictionary<string, object?>?> GetMetaAsync(string path, string? consistency = null, CancellationToken ct = default)
    {
        var res = await CallAsync("get_meta", path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false);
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
        return ExpectBool(await CallAsync("set", path, value, opts, ct).ConfigureAwait(false), "set");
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
        var opts = BuildOpts(ttlMs: ttlMs, ttlS: ttlS, expiresAt: expiresAt, consistency: consistency);
        return ExpectBool(await CallAsync("merge", path, value, opts, ct).ConfigureAwait(false), "merge");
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
        ExpectLong(await CallAsync("del", path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "del");

    public async Task<bool> ExistsAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("exists", path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "exists");

    public async Task<string> TypeAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectString(await CallAsync("type", path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "type");

    public async Task<List<string>> ChildrenAsync(string path = ".", string? consistency = null, CancellationToken ct = default)
    {
        var list = ExpectList(await CallAsync("children", path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "children");
        return list.Select(static x => ExpectString(x, "children")).ToList();
    }

    public async Task<long> IncrAsync(string path, long delta = 1, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("incr", path, delta == 1 ? null : delta, BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "incr");

    public async Task<long> DecrAsync(string path, long delta = 1, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("decr", path, delta == 1 ? null : delta, BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "decr");

    public async Task<double> IncrFloatAsync(string path, double delta, string? consistency = null, CancellationToken ct = default) =>
        ExpectDouble(await CallAsync("incr_float", path, delta, BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "incr_float");

    public async Task<bool> ToggleAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("toggle", path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "toggle");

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
        return ExpectBool(await CallAsync("expire", path, opts: opts, ct: ct).ConfigureAwait(false), "expire");
    }

    public async Task<bool> PersistAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("persist", path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "persist");

    public async Task<bool> TouchAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("touch", path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "touch");

    public async Task<long> PttlAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("pttl", path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "pttl");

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
        return ExpectMap(await CallAsync("batch", path, encodedOps, opts, ct).ConfigureAwait(false), "batch");
    }

    public async Task<Dictionary<string, object?>> LeaseAcquireAsync(string path, long ttlMs, string owner, string? consistency = null, CancellationToken ct = default) =>
        ExpectMap(await CallAsync("lease.acquire", path, owner, BuildOpts(ttlMs: ttlMs, consistency: consistency), ct).ConfigureAwait(false), "lease.acquire");

    public async Task<Dictionary<string, object?>> LeaseRenewAsync(string path, long fence, long ttlMs, string? consistency = null, CancellationToken ct = default) =>
        ExpectMap(await CallAsync("lease.renew", path, fence, BuildOpts(ttlMs: ttlMs, consistency: consistency), ct).ConfigureAwait(false), "lease.renew");

    public async Task<bool> LeaseReleaseAsync(string path, long fence, string? consistency = null, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("lease.release", path, fence, BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "lease.release");

    public async Task<long> ListPushAsync(string path, IEnumerable<object?> values, bool left = false, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency);
        if (left) (opts ??= new(StringComparer.Ordinal))["left"] = true;
        return ExpectLong(await CallAsync("list.push", path, values.ToList(), opts, ct).ConfigureAwait(false), "list.push");
    }

    public Task<object?> ListPopAsync(string path, bool left = false, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency);
        if (left) (opts ??= new(StringComparer.Ordinal))["left"] = true;
        return CallAsync("list.pop", path, opts: opts, ct: ct);
    }

    public async Task<List<object?>> ListRangeAsync(string path, long start = 0, long stop = -1, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["start"] = start;
        opts["stop"] = stop;
        return ExpectList(await CallAsync("list.range", path, opts: opts, ct: ct).ConfigureAwait(false), "list.range");
    }

    public async Task<long> ListLenAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("list.len", path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "list.len");

    public async Task<long> SetAddAsync(string path, IEnumerable<object?> members, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("set.add", path, members.ToList(), BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "set.add");

    public async Task<long> SetRemAsync(string path, IEnumerable<object?> members, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("set.rem", path, members.ToList(), BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "set.rem");

    public async Task<TremulaSet> SetMembersAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectSet(await CallAsync("set.members", path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "set.members");

    public async Task<bool> SetIsMemberAsync(string path, object? member, string? consistency = null, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("set.is_member", path, member, BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "set.is_member");

    public async Task<long> SetCardAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("set.card", path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "set.card");

    public Task<long> ZSetAddAsync(string path, object? member, double score, string? consistency = null, CancellationToken ct = default) =>
        ZSetAddAsync(path, [(member, score)], consistency, ct);

    public async Task<long> ZSetAddAsync(string path, IEnumerable<(object? Member, double Score)> entries, string? consistency = null, CancellationToken ct = default)
    {
        var pairs = entries.Select(static e => (object?)new List<object?> { e.Member, e.Score }).ToList();
        return ExpectLong(await CallAsync("zset.add", path, pairs, BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "zset.add");
    }

    public async Task<long> ZSetRemAsync(string path, IEnumerable<object?> members, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("zset.rem", path, members.ToList(), BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "zset.rem");

    public async Task<double?> ZSetScoreAsync(string path, object? member, string? consistency = null, CancellationToken ct = default)
    {
        var res = await CallAsync("zset.score", path, member, BuildOpts(consistency: consistency), ct).ConfigureAwait(false);
        return res is null ? null : ExpectDouble(res, "zset.score");
    }

    public async Task<long?> ZSetRankAsync(string path, object? member, bool reverse = false, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["reverse"] = reverse;
        var res = await CallAsync("zset.rank", path, member, opts, ct).ConfigureAwait(false);
        return res is null ? null : ExpectLong(res, "zset.rank");
    }

    public async Task<List<object?>> ZSetRangeAsync(string path, long start = 0, long stop = -1, bool reverse = false, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["start"] = start;
        opts["stop"] = stop;
        opts["reverse"] = reverse;
        return ExpectList(await CallAsync("zset.range", path, opts: opts, ct: ct).ConfigureAwait(false), "zset.range");
    }

    public async Task<List<object?>> ZSetRangeByScoreAsync(string path, double? min = null, double? max = null, long? limit = null, bool reverse = false, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (min.HasValue) opts["min"] = min.Value;
        if (max.HasValue) opts["max"] = max.Value;
        if (limit.HasValue) opts["limit"] = limit.Value;
        if (reverse) opts["reverse"] = true;
        return ExpectList(await CallAsync("zset.range_by_score", path, opts: opts.Count > 0 ? opts : null, ct: ct).ConfigureAwait(false), "zset.range_by_score");
    }

    public async Task<double> ZSetIncrAsync(string path, object? member, double delta, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["delta"] = delta;
        return ExpectDouble(await CallAsync("zset.incr", path, member, opts, ct).ConfigureAwait(false), "zset.incr");
    }

    public async Task<long> ZSetCardAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("zset.card", path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "zset.card");

    public async Task<List<object?>> ZSetPopMinAsync(string path, long count = 1, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["count"] = count;
        return ExpectList(await CallAsync("zset.pop_min", path, opts: opts, ct: ct).ConfigureAwait(false), "zset.pop_min");
    }

    public async Task<List<object?>> ZSetPopMaxAsync(string path, long count = 1, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["count"] = count;
        return ExpectList(await CallAsync("zset.pop_max", path, opts: opts, ct: ct).ConfigureAwait(false), "zset.pop_max");
    }

    public async Task<string> StreamAddAsync(string path, object? payload, long? maxLen = null, long? maxAgeMs = null, string? id = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (maxLen.HasValue) opts["max_len"] = maxLen.Value;
        if (maxAgeMs.HasValue) opts["max_age_ms"] = maxAgeMs.Value;
        if (id is not null) opts["id"] = id;
        return ExpectString(await CallAsync("stream.add", path, payload, opts.Count > 0 ? opts : null, ct).ConfigureAwait(false), "stream.add");
    }

    public async Task<List<object?>> StreamRangeAsync(string path, string start = "-", string stop = "+", long? count = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["start"] = start;
        opts["end"] = stop;
        if (count.HasValue) opts["count"] = count.Value;
        return ExpectList(await CallAsync("stream.range", path, opts: opts, ct: ct).ConfigureAwait(false), "stream.range");
    }

    public async Task<long> StreamLenAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("stream.len", path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "stream.len");

    public async Task<long> StreamTrimAsync(string path, long? maxLen = null, long? maxAgeMs = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (maxLen.HasValue) opts["max_len"] = maxLen.Value;
        if (maxAgeMs.HasValue) opts["max_age_ms"] = maxAgeMs.Value;
        return ExpectLong(await CallAsync("stream.trim", path, opts: opts.Count > 0 ? opts : null, ct: ct).ConfigureAwait(false), "stream.trim");
    }

    public async Task<bool> StreamGroupCreateAsync(string path, string group, string start = "$", bool mkstream = true, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["group"] = group;
        opts["start"] = start;
        if (!mkstream) opts["mkstream"] = false;
        return ExpectBool(await CallAsync("stream.group.create", path, opts: opts, ct: ct).ConfigureAwait(false), "stream.group.create");
    }

    public async Task<List<object?>> StreamGroupReadAsync(string path, string group, string consumer, long count = 10, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["group"] = group;
        opts["consumer"] = consumer;
        opts["count"] = count;
        return ExpectList(await CallAsync("stream.group.read", path, opts: opts, ct: ct).ConfigureAwait(false), "stream.group.read");
    }

    public async Task<long> StreamGroupAckAsync(string path, string group, IEnumerable<string> ids, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["group"] = group;
        return ExpectLong(await CallAsync("stream.group.ack", path, ids.Select(static x => (object?)x).ToList(), opts, ct).ConfigureAwait(false), "stream.group.ack");
    }

    public async Task<List<object?>> StreamGroupPendingAsync(string path, string group, string? consumer = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["group"] = group;
        if (consumer is not null) opts["consumer"] = consumer;
        return ExpectList(await CallAsync("stream.group.pending", path, opts: opts, ct: ct).ConfigureAwait(false), "stream.group.pending");
    }

    /// <summary>
    /// Adds an item, or each item of a collection: one of value types, such as <c>List&lt;long&gt;</c>, isn't an
    /// <c>IEnumerable&lt;object?&gt;</c>, and gets here. Text, bytes and maps are single items.
    /// </summary>
    public Task<long> BloomAddAsync(string path, object? item, long? capacity = null, double? errorRate = null, string? consistency = null, CancellationToken ct = default) =>
        BloomAddAsync(path, item is System.Collections.IEnumerable items and not (string or byte[] or System.Collections.IDictionary or IDictionary<string, object?> or IReadOnlyDictionary<string, object?>)
            ? items.Cast<object?>()
            : new[] { item }, capacity, errorRate, consistency, ct);

    public async Task<long> BloomAddAsync(string path, IEnumerable<object?> items, long? capacity = null, double? errorRate = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (capacity.HasValue) opts["capacity"] = capacity.Value;
        if (errorRate.HasValue) opts["error_rate"] = errorRate.Value;
        return ExpectLong(await CallAsync("bloom.add", path, items.ToList(), opts.Count > 0 ? opts : null, ct).ConfigureAwait(false), "bloom.add");
    }

    public async Task<bool> BloomExistsAsync(string path, object? item, string? consistency = null, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("bloom.exists", path, item, BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "bloom.exists");

    public async Task<Dictionary<string, object?>?> BloomInfoAsync(string path, string? consistency = null, CancellationToken ct = default)
    {
        var res = await CallAsync("bloom.info", path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false);
        return res is null ? null : ExpectMap(res, "bloom.info");
    }

    public async Task<bool> HllAddAsync(string path, IEnumerable<object?> items, string? consistency = null, CancellationToken ct = default) =>
        ExpectBool(await CallAsync("hll.add", path, items.ToList(), BuildOpts(consistency: consistency), ct).ConfigureAwait(false), "hll.add");

    public async Task<long> HllCountAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("hll.count", path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "hll.count");

    public async Task<long> HllMergeAsync(string path, IEnumerable<string> sources, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["sources"] = sources.Select(static s => (object?)s).ToList();
        return ExpectLong(await CallAsync("hll.merge", path, opts: opts, ct: ct).ConfigureAwait(false), "hll.merge");
    }

    public async Task<List<object?>> TsAddAsync(string path, double value, long? timestampMs = null, long? maxLen = null, long? maxAgeMs = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (timestampMs.HasValue) opts["timestamp_ms"] = timestampMs.Value;
        if (maxLen.HasValue) opts["max_len"] = maxLen.Value;
        if (maxAgeMs.HasValue) opts["max_age_ms"] = maxAgeMs.Value;
        return ExpectList(await CallAsync("ts.add", path, value, opts.Count > 0 ? opts : null, ct).ConfigureAwait(false), "ts.add");
    }

    public async Task<List<object?>> TsRangeAsync(string path, long? fromMs = null, long? toMs = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (fromMs.HasValue) opts["from_ms"] = fromMs.Value;
        if (toMs.HasValue) opts["to_ms"] = toMs.Value;
        return ExpectList(await CallAsync("ts.range", path, opts: opts.Count > 0 ? opts : null, ct: ct).ConfigureAwait(false), "ts.range");
    }

    public async Task<List<object?>?> TsLatestAsync(string path, string? consistency = null, CancellationToken ct = default)
    {
        var res = await CallAsync("ts.latest", path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false);
        return res is null ? null : ExpectList(res, "ts.latest");
    }

    public async Task<List<object?>> TsAggregateAsync(string path, string agg, long bucketMs, long? fromMs = null, long? toMs = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["agg"] = agg;
        opts["bucket_ms"] = bucketMs;
        if (fromMs.HasValue) opts["from_ms"] = fromMs.Value;
        if (toMs.HasValue) opts["to_ms"] = toMs.Value;
        return ExpectList(await CallAsync("ts.aggregate", path, opts: opts, ct: ct).ConfigureAwait(false), "ts.aggregate");
    }

    public async Task<long> TsLenAsync(string path, string? consistency = null, CancellationToken ct = default) =>
        ExpectLong(await CallAsync("ts.len", path, opts: BuildOpts(consistency: consistency), ct: ct).ConfigureAwait(false), "ts.len");

    public async Task<long> BitGetAsync(string path, long offset, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["offset"] = offset;
        return ExpectLong(await CallAsync("bit.get", path, opts: opts, ct: ct).ConfigureAwait(false), "bit.get");
    }

    public async Task<long> BitSetAsync(string path, long offset, long value, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["offset"] = offset;
        return ExpectLong(await CallAsync("bit.set", path, value, opts, ct).ConfigureAwait(false), "bit.set");
    }

    public async Task<long> BitCountAsync(string path, long? start = null, long? end = null, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        if (start.HasValue) opts["start"] = start.Value;
        if (end.HasValue) opts["end"] = end.Value;
        return ExpectLong(await CallAsync("bit.count", path, opts: opts.Count > 0 ? opts : null, ct: ct).ConfigureAwait(false), "bit.count");
    }

    public async Task<long> BitOpAsync(string path, string op, IEnumerable<string> sources, string? consistency = null, CancellationToken ct = default)
    {
        var opts = BuildOpts(consistency: consistency) ?? new Dictionary<string, object?>(StringComparer.Ordinal);
        opts["op"] = op;
        opts["sources"] = sources.Select(static s => (object?)s).ToList();
        return ExpectLong(await CallAsync("bit.op", path, opts: opts, ct: ct).ConfigureAwait(false), "bit.op");
    }

    public async Task<Dictionary<string, object?>> IndexCreateAsync(string name, string prefix, string field, CancellationToken ct = default) =>
        ExpectMap(await CallAsync("index.create", prefix, opts: new Dictionary<string, object?> { ["name"] = name, ["field"] = field }, ct: ct).ConfigureAwait(false), "index.create");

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

    // --- Objects ---

    /// <summary>
    /// Has an object do something (see <c>guides/OBJECTS.md</c> of the server). <paramref name="path"/> ends with the name of
    /// the method. Unless <paramref name="consistency"/> says something else, this waits until the effects are durable.
    /// </summary>
    /// <exception cref="TremulaClientException">
    /// With the code <c>REFUSED</c> if the method returned an error. Nothing has changed then.
    /// </exception>
    public Task<object?> CallMethodAsync(
        string path,
        IDictionary<string, object?>? arguments = null,
        string? consistency = null,
        CancellationToken ct = default) =>
        CallAsync("call", path, arguments, BuildOpts(consistency: consistency), ct);

    /// <summary>
    /// Asks the gates whether what is at <paramref name="path"/> already would be accepted. Changes nothing. The result
    /// describes up to <paramref name="examples"/> problems.
    /// </summary>
    public async Task<Dictionary<string, object?>> GateCheckAsync(string path = ".", int examples = 20, CancellationToken ct = default) =>
        ExpectMap(await CallAsync("gate.check", path, opts: new Dictionary<string, object?> { ["examples"] = (long)examples }, ct: ct).ConfigureAwait(false), "gate.check");

    // --- Plugins ---

    /// <summary>
    /// Uploads a component or its settings. Returns the hash that <see cref="PluginAttachAsync"/> needs.
    /// </summary>
    public async Task<string> PluginPutAsync(byte[] bytes, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(bytes);
        var res = ExpectMap(await CallAsync("plugin.put", value: bytes, ct: ct).ConfigureAwait(false), "plugin.put");
        return ExpectString(res.GetValueOrDefault("digest"), "plugin.put");
    }

    /// <summary>
    /// Attaches a component to the objects at <paramref name="pattern"/>, or replaces the one with the same pattern and name.
    /// <paramref name="component"/> and <paramref name="settings"/> are hashes from <see cref="PluginPutAsync"/>.
    /// Everything that isn't given stays as it is, also with a new component. Empty <paramref name="settings"/> remove them.
    /// </summary>
    /// <remarks>
    /// Returns once all nodes use it, which can take more than 30 seconds. If it validates changes, everything that is there
    /// already is checked first. See <c>guides/GATES.md</c> of the server for what the result has.
    /// </remarks>
    /// <param name="report">Whether it only counts what it would refuse, instead of refusing it.</param>
    /// <param name="instructions">How many instructions a call may take.</param>
    /// <param name="isolated">Whether each call gets a memory of its own.</param>
    /// <param name="force">Attaches it even if it refuses what is there already.</param>
    /// <exception cref="TremulaClientException">
    /// With the code <c>INVALIDDATA</c> if any of what is there is refused. Nothing has changed then.
    /// </exception>
    public async Task<Dictionary<string, object?>> PluginAttachAsync(
        string pattern,
        string name,
        string? component = null,
        string? settings = null,
        bool? report = null,
        long? instructions = null,
        bool? isolated = null,
        bool force = false,
        CancellationToken ct = default)
    {
        var opts = PluginOpts(pattern, name);
        if (component is not null) opts["component"] = component;
        if (settings is not null) opts["settings"] = settings;
        if (report.HasValue) opts["mode"] = report.Value ? "report" : "enforce";
        if (instructions.HasValue) opts["instructions"] = instructions.Value;
        if (isolated.HasValue) opts["isolated"] = isolated.Value;
        if (force) opts["force"] = true;
        return ExpectMap(await CallAsync("plugin.attach", opts: opts, ct: ct).ConfigureAwait(false), "plugin.attach");
    }

    /// <summary>
    /// Goes back to the version of a plugin that was there before. Doing it twice leads back, so the cluster client doesn't
    /// repeat this by itself after a lost connection. <see cref="PluginListAsync"/> tells whether it has happened.
    /// </summary>
    public async Task<Dictionary<string, object?>> PluginRollBackAsync(string pattern, string name, bool force = false, CancellationToken ct = default)
    {
        var opts = PluginOpts(pattern, name);
        opts["former"] = true;
        if (force) opts["force"] = true;
        return ExpectMap(await CallAsync("plugin.attach", opts: opts, ct: ct).ConfigureAwait(false), "plugin.attach");
    }

    public async Task<Dictionary<string, object?>> PluginDetachAsync(string pattern, string name, CancellationToken ct = default) =>
        ExpectMap(await CallAsync("plugin.detach", opts: PluginOpts(pattern, name), ct: ct).ConfigureAwait(false), "plugin.detach");

    /// <summary>
    /// What is attached, and which nodes can use it.
    /// </summary>
    public async Task<Dictionary<string, object?>> PluginListAsync(CancellationToken ct = default) =>
        ExpectMap(await CallAsync("plugin.list", ct: ct).ConfigureAwait(false), "plugin.list");

    /// <summary>
    /// Deletes components and settings that aren't attached, and weren't until the last change. Returns their hashes.
    /// </summary>
    public async Task<List<string>> PluginPruneAsync(CancellationToken ct = default)
    {
        var res = ExpectMap(await CallAsync("plugin.prune", ct: ct).ConfigureAwait(false), "plugin.prune");
        return ExpectList(res.GetValueOrDefault("deleted"), "plugin.prune").Select(static x => ExpectString(x, "plugin.prune")).ToList();
    }

    private static Dictionary<string, object?> PluginOpts(string pattern, string name)
    {
        ArgumentNullException.ThrowIfNull(pattern);
        ArgumentNullException.ThrowIfNull(name);
        return new Dictionary<string, object?>(StringComparer.Ordinal) { ["pattern"] = pattern, ["name"] = name };
    }

    // --- Internals ---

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
