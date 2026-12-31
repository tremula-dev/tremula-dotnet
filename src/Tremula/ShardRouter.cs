using System.Text;

namespace Tremula;

/// <summary>
/// Routing decision for a Tremula path: either a single slot with its ownership root key,
/// or scatter (<see cref="Slot"/> is <c>null</c>).
/// </summary>
public readonly record struct RouteResult(int? Slot, string? OwnerKey)
{
    public static RouteResult Scatter => new(null, null);

    public bool IsSingleShard => Slot.HasValue;
}

/// <summary>
/// Routes Tremula path expressions to cluster slots using 64-bit FNV-1a hashing
/// and configurable namespace shard depth rules.
/// </summary>
public sealed class ShardRouter
{
    public const int DefaultSlotCount = 256;

    private const ulong FnvOffsetBasis = 14695981039346656037UL; // 0xcbf29ce484222325
    private const ulong FnvPrime = 1099511628211UL;              // 0x100000001b3

    private readonly object _lock = new();
    private readonly Dictionary<string, (string[] Keys, int Depth)> _rules = new(StringComparer.Ordinal);
    private volatile (string[] Keys, int Depth)[] _snapshot = [];

    public int SlotCount { get; }
    public int DefaultDepth { get; }

    public ShardRouter(int slotCount = DefaultSlotCount, int defaultDepth = 1, IDictionary<string, int>? rules = null)
    {
        if (slotCount < 1) throw new ArgumentOutOfRangeException(nameof(slotCount), "slotCount must be >= 1");
        if (defaultDepth < 1) throw new ArgumentOutOfRangeException(nameof(defaultDepth), "defaultDepth must be >= 1");

        SlotCount = slotCount;
        DefaultDepth = defaultDepth;

        if (rules is not null)
        {
            foreach (var (prefix, depth) in rules)
                SetDepth(prefix, depth);
        }
    }

    public void SetDepth(string prefix, int depth)
    {
        if (depth < 1) throw new ArgumentOutOfRangeException(nameof(depth), "Shard depth must be >= 1");
        var keys = ExtractLeadingKeys(prefix);
        if (keys.Count == 0 || string.Join('.', keys) != prefix)
            throw new InvalidPathException($"Shard rule prefix must consist of simple key segments: '{prefix}'");
        if (depth < keys.Count)
            throw new ArgumentException($"Shard depth ({depth}) cannot be smaller than prefix length ({keys.Count})", nameof(depth));

        lock (_lock)
        {
            _rules[prefix] = (keys.ToArray(), depth);
            RebuildSnapshotLocked();
        }
    }

    public bool RemoveDepth(string prefix)
    {
        lock (_lock)
        {
            if (!_rules.Remove(prefix)) return false;
            RebuildSnapshotLocked();
            return true;
        }
    }

    public Dictionary<string, int> GetRules()
    {
        lock (_lock)
        {
            var result = new Dictionary<string, int>(_rules.Count, StringComparer.Ordinal);
            foreach (var (k, v) in _rules)
                result[k] = v.Depth;
            return result;
        }
    }

    public int? SlotForPath(string path) => Route(path).Slot;

    public RouteResult Route(string path)
    {
        if (string.IsNullOrEmpty(path) || path == ".")
            return RouteResult.Scatter;

        var leading = ExtractLeadingKeys(path);
        if (leading.Count == 0)
            return RouteResult.Scatter;

        int targetDepth = DepthFor(leading);
        if (leading.Count < targetDepth)
            return RouteResult.Scatter;

        ulong hash = FnvOffsetBasis;
        Span<byte> stackBuf = stackalloc byte[128];
        for (int i = 0; i < targetDepth; i++)
        {
            if (i > 0)
            {
                unchecked
                {
                    hash ^= 0UL;
                    hash *= FnvPrime;
                }
            }

            string seg = leading[i];
            int byteCount = Encoding.UTF8.GetByteCount(seg);
            Span<byte> bytes = byteCount <= stackBuf.Length ? stackBuf[..byteCount] : new byte[byteCount];
            Encoding.UTF8.GetBytes(seg.AsSpan(), bytes);
            for (int b = 0; b < bytes.Length; b++)
            {
                unchecked
                {
                    hash ^= bytes[b];
                    hash *= FnvPrime;
                }
            }
        }

        int slot = (int)(hash % (ulong)SlotCount);
        string ownerKey = targetDepth == 1 ? leading[0] : string.Join('.', leading.Take(targetDepth));
        return new RouteResult(slot, ownerKey);
    }

    public static List<string> ExtractLeadingKeys(string path)
    {
        var keys = new List<string>();
        if (string.IsNullOrEmpty(path) || path == ".")
            return keys;

        int i = 0;
        int len = path.Length;
        while (i < len)
        {
            int start = i;
            while (i < len && IsSimpleKeyChar(path[i]))
                i++;

            if (i == start)
                break;

            keys.Add(path.Substring(start, i - start));

            if (i >= len)
                break;

            if (path[i] == '.')
            {
                // Stop before recursive descent ".." or trailing dot
                if (i + 1 >= len || path[i + 1] == '.')
                    break;
                i++; // advance past single '.'
            }
            else
            {
                // Stop before '[', '*', '?', etc.
                break;
            }
        }

        return keys;
    }

    private int DepthFor(List<string> leading)
    {
        var snap = _snapshot;
        for (int i = 0; i < snap.Length; i++)
        {
            var (prefixKeys, depth) = snap[i];
            if (prefixKeys.Length > leading.Count)
                continue;

            bool match = true;
            for (int j = 0; j < prefixKeys.Length; j++)
            {
                if (!string.Equals(leading[j], prefixKeys[j], StringComparison.Ordinal))
                {
                    match = false;
                    break;
                }
            }

            if (match)
                return depth;
        }
        return DefaultDepth;
    }

    private void RebuildSnapshotLocked()
    {
        var arr = _rules.Values.ToArray();
        Array.Sort(arr, static (a, b) => b.Keys.Length.CompareTo(a.Keys.Length));
        _snapshot = arr;
    }

    private static bool IsSimpleKeyChar(char c) =>
        c is (>= 'A' and <= 'Z') or (>= 'a' and <= 'z') or (>= '0' and <= '9') or '_' or '-';
}
