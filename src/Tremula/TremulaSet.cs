using System.Collections;

namespace Tremula;

/// <summary>
/// Value-based equality comparer for Tremula CBOR values (primitives, <see cref="byte"/>[],
/// lists, dictionaries, <see cref="TremulaSet"/>, and <see cref="DateTimeOffset"/>).
/// </summary>
public sealed class TremulaValueComparer : IEqualityComparer<object?>
{
    public static TremulaValueComparer Instance { get; } = new();

    private TremulaValueComparer()
    {
    }

    public new bool Equals(object? x, object? y)
    {
        if (ReferenceEquals(x, y)) return true;
        if (x is null || y is null) return false;

        if (x is byte[] bx && y is byte[] by)
            return bx.AsSpan().SequenceEqual(by);

        if (x is TremulaSet sx && y is TremulaSet sy)
            return sx.Equals(sy);

        if (x is IDictionary<string, object?> dx && y is IDictionary<string, object?> dy)
        {
            if (dx.Count != dy.Count) return false;
            foreach (var (k, vx) in dx)
            {
                if (!dy.TryGetValue(k, out var vy) || !Equals(vx, vy))
                    return false;
            }
            return true;
        }

        if (x is IList<object?> lx && y is IList<object?> ly)
        {
            if (lx.Count != ly.Count) return false;
            for (int i = 0; i < lx.Count; i++)
            {
                if (!Equals(lx[i], ly[i])) return false;
            }
            return true;
        }

        if (x is DateTimeOffset tx && y is DateTimeOffset ty)
            return tx.UtcTicks == ty.UtcTicks;

        return x.Equals(y);
    }

    public int GetHashCode(object? obj)
    {
        if (obj is null) return 0;

        if (obj is byte[] bytes)
        {
            var hc = new HashCode();
            hc.AddBytes(bytes);
            return hc.ToHashCode();
        }

        if (obj is TremulaSet set)
            return set.GetHashCode();

        if (obj is IList<object?> list)
        {
            var hc = new HashCode();
            foreach (var item in list) hc.Add(GetHashCode(item));
            return hc.ToHashCode();
        }

        if (obj is IDictionary<string, object?> dict)
        {
            int hash = 0;
            foreach (var (k, v) in dict)
                hash ^= HashCode.Combine(k, GetHashCode(v));
            return hash;
        }

        if (obj is DateTimeOffset dt)
            return dt.UtcTicks.GetHashCode();

        return obj.GetHashCode();
    }
}

/// <summary>
/// Represents a CBOR Tag 258 mathematical set while preserving insertion order for deterministic encoding.
/// </summary>
public sealed class TremulaSet : IReadOnlyCollection<object?>, IEquatable<TremulaSet>
{
    private readonly List<object?> _items = [];
    private readonly HashSet<object?> _lookup = new(TremulaValueComparer.Instance);

    public TremulaSet()
    {
    }

    public TremulaSet(IEnumerable<object?> items)
    {
        foreach (var item in items)
            Add(item);
    }

    public TremulaSet(params object?[] items)
        : this((IEnumerable<object?>)items)
    {
    }

    public int Count => _items.Count;

    public bool Add(object? item)
    {
        if (_lookup.Add(item))
        {
            _items.Add(item);
            return true;
        }
        return false;
    }

    public bool Remove(object? item)
    {
        if (!_lookup.Remove(item))
            return false;

        for (int i = 0; i < _items.Count; i++)
        {
            if (TremulaValueComparer.Instance.Equals(_items[i], item))
            {
                _items.RemoveAt(i);
                return true;
            }
        }
        return false;
    }

    public bool Contains(object? item) => _lookup.Contains(item);

    public List<object?> ToList() => [.. _items];

    public HashSet<object?> ToHashSet() => new(_items, TremulaValueComparer.Instance);

    public IEnumerator<object?> GetEnumerator() => _items.GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    public bool Equals(TremulaSet? other)
    {
        if (other is null) return false;
        if (ReferenceEquals(this, other)) return true;
        if (Count != other.Count) return false;
        foreach (var item in _items)
        {
            if (!other._lookup.Contains(item))
                return false;
        }
        return true;
    }

    public override bool Equals(object? obj) => obj is TremulaSet other && Equals(other);

    public override int GetHashCode()
    {
        int hash = 0;
        foreach (var item in _items)
            hash ^= TremulaValueComparer.Instance.GetHashCode(item);
        return hash;
    }
}
