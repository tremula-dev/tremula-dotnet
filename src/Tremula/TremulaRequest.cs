namespace Tremula;

/// <summary>
/// A Tremula command request encoded on the wire as the CBOR array <c>[op, path?, value?, opts?]</c>
/// with trailing null elements omitted.
/// </summary>
public sealed class TremulaRequest
{
    private static readonly HashSet<string> WriteOps = new(StringComparer.Ordinal)
    {
        "set", "merge", "del", "incr", "decr", "incr_float", "toggle",
        "expire", "persist", "touch", "batch", "flush",
        "lease.acquire", "lease.renew", "lease.release",
        "list.push", "list.pop",
        "set.add", "set.rem",
        "zset.add", "zset.rem", "zset.incr", "zset.pop_min", "zset.pop_max",
        "stream.add", "stream.trim", "stream.group.create", "stream.group.read", "stream.group.ack",
        "bloom.add", "hll.add", "hll.merge", "ts.add", "bit.set", "bit.op",
        "call",
    };

    public string Op { get; }
    public string? Path { get; }
    public byte[]? PlanBytes { get; }
    public object? Value { get; }
    public IDictionary<string, object?>? Opts { get; }

    public TremulaRequest(
        string op,
        string? path = null,
        object? value = null,
        IDictionary<string, object?>? opts = null,
        byte[]? planBytes = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(op);
        Op = op;
        Path = path;
        PlanBytes = planBytes;
        Value = value;
        Opts = opts is { Count: > 0 } ? opts : null;
    }

    public bool HasPath => Path is not null || PlanBytes is not null;

    public int Arity
    {
        get
        {
            if (Opts is not null) return 4;
            if (Value is not null) return 3;
            return HasPath ? 2 : 1;
        }
    }

    public bool IsWrite => WriteOps.Contains(Op);

    public static bool IsWriteOp(string op) => WriteOps.Contains(op);

    /// <summary>
    /// Converts this request into a plain list <c>[op, path?, value?, opts?]</c> for nesting inside a <c>batch</c>.
    /// </summary>
    public List<object?> ToValue()
    {
        int arity = Arity;
        var list = new List<object?>(arity) { Op };
        if (arity > 1) list.Add((object?)PlanBytes ?? Path);
        if (arity > 2) list.Add(Value);
        if (arity > 3) list.Add(Opts);
        return list;
    }

    public byte[] EncodePayload()
    {
        using var ms = new MemoryStream(64);
        EncodePayload(ms);
        return ms.ToArray();
    }

    public void EncodePayload(Stream output)
    {
        int arity = Arity;
        Cbor.WriteHead(output, 4, (ulong)arity); // MajorArray
        Cbor.WriteText(output, Op);
        if (arity > 1)
        {
            if (PlanBytes is not null)
                Cbor.WriteBytes(output, PlanBytes);
            else
                Cbor.WriteValue(output, Path);
        }
        if (arity > 2)
            Cbor.WriteValue(output, Value);
        if (arity > 3)
            Cbor.WriteValue(output, Opts);
    }

    public TremulaRequest WithWriteId(WriteId writeId) => WithOption("write_id", writeId.ToValue());

    /// <summary>
    /// The same request with this option, whatever value it had before.
    /// </summary>
    internal TremulaRequest WithOption(string name, object? value)
    {
        var merged = Opts is not null
            ? new Dictionary<string, object?>(Opts, StringComparer.Ordinal)
            : new Dictionary<string, object?>(1, StringComparer.Ordinal);
        merged[name] = value;
        return new TremulaRequest(Op, Path, Value, merged, PlanBytes);
    }
}
