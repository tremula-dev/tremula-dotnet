using System.Security.Cryptography;

namespace Tremula;

/// <summary>
/// Idempotency token <c>[session, number, oldest]</c> attached to cluster writes
/// so retries after failover or transient errors are never applied twice.
/// </summary>
public readonly record struct WriteId(string Session, long Number, long Oldest)
{
    public const int MaxSessionBytes = 64;

    public List<object?> ToValue() => [Session, Number, Oldest];

    public TremulaRequest Attach(TremulaRequest request) => request.WithWriteId(this);
}

/// <summary>
/// Thread-safe per-slot sequence generator tracking the lowest unanswered write number.
/// </summary>
public sealed class WriteIds
{
    private readonly object _lock = new();
    private readonly SortedSet<long> _unanswered = [];
    private long _number;

    public string Session { get; }

    public WriteIds(string? session = null)
    {
        Session = string.IsNullOrEmpty(session)
            ? Convert.ToHexString(RandomNumberGenerator.GetBytes(8)).ToLowerInvariant()
            : session;
    }

    public WriteId Take()
    {
        lock (_lock)
        {
            long num = ++_number;
            _unanswered.Add(num);
            return new WriteId(Session, num, _unanswered.Min);
        }
    }

    public void Answered(WriteId id)
    {
        lock (_lock)
        {
            _unanswered.Remove(id.Number);
        }
    }
}
