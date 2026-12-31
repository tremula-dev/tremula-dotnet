namespace Tremula;

/// <summary>
/// Base exception for all Tremula client and protocol errors.
/// </summary>
public class TremulaException : Exception
{
    public TremulaException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}

/// <summary>
/// Error returned by the Tremula server for a command.
/// </summary>
public class TremulaClientException : TremulaException
{
    public string Code { get; }
    public string Detail { get; }

    public TremulaClientException(string code, string detail, Exception? innerException = null)
        : base($"{code}: {detail}", innerException)
    {
        Code = code;
        Detail = detail;
    }

    public static TremulaClientException FromCode(string code, string detail) => code switch
    {
        "WRONGTYPE" => new WrongTypeException(detail),
        "INVALIDPATH" => new InvalidPathException(detail),
        "OOM" => new TremulaOutOfMemoryException(detail),
        _ => new TremulaClientException(code, detail),
    };
}

/// <summary>
/// Raised when an operation targets a value of an incompatible type (<c>WRONGTYPE</c>).
/// </summary>
public sealed class WrongTypeException : TremulaClientException
{
    public WrongTypeException(string detail)
        : base("WRONGTYPE", detail)
    {
    }
}

/// <summary>
/// Raised when a path expression is malformed or disallowed for an operation (<c>INVALIDPATH</c>).
/// </summary>
public sealed class InvalidPathException : TremulaClientException
{
    public InvalidPathException(string detail)
        : base("INVALIDPATH", detail)
    {
    }
}

/// <summary>
/// Raised when the Tremula server hits its memory limit (<c>OOM</c>).
/// Named <see cref="TremulaOutOfMemoryException"/> to avoid colliding with <see cref="System.OutOfMemoryException"/>.
/// </summary>
public sealed class TremulaOutOfMemoryException : TremulaClientException
{
    public TremulaOutOfMemoryException(string detail)
        : base("OOM", detail)
    {
    }
}

/// <summary>
/// Raised on wire framing, CBOR encoding/decoding, or protocol violations.
/// </summary>
public sealed class TremulaProtocolException : TremulaException
{
    public TremulaProtocolException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}

/// <summary>
/// Raised when mapping between .NET objects and Tremula CBOR values fails.
/// </summary>
public sealed class TremulaMappingException : TremulaException
{
    public TremulaMappingException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}

/// <summary>
/// Raised if a request could not be sent because the connection was already closed,
/// guaranteeing it had no effect on the server.
/// </summary>
public sealed class NotSentException : IOException
{
    public NotSentException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}
