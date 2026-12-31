using System.Buffers.Binary;

namespace Tremula;

/// <summary>
/// Wire frame types defined by Tremula wire protocol v1.
/// </summary>
public enum FrameType : byte
{
    Request = 1,
    Response = 2,
    Error = 3,
    Push = 4,
}

/// <summary>
/// Wire frame flags.
/// </summary>
[Flags]
public enum FrameFlags : byte
{
    None = 0x00,
    NoReply = 0x01,
    Forwarded = 0x04,
    EndOfStream = 0x08,
}

/// <summary>
/// An 8-byte big-endian framed message carrying a CBOR payload.
/// </summary>
public readonly struct Frame
{
    public const byte ProtocolVersion = 1;
    public const int HeaderSize = 8;
    public const int MaxPayloadBytes = 67_108_864; // 64 MiB
    public const ushort ConnectionId = 0;

    public FrameType Type { get; }
    public FrameFlags Flags { get; }
    public ushort Id { get; }
    public byte[] Payload { get; }

    public Frame(FrameType type, FrameFlags flags, ushort id, byte[] payload)
    {
        ValidateHeader(type, flags, id, payload.Length);
        Type = type;
        Flags = flags;
        Id = id;
        Payload = payload;
    }

    public byte[] Encode()
    {
        var result = new byte[HeaderSize + Payload.Length];
        WriteHeader(result.AsSpan(0, HeaderSize), Type, Flags, Id, Payload.Length);
        Buffer.BlockCopy(Payload, 0, result, HeaderSize, Payload.Length);
        return result;
    }

    public static void WriteFrame(Stream output, FrameType type, FrameFlags flags, ushort id, ReadOnlySpan<byte> payload)
    {
        ValidateHeader(type, flags, id, payload.Length);
        Span<byte> header = stackalloc byte[HeaderSize];
        WriteHeader(header, type, flags, id, payload.Length);
        output.Write(header);
        if (!payload.IsEmpty)
            output.Write(payload);
    }

    public static Frame Decode(ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length < HeaderSize)
            throw new TremulaProtocolException($"Frame too short: expected at least {HeaderSize} bytes, got {bytes.Length}");

        ParseHeader(bytes[..HeaderSize], out var type, out var flags, out var id, out var payloadLen);
        if (bytes.Length != HeaderSize + payloadLen)
            throw new TremulaProtocolException($"Frame length mismatch: header declares {payloadLen} payload bytes, got {bytes.Length - HeaderSize}");

        return new Frame(type, flags, id, bytes.Slice(HeaderSize, payloadLen).ToArray());
    }

    public static async ValueTask<Frame> ReadAsync(Stream stream, CancellationToken ct = default)
    {
        var header = new byte[HeaderSize];
        await ReadExactAsync(stream, header, ct).ConfigureAwait(false);
        ParseHeader(header, out var type, out var flags, out var id, out var payloadLen);

        var payload = payloadLen == 0 ? Array.Empty<byte>() : new byte[payloadLen];
        if (payloadLen > 0)
            await ReadExactAsync(stream, payload, ct).ConfigureAwait(false);

        return new Frame(type, flags, id, payload);
    }

    private static async ValueTask ReadExactAsync(Stream stream, byte[] buffer, CancellationToken ct)
    {
        int offset = 0;
        while (offset < buffer.Length)
        {
            int n = await stream.ReadAsync(buffer.AsMemory(offset, buffer.Length - offset), ct).ConfigureAwait(false);
            if (n == 0)
                throw new EndOfStreamException("Connection closed by peer");
            offset += n;
        }
    }

    private static void WriteHeader(Span<byte> header, FrameType type, FrameFlags flags, ushort id, int payloadLength)
    {
        header[0] = (byte)((ProtocolVersion << 4) | ((byte)type & 0x0f));
        header[1] = (byte)flags;
        BinaryPrimitives.WriteUInt16BigEndian(header[2..4], id);
        BinaryPrimitives.WriteUInt32BigEndian(header[4..8], (uint)payloadLength);
    }

    private static void ParseHeader(ReadOnlySpan<byte> header, out FrameType type, out FrameFlags flags, out ushort id, out int payloadLength)
    {
        byte ver = (byte)(header[0] >> 4);
        if (ver != ProtocolVersion)
            throw new TremulaProtocolException($"Unsupported wire protocol version: {ver}");

        byte rawType = (byte)(header[0] & 0x0f);
        if (rawType is < 1 or > 4)
            throw new TremulaProtocolException($"Unknown frame type: {rawType}");

        type = (FrameType)rawType;
        flags = (FrameFlags)header[1];
        id = BinaryPrimitives.ReadUInt16BigEndian(header[2..4]);
        uint rawLen = BinaryPrimitives.ReadUInt32BigEndian(header[4..8]);
        if (rawLen > MaxPayloadBytes)
            throw new TremulaProtocolException($"Frame payload length {rawLen} exceeds maximum {MaxPayloadBytes}");

        payloadLength = (int)rawLen;
        ValidateHeader(type, flags, id, payloadLength);
    }

    private static void ValidateHeader(FrameType type, FrameFlags flags, ushort id, int payloadLength)
    {
        if (payloadLength < 0 || payloadLength > MaxPayloadBytes)
            throw new TremulaProtocolException($"Frame payload length {payloadLength} exceeds maximum {MaxPayloadBytes}");

        FrameFlags allowed = type switch
        {
            FrameType.Request => FrameFlags.NoReply | FrameFlags.Forwarded,
            FrameType.Response => FrameFlags.None,
            FrameType.Error => FrameFlags.None,
            FrameType.Push => FrameFlags.EndOfStream,
            _ => throw new TremulaProtocolException($"Unknown frame type: {(byte)type}"),
        };

        if ((flags & ~allowed) != 0)
            throw new TremulaProtocolException($"Flag(s) 0x{(byte)flags:x2} not allowed on frame type {type}");

        if (type == FrameType.Request)
        {
            bool noReply = (flags & FrameFlags.NoReply) != 0;
            if (noReply && id != ConnectionId)
                throw new TremulaProtocolException("NO_REPLY request must use id 0");
            if (!noReply && id == ConnectionId)
                throw new TremulaProtocolException("Standard request cannot use reserved id 0");
        }
        else if (type is FrameType.Response or FrameType.Push && id == ConnectionId)
        {
            throw new TremulaProtocolException($"{type} frame cannot use reserved id 0");
        }
    }
}
