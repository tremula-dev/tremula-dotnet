using System.Buffers.Binary;
using System.Collections;
using System.Globalization;
using System.Text;

namespace Tremula;

/// <summary>
/// Self-contained restricted RFC 8949 CBOR encoder and decoder conforming to the Tremula wire profile.
/// </summary>
public static class Cbor
{
    public const int DefaultMaxDepth = 1024;
    public const int MaxRequestDepth = 128;

    private const byte MajorUint = 0;
    private const byte MajorNegInt = 1;
    private const byte MajorBytes = 2;
    private const byte MajorText = 3;
    private const byte MajorArray = 4;
    private const byte MajorMap = 5;
    private const byte MajorTag = 6;
    private const byte MajorSimple = 7;

    private const byte SimpleFalse = 0xf4;
    private const byte SimpleTrue = 0xf5;
    private const byte SimpleNull = 0xf6;
    private const byte SimpleUndefined = 0xf7;
    private const byte SimpleFloat16 = 0xf9;
    private const byte SimpleFloat32 = 0xfa;
    private const byte SimpleFloat64 = 0xfb;

    private const ulong TagDateTime = 0;
    private const ulong TagEpoch = 1;
    private const ulong TagSet = 258;

    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    public static byte[] Encode(object? value)
    {
        using var ms = new MemoryStream(64);
        Encode(value, ms);
        return ms.ToArray();
    }

    public static void Encode(object? value, Stream output)
    {
        WriteValue(output, value);
    }

    public static object? Decode(ReadOnlySpan<byte> data, int maxDepth = DefaultMaxDepth)
    {
        var reader = new Reader(data);
        var value = reader.ReadValue(maxDepth);
        if (reader.Remaining != 0)
            throw new TremulaProtocolException($"Trailing {reader.Remaining} byte(s) after CBOR root value");
        return value;
    }

    public static byte[] EncodeError(TremulaClientException error)
    {
        using var ms = new MemoryStream(64);
        WriteHead(ms, MajorMap, 2);
        WriteText(ms, "code");
        WriteText(ms, error.Code);
        WriteText(ms, "message");
        WriteText(ms, error.Detail);
        return ms.ToArray();
    }

    public static TremulaClientException DecodeError(ReadOnlySpan<byte> data)
    {
        var val = Decode(data);
        if (val is Dictionary<string, object?> map)
        {
            var code = map.TryGetValue("code", out var c) && c is string cs ? cs : "ERR";
            var msg = map.TryGetValue("message", out var m) && m is string ms ? ms : "Unknown error";
            return TremulaClientException.FromCode(code, msg);
        }
        return new TremulaClientException("ERR", val?.ToString() ?? "Unknown error");
    }

    internal static void WriteHead(Stream output, byte major, ulong value)
    {
        byte prefix = (byte)(major << 5);
        if (value <= 23)
        {
            output.WriteByte((byte)(prefix | value));
        }
        else if (value <= byte.MaxValue)
        {
            output.WriteByte((byte)(prefix | 24));
            output.WriteByte((byte)value);
        }
        else if (value <= ushort.MaxValue)
        {
            Span<byte> buf = stackalloc byte[3];
            buf[0] = (byte)(prefix | 25);
            BinaryPrimitives.WriteUInt16BigEndian(buf[1..], (ushort)value);
            output.Write(buf);
        }
        else if (value <= uint.MaxValue)
        {
            Span<byte> buf = stackalloc byte[5];
            buf[0] = (byte)(prefix | 26);
            BinaryPrimitives.WriteUInt32BigEndian(buf[1..], (uint)value);
            output.Write(buf);
        }
        else
        {
            Span<byte> buf = stackalloc byte[9];
            buf[0] = (byte)(prefix | 27);
            BinaryPrimitives.WriteUInt64BigEndian(buf[1..], value);
            output.Write(buf);
        }
    }

    internal static void WriteText(Stream output, string text)
    {
        int byteCount = StrictUtf8.GetByteCount(text);
        WriteHead(output, MajorText, (ulong)byteCount);
        if (byteCount == 0) return;

        if (byteCount <= 256)
        {
            Span<byte> buf = stackalloc byte[byteCount];
            StrictUtf8.GetBytes(text.AsSpan(), buf);
            output.Write(buf);
        }
        else
        {
            byte[] bytes = StrictUtf8.GetBytes(text);
            output.Write(bytes, 0, bytes.Length);
        }
    }

    internal static void WriteBytes(Stream output, ReadOnlySpan<byte> bytes)
    {
        WriteHead(output, MajorBytes, (ulong)bytes.Length);
        if (!bytes.IsEmpty)
            output.Write(bytes);
    }

    private static void WriteInt64(Stream output, long value)
    {
        if (value >= 0)
        {
            WriteHead(output, MajorUint, (ulong)value);
        }
        else
        {
            // -1 - value works cleanly even for long.MinValue (yielding long.MaxValue as ulong)
            ulong n = (ulong)(-1L - value);
            WriteHead(output, MajorNegInt, n);
        }
    }

    private static void WriteFloat64(Stream output, double value)
    {
        Span<byte> buf = stackalloc byte[9];
        buf[0] = SimpleFloat64;
        BinaryPrimitives.WriteInt64BigEndian(buf[1..], BitConverter.DoubleToInt64Bits(value));
        output.Write(buf);
    }

    private static void WriteDateTime(Stream output, DateTimeOffset value)
    {
        WriteHead(output, MajorTag, TagDateTime);
        var utc = value.ToUniversalTime();
        string formatted = utc.ToString("yyyy-MM-dd'T'HH:mm:ss.fffffff", CultureInfo.InvariantCulture) + "00Z";
        WriteText(output, formatted);
    }

    internal static void WriteValue(Stream output, object? value)
    {
        switch (value)
        {
            case null:
                output.WriteByte(SimpleNull);
                return;
            case bool b:
                output.WriteByte(b ? SimpleTrue : SimpleFalse);
                return;
            case sbyte i:
                WriteInt64(output, i);
                return;
            case byte i:
                WriteInt64(output, i);
                return;
            case short i:
                WriteInt64(output, i);
                return;
            case ushort i:
                WriteInt64(output, i);
                return;
            case int i:
                WriteInt64(output, i);
                return;
            case uint i:
                WriteInt64(output, i);
                return;
            case long i:
                WriteInt64(output, i);
                return;
            case ulong u:
                if (u > (ulong)long.MaxValue)
                    throw new TremulaProtocolException($"Unsigned integer {u} exceeds signed 64-bit CBOR range");
                WriteHead(output, MajorUint, u);
                return;
            case Half h:
                WriteFloat64(output, (double)h);
                return;
            case float f:
                WriteFloat64(output, f);
                return;
            case double d:
                WriteFloat64(output, d);
                return;
            case string s:
                WriteText(output, s);
                return;
            case byte[] bytes:
                WriteBytes(output, bytes);
                return;
            case ReadOnlyMemory<byte> rom:
                WriteBytes(output, rom.Span);
                return;
            case DateTimeOffset dto:
                WriteDateTime(output, dto);
                return;
            case DateTime dt:
                var dtoFromDt = dt.Kind == DateTimeKind.Unspecified
                    ? new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc))
                    : new DateTimeOffset(dt);
                WriteDateTime(output, dtoFromDt);
                return;
            case TremulaSet set:
                WriteHead(output, MajorTag, TagSet);
                WriteHead(output, MajorArray, (ulong)set.Count);
                foreach (var item in set)
                    WriteValue(output, item);
                return;
            case IDictionary<string, object?> dict:
                WriteHead(output, MajorMap, (ulong)dict.Count);
                foreach (var (k, v) in dict)
                {
                    WriteText(output, k);
                    WriteValue(output, v);
                }
                return;
            case IReadOnlyDictionary<string, object?> roDict:
                WriteHead(output, MajorMap, (ulong)roDict.Count);
                foreach (var (k, v) in roDict)
                {
                    WriteText(output, k);
                    WriteValue(output, v);
                }
                return;
            case IDictionary nonGenericDict:
                WriteHead(output, MajorMap, (ulong)nonGenericDict.Count);
                foreach (DictionaryEntry entry in nonGenericDict)
                {
                    if (entry.Key is not string keyStr)
                        throw new TremulaProtocolException($"CBOR map keys must be strings, got {entry.Key?.GetType().Name ?? "null"}");
                    WriteText(output, keyStr);
                    WriteValue(output, entry.Value);
                }
                return;
            case IList<object?> list:
                WriteHead(output, MajorArray, (ulong)list.Count);
                for (int i = 0; i < list.Count; i++)
                    WriteValue(output, list[i]);
                return;
            case IReadOnlyList<object?> roList:
                WriteHead(output, MajorArray, (ulong)roList.Count);
                for (int i = 0; i < roList.Count; i++)
                    WriteValue(output, roList[i]);
                return;
            case ICollection collection:
                WriteHead(output, MajorArray, (ulong)collection.Count);
                foreach (var item in collection)
                    WriteValue(output, item);
                return;
            case IEnumerable enumerable:
                var materialized = new List<object?>();
                foreach (var item in enumerable)
                    materialized.Add(item);
                WriteHead(output, MajorArray, (ulong)materialized.Count);
                for (int i = 0; i < materialized.Count; i++)
                    WriteValue(output, materialized[i]);
                return;
            default:
                throw new TremulaProtocolException($"Unsupported CBOR value type: {value.GetType().FullName}");
        }
    }

    private ref struct Reader
    {
        private readonly ReadOnlySpan<byte> _data;
        private int _pos;

        public Reader(ReadOnlySpan<byte> data)
        {
            _data = data;
            _pos = 0;
        }

        public readonly int Remaining => _data.Length - _pos;

        public object? ReadValue(int depth)
        {
            byte initial = ReadByte();
            byte major = (byte)(initial >> 5);
            byte ai = (byte)(initial & 0x1f);

            switch (major)
            {
                case MajorUint:
                    return ReadInt64Arg(ai);

                case MajorNegInt:
                    return -1L - ReadInt64Arg(ai);

                case MajorBytes:
                {
                    int len = ReadLength(ai, minItemBytes: 1);
                    return ReadSlice(len).ToArray();
                }

                case MajorText:
                    return ReadTextBody(ai);

                case MajorArray:
                {
                    if (depth <= 0)
                        throw new TremulaProtocolException("CBOR payload is nested too deeply");
                    int len = ReadLength(ai, minItemBytes: 1);
                    var list = new List<object?>(Math.Min(len, 1024));
                    for (int i = 0; i < len; i++)
                        list.Add(ReadValue(depth - 1));
                    return list;
                }

                case MajorMap:
                {
                    if (depth <= 0)
                        throw new TremulaProtocolException("CBOR payload is nested too deeply");
                    int len = ReadLength(ai, minItemBytes: 2);
                    var map = new Dictionary<string, object?>(Math.Min(len, 1024), StringComparer.Ordinal);
                    for (int i = 0; i < len; i++)
                    {
                        byte keyInit = ReadByte();
                        if ((keyInit >> 5) != MajorText)
                            throw new TremulaProtocolException("CBOR map keys must be text strings");
                        string key = ReadTextBody((byte)(keyInit & 0x1f));
                        object? val = ReadValue(depth - 1);
                        if (!map.TryAdd(key, val))
                            throw new TremulaProtocolException($"CBOR map contains duplicate key '{key}'");
                    }
                    return map;
                }

                case MajorTag:
                    return ReadTagged(ReadArg(ai), depth);

                case MajorSimple:
                    return ReadSimple(initial);

                default:
                    throw new TremulaProtocolException($"Invalid CBOR major type: {major}");
            }
        }

        private object ReadTagged(ulong tag, int depth)
        {
            if (depth <= 0)
                throw new TremulaProtocolException("CBOR payload is nested too deeply");

            switch (tag)
            {
                case TagDateTime:
                {
                    byte init = ReadByte();
                    if ((init >> 5) != MajorText)
                        throw new TremulaProtocolException("CBOR tag 0 requires a text RFC 3339 timestamp");
                    string text = ReadTextBody((byte)(init & 0x1f));
                    return ParseRfc3339(text);
                }

                case TagEpoch:
                {
                    var inner = ReadValue(depth - 1);
                    if (inner is long seconds)
                    {
                        try
                        {
                            return DateTimeOffset.FromUnixTimeSeconds(seconds);
                        }
                        catch (ArgumentOutOfRangeException ex)
                        {
                            throw new TremulaProtocolException("CBOR tag 1 epoch timestamp out of range", ex);
                        }
                    }
                    if (inner is double d)
                    {
                        if (!double.IsFinite(d))
                            throw new TremulaProtocolException("CBOR tag 1 epoch float must be finite");
                        try
                        {
                            long ticks = (long)Math.Round(d * TimeSpan.TicksPerSecond);
                            return DateTimeOffset.UnixEpoch.AddTicks(ticks);
                        }
                        catch (Exception ex) when (ex is ArgumentOutOfRangeException or OverflowException)
                        {
                            throw new TremulaProtocolException("CBOR tag 1 epoch timestamp out of range", ex);
                        }
                    }
                    throw new TremulaProtocolException("CBOR tag 1 requires an integer or float epoch value");
                }

                case TagSet:
                {
                    var inner = ReadValue(depth - 1);
                    if (inner is not List<object?> list)
                        throw new TremulaProtocolException("CBOR tag 258 (set) requires an array");
                    return new TremulaSet(list);
                }

                default:
                    throw new TremulaProtocolException($"Unsupported CBOR tag: {tag}");
            }
        }

        private object? ReadSimple(byte initial) => initial switch
        {
            SimpleFalse => false,
            SimpleTrue => true,
            SimpleNull => null,
            SimpleUndefined => null,
            SimpleFloat16 => (double)BitConverter.UInt16BitsToHalf(BinaryPrimitives.ReadUInt16BigEndian(ReadSlice(2))),
            SimpleFloat32 => (double)BitConverter.Int32BitsToSingle(BinaryPrimitives.ReadInt32BigEndian(ReadSlice(4))),
            SimpleFloat64 => BitConverter.Int64BitsToDouble(BinaryPrimitives.ReadInt64BigEndian(ReadSlice(8))),
            _ => throw new TremulaProtocolException($"Unsupported CBOR simple value: 0x{initial:x2}"),
        };

        private string ReadTextBody(byte ai)
        {
            int len = ReadLength(ai, minItemBytes: 1);
            var slice = ReadSlice(len);
            if (len == 0) return string.Empty;
            try
            {
                return StrictUtf8.GetString(slice);
            }
            catch (DecoderFallbackException ex)
            {
                throw new TremulaProtocolException("Invalid UTF-8 in CBOR text string", ex);
            }
        }

        private int ReadLength(byte ai, int minItemBytes)
        {
            ulong raw = ReadArg(ai);
            if (raw > int.MaxValue || (ulong)Remaining < raw * (ulong)minItemBytes)
                throw new TremulaProtocolException("Truncated CBOR payload or invalid length");
            return (int)raw;
        }

        private long ReadInt64Arg(byte ai)
        {
            ulong raw = ReadArg(ai);
            if (raw > (ulong)long.MaxValue)
                throw new TremulaProtocolException("CBOR integer exceeds signed 64-bit range");
            return (long)raw;
        }

        private ulong ReadArg(byte ai)
        {
            if (ai <= 23) return ai;
            return ai switch
            {
                24 => ReadByte(),
                25 => BinaryPrimitives.ReadUInt16BigEndian(ReadSlice(2)),
                26 => BinaryPrimitives.ReadUInt32BigEndian(ReadSlice(4)),
                27 => BinaryPrimitives.ReadUInt64BigEndian(ReadSlice(8)),
                31 => throw new TremulaProtocolException("Indefinite-length CBOR items are not allowed"),
                _ => throw new TremulaProtocolException($"Invalid CBOR additional info: {ai}"),
            };
        }

        private byte ReadByte()
        {
            if (_pos >= _data.Length)
                throw new TremulaProtocolException("Unexpected end of CBOR payload");
            return _data[_pos++];
        }

        private ReadOnlySpan<byte> ReadSlice(int length)
        {
            if (length < 0 || length > Remaining)
                throw new TremulaProtocolException("Unexpected end of CBOR payload");
            var slice = _data.Slice(_pos, length);
            _pos += length;
            return slice;
        }
    }

    private static DateTimeOffset ParseRfc3339(string text)
    {
        // Strict RFC 3339 parser supporting arbitrary fractional second precision (0..9+ digits)
        // Format: YYYY-MM-DD[T|t]HH:MM:SS(.frac)?(Z|z|[+-]HH:MM)
        ReadOnlySpan<char> s = text.AsSpan();
        if (s.Length < 20)
            throw new TremulaProtocolException($"Invalid RFC 3339 datetime: '{text}'");

        if (s[4] != '-' || s[7] != '-' || (s[10] != 'T' && s[10] != 't' && s[10] != ' ') || s[13] != ':' || s[16] != ':')
            throw new TremulaProtocolException($"Invalid RFC 3339 datetime: '{text}'");

        if (!TryParseDigits(s.Slice(0, 4), out int year) ||
            !TryParseDigits(s.Slice(5, 2), out int month) ||
            !TryParseDigits(s.Slice(8, 2), out int day) ||
            !TryParseDigits(s.Slice(11, 2), out int hour) ||
            !TryParseDigits(s.Slice(14, 2), out int minute) ||
            !TryParseDigits(s.Slice(17, 2), out int second))
        {
            throw new TremulaProtocolException($"Invalid RFC 3339 datetime: '{text}'");
        }

        int pos = 19;
        long fracTicks = 0;
        if (pos < s.Length && s[pos] == '.')
        {
            pos++;
            int fracStart = pos;
            while (pos < s.Length && s[pos] is >= '0' and <= '9')
                pos++;
            int fracLen = pos - fracStart;
            if (fracLen == 0)
                throw new TremulaProtocolException($"Invalid RFC 3339 datetime fractional seconds: '{text}'");

            // Convert up to 7 fractional digits to 100-nanosecond ticks
            int scale = 1_000_000;
            int take = Math.Min(fracLen, 7);
            for (int i = 0; i < take; i++)
            {
                fracTicks += (s[fracStart + i] - '0') * scale;
                scale /= 10;
            }
        }

        if (pos >= s.Length)
            throw new TremulaProtocolException($"Missing timezone in RFC 3339 datetime: '{text}'");

        TimeSpan offset;
        if (s[pos] is 'Z' or 'z')
        {
            if (pos + 1 != s.Length)
                throw new TremulaProtocolException($"Invalid RFC 3339 datetime: '{text}'");
            offset = TimeSpan.Zero;
        }
        else if (s[pos] is '+' or '-')
        {
            if (s.Length - pos != 6 || s[pos + 3] != ':')
                throw new TremulaProtocolException($"Invalid RFC 3339 timezone offset: '{text}'");
            int sign = s[pos] == '-' ? -1 : 1;
            if (!TryParseDigits(s.Slice(pos + 1, 2), out int oh) ||
                !TryParseDigits(s.Slice(pos + 4, 2), out int om) ||
                oh > 23 || om > 59)
            {
                throw new TremulaProtocolException($"Invalid RFC 3339 timezone offset: '{text}'");
            }
            offset = new TimeSpan(sign * oh, sign * om, 0);
        }
        else
        {
            throw new TremulaProtocolException($"Invalid RFC 3339 timezone: '{text}'");
        }

        try
        {
            return new DateTimeOffset(year, month, day, hour, minute, second, offset).AddTicks(fracTicks).ToUniversalTime();
        }
        catch (ArgumentOutOfRangeException ex)
        {
            throw new TremulaProtocolException($"Out-of-range RFC 3339 datetime: '{text}'", ex);
        }
    }

    private static bool TryParseDigits(ReadOnlySpan<char> span, out int value)
    {
        value = 0;
        for (int i = 0; i < span.Length; i++)
        {
            char c = span[i];
            if (c is < '0' or > '9') return false;
            value = (value * 10) + (c - '0');
        }
        return true;
    }
}
