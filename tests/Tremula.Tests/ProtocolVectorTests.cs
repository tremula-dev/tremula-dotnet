using Xunit;

namespace Tremula.Tests;

public sealed class ProtocolVectorTests
{
    private static byte[] FromHex(string hex) => Convert.FromHexString(hex.Replace(" ", ""));
    private static string ToHex(byte[] bytes) => Convert.ToHexString(bytes).ToLowerInvariant();

    [Fact]
    public void Vector01_Request1_Ping()
    {
        const string hex = "11 00 0001 00000006 816470696e67";
        var expectedBytes = FromHex(hex);

        var req = new TremulaRequest("ping");
        var frame = new Frame(FrameType.Request, FrameFlags.None, 1, req.EncodePayload());
        Assert.Equal(ToHex(expectedBytes), ToHex(frame.Encode()));

        var decodedFrame = Frame.Decode(expectedBytes);
        Assert.Equal(FrameType.Request, decodedFrame.Type);
        Assert.Equal(FrameFlags.None, decodedFrame.Flags);
        Assert.Equal((ushort)1, decodedFrame.Id);
        var payload = Assert.IsType<List<object?>>(Cbor.Decode(decodedFrame.Payload));
        Assert.Equal(["ping"], payload);
    }

    [Fact]
    public void Vector02_Response1_Pong()
    {
        const string hex = "12 00 0001 00000005 64706f6e67";
        var expectedBytes = FromHex(hex);

        var frame = new Frame(FrameType.Response, FrameFlags.None, 1, Cbor.Encode("pong"));
        Assert.Equal(ToHex(expectedBytes), ToHex(frame.Encode()));

        var decodedFrame = Frame.Decode(expectedBytes);
        Assert.Equal(FrameType.Response, decodedFrame.Type);
        Assert.Equal((ushort)1, decodedFrame.Id);
        Assert.Equal("pong", Cbor.Decode(decodedFrame.Payload));
    }

    [Fact]
    public void Vector03_Request2_GetPath()
    {
        const string hex = "11 00 0002 00000016 82636765747073657373696f6e732e73312e75736572";
        var expectedBytes = FromHex(hex);

        var req = new TremulaRequest("get", "sessions.s1.user");
        var frame = new Frame(FrameType.Request, FrameFlags.None, 2, req.EncodePayload());
        Assert.Equal(ToHex(expectedBytes), ToHex(frame.Encode()));

        var decodedFrame = Frame.Decode(expectedBytes);
        var payload = Assert.IsType<List<object?>>(Cbor.Decode(decodedFrame.Payload));
        Assert.Equal(["get", "sessions.s1.user"], payload);
    }

    [Fact]
    public void Vector04_Request3_SetWithTtl()
    {
        const string hex = "11 00 0003 0000001f 84637365746d73657373696f6e732e73312e6e05a16674746c5f6d7319ea60";
        var expectedBytes = FromHex(hex);

        var req = new TremulaRequest("set", "sessions.s1.n", 5L, new Dictionary<string, object?> { ["ttl_ms"] = 60000L });
        var frame = new Frame(FrameType.Request, FrameFlags.None, 3, req.EncodePayload());
        Assert.Equal(ToHex(expectedBytes), ToHex(frame.Encode()));

        var decodedFrame = Frame.Decode(expectedBytes);
        var payload = Assert.IsType<List<object?>>(Cbor.Decode(decodedFrame.Payload));
        Assert.Equal(4, payload.Count);
        Assert.Equal("set", payload[0]);
        Assert.Equal("sessions.s1.n", payload[1]);
        Assert.Equal(5L, payload[2]);
        var opts = Assert.IsType<Dictionary<string, object?>>(payload[3]);
        Assert.Equal(60000L, opts["ttl_ms"]);
    }

    [Fact]
    public void Vector05_Response3_True()
    {
        const string hex = "12 00 0003 00000001 f5";
        var expectedBytes = FromHex(hex);

        var frame = new Frame(FrameType.Response, FrameFlags.None, 3, Cbor.Encode(true));
        Assert.Equal(ToHex(expectedBytes), ToHex(frame.Encode()));

        var decodedFrame = Frame.Decode(expectedBytes);
        Assert.Equal(true, Cbor.Decode(decodedFrame.Payload));
    }

    [Fact]
    public void Vector06_Request4_ExpireWithNullValue()
    {
        const string hex = "11 00 0004 00000016 84666578706972656161f6a16674746c5f6d731903e8";
        var expectedBytes = FromHex(hex);

        var req = new TremulaRequest("expire", "a", null, new Dictionary<string, object?> { ["ttl_ms"] = 1000L });
        var frame = new Frame(FrameType.Request, FrameFlags.None, 4, req.EncodePayload());
        Assert.Equal(ToHex(expectedBytes), ToHex(frame.Encode()));

        var decodedFrame = Frame.Decode(expectedBytes);
        var payload = Assert.IsType<List<object?>>(Cbor.Decode(decodedFrame.Payload));
        Assert.Equal(4, payload.Count);
        Assert.Equal("expire", payload[0]);
        Assert.Equal("a", payload[1]);
        Assert.Null(payload[2]);
        var opts = Assert.IsType<Dictionary<string, object?>>(payload[3]);
        Assert.Equal(1000L, opts["ttl_ms"]);
    }

    [Fact]
    public void Vector07_Request0_NoReply_Incr()
    {
        const string hex = "11 01 0000 0000000b 8264696e63726468697473";
        var expectedBytes = FromHex(hex);

        var req = new TremulaRequest("incr", "hits");
        var frame = new Frame(FrameType.Request, FrameFlags.NoReply, 0, req.EncodePayload());
        Assert.Equal(ToHex(expectedBytes), ToHex(frame.Encode()));

        var decodedFrame = Frame.Decode(expectedBytes);
        Assert.Equal(FrameType.Request, decodedFrame.Type);
        Assert.Equal(FrameFlags.NoReply, decodedFrame.Flags);
        Assert.Equal((ushort)0, decodedFrame.Id);
        var payload = Assert.IsType<List<object?>>(Cbor.Decode(decodedFrame.Payload));
        Assert.Equal(["incr", "hits"], payload);
    }

    [Fact]
    public void Vector08_Error5_WrongType()
    {
        const string hex = "13 00 0005 00000023 a264636f64656957524f4e4754595045676d6573736167656a6e6f742061206c697374";
        var expectedBytes = FromHex(hex);

        var err = new WrongTypeException("not a list");
        var frame = new Frame(FrameType.Error, FrameFlags.None, 5, Cbor.EncodeError(err));
        Assert.Equal(ToHex(expectedBytes), ToHex(frame.Encode()));

        var decodedFrame = Frame.Decode(expectedBytes);
        Assert.Equal(FrameType.Error, decodedFrame.Type);
        Assert.Equal((ushort)5, decodedFrame.Id);
        var decodedErr = Cbor.DecodeError(decodedFrame.Payload);
        var wt = Assert.IsType<WrongTypeException>(decodedErr);
        Assert.Equal("WRONGTYPE", wt.Code);
        Assert.Equal("not a list", wt.Detail);
    }

    [Fact]
    public void Vector09_Request6_Watch()
    {
        const string hex = "11 00 0006 00000009 826577617463686161";
        var expectedBytes = FromHex(hex);

        var req = new TremulaRequest("watch", "a");
        var frame = new Frame(FrameType.Request, FrameFlags.None, 6, req.EncodePayload());
        Assert.Equal(ToHex(expectedBytes), ToHex(frame.Encode()));

        var decodedFrame = Frame.Decode(expectedBytes);
        var payload = Assert.IsType<List<object?>>(Cbor.Decode(decodedFrame.Payload));
        Assert.Equal(["watch", "a"], payload);
    }

    [Fact]
    public void Vector10_Response6_WatchAck()
    {
        const string hex = "12 00 0006 00000008 a164706174686161";
        var expectedBytes = FromHex(hex);

        var ack = new Dictionary<string, object?> { ["path"] = "a" };
        var frame = new Frame(FrameType.Response, FrameFlags.None, 6, Cbor.Encode(ack));
        Assert.Equal(ToHex(expectedBytes), ToHex(frame.Encode()));

        var decodedFrame = Frame.Decode(expectedBytes);
        var decoded = Assert.IsType<Dictionary<string, object?>>(Cbor.Decode(decodedFrame.Payload));
        Assert.Equal("a", decoded["path"]);
    }

    [Fact]
    public void Vector11_Push6_WatchChange()
    {
        const string hex = "14 00 0006 00000030 a5646b696e64657761746368656576656e74666368616e6765626f7063736574647061746863612e626576616c756501";
        var expectedBytes = FromHex(hex);

        var evt = new Dictionary<string, object?>
        {
            ["kind"] = "watch",
            ["event"] = "change",
            ["op"] = "set",
            ["path"] = "a.b",
            ["value"] = 1L,
        };
        var frame = new Frame(FrameType.Push, FrameFlags.None, 6, Cbor.Encode(evt));
        Assert.Equal(ToHex(expectedBytes), ToHex(frame.Encode()));

        var decodedFrame = Frame.Decode(expectedBytes);
        Assert.Equal(FrameType.Push, decodedFrame.Type);
        Assert.Equal(FrameFlags.None, decodedFrame.Flags);
        Assert.Equal((ushort)6, decodedFrame.Id);
        var decoded = Assert.IsType<Dictionary<string, object?>>(Cbor.Decode(decodedFrame.Payload));
        Assert.Equal("watch", decoded["kind"]);
        Assert.Equal("change", decoded["event"]);
        Assert.Equal("set", decoded["op"]);
        Assert.Equal("a.b", decoded["path"]);
        Assert.Equal(1L, decoded["value"]);
    }

    [Fact]
    public void Vector12_Push6_EndOfStream_Closed()
    {
        const string hex = "14 08 0006 0000002e a4646b696e64657761746368656576656e7466636c6f7365646470617468616166726561736f6e666c6167676564";
        var expectedBytes = FromHex(hex);

        var evt = new Dictionary<string, object?>
        {
            ["kind"] = "watch",
            ["event"] = "closed",
            ["path"] = "a",
            ["reason"] = "lagged",
        };
        var frame = new Frame(FrameType.Push, FrameFlags.EndOfStream, 6, Cbor.Encode(evt));
        Assert.Equal(ToHex(expectedBytes), ToHex(frame.Encode()));

        var decodedFrame = Frame.Decode(expectedBytes);
        Assert.Equal(FrameType.Push, decodedFrame.Type);
        Assert.Equal(FrameFlags.EndOfStream, decodedFrame.Flags);
        Assert.Equal((ushort)6, decodedFrame.Id);
        var decoded = Assert.IsType<Dictionary<string, object?>>(Cbor.Decode(decodedFrame.Payload));
        Assert.Equal("closed", decoded["event"]);
        Assert.Equal("lagged", decoded["reason"]);
    }

    [Fact]
    public void Vector13_Response7_Tag258Set()
    {
        const string hex = "12 00 0007 0000000f d90102826161fb3ff8000000000000";
        var expectedBytes = FromHex(hex);

        var set = new TremulaSet("a", 1.5);
        var frame = new Frame(FrameType.Response, FrameFlags.None, 7, Cbor.Encode(set));
        Assert.Equal(ToHex(expectedBytes), ToHex(frame.Encode()));

        var decodedFrame = Frame.Decode(expectedBytes);
        var decoded = Assert.IsType<TremulaSet>(Cbor.Decode(decodedFrame.Payload));
        Assert.Equal(2, decoded.Count);
        Assert.True(decoded.Contains("a"));
        Assert.True(decoded.Contains(1.5));
        Assert.Equal(set, decoded);
    }

    [Fact]
    public void Vector14_Response8_Tag0Timestamp()
    {
        const string hex = "12 00 0008 00000021 c0781e323032362d30312d30325430333a30343a30352e3030303030303030305a";
        var expectedBytes = FromHex(hex);

        var dt = new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero);
        var frame = new Frame(FrameType.Response, FrameFlags.None, 8, Cbor.Encode(dt));
        Assert.Equal(ToHex(expectedBytes), ToHex(frame.Encode()));

        var decodedFrame = Frame.Decode(expectedBytes);
        var decoded = Assert.IsType<DateTimeOffset>(Cbor.Decode(decodedFrame.Payload));
        Assert.Equal(dt, decoded);
    }

    [Fact]
    public void Cbor_DecodesFloat16_Float32_Undefined_Tag1Epoch_AndInt64Bounds()
    {
        // Float16 1.5 = f9 3e 00
        Assert.Equal(1.5, Cbor.Decode(FromHex("f93e00")));
        // Float32 2.5 = fa 40 20 00 00
        Assert.Equal(2.5, Cbor.Decode(FromHex("fa40200000")));
        // Undefined -> null
        Assert.Null(Cbor.Decode(FromHex("f7")));
        // Tag 1 epoch integer (1700000000)
        var tag1Int = Cbor.Decode(FromHex("c11a6553f100"));
        Assert.Equal(DateTimeOffset.FromUnixTimeSeconds(1700000000), tag1Int);
        // Tag 1 epoch float (1.5)
        var tag1Float = Assert.IsType<DateTimeOffset>(Cbor.Decode(FromHex("c1fb3ff8000000000000")));
        Assert.Equal(DateTimeOffset.UnixEpoch.AddMilliseconds(1500), tag1Float);
        // Int64 bounds
        Assert.Equal(long.MaxValue, Cbor.Decode(Cbor.Encode(long.MaxValue)));
        Assert.Equal(long.MinValue, Cbor.Decode(Cbor.Encode(long.MinValue)));
        Assert.Equal(-1L, Cbor.Decode(Cbor.Encode(-1L)));
        Assert.Equal(0L, Cbor.Decode(Cbor.Encode(0L)));
    }

    [Fact]
    public void Cbor_RejectsInvalidInputs()
    {
        // Indefinite length array: 9f ff
        Assert.Throws<TremulaProtocolException>(() => Cbor.Decode(FromHex("9fff")));
        // Unsupported tag 99: d8 63 01
        Assert.Throws<TremulaProtocolException>(() => Cbor.Decode(FromHex("d86301")));
        // Trailing bytes after valid int: 01 02
        Assert.Throws<TremulaProtocolException>(() => Cbor.Decode(FromHex("0102")));
        // Duplicate map keys: {"a": 1, "a": 2}
        Assert.Throws<TremulaProtocolException>(() => Cbor.Decode(FromHex("a2616101616102")));
        // Invalid UTF-8 bytes in text string
        Assert.Throws<TremulaProtocolException>(() => Cbor.Decode(FromHex("62c328")));
        // Unsigned int > Int64.MaxValue (2^63 = 1b 8000000000000000)
        Assert.Throws<TremulaProtocolException>(() => Cbor.Decode(FromHex("1b8000000000000000")));
    }

    [Fact]
    public void Frame_RejectsInvalidHeaders()
    {
        // Bad version (2)
        Assert.Throws<TremulaProtocolException>(() => Frame.Decode(FromHex("21 00 0001 00000000")));
        // Invalid flag on Response (END_OF_STREAM)
        Assert.Throws<TremulaProtocolException>(() => Frame.Decode(FromHex("12 08 0001 00000000")));
        // NO_REPLY with non-zero id
        Assert.Throws<TremulaProtocolException>(() => Frame.Decode(FromHex("11 01 0001 00000000")));
        // Normal request with id 0
        Assert.Throws<TremulaProtocolException>(() => Frame.Decode(FromHex("11 00 0000 00000000")));
    }
}
