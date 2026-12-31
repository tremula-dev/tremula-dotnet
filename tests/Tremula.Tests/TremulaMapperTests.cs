using System.Text.Json.Serialization;
using Xunit;

namespace Tremula.Tests;

public sealed class TremulaMapperTests
{
    public enum OrderStatus
    {
        Pending = 0,
        Paid = 1,
        Shipped = 2,
    }

    [Flags]
    public enum Permissions
    {
        None = 0,
        Read = 1,
        Write = 2,
        Admin = 4,
    }

    public sealed record CartItem(
        [property: JsonPropertyName("sku")] string Sku,
        [property: JsonPropertyName("qty")] int Qty,
        [property: JsonPropertyName("price")] decimal Price);

    public sealed record Session(
        [property: JsonPropertyName("user_id")] string UserId,
        [property: JsonPropertyName("views")] long Views,
        [property: JsonPropertyName("items")] List<CartItem> Items,
        [property: JsonPropertyName("tags")] HashSet<string> Tags,
        [property: JsonPropertyName("status")] OrderStatus Status,
        [property: JsonPropertyName("created_at")] DateTimeOffset CreatedAt,
        [property: JsonPropertyName("token")] byte[] Token,
        [property: JsonPropertyName("promo")] string? Promo = null)
    {
        [JsonIgnore]
        public string Summary => $"{UserId}:{Views}";
    }

    public sealed record RecordWithExtraInit(string Id)
    {
        [JsonPropertyName("view_count")]
        public int ViewCount { get; init; }

        [JsonIgnore]
        public string Ignored { get; init; } = "default-ignored";
    }

    public sealed class MutableUser
    {
        [JsonPropertyName("full_name")]
        public string Name { get; set; } = string.Empty;

        public int Age { get; set; }

        public short Rank { get; set; }

        public byte Level { get; set; }

        public float Rating { get; set; }

        public double Balance { get; set; }

        public decimal Credit { get; set; }

        public OrderStatus Status { get; init; } = OrderStatus.Pending;

        public DateTime CreatedUtc { get; set; }

        public int? OptionalScore { get; set; }

        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public string? Nickname { get; set; }

        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
        public int LoginCount { get; set; }

        [JsonIgnore]
        public string? Secret { get; set; }
    }

    public readonly record struct GeoPoint(double Lat, double Lng);

    public struct MutableStruct
    {
        public string Label { get; set; }
        public int Weight { get; set; }
    }

    public sealed class RequiredUser
    {
        public required string Email { get; init; }
        public int Age { get; init; }
    }

    public sealed class MultiCtorModel
    {
        public string A { get; }
        public int B { get; }

        public MultiCtorModel(string a)
        {
            A = a;
            B = -1;
        }

        [JsonConstructor]
        public MultiCtorModel(string a, int b)
        {
            A = a;
            B = b;
        }
    }

    public sealed class NodeCycle
    {
        public string Name { get; set; } = "";
        public NodeCycle? Next { get; set; }
    }

    public abstract class AbstractBase
    {
        public string Name { get; set; } = "";
    }

    public sealed record ContainerCollections(
        IReadOnlyList<CartItem> ReadOnlyItems,
        CartItem[] ItemArray,
        ISet<string> TagSet,
        Dictionary<string, CartItem> BySku,
        IReadOnlyDictionary<string, int> Counts);

    [Fact]
    public void PositionalRecord_FullCborRoundTrip()
    {
        var created = new DateTimeOffset(2026, 5, 1, 14, 30, 0, TimeSpan.FromHours(2));
        var session = new Session(
            UserId: "u-42",
            Views: 7,
            Items: [new CartItem("SKU-1", 2, 19.99m), new CartItem("SKU-2", 1, 5.50m)],
            Tags: ["vip", "beta"],
            Status: OrderStatus.Paid,
            CreatedAt: created,
            Token: [0xDE, 0xAD, 0xBE, 0xEF],
            Promo: "SAVE10");

        var raw = TremulaMapper.ToValue(session);
        var map = Assert.IsType<Dictionary<string, object?>>(raw);

        // Wire names from [JsonPropertyName] and [JsonIgnore] respected
        Assert.Equal("u-42", map["user_id"]);
        Assert.Equal(7L, map["views"]);
        Assert.Equal("Paid", map["status"]);
        Assert.Equal("SAVE10", map["promo"]);
        Assert.False(map.ContainsKey("Summary"));
        Assert.IsType<TremulaSet>(map["tags"]); // HashSet preserved as CBOR Tag 258 TremulaSet
        Assert.Equal(created.ToUniversalTime(), map["created_at"]);

        // Full CBOR wire encode -> decode -> hydrate
        byte[] encoded = Cbor.Encode(raw);
        object? decoded = Cbor.Decode(encoded);
        var hydrated = TremulaMapper.FromValue<Session>(decoded);

        Assert.NotNull(hydrated);
        Assert.Equal("u-42", hydrated!.UserId);
        Assert.Equal(7L, hydrated.Views);
        Assert.Equal(2, hydrated.Items.Count);
        Assert.Equal(new CartItem("SKU-1", 2, 19.99m), hydrated.Items[0]);
        Assert.Equal(new CartItem("SKU-2", 1, 5.50m), hydrated.Items[1]);
        Assert.Equal(["beta", "vip"], hydrated.Tags.OrderBy(static x => x).ToArray());
        Assert.Equal(OrderStatus.Paid, hydrated.Status);
        Assert.Equal(created.ToUniversalTime(), hydrated.CreatedAt);
        Assert.Equal(new byte[] { 0xDE, 0xAD, 0xBE, 0xEF }, hydrated.Token);
        Assert.Equal("SAVE10", hydrated.Promo);
        Assert.Equal("u-42:7", hydrated.Summary);
    }

    [Fact]
    public void PositionalRecord_DefaultAndCaseInsensitiveKeys()
    {
        var raw = new Dictionary<string, object?>
        {
            ["SKU"] = "A-100",
            ["QTY"] = 3L,
            ["Price"] = 12.25d,
        };

        var item = TremulaMapper.FromValue<CartItem>(raw);
        Assert.NotNull(item);
        Assert.Equal("A-100", item!.Sku);
        Assert.Equal(3, item.Qty);
        Assert.Equal(12.25m, item.Price);

        var recWithExtra = TremulaMapper.FromValue<RecordWithExtraInit>(new Dictionary<string, object?>
        {
            ["id"] = "r1",
            ["view_count"] = 9L,
            ["Ignored"] = "should-not-bind",
        });
        Assert.NotNull(recWithExtra);
        Assert.Equal("r1", recWithExtra!.Id);
        Assert.Equal(9, recWithExtra.ViewCount);
        Assert.Equal("default-ignored", recWithExtra.Ignored);
    }

    [Fact]
    public void MutableClass_JsonAttributesNumericConversionsAndNullables()
    {
        var dt = new DateTime(2026, 6, 15, 8, 0, 0, DateTimeKind.Utc);
        var user = new MutableUser
        {
            Name = "Alice",
            Age = 34,
            Rank = -12,
            Level = 200,
            Rating = 4.5f,
            Balance = 1234.56,
            Credit = 99.95m,
            Status = OrderStatus.Shipped,
            CreatedUtc = dt,
            OptionalScore = null,
            Nickname = null,
            LoginCount = 0,
            Secret = "top-secret",
        };

        var map = Assert.IsType<Dictionary<string, object?>>(TremulaMapper.ToValue(user));
        Assert.Equal("Alice", map["full_name"]);
        Assert.Equal(34L, map["Age"]);
        Assert.False(map.ContainsKey("Secret"));
        Assert.False(map.ContainsKey("Nickname"));   // WhenWritingNull
        Assert.False(map.ContainsKey("LoginCount")); // WhenWritingDefault

        var decoded = Cbor.Decode(Cbor.Encode(map));
        var hydrated = TremulaMapper.FromValue<MutableUser>(decoded);

        Assert.NotNull(hydrated);
        Assert.Equal("Alice", hydrated!.Name);
        Assert.Equal(34, hydrated.Age);
        Assert.Equal((short)-12, hydrated.Rank);
        Assert.Equal((byte)200, hydrated.Level);
        Assert.Equal(4.5f, hydrated.Rating);
        Assert.Equal(1234.56, hydrated.Balance);
        Assert.Equal(99.95m, hydrated.Credit);
        Assert.Equal(OrderStatus.Shipped, hydrated.Status);
        Assert.Equal(dt, hydrated.CreatedUtc);
        Assert.Equal(DateTimeKind.Utc, hydrated.CreatedUtc.Kind);
        Assert.Null(hydrated.OptionalScore);
        Assert.Null(hydrated.Nickname);
        Assert.Equal(0, hydrated.LoginCount);
        Assert.Null(hydrated.Secret);
    }

    [Fact]
    public void Structs_RecordStructAndMutableStruct()
    {
        var pt = new GeoPoint(45.5, -73.6);
        var rawPt = Cbor.Decode(Cbor.Encode(TremulaMapper.ToValue(pt)));
        Assert.Equal(pt, TremulaMapper.FromValue<GeoPoint>(rawPt));

        var bag = new MutableStruct { Label = "box", Weight = 42 };
        var rawBag = Cbor.Decode(Cbor.Encode(TremulaMapper.ToValue(bag)));
        var hydratedBag = TremulaMapper.FromValue<MutableStruct>(rawBag);
        Assert.Equal("box", hydratedBag.Label);
        Assert.Equal(42, hydratedBag.Weight);
    }

    [Fact]
    public void Collections_ListArraySetsFromTag258AndList_AndDictionaries()
    {
        var container = new ContainerCollections(
            ReadOnlyItems: [new CartItem("X", 1, 2.0m)],
            ItemArray: [new CartItem("Y", 2, 3.0m)],
            TagSet: new HashSet<string> { "alpha", "beta" },
            BySku: new Dictionary<string, CartItem> { ["X"] = new("X", 1, 2.0m) },
            Counts: new Dictionary<string, int> { ["a"] = 1, ["b"] = 2 });

        var wire = Assert.IsType<Dictionary<string, object?>>(TremulaMapper.ToValue(container));
        Assert.IsType<TremulaSet>(wire["TagSet"]);

        var decoded = Cbor.Decode(Cbor.Encode(wire));
        var hydrated = TremulaMapper.FromValue<ContainerCollections>(decoded);

        Assert.NotNull(hydrated);
        Assert.Single(hydrated!.ReadOnlyItems);
        Assert.Single(hydrated.ItemArray);
        Assert.Equal("Y", hydrated.ItemArray[0].Sku);
        Assert.True(hydrated.TagSet.SetEquals(["alpha", "beta"]));
        Assert.Equal(new CartItem("X", 1, 2.0m), hydrated.BySku["X"]);
        Assert.Equal(2, hydrated.Counts["b"]);

        // HashSet<string> also hydrates cleanly from a plain CBOR list
        var fromList = TremulaMapper.FromValue<HashSet<string>>(new List<object?> { "one", "two", "one" });
        Assert.NotNull(fromList);
        Assert.True(fromList!.SetEquals(["one", "two"]));

        // HashSet<string> hydrates cleanly from CBOR Tag 258 TremulaSet
        var fromTag258 = TremulaMapper.FromValue<HashSet<string>>(new TremulaSet("red", "blue"));
        Assert.NotNull(fromTag258);
        Assert.True(fromTag258!.SetEquals(["red", "blue"]));
    }

    [Fact]
    public void Enum_ParsesStringsCaseInsensitivelyNumericAndFlags()
    {
        Assert.Equal("Shipped", TremulaMapper.ToValue(OrderStatus.Shipped));
        Assert.Equal(OrderStatus.Shipped, TremulaMapper.FromValue<OrderStatus>("Shipped"));
        Assert.Equal(OrderStatus.Paid, TremulaMapper.FromValue<OrderStatus>("paid"));
        Assert.Equal(OrderStatus.Paid, TremulaMapper.FromValue<OrderStatus>(1L));

        var combo = Permissions.Read | Permissions.Write;
        var rawFlags = TremulaMapper.ToValue(combo);
        Assert.Equal(combo, TremulaMapper.FromValue<Permissions>(rawFlags));
        Assert.Equal(combo, TremulaMapper.FromValue<Permissions>(3L));
    }

    [Fact]
    public void JsonConstructor_SelectsAnnotatedConstructor()
    {
        var model = TremulaMapper.FromValue<MultiCtorModel>(new Dictionary<string, object?>
        {
            ["a"] = "hello",
            ["b"] = 77L,
        });
        Assert.NotNull(model);
        Assert.Equal("hello", model!.A);
        Assert.Equal(77, model.B);
    }

    [Fact]
    public void NullablePrimitivesAndNullTopLevel()
    {
        Assert.Null(TremulaMapper.ToValue(null));
        Assert.Null(TremulaMapper.FromValue<Session>(null));
        Assert.Null(TremulaMapper.FromValue<int?>(null));
        Assert.Equal(42, TremulaMapper.FromValue<int?>(42L));
        Assert.Null(TremulaMapper.FromValue<OrderStatus?>(null));
        Assert.Equal(OrderStatus.Paid, TremulaMapper.FromValue<OrderStatus?>("Paid"));
    }

    [Fact]
    public void ValidationErrors_ThrowTremulaMappingException()
    {
        // Null into non-nullable value type
        Assert.Throws<TremulaMappingException>(() => TremulaMapper.FromValue(null, typeof(int)));

        // Non-map into record/class
        Assert.Throws<TremulaMappingException>(() => TremulaMapper.FromValue<CartItem>("not-a-map"));

        // Missing required constructor field on positional record
        Assert.Throws<TremulaMappingException>(() => TremulaMapper.FromValue<CartItem>(new Dictionary<string, object?>
        {
            ["sku"] = "A1",
            // missing qty and price
        }));

        // Explicit null for non-nullable constructor parameter
        Assert.Throws<TremulaMappingException>(() => TremulaMapper.FromValue<CartItem>(new Dictionary<string, object?>
        {
            ["sku"] = null,
            ["qty"] = 1L,
            ["price"] = 1.0,
        }));

        // Missing C# `required` property
        Assert.Throws<TremulaMappingException>(() => TremulaMapper.FromValue<RequiredUser>(new Dictionary<string, object?>
        {
            ["Age"] = 20L,
        }));

        // Invalid enum string and undefined enum numeric value
        Assert.Throws<TremulaMappingException>(() => TremulaMapper.FromValue<OrderStatus>("Unknown"));
        Assert.Throws<TremulaMappingException>(() => TremulaMapper.FromValue<OrderStatus>(999L));

        // Numeric overflow and fractional double -> int
        Assert.Throws<TremulaMappingException>(() => TremulaMapper.FromValue<byte>(300L));
        Assert.Throws<TremulaMappingException>(() => TremulaMapper.FromValue<int>(1.5));
        Assert.Throws<TremulaMappingException>(() => TremulaMapper.FromValue<int>("123"));

        // Incompatible scalar types
        Assert.Throws<TremulaMappingException>(() => TremulaMapper.FromValue<bool>(1L));
        Assert.Throws<TremulaMappingException>(() => TremulaMapper.FromValue<string>(42L));
        Assert.Throws<TremulaMappingException>(() => TremulaMapper.FromValue<byte[]>("not-bytes"));
        Assert.Throws<TremulaMappingException>(() => TremulaMapper.FromValue<DateTimeOffset>("not-a-timestamp"));

        // Non-string dictionary keys
        Assert.Throws<TremulaMappingException>(() => TremulaMapper.ToValue(new Dictionary<int, string> { [1] = "a" }));
        Assert.Throws<TremulaMappingException>(() => TremulaMapper.FromValue<Dictionary<int, string>>(new Dictionary<string, object?> { ["1"] = "a" }));

        // Cyclic reference in ToValue
        var a = new NodeCycle { Name = "a" };
        a.Next = a;
        Assert.Throws<TremulaMappingException>(() => TremulaMapper.ToValue(a));

        // Unsigned 64-bit integer overflow in ToValue
        Assert.Throws<TremulaMappingException>(() => TremulaMapper.ToValue(ulong.MaxValue));

        // Abstract type cannot be deserialized
        Assert.Throws<TremulaMappingException>(() => TremulaMapper.FromValue<AbstractBase>(new Dictionary<string, object?> { ["Name"] = "x" }));
    }
}
