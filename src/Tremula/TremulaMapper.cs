using System.Collections;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text.Json.Serialization;

namespace Tremula;

/// <summary>
/// Zero-dependency object mapper between idiomatic .NET types (C# positional <c>record</c>s,
/// mutable <c>class</c>es, <c>struct</c>s, collections, enums, timestamps, and primitives)
/// and Tremula's restricted CBOR value graph.
/// Honors BCL <see cref="JsonPropertyNameAttribute"/>, <see cref="JsonIgnoreAttribute"/>,
/// and <see cref="JsonConstructorAttribute"/>.
/// </summary>
public static class TremulaMapper
{
    private static readonly ConcurrentDictionary<Type, TypeShape> ShapeCache = new();
    private static readonly ConcurrentDictionary<Type, TypeMapInfo> ObjectMapCache = new();

    private enum CollectionKind
    {
        None,
        Set,
        StringDictionary,
        NonStringDictionary,
        Enumerable,
    }

    private sealed record TypeShape(
        CollectionKind Kind,
        Type? ElementType,
        PropertyInfo? KvpKeyProperty,
        PropertyInfo? KvpValueProperty);

    private sealed record PropertyBinding(
        PropertyInfo Property,
        string WireName,
        JsonIgnoreCondition IgnoreCondition,
        bool CanRead,
        bool CanWrite,
        bool IsRequired,
        bool IsNonNullValue,
        bool IsNonNullRef,
        object? DefaultValue);

    private sealed record ParameterBinding(
        ParameterInfo Parameter,
        string WireName,
        PropertyBinding? MatchingProperty,
        bool IsRequired,
        bool IsNonNullValue,
        bool IsNonNullRef);

    private sealed class TypeMapInfo
    {
        public Type Type { get; }
        public PropertyBinding[] ReadableProperties { get; }
        public PropertyBinding[] RemainingWritableProperties { get; }
        public ConstructorInfo? Constructor { get; }
        public ParameterBinding[] ConstructorParameters { get; }
        public bool UseDefaultValueTypeCtor { get; }
        public string? InstantiationError { get; }

        public TypeMapInfo(
            Type type,
            PropertyBinding[] readableProperties,
            PropertyBinding[] remainingWritableProperties,
            ConstructorInfo? constructor,
            ParameterBinding[] constructorParameters,
            bool useDefaultValueTypeCtor,
            string? instantiationError)
        {
            Type = type;
            ReadableProperties = readableProperties;
            RemainingWritableProperties = remainingWritableProperties;
            Constructor = constructor;
            ConstructorParameters = constructorParameters;
            UseDefaultValueTypeCtor = useDefaultValueTypeCtor;
            InstantiationError = instantiationError;
        }
    }

    /// <summary>
    /// Recursively converts a .NET object graph into Tremula CBOR-compatible wire values
    /// (<c>null</c>, <see cref="bool"/>, <see cref="long"/>, <see cref="double"/>, <see cref="string"/>,
    /// <see cref="byte"/>[], UTC <see cref="DateTimeOffset"/>, <see cref="TremulaSet"/>,
    /// <see cref="List{T}"/> of <c>object?</c>, and <see cref="Dictionary{TKey, TValue}"/> with string keys).
    /// </summary>
    public static object? ToValue(object? obj)
    {
        if (obj is null)
            return null;

        return ToValueCore(obj, visited: null);
    }

    /// <summary>
    /// Hydrates a Tremula CBOR value into the specified .NET type <typeparamref name="T"/>.
    /// </summary>
    public static T? FromValue<T>(object? raw)
    {
        var result = FromValue(raw, typeof(T));
        return result is null ? default : (T)result;
    }

    /// <summary>
    /// Hydrates a Tremula CBOR value into the specified <paramref name="targetType"/>.
    /// </summary>
    public static object? FromValue(object? raw, Type targetType)
    {
        ArgumentNullException.ThrowIfNull(targetType);

        var underlying = Nullable.GetUnderlyingType(targetType);
        if (underlying is not null)
        {
            if (raw is null)
                return null;
            return FromValue(raw, underlying);
        }

        if (targetType == typeof(object))
            return raw;

        if (raw is null)
        {
            if (!targetType.IsValueType)
                return null;
            throw new TremulaMappingException($"Cannot convert null to non-nullable value type '{targetType.Name}'.");
        }

        if (targetType == typeof(string))
        {
            return raw is string s
                ? s
                : throw new TremulaMappingException($"Expected string for '{targetType.Name}', got '{raw.GetType().Name}'.");
        }

        if (targetType == typeof(bool))
        {
            return raw is bool b
                ? b
                : throw new TremulaMappingException($"Expected bool for '{targetType.Name}', got '{raw.GetType().Name}'.");
        }

        if (targetType == typeof(char))
        {
            if (raw is char c) return c;
            if (raw is string s && s.Length == 1) return s[0];
            throw new TremulaMappingException($"Expected single-character string for '{targetType.Name}', got '{raw.GetType().Name}'.");
        }

        if (targetType == typeof(byte[]))
        {
            if (raw is byte[] bytes) return bytes;
            if (raw is ReadOnlyMemory<byte> rom) return rom.ToArray();
            if (raw is Memory<byte> mem) return mem.ToArray();
            throw new TremulaMappingException($"Expected byte[] for '{targetType.Name}', got '{raw.GetType().Name}'.");
        }

        if (targetType == typeof(ReadOnlyMemory<byte>))
        {
            if (raw is byte[] bytes) return new ReadOnlyMemory<byte>(bytes);
            if (raw is ReadOnlyMemory<byte> rom) return rom;
            throw new TremulaMappingException($"Expected byte[] for '{targetType.Name}', got '{raw.GetType().Name}'.");
        }

        if (targetType == typeof(Memory<byte>))
        {
            if (raw is byte[] bytes) return new Memory<byte>(bytes);
            if (raw is Memory<byte> mem) return mem;
            throw new TremulaMappingException($"Expected byte[] for '{targetType.Name}', got '{raw.GetType().Name}'.");
        }

        if (targetType == typeof(DateTimeOffset))
            return ConvertToDateTimeOffset(raw);

        if (targetType == typeof(DateTime))
            return ConvertToDateTime(raw);

        if (targetType == typeof(Guid))
            return ConvertToGuid(raw);

        if (targetType.IsEnum)
            return ConvertToEnum(raw, targetType);

        if (IsNumericType(targetType))
            return ConvertNumber(raw, targetType);

        if (targetType == typeof(TremulaSet))
            return ConvertToTremulaSet(raw);

        if (targetType.IsArray)
        {
            if (targetType.GetArrayRank() != 1)
                throw new TremulaMappingException($"Multi-dimensional array type '{targetType.Name}' is not supported.");
            return ConvertToArray(raw, targetType.GetElementType()!);
        }

        if (TryConvertToGenericCollection(raw, targetType, out var collectionResult))
            return collectionResult;

        return ConvertToObject(raw, targetType);
    }

    // --- Serialization (ToValue) ---

    private static object? ToValueCore(object? obj, HashSet<object>? visited)
    {
        if (obj is null)
            return null;

        switch (obj)
        {
            case bool b:
                return b;
            case sbyte i:
                return (long)i;
            case byte i:
                return (long)i;
            case short i:
                return (long)i;
            case ushort i:
                return (long)i;
            case int i:
                return (long)i;
            case uint i:
                return (long)i;
            case long i:
                return i;
            case ulong u:
                if (u > (ulong)long.MaxValue)
                    throw new TremulaMappingException($"Unsigned integer {u} exceeds signed 64-bit CBOR range.");
                return (long)u;
            case Half h:
                return (double)h;
            case float f:
                return (double)f;
            case double d:
                return d;
            case decimal m:
                return (double)m;
            case char c:
                return c.ToString();
            case string s:
                return s;
            case Guid g:
                return g.ToString("D");
            case byte[] bytes:
                return bytes;
            case ReadOnlyMemory<byte> rom:
                return rom.ToArray();
            case Memory<byte> mem:
                return mem.ToArray();
            case DateTimeOffset dto:
                return dto.ToUniversalTime();
            case DateTime dt:
                return dt.Kind == DateTimeKind.Unspecified
                    ? new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc))
                    : new DateTimeOffset(dt).ToUniversalTime();
            case Enum e:
                return e.ToString();
        }

        var type = obj.GetType();
        bool trackCycle = !type.IsValueType;
        if (trackCycle)
        {
            visited ??= new HashSet<object>(ReferenceEqualityComparer.Instance);
            if (!visited.Add(obj))
                throw new TremulaMappingException($"Cyclic reference detected while mapping '{type.Name}'.");
        }

        try
        {
            if (obj is TremulaSet tset)
            {
                var mapped = new TremulaSet();
                foreach (var item in tset)
                    mapped.Add(ToValueCore(item, visited));
                return mapped;
            }

            var shape = ShapeCache.GetOrAdd(type, ComputeTypeShape);
            switch (shape.Kind)
            {
                case CollectionKind.Set:
                {
                    var mapped = new TremulaSet();
                    foreach (var item in (IEnumerable)obj)
                        mapped.Add(ToValueCore(item, visited));
                    return mapped;
                }

                case CollectionKind.NonStringDictionary:
                    throw new TremulaMappingException($"Dictionary key type for '{type.Name}' must be string.");

                case CollectionKind.StringDictionary:
                    return MapDictionaryToValue(obj, shape, visited);

                case CollectionKind.Enumerable:
                {
                    var list = new List<object?>();
                    foreach (var item in (IEnumerable)obj)
                        list.Add(ToValueCore(item, visited));
                    return list;
                }

                default:
                    return MapObjectToValue(obj, type, visited);
            }
        }
        finally
        {
            if (trackCycle)
                visited!.Remove(obj);
        }
    }

    private static Dictionary<string, object?> MapDictionaryToValue(object obj, TypeShape shape, HashSet<object>? visited)
    {
        if (obj is IDictionary<string, object?> genericObjDict)
        {
            var result = new Dictionary<string, object?>(genericObjDict.Count, StringComparer.Ordinal);
            foreach (var (k, v) in genericObjDict)
            {
                if (k is null)
                    throw new TremulaMappingException("Dictionary contains a null key.");
                result[k] = ToValueCore(v, visited);
            }
            return result;
        }

        if (obj is IDictionary nonGenericDict)
        {
            var result = new Dictionary<string, object?>(nonGenericDict.Count, StringComparer.Ordinal);
            foreach (DictionaryEntry entry in nonGenericDict)
            {
                if (entry.Key is not string keyStr)
                    throw new TremulaMappingException($"Dictionary keys must be strings, got '{entry.Key?.GetType().Name ?? "null"}'.");
                result[keyStr] = ToValueCore(entry.Value, visited);
            }
            return result;
        }

        // Custom IReadOnlyDictionary<string, T> not implementing non-generic IDictionary
        var map = new Dictionary<string, object?>(StringComparer.Ordinal);
        foreach (var entry in (IEnumerable)obj)
        {
            if (entry is null) continue;
            var key = shape.KvpKeyProperty!.GetValue(entry) as string
                ?? throw new TremulaMappingException("Dictionary keys must be non-null strings.");
            var val = shape.KvpValueProperty!.GetValue(entry);
            map[key] = ToValueCore(val, visited);
        }
        return map;
    }

    private static Dictionary<string, object?> MapObjectToValue(object obj, Type type, HashSet<object>? visited)
    {
        var mapInfo = GetObjectMapInfo(type);
        var props = mapInfo.ReadableProperties;
        var dict = new Dictionary<string, object?>(props.Length, StringComparer.Ordinal);

        for (int i = 0; i < props.Length; i++)
        {
            var prop = props[i];
            if (prop.IgnoreCondition == JsonIgnoreCondition.Always)
                continue;

            object? val = prop.Property.GetValue(obj);
            if (prop.IgnoreCondition == JsonIgnoreCondition.WhenWritingNull && val is null)
                continue;
            if (prop.IgnoreCondition == JsonIgnoreCondition.WhenWritingDefault && Equals(val, prop.DefaultValue))
                continue;

            dict[prop.WireName] = ToValueCore(val, visited);
        }

        return dict;
    }

    // --- Deserialization (FromValue) ---

    private static DateTimeOffset ConvertToDateTimeOffset(object raw) => raw switch
    {
        DateTimeOffset dto => dto.ToUniversalTime(),
        DateTime dt => dt.Kind == DateTimeKind.Unspecified
            ? new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc))
            : new DateTimeOffset(dt).ToUniversalTime(),
        string s when DateTimeOffset.TryParse(s, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsed)
            => parsed.ToUniversalTime(),
        _ => throw new TremulaMappingException($"Cannot convert '{raw.GetType().Name}' to DateTimeOffset."),
    };

    private static DateTime ConvertToDateTime(object raw) => raw switch
    {
        DateTimeOffset dto => dto.UtcDateTime,
        DateTime dt => dt.Kind == DateTimeKind.Unspecified
            ? DateTime.SpecifyKind(dt, DateTimeKind.Utc)
            : dt.ToUniversalTime(),
        string s when DateTimeOffset.TryParse(s, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsed)
            => parsed.UtcDateTime,
        _ => throw new TremulaMappingException($"Cannot convert '{raw.GetType().Name}' to DateTime."),
    };

    private static Guid ConvertToGuid(object raw) => raw switch
    {
        Guid g => g,
        string s when Guid.TryParse(s, out var parsed) => parsed,
        byte[] b when b.Length == 16 => new Guid(b),
        _ => throw new TremulaMappingException($"Cannot convert '{raw.GetType().Name}' to Guid."),
    };

    private static object ConvertToEnum(object raw, Type enumType)
    {
        if (raw.GetType() == enumType)
            return raw;

        bool isFlags = enumType.IsDefined(typeof(FlagsAttribute), inherit: false);

        if (raw is string s)
        {
            if (string.IsNullOrWhiteSpace(s))
                throw new TremulaMappingException($"Cannot convert empty string to enum '{enumType.Name}'.");

            if (Enum.TryParse(enumType, s, ignoreCase: true, out var parsed) && parsed is not null)
            {
                if (isFlags || Enum.IsDefined(enumType, parsed))
                    return parsed;
            }
            throw new TremulaMappingException($"Invalid value '{s}' for enum '{enumType.Name}'.");
        }

        if (IsIntegralNumber(raw))
        {
            var underlyingType = Enum.GetUnderlyingType(enumType);
            object converted = ConvertNumber(raw, underlyingType);
            object enumValue = Enum.ToObject(enumType, converted);
            if (!isFlags && !Enum.IsDefined(enumType, enumValue))
                throw new TremulaMappingException($"Numeric value '{raw}' is not defined for enum '{enumType.Name}'.");
            return enumValue;
        }

        throw new TremulaMappingException($"Cannot convert '{raw.GetType().Name}' to enum '{enumType.Name}'.");
    }

    private static bool IsNumericType(Type type) =>
        type == typeof(sbyte) || type == typeof(byte) ||
        type == typeof(short) || type == typeof(ushort) ||
        type == typeof(int) || type == typeof(uint) ||
        type == typeof(long) || type == typeof(ulong) ||
        type == typeof(float) || type == typeof(double) ||
        type == typeof(decimal) || type == typeof(Half);

    private static bool IsIntegralNumber(object raw) =>
        raw is sbyte or byte or short or ushort or int or uint or long or ulong;

    private static object ConvertNumber(object raw, Type targetType)
    {
        try
        {
            if (raw is sbyte or byte or short or ushort or int or uint or long)
            {
                long v = raw switch
                {
                    sbyte x => x,
                    byte x => x,
                    short x => x,
                    ushort x => x,
                    int x => x,
                    uint x => x,
                    long x => x,
                    _ => throw new UnreachableException(),
                };
                return ConvertFromInt64(v, targetType);
            }

            if (raw is ulong u)
                return ConvertFromUInt64(u, targetType);

            if (raw is Half or float or double)
            {
                double d = raw switch
                {
                    Half x => (double)x,
                    float x => x,
                    double x => x,
                    _ => throw new UnreachableException(),
                };
                return ConvertFromDouble(d, targetType);
            }

            if (raw is decimal m)
                return ConvertFromDecimal(m, targetType);
        }
        catch (OverflowException ex)
        {
            throw new TremulaMappingException($"Numeric value '{raw}' is out of range for '{targetType.Name}'.", ex);
        }

        throw new TremulaMappingException($"Cannot convert '{raw.GetType().Name}' to numeric type '{targetType.Name}'.");
    }

    private static object ConvertFromInt64(long v, Type targetType)
    {
        checked
        {
            if (targetType == typeof(long)) return v;
            if (targetType == typeof(int)) return (int)v;
            if (targetType == typeof(short)) return (short)v;
            if (targetType == typeof(sbyte)) return (sbyte)v;
            if (targetType == typeof(byte)) return (byte)v;
            if (targetType == typeof(ushort)) return (ushort)v;
            if (targetType == typeof(uint)) return (uint)v;
            if (targetType == typeof(ulong)) return (ulong)v;
            if (targetType == typeof(double)) return (double)v;
            if (targetType == typeof(float)) return (float)v;
            if (targetType == typeof(decimal)) return (decimal)v;
            if (targetType == typeof(Half)) return (Half)v;
        }
        throw new TremulaMappingException($"Unsupported numeric target type '{targetType.Name}'.");
    }

    private static object ConvertFromUInt64(ulong v, Type targetType)
    {
        checked
        {
            if (targetType == typeof(ulong)) return v;
            if (targetType == typeof(long)) return (long)v;
            if (targetType == typeof(int)) return (int)v;
            if (targetType == typeof(short)) return (short)v;
            if (targetType == typeof(sbyte)) return (sbyte)v;
            if (targetType == typeof(byte)) return (byte)v;
            if (targetType == typeof(ushort)) return (ushort)v;
            if (targetType == typeof(uint)) return (uint)v;
            if (targetType == typeof(double)) return (double)v;
            if (targetType == typeof(float)) return (float)v;
            if (targetType == typeof(decimal)) return (decimal)v;
            if (targetType == typeof(Half)) return (Half)v;
        }
        throw new TremulaMappingException($"Unsupported numeric target type '{targetType.Name}'.");
    }

    private static object ConvertFromDouble(double d, Type targetType)
    {
        if (targetType == typeof(double)) return d;
        if (targetType == typeof(float)) return (float)d;
        if (targetType == typeof(Half)) return (Half)d;

        if (!double.IsFinite(d))
            throw new TremulaMappingException($"Non-finite floating-point value '{d}' cannot be converted to '{targetType.Name}'.");

        if (targetType == typeof(decimal))
        {
            checked { return (decimal)d; }
        }

        if (Math.Truncate(d) != d)
            throw new TremulaMappingException($"Fractional value '{d}' cannot be converted to integral type '{targetType.Name}'.");

        if (targetType == typeof(ulong))
        {
            if (d < 0 || d >= 18446744073709551616.0)
                throw new OverflowException();
            return (ulong)d;
        }

        if (d < long.MinValue || d >= 9223372036854775808.0)
            throw new OverflowException();

        return ConvertFromInt64((long)d, targetType);
    }

    private static object ConvertFromDecimal(decimal m, Type targetType)
    {
        if (targetType == typeof(decimal)) return m;
        if (targetType == typeof(double)) return (double)m;
        if (targetType == typeof(float)) return (float)m;
        if (targetType == typeof(Half)) return (Half)(double)m;

        if (decimal.Truncate(m) != m)
            throw new TremulaMappingException($"Fractional value '{m}' cannot be converted to integral type '{targetType.Name}'.");

        checked
        {
            if (targetType == typeof(long)) return (long)m;
            if (targetType == typeof(int)) return (int)m;
            if (targetType == typeof(short)) return (short)m;
            if (targetType == typeof(sbyte)) return (sbyte)m;
            if (targetType == typeof(byte)) return (byte)m;
            if (targetType == typeof(ushort)) return (ushort)m;
            if (targetType == typeof(uint)) return (uint)m;
            if (targetType == typeof(ulong)) return (ulong)m;
        }
        throw new TremulaMappingException($"Unsupported numeric target type '{targetType.Name}'.");
    }

    private static TremulaSet ConvertToTremulaSet(object raw)
    {
        if (raw is TremulaSet ts)
            return ts;

        var items = ExtractSequence(raw, typeof(TremulaSet));
        return new TremulaSet(items);
    }

    private static Array ConvertToArray(object raw, Type elementType)
    {
        var items = ExtractSequence(raw, elementType.MakeArrayType());
        var arr = Array.CreateInstance(elementType, items.Count);
        for (int i = 0; i < items.Count; i++)
            arr.SetValue(FromValue(items[i], elementType), i);
        return arr;
    }

    private static bool TryConvertToGenericCollection(object raw, Type targetType, out object? result)
    {
        result = null;
        if (!targetType.IsGenericType)
            return false;

        var def = targetType.GetGenericTypeDefinition();
        var args = targetType.GetGenericArguments();

        if (def == typeof(List<>) ||
            def == typeof(IList<>) ||
            def == typeof(ICollection<>) ||
            def == typeof(IReadOnlyList<>) ||
            def == typeof(IReadOnlyCollection<>) ||
            def == typeof(IEnumerable<>))
        {
            var elemType = args[0];
            var items = ExtractSequence(raw, targetType);
            var listType = typeof(List<>).MakeGenericType(elemType);
            var list = (IList)Activator.CreateInstance(listType, items.Count)!;
            for (int i = 0; i < items.Count; i++)
                list.Add(FromValue(items[i], elemType));
            result = list;
            return true;
        }

        if (def == typeof(HashSet<>) ||
            def == typeof(ISet<>) ||
            def == typeof(IReadOnlySet<>) ||
            def == typeof(SortedSet<>))
        {
            var elemType = args[0];
            var items = ExtractSequence(raw, targetType);
            var concreteType = def == typeof(SortedSet<>)
                ? typeof(SortedSet<>).MakeGenericType(elemType)
                : typeof(HashSet<>).MakeGenericType(elemType);
            var set = Activator.CreateInstance(concreteType)!;
            var addMethod = concreteType.GetMethod("Add", [elemType])!;
            for (int i = 0; i < items.Count; i++)
                addMethod.Invoke(set, [FromValue(items[i], elemType)]);
            result = set;
            return true;
        }

        if (def == typeof(Dictionary<,>) ||
            def == typeof(IDictionary<,>) ||
            def == typeof(IReadOnlyDictionary<,>))
        {
            var keyType = args[0];
            var valueType = args[1];
            if (keyType != typeof(string))
                throw new TremulaMappingException($"Dictionary key type for '{targetType.Name}' must be string, got '{keyType.Name}'.");

            var rawMap = ExtractStringMap(raw, targetType);
            var dictType = typeof(Dictionary<,>).MakeGenericType(typeof(string), valueType);
            var dict = (IDictionary)Activator.CreateInstance(dictType, rawMap.Count, StringComparer.Ordinal)!;
            foreach (var (k, v) in rawMap)
                dict[k] = FromValue(v, valueType);
            result = dict;
            return true;
        }

        return false;
    }

    private static object ConvertToObject(object raw, Type targetType)
    {
        var mapInfo = GetObjectMapInfo(targetType);
        if (mapInfo.InstantiationError is not null)
            throw new TremulaMappingException(mapInfo.InstantiationError);

        var rawMap = ExtractStringMap(raw, targetType);
        Dictionary<string, object?>? ciMap = null;

        bool TryLookup(string wireName, out object? value)
        {
            if (rawMap.TryGetValue(wireName, out value))
                return true;

            ciMap ??= BuildCaseInsensitiveMap(rawMap);
            return ciMap.TryGetValue(wireName, out value);
        }

        object instance;
        if (mapInfo.UseDefaultValueTypeCtor)
        {
            instance = Activator.CreateInstance(targetType)!;
        }
        else if (mapInfo.ConstructorParameters.Length == 0)
        {
            instance = mapInfo.Constructor!.Invoke(null);
        }
        else
        {
            var paramBindings = mapInfo.ConstructorParameters;
            var args = new object?[paramBindings.Length];

            for (int i = 0; i < paramBindings.Length; i++)
            {
                var pb = paramBindings[i];
                if (TryLookup(pb.WireName, out var rawFieldVal))
                {
                    if (rawFieldVal is null)
                    {
                        if (pb.IsNonNullValue || pb.IsNonNullRef)
                            throw new TremulaMappingException($"Field '{pb.WireName}' on '{targetType.Name}' cannot be null.");
                        args[i] = null;
                    }
                    else
                    {
                        args[i] = FromValue(rawFieldVal, pb.Parameter.ParameterType);
                    }
                }
                else if (pb.Parameter.HasDefaultValue)
                {
                    args[i] = pb.Parameter.DefaultValue;
                }
                else if (pb.IsRequired)
                {
                    throw new TremulaMappingException($"Missing required field '{pb.WireName}' for '{targetType.Name}'.");
                }
                else
                {
                    args[i] = null;
                }
            }

            try
            {
                instance = mapInfo.Constructor!.Invoke(args);
            }
            catch (TargetInvocationException tie) when (tie.InnerException is not null)
            {
                throw new TremulaMappingException(
                    $"Failed to construct '{targetType.Name}': {tie.InnerException.Message}",
                    tie.InnerException);
            }
        }

        var remaining = mapInfo.RemainingWritableProperties;
        for (int i = 0; i < remaining.Length; i++)
        {
            var prop = remaining[i];
            if (prop.IgnoreCondition == JsonIgnoreCondition.Always)
                continue;

            if (TryLookup(prop.WireName, out var rawPropVal))
            {
                if (rawPropVal is null)
                {
                    if (prop.IsNonNullValue)
                        throw new TremulaMappingException($"Property '{prop.WireName}' on '{targetType.Name}' cannot be null.");
                    prop.Property.SetValue(instance, null);
                }
                else
                {
                    var converted = FromValue(rawPropVal, prop.Property.PropertyType);
                    prop.Property.SetValue(instance, converted);
                }
            }
            else if (prop.IsRequired)
            {
                throw new TremulaMappingException($"Missing required property '{prop.WireName}' for '{targetType.Name}'.");
            }
        }

        return instance;
    }

    // --- Helpers & Reflection Metadata Cache ---

    private static List<object?> ExtractSequence(object raw, Type targetType)
    {
        if (raw is List<object?> list)
            return list;
        if (raw is TremulaSet set)
            return set.ToList();
        if (raw is string or byte[] or IDictionary)
            throw new TremulaMappingException($"Expected sequence for '{targetType.Name}', got '{raw.GetType().Name}'.");
        if (raw is IEnumerable enumerable)
        {
            var result = new List<object?>();
            foreach (var item in enumerable)
                result.Add(item);
            return result;
        }
        throw new TremulaMappingException($"Expected sequence for '{targetType.Name}', got '{raw.GetType().Name}'.");
    }

    private static Dictionary<string, object?> ExtractStringMap(object raw, Type targetType)
    {
        if (raw is Dictionary<string, object?> dict)
            return dict;

        if (raw is IDictionary<string, object?> genericDict)
            return new Dictionary<string, object?>(genericDict, StringComparer.Ordinal);

        if (raw is IReadOnlyDictionary<string, object?> roDict)
        {
            var copy = new Dictionary<string, object?>(roDict.Count, StringComparer.Ordinal);
            foreach (var (k, v) in roDict)
                copy[k] = v;
            return copy;
        }

        if (raw is IDictionary nonGeneric)
        {
            var copy = new Dictionary<string, object?>(nonGeneric.Count, StringComparer.Ordinal);
            foreach (DictionaryEntry entry in nonGeneric)
            {
                if (entry.Key is not string keyStr)
                    throw new TremulaMappingException($"Map keys must be strings when mapping to '{targetType.Name}', got '{entry.Key?.GetType().Name ?? "null"}'.");
                copy[keyStr] = entry.Value;
            }
            return copy;
        }

        throw new TremulaMappingException($"Expected map to deserialize '{targetType.Name}', got '{raw.GetType().Name}'.");
    }

    private static Dictionary<string, object?> BuildCaseInsensitiveMap(Dictionary<string, object?> source)
    {
        var ci = new Dictionary<string, object?>(source.Count, StringComparer.OrdinalIgnoreCase);
        foreach (var (k, v) in source)
            ci.TryAdd(k, v);
        return ci;
    }

    private static TypeShape ComputeTypeShape(Type type)
    {
        foreach (var iface in EnumerateSelfAndInterfaces(type))
        {
            if (!iface.IsGenericType) continue;
            var def = iface.GetGenericTypeDefinition();
            if (def == typeof(ISet<>) || def == typeof(IReadOnlySet<>))
                return new TypeShape(CollectionKind.Set, iface.GetGenericArguments()[0], null, null);
        }

        foreach (var iface in EnumerateSelfAndInterfaces(type))
        {
            if (!iface.IsGenericType) continue;
            var def = iface.GetGenericTypeDefinition();
            if (def == typeof(IDictionary<,>) || def == typeof(IReadOnlyDictionary<,>))
            {
                var args = iface.GetGenericArguments();
                if (args[0] == typeof(string))
                {
                    var kvpType = typeof(KeyValuePair<,>).MakeGenericType(args[0], args[1]);
                    return new TypeShape(
                        CollectionKind.StringDictionary,
                        args[1],
                        kvpType.GetProperty("Key"),
                        kvpType.GetProperty("Value"));
                }
                return new TypeShape(CollectionKind.NonStringDictionary, args[1], null, null);
            }
        }

        if (typeof(IDictionary).IsAssignableFrom(type))
            return new TypeShape(CollectionKind.StringDictionary, typeof(object), null, null);

        if (typeof(IEnumerable).IsAssignableFrom(type))
            return new TypeShape(CollectionKind.Enumerable, null, null, null);

        return new TypeShape(CollectionKind.None, null, null, null);
    }

    private static IEnumerable<Type> EnumerateSelfAndInterfaces(Type type)
    {
        yield return type;
        foreach (var iface in type.GetInterfaces())
            yield return iface;
    }

    private static TypeMapInfo GetObjectMapInfo(Type type) =>
        ObjectMapCache.GetOrAdd(type, BuildObjectMapInfo);

    private static TypeMapInfo BuildObjectMapInfo(Type type)
    {
        var nullabilityCtx = new NullabilityInfoContext();

        // Discover public instance non-indexer properties, resolving `new` overrides to most-derived
        var rawProps = type.GetProperties(BindingFlags.Public | BindingFlags.Instance);
        var byName = new Dictionary<string, PropertyInfo>(StringComparer.Ordinal);
        foreach (var prop in rawProps)
        {
            if (prop.GetIndexParameters().Length > 0)
                continue;

            if (!byName.TryGetValue(prop.Name, out var existing) ||
                IsMoreDerived(prop.DeclaringType, existing.DeclaringType))
            {
                byName[prop.Name] = prop;
            }
        }

        var allBindings = new List<PropertyBinding>(byName.Count);
        foreach (var prop in byName.Values)
        {
            var ignoreAttr = prop.GetCustomAttribute<JsonIgnoreAttribute>(inherit: true);
            var ignoreCondition = ignoreAttr?.Condition ?? JsonIgnoreCondition.Never;
            var nameAttr = prop.GetCustomAttribute<JsonPropertyNameAttribute>(inherit: true);
            string wireName = nameAttr?.Name ?? prop.Name;
            bool canRead = prop.CanRead && prop.GetMethod is { IsPublic: true };
            bool canWrite = prop.CanWrite && prop.SetMethod is { IsPublic: true };
            bool isRequired = prop.IsDefined(typeof(RequiredMemberAttribute), inherit: true);
            bool isNonNullValue = prop.PropertyType.IsValueType && Nullable.GetUnderlyingType(prop.PropertyType) is null;
            bool isNonNullRef = false;
            if (!prop.PropertyType.IsValueType)
            {
                var info = nullabilityCtx.Create(prop);
                isNonNullRef = info.WriteState == NullabilityState.NotNull;
            }
            object? defaultValue = prop.PropertyType.IsValueType ? Activator.CreateInstance(prop.PropertyType) : null;

            allBindings.Add(new PropertyBinding(
                prop,
                wireName,
                ignoreCondition,
                canRead,
                canWrite,
                isRequired,
                isNonNullValue,
                isNonNullRef,
                defaultValue));
        }

        var readable = allBindings.Where(static p => p.CanRead).ToArray();

        if (type.IsAbstract || type.IsInterface || type.ContainsGenericParameters)
        {
            return new TypeMapInfo(
                type,
                readable,
                [],
                constructor: null,
                constructorParameters: [],
                useDefaultValueTypeCtor: false,
                instantiationError: $"Cannot deserialize abstract, interface, or open generic type '{type.Name}'.");
        }

        var ctors = type.GetConstructors(BindingFlags.Public | BindingFlags.Instance);
        var (selectedCtor, useDefaultValueTypeCtor, ctorError) = SelectConstructor(type, ctors, allBindings);
        if (ctorError is not null)
        {
            return new TypeMapInfo(type, readable, [], null, [], false, ctorError);
        }

        var paramBindings = Array.Empty<ParameterBinding>();
        var boundProperties = new HashSet<PropertyInfo>();

        if (selectedCtor is not null)
        {
            var parameters = selectedCtor.GetParameters();
            paramBindings = new ParameterBinding[parameters.Length];

            for (int i = 0; i < parameters.Length; i++)
            {
                var param = parameters[i];
                var matchingProp = FindMatchingProperty(param.Name ?? string.Empty, allBindings);
                if (matchingProp is not null)
                    boundProperties.Add(matchingProp.Property);

                string wireName = matchingProp?.WireName ?? param.Name ?? string.Empty;
                bool isNonNullValue = param.ParameterType.IsValueType && Nullable.GetUnderlyingType(param.ParameterType) is null;
                bool isNonNullRef = false;
                if (!param.ParameterType.IsValueType)
                {
                    var pNull = nullabilityCtx.Create(param);
                    isNonNullRef = pNull.ReadState == NullabilityState.NotNull;
                }
                bool isRequired = !param.HasDefaultValue && (isNonNullValue || isNonNullRef);

                paramBindings[i] = new ParameterBinding(
                    param,
                    wireName,
                    matchingProp,
                    isRequired,
                    isNonNullValue,
                    isNonNullRef);
            }
        }

        var remainingWritable = allBindings
            .Where(p => p.CanWrite && !boundProperties.Contains(p.Property))
            .ToArray();

        return new TypeMapInfo(
            type,
            readable,
            remainingWritable,
            selectedCtor,
            paramBindings,
            useDefaultValueTypeCtor,
            instantiationError: null);
    }

    private static (ConstructorInfo? Ctor, bool UseDefaultValueTypeCtor, string? Error) SelectConstructor(
        Type type,
        ConstructorInfo[] ctors,
        List<PropertyBinding> properties)
    {
        var annotated = ctors.Where(static c => c.IsDefined(typeof(JsonConstructorAttribute), inherit: false)).ToArray();
        if (annotated.Length == 1)
            return (annotated[0], false, null);
        if (annotated.Length > 1)
            return (null, false, $"Type '{type.Name}' has multiple constructors marked with [JsonConstructor].");

        if (ctors.Length == 0)
        {
            return type.IsValueType
                ? (null, true, null)
                : (null, false, $"Type '{type.Name}' has no public constructor.");
        }

        var parameterless = ctors.FirstOrDefault(static c => c.GetParameters().Length == 0);
        if (parameterless is not null)
            return (parameterless, false, null);

        if (ctors.Length == 1)
            return (ctors[0], false, null);

        // Multiple parameterized constructors: choose the one with the most parameters where every parameter matches a property
        ConstructorInfo? best = null;
        int bestCount = -1;
        bool tie = false;

        foreach (var ctor in ctors)
        {
            var parameters = ctor.GetParameters();
            bool allMatch = true;
            foreach (var p in parameters)
            {
                if (FindMatchingProperty(p.Name ?? string.Empty, properties) is null)
                {
                    allMatch = false;
                    break;
                }
            }
            if (!allMatch)
                continue;

            if (parameters.Length > bestCount)
            {
                best = ctor;
                bestCount = parameters.Length;
                tie = false;
            }
            else if (parameters.Length == bestCount)
            {
                tie = true;
            }
        }

        if (best is not null && !tie)
            return (best, false, null);

        return (null, false, $"Type '{type.Name}' has ambiguous constructors; mark the desired constructor with [JsonConstructor].");
    }

    private static PropertyBinding? FindMatchingProperty(string paramName, List<PropertyBinding> properties)
    {
        for (int i = 0; i < properties.Count; i++)
        {
            if (string.Equals(properties[i].Property.Name, paramName, StringComparison.Ordinal))
                return properties[i];
        }
        for (int i = 0; i < properties.Count; i++)
        {
            if (string.Equals(properties[i].Property.Name, paramName, StringComparison.OrdinalIgnoreCase))
                return properties[i];
        }
        return null;
    }

    private static bool IsMoreDerived(Type? candidate, Type? existing)
    {
        if (candidate is null || existing is null) return false;
        return candidate.IsSubclassOf(existing);
    }
}
