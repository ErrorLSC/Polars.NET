using System.Data;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using Apache.Arrow;
using Apache.Arrow.Types;
using Microsoft.FSharp.Core;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Data.Database;
using Kaminari.Sazanami.Marshalling;

namespace Kaminari.Sazanami.Arrow.TypeSystem;

public static class ArrowTypeResolver
{
    // =================================================================================
    // 1. DataReader -> Arrow Schema (Entry Point)
    // =================================================================================
    public static Schema GetSchemaFromDataReader(IDataReader reader)
    {
        List<Field> fields = [];
        Decimal128Type?[]? declared = null;
        bool widened = SystemDataSqlite.Gives(reader);

        for (int i = 0; i < reader.FieldCount; i++)
        {
            var name = reader.GetName(i);
            var netType = reader.GetFieldType(i);
            if (widened) netType = SystemDataSqlite.Stored(netType);

            // 1. Resolve Arrow Type
            var arrowType = GetArrowTypeFromNetType(netType);
            if (netType == typeof(decimal)) arrowType = (declared ??= DeclaredDecimals.Of(reader))[i] ?? arrowType;

            // 2. Create Field
            var field = new Field(name, arrowType, nullable: true, WideIntegerMarker(netType));

            // 3. Add
            fields.Add(field);
        }

        if (fields.Count != reader.FieldCount)
        {
            throw new InvalidOperationException($"[Resolver Bug] Reader has {reader.FieldCount} fields but generated {fields.Count} schema fields.");
        }

        return new Schema(fields, null);
    }

    // =================================================================================
    // 2. .NET Type -> Arrow Type
    // =================================================================================
    /// <summary>
    /// The Arrow type of a .NET type. A type (or a nested element, key, value or member type) without an Arrow
    /// representation is mapped to a string type; a type that contains itself is refused.
    /// </summary>
    public static IArrowType GetArrowTypeFromNetType(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)]
        Type type)
        => ResolveArrowType(type, strict: false, [])!;

    /// <summary>
    /// The Arrow type of a .NET type, or null when the type, or any nested element, key, value or member type,
    /// has no Arrow representation (object, enums, types without readable members, types that contain themselves, ...).
    /// </summary>
    public static IArrowType? TryGetArrowTypeFromNetType(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)]
        Type type)
        => ResolveArrowType(type, strict: true, []);

    /// <summary>What a Nullable, an F# option or a value option holds; null for another type.</summary>
    private static Type? OptionalPayload(Type type) =>
        Nullable.GetUnderlyingType(type)
        ?? (type.IsGenericType && type.GetGenericTypeDefinition() is var definition
            && (definition == typeof(FSharpOption<>) || definition == typeof(FSharpValueOption<>))
                ? type.GetGenericArguments()[0]
                : null);

    /// <summary>
    /// Maps a .NET type to its Arrow type. A type without an Arrow representation maps to a string type, or,
    /// when <paramref name="strict"/>, to null, which then also makes every enclosing type null.
    /// <paramref name="enclosing"/> holds the types being resolved around this one: one of them again has no Arrow
    /// layout (null when strict, else refused).
    /// </summary>
    private static IArrowType? ResolveArrowType(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)]
        Type type,
        bool strict,
        Stack<Type> enclosing)
    {
        // An option of an option has no layout: one null tells None from Some None no more.
        if (strict && OptionalPayload(type) is { } payload && OptionalPayload(payload) is not null) return null;

        // Nullable<T>, F# option and value option are stored as their value, or null.
        Type coreType = ClrTypeHelper.UnwrapCoreType(type);

        // 1. Primitives
        if (coreType == typeof(sbyte)) return Int8Type.Default;
        if (coreType == typeof(short)) return Int16Type.Default;
        if (coreType == typeof(int)) return Int32Type.Default;
        if (coreType == typeof(long)) return Int64Type.Default;
        if (coreType == typeof(byte)) return UInt8Type.Default;
        if (coreType == typeof(ushort)) return UInt16Type.Default;
        if (coreType == typeof(uint)) return UInt32Type.Default;
        if (coreType == typeof(ulong)) return UInt64Type.Default;
        if (coreType == typeof(Half)) return HalfFloatType.Default;
        if (coreType == typeof(float)) return FloatType.Default;
        if (coreType == typeof(double)) return DoubleType.Default;
        if (coreType == typeof(bool)) return BooleanType.Default;
        if (coreType == typeof(decimal)) return new Decimal128Type(38, 18);
        // The marker of the field tells them from decimals (WideIntegerMarker); a bare type cannot, hence none when strict.
        if (WideIntegers.KindOf(coreType) is not null) return strict ? null : WideIntegers.Type;

        // 2. String & Binary
        if (coreType == typeof(string) || coreType == typeof(char)) return StringViewType.Default;
        if (coreType == typeof(Guid) || coreType == typeof(byte[])) return BinaryViewType.Default;

        // 3. Date & Time
        if (coreType == typeof(TimeOnly)) return new Time64Type(TimeUnit.Nanosecond);
        if (coreType == typeof(TimeSpan)) return DurationType.Microsecond;

        if (coreType == typeof(DateOnly)) return Date32Type.Default;
        if (coreType == typeof(DateTime)) return new TimestampType(TimeUnit.Microsecond, null as string);
        if (coreType == typeof(DateTimeOffset)) return new TimestampType(TimeUnit.Microsecond, "UTC");

        // 4. Complex Types (Recursive)
        if (enclosing.Contains(coreType) || enclosing.Count == MaxNesting)
        {
            return strict ? null : throw new NotSupportedException($"Type {coreType} contains itself; recursive types have no Arrow layout.");
        }
        enclosing.Push(coreType);
        IArrowType? nested = ResolveNestedType(coreType, strict, enclosing);
        enclosing.Pop();
        return nested;
    }

    /// <summary>The nesting no data comes near: a generic type that nests ever new types of itself is met this deep.</summary>
    private const int MaxNesting = 64;

    private static IArrowType? ResolveNestedType(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)]
        Type coreType,
        bool strict,
        Stack<Type> enclosing)
    {
        // Map / Dictionary
        Type? dictInterface = (coreType.IsGenericType && coreType.GetGenericTypeDefinition() == typeof(IDictionary<,>)
            ? coreType
            : coreType.GetInterfaces().FirstOrDefault(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IDictionary<,>))) ?? (coreType.IsGenericType && coreType.GetGenericTypeDefinition() == typeof(IReadOnlyDictionary<,>)
                ? coreType
                : coreType.GetInterfaces().FirstOrDefault(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IReadOnlyDictionary<,>)));
        if (dictInterface != null)
        {
            var args = dictInterface.GetGenericArguments();
            var keyArrowType = ResolveArrowType(args[0], strict, enclosing);
            var valueArrowType = ResolveArrowType(args[1], strict, enclosing);
            if (keyArrowType == null || valueArrowType == null) return null;

            return new MapType(keyArrowType, valueArrowType, nullable: true, keySorted: false);
        }
        // List / Array
        if (coreType != typeof(string))
        {
            Type? elementType = ClrTypeHelper.TryGetEnumerableElementType(coreType);
            if (elementType != null)
            {
                var innerField = ResolveField("item", elementType, strict, enclosing);
                return innerField == null ? null : new LargeListType(innerField);
            }
        }

        // Struct / Class (Reflection for UserMeta, etc.)
        if (!coreType.IsPrimitive && !coreType.IsEnum && coreType != typeof(object))
        {
            var members = GetReadableMembers(coreType);
            if (members.Length > 0)
            {
                List<Field> fields = [];
                foreach (var member in members)
                {
                    if (ResolveField(member.Name, GetMemberType(member), strict, enclosing) is not { } field) return null;
                    fields.Add(field);
                }
                return new StructType(fields);
            }
        }

        // No Arrow representation
        return strict ? null : StringViewType.Default;
    }

    // =================================================================================
    // 3. Helpers (Reflection & Struct Support)
    // =================================================================================

    public static Field ResolveField(string name,
    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)]
    Type type)
        => ResolveField(name, type, strict: false, [])!;

    private static Field? ResolveField(string name,
    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)]
    Type type,
    bool strict,
    Stack<Type> enclosing)
    {
        bool isNullable = ClrTypeHelper.AcceptsNull(type);
        IArrowType? arrowType = ResolveArrowType(type, strict, enclosing);

        return arrowType == null ? null : new Field(name, arrowType, isNullable, WideIntegerMarker(type));
    }

    /// <summary>The field metadata of a column of 128-bit integers or BigIntegers (<see cref="WideIntegers"/>); null for any other type.</summary>
    private static Dictionary<string, string>? WideIntegerMarker(Type type) =>
        WideIntegers.KindOf(ClrTypeHelper.UnwrapCoreType(type)) is { } kind ? new() { [WideIntegers.MetadataKey] = kind } : null;

    public static MemberInfo[] GetReadableMembers(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)]
        Type type)
    {
        var properties = ClrTypeHelper.GetModelProperties(type)
            .Where(p => !p.PropertyType.IsInterface && !p.PropertyType.IsAbstract);

        var flags = BindingFlags.Public | BindingFlags.Instance;
        var fields = type.GetFields(flags)
            .Where(f => !f.FieldType.IsInterface && !f.FieldType.IsAbstract);

        return [.. properties, .. fields];
    }

    public static Type GetMemberType(
        MemberInfo member)
    {
        return member switch
        {
            PropertyInfo p => p.PropertyType,
            FieldInfo f => f.FieldType,
            _ => throw new NotSupportedException($"Member {member.Name} is not a Property or Field.")
        };
    }

    // =================================================================================
    // 4. Reverse Mapping (Arrow -> .NET) - Keep this for ArrowToDbStream
    // =================================================================================
    public static Type GetNetTypeFromArrowType(IArrowType arrowType) => GetNetTypeFromArrowType(arrowType, nullableItems: false);

    /// <param name="arrowType">The Arrow type.</param>
    /// <param name="nullableItems">Whether the values within lists and maps are of types that hold a null: <c>int?[]</c>, not <c>int[]</c>.</param>
    internal static Type GetNetTypeFromArrowType(IArrowType arrowType, bool nullableItems)
    {
        Type Item(IArrowType item)
        {
            Type type = GetNetTypeFromArrowType(item, nullableItems);
            return nullableItems && type.IsValueType ? typeof(Nullable<>).MakeGenericType(type) : type;
        }
        return arrowType switch
        {
            ListType list => Item(list.ValueDataType).MakeArrayType(),
            LargeListType largeList => Item(largeList.ValueDataType).MakeArrayType(),
            FixedSizeListType fixedSizeList => Item(fixedSizeList.ValueDataType).MakeArrayType(),
            DictionaryType dict => GetNetTypeFromArrowType(dict.ValueType, nullableItems),

            // A map is read as a dictionary (a key repeated in a map keeps its first value).
            MapType map => typeof(Dictionary<,>).MakeGenericType(
                                GetNetTypeFromArrowType(map.KeyField.DataType, nullableItems: false),
                                Item(map.ValueField.DataType)),

            // Structs have heterogeneous fields. Without runtime code generation,
            // mapping to an array of objects or a dynamic expando is the safest fallback.
            StructType => typeof(object[]),

            // Union types can be any of the defined variants, so we fallback to object.
            // (In F# API layer, this could be mapped to a true Discriminated Union later)
            UnionType => typeof(object),
            Int8Type => typeof(sbyte),
            Int16Type => typeof(short),
            Int32Type => typeof(int),
            Int64Type => typeof(long),
            UInt8Type => typeof(byte),
            UInt16Type => typeof(ushort),
            UInt32Type => typeof(uint),
            UInt64Type => typeof(ulong),
            HalfFloatType => typeof(Half),
            FloatType => typeof(float),
            DoubleType => typeof(double),
            BooleanType => typeof(bool),
            Decimal32Type or Decimal64Type or Decimal128Type or Decimal256Type => typeof(decimal),
            StringType => typeof(string),
            LargeStringType => typeof(string),
            StringViewType => typeof(string),
            TimestampType ts => string.IsNullOrEmpty(ts.Timezone) ? typeof(DateTime) : typeof(DateTimeOffset),
            Date32Type => typeof(DateOnly),
            Date64Type => typeof(DateTime),
            Time32Type or Time64Type => typeof(TimeOnly),
            DurationType => typeof(TimeSpan),
            BinaryType => typeof(byte[]),
            LargeBinaryType => typeof(byte[]),
            BinaryViewType => typeof(byte[]),
            FixedSizeBinaryType { ByteWidth: 16 } => typeof(Guid), // (the decimals are above)
            FixedSizeBinaryType => typeof(byte[]),
            _ => typeof(object)
        };
    }

    public static IArrowType? TryGetArrowType([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type? type)
    {
        if (type == null) return null;
        try { return GetArrowTypeFromNetType(type); }
        catch { return null; }
    }
}
