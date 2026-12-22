using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;
using System.Diagnostics;
using System.Linq.Expressions;
using System.Numerics;
using System.Reflection;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Data.Generated;
using Kaminari.Sazanami.Marshalling;
using Kaminari.Sazanami.Geo;
using Kaminari.Sazanami.Variants;

namespace Kaminari.Sazanami.Data.Building;

/// <summary>How one .NET type is laid out: its Arrow type, and how to make a writer over a builder of that type.</summary>
internal sealed class RowNode(IArrowType type, bool nullable, Dictionary<string, string>? metadata, Type writerType,
    Func<NativeColumnBuilder, ArrowValueWriter> createWriter, RowNode[]? children = null, bool isMap = false, bool isGuid = false, Func<RowNode>? orNull = null)
{
    /// <summary>The nodes inside: a struct's members, a list's item.</summary>
    public RowNode[] Children { get; } = children ?? [];

    /// <summary>Whether this is a dictionary: an Arrow map, whose one child is the entry (key, value).</summary>
    public bool IsMap { get; } = isMap;

    /// <summary>Whether this is a <see cref="Guid"/> (its 16 bytes, as <see cref="Guid.TryWriteBytes(Span{byte})"/> writes them).</summary>
    public bool IsGuid { get; } = isGuid;

    /// <summary>The node of the type's <see cref="System.Nullable{T}"/>, where one better than a wrapper around this one exists.</summary>
    public Func<RowNode>? OrNull { get; } = orNull;

    public IArrowType Type { get; } = type;
    public bool Nullable { get; } = nullable;
    public Dictionary<string, string>? Metadata { get; } = metadata;

    /// <summary>The concrete (sealed) writer type, for direct calls from compiled code.</summary>
    public Type WriterType { get; } = writerType;

    public Func<NativeColumnBuilder, ArrowValueWriter> CreateWriter { get; } = createWriter;

    /// <summary>
    /// The enum this node lays out as its member names (a dictionary column), from its writer: EnumWriter&lt;E&gt;, or
    /// the optional wrapper's around it (NullableWriter&lt;E&gt;, OptionWriter&lt;E&gt;, ValueOptionWriter&lt;E&gt;); null
    /// for any other node.
    /// </summary>
    public Type? EnumType =>
        Type is DictionaryType && WriterType is { IsGenericType: true } writer && writer.GetGenericArguments() is [{ IsEnum: true } enumType] ? enumType : null;

    public Field Field(string name) => new(name, Type, Nullable, Metadata);
}

/// <summary>A column of a row, or a field of a struct: its name, its layout and its field metadata.</summary>
internal readonly record struct RowColumn(string Name, RowNode Node, Dictionary<string, string>? Metadata);

/// <summary>
/// The .NET → Arrow layout of <see cref="ArrowRowBuilder{T}"/>. The nodes come from the typed factories
/// (<see cref="ListNode{TList, TItem}"/> and the like): called by reflection for a type known at run time
/// (<see cref="Resolve"/>), directly by the code generated for a <see cref="FrameRowAttribute"/> type.
/// </summary>
internal static class RowLayout
{
    private static readonly ConcurrentDictionary<Type, RowNode> Nodes = new();

    [ThreadStatic] private static HashSet<Type>? t_resolving;

    /// <summary>
    /// The members a record type is laid out as, or null when the type is not a record (one value column): its properties,
    /// or the fields of a type that has no property (a ValueTuple, a plain struct).
    /// </summary>
    public static MemberInfo[]? Members([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type type)
    {
        // A LINQ group is its key (a record of one member), not the sequence of its elements.
        if (Grouping(type) is { } grouping) return [grouping.GetProperty(nameof(IGrouping<int, int>.Key))!];
        if (ClrTypeHelper.GetOptionalInfo(type).Kind != OptionalKind.None || IsScalar(type) || type == typeof(object)
            || type.IsInterface || type.IsAbstract || ElementType(type) is not null)
            return null;
        PropertyInfo[] members = ClrTypeHelper.GetModelProperties(type);
        if (members.Length > 0) return members;
        FieldInfo[] fields = type.GetFields(BindingFlags.Public | BindingFlags.Instance);
        return fields.Length > 0 ? fields : null;
    }

    public static RowNode Resolve([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type type)
    {
        if (Nodes.TryGetValue(type, out RowNode? node)) return node;
        HashSet<Type> resolving = t_resolving ??= [];
        if (!resolving.Add(type))
            throw new NotSupportedException($"Type {type.FullName} contains itself; recursive types have no Arrow layout.");
        try
        {
            return Nodes.GetOrAdd(type, Build(type));
        }
        finally
        {
            resolving.Remove(type);
        }
    }

    private static RowNode Build([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type type)
    {
        if (Scalars.TryGetValue(type, out Func<RowNode>? scalar)) return scalar();
        if (type.IsEnum) return Node(nameof(EnumNode), [type, Enum.GetUnderlyingType(type)]);

        var (core, kind) = ClrTypeHelper.GetOptionalInfo(type);
        if (kind != OptionalKind.None)
        {
            string factory = kind switch
            {
                OptionalKind.Nullable => nameof(NullableNode),
                OptionalKind.FSharpOption => nameof(OptionNode),
                _ => nameof(ValueOptionNode),
            };
            return Node(factory, [core], Resolve(core));
        }

        if (Grouping(type) is null && ElementType(type) is { } element)
        {
            return IsDictionary(type, element) && element.GetGenericArguments() is [var key, var value]
                ? Node(nameof(MapNode), [type, key, value], Resolve(key), Resolve(value))
                : Node(nameof(ListNode), [type, element], Resolve(element));
        }

        if (FrameRows.Find(type) is { } generated) return generated.Node;
        return Members(type) is { } members
            ? Node(nameof(ReflectedStructNode), [type], [members])
            : Node(nameof(TextNode), [type]);
    }

    /// <summary>Calls the factory of this class named <paramref name="factory"/> for the types <paramref name="types"/>.</summary>
    private static RowNode Node(string factory, Type[] types, params object[] arguments) =>
        (RowNode)typeof(RowLayout).GetMethod(factory, BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static)!.MakeGenericMethod(types)
            .Invoke(null, BindingFlags.DoNotWrapExceptions, null, arguments, null)!;

    /// <summary>Values of a fixed width, stored as <typeparamref name="TStored"/>.</summary>
    private static RowNode FixedNode<TValue, TStored, TConverter>(IArrowType type)
        where TValue : struct where TStored : unmanaged where TConverter : struct, IArrowValueConverter<TValue, TStored>
    {
        Dictionary<string, string>? metadata = Metadata(typeof(TValue));
        return new RowNode(type, false, metadata, typeof(FixedWriter<TValue, TStored, TConverter>), static b => new FixedWriter<TValue, TStored, TConverter>(b),
            orNull: () => new RowNode(type, true, metadata, typeof(NullableFixedWriter<TValue, TStored, TConverter>),
                static b => new NullableFixedWriter<TValue, TStored, TConverter>(b)));
    }

    private static RowNode FixedNode<TValue>(IArrowType type) where TValue : unmanaged => FixedNode<TValue, TValue, Same<TValue>>(type);

    /// <summary>Values with a writer of their own.</summary>
    private static RowNode ValueNode<TValue, TWriter>(IArrowType type, Func<NativeColumnBuilder, TWriter> create) where TWriter : ArrowValueWriter =>
        new(type, !typeof(TValue).IsValueType, Metadata(typeof(TValue)), typeof(TWriter), create, isGuid: typeof(TValue) == typeof(Guid));

    /// <summary>An enum: a dictionary of its member names, or the integers of one the engine's Enum type cannot hold ([Flags]).</summary>
    public static RowNode EnumNode<TEnum, TUnderlying>() where TEnum : struct, Enum where TUnderlying : unmanaged =>
        EnumCategories.UsesEnumDataType(typeof(TEnum))
            ? ValueNode<TEnum, EnumWriter<TEnum>>(new DictionaryType(UInt32Type.Default, StringViewType.Default, false), static b => new EnumWriter<TEnum>(b))
            : FixedNode<TEnum, TUnderlying, EnumToUnderlying<TEnum, TUnderlying>>(Resolve(typeof(TUnderlying)).Type);

    public static RowNode NullableNode<TValue>(RowNode value) where TValue : struct =>
        value.OrNull?.Invoke() ?? Optional(value, typeof(NullableWriter<TValue>), b => new NullableWriter<TValue>((ArrowValueWriter<TValue>)value.CreateWriter(b)));

    private static RowNode OptionNode<TValue>(RowNode value) =>
        Optional(value, typeof(OptionWriter<TValue>), b => new OptionWriter<TValue>((ArrowValueWriter<TValue>)value.CreateWriter(b)));

    private static RowNode ValueOptionNode<TValue>(RowNode value) =>
        Optional(value, typeof(ValueOptionWriter<TValue>), b => new ValueOptionWriter<TValue>((ArrowValueWriter<TValue>)value.CreateWriter(b)));

    private static RowNode Optional(RowNode value, Type writer, Func<NativeColumnBuilder, ArrowValueWriter> create) =>
        new(value.Type, true, value.Metadata, writer, create, value.Children, value.IsMap, value.IsGuid);

    /// <summary>
    /// A collection as a large list. Its items are nullable fields, whatever their type: the engine's list types carry the
    /// item's nullability, and its own lists' items are always nullable.
    /// </summary>
    public static RowNode ListNode<TList, TItem>(RowNode item) =>
        new(new LargeListType(new Field("item", item.Type, true, item.Metadata)), !typeof(TList).IsValueType, null, typeof(ListWriter<TList, TItem>),
            b => new ListWriter<TList, TItem>(b, (ArrowValueWriter<TItem>)item.CreateWriter(((NativeLargeListBuilder)b).Values)), [item]);

    /// <summary>
    /// A dictionary as an Arrow map (the engine's Map type): entries <c>{ key (not null), value }</c>, keys as the
    /// dictionary enumerates them. The entry node is a struct node of the key and value nodes.
    /// </summary>
    public static RowNode MapNode<TMap, TKey, TValue>(RowNode key, RowNode value) where TKey : notnull
    {
        var entryType = new StructType([new Field("key", key.Type, false, key.Metadata), new Field("value", value.Type, true, value.Metadata)]);
        RowNode entries = new(entryType, false, null, typeof(void), static _ => throw new UnreachableException(), [key, value]);
        return new RowNode(new MapType(new Field("entries", entryType, false), keySorted: false), !typeof(TMap).IsValueType, null, typeof(MapWriter<TMap, TKey, TValue>), b =>
        {
            var pairs = (NativeStructBuilder)((NativeListBuilder)b).Values;
            return new MapWriter<TMap, TKey, TValue>(b, (ArrowValueWriter<TKey>)key.CreateWriter(pairs.Children[0]), (ArrowValueWriter<TValue>)value.CreateWriter(pairs.Children[1]));
        }, [entries], isMap: true);
    }

    /// <summary>A nested record, its members appended by <paramref name="append"/>.</summary>
    /// <remarks>Its members are nullable fields: a null record's members are null (as the engine holds them).</remarks>
    public static RowNode StructNode<TStruct>(RowColumn[] columns, Action<TStruct, RowWriter> append)
    {
        var type = new StructType([.. columns.Select(static c => new Field(c.Name, c.Node.Type, true, c.Metadata))]);
        return new RowNode(type, !typeof(TStruct).IsValueType, null, typeof(StructWriter<TStruct>), b =>
        {
            var builder = (NativeStructBuilder)b;
            return new StructWriter<TStruct>(builder, new RowWriter([.. columns.Select((c, i) => c.Node.CreateWriter(builder.Children[i]))]), append);
        }, [.. columns.Select(static c => c.Node)]);
    }

    private static RowNode ReflectedStructNode<TStruct>(MemberInfo[] members)
    {
        var (columns, append) = CompileMembers<TStruct>(members);
        return StructNode(columns, append);
    }

    /// <summary>A type with nothing to lay out: the value's text.</summary>
    public static RowNode TextNode<TValue>() =>
        new(StringViewType.Default, !typeof(TValue).IsValueType, null, typeof(ToStringWriter<TValue>), static b => new ToStringWriter<TValue>(b));

    /// <summary>
    /// The columns of <paramref name="members"/> and the code appending them: for each one,
    /// <c>((Writer)writer.Columns[i]).Write(row.Member)</c>, a direct call on the member's concrete writer.
    /// </summary>
    public static (RowColumn[] Columns, Action<TRow, RowWriter> Append) CompileMembers<TRow>(MemberInfo[] members)
    {
        RowNode[] nodes = [.. members.Select(static m => Resolve(ArrowTypeResolver.GetMemberType(m)))];
        ParameterExpression row = Expression.Parameter(typeof(TRow), "row");
        ParameterExpression writer = Expression.Parameter(typeof(RowWriter), "writer");
        MemberExpression writers = Expression.Field(writer, nameof(RowWriter.Columns));
        Expression[] calls = [.. members.Select((m, i) => (Expression)Expression.Call(
            Expression.Convert(Expression.ArrayIndex(writers, Expression.Constant(i)), nodes[i].WriterType),
            nodes[i].WriterType.GetMethod(nameof(ArrowValueWriter<int>.Write), [ArrowTypeResolver.GetMemberType(m)])!,
            Expression.MakeMemberAccess(row, m)))];
        Expression body = calls.Length == 0 ? Expression.Empty() : Expression.Block(calls);
        RowColumn[] columns = [.. members.Select((m, i) => new RowColumn(m.Name, nodes[i],
            MemberMetadata(m.DeclaringType, m.Name, ArrowTypeResolver.GetMemberType(m), nodes[i], m.GetCustomAttribute<GeometryAttribute>(), m.GetCustomAttribute<GeographyAttribute>())))];
        return (columns, Expression.Lambda<Action<TRow, RowWriter>>(body, row, writer).Compile());
    }

    /// <summary>The <see cref="IGrouping{TKey, TElement}"/> interface <paramref name="type"/> is or implements, or null.</summary>
    private static Type? Grouping([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.Interfaces)] Type type) =>
        type.IsGenericType && type.GetGenericTypeDefinition() == typeof(IGrouping<,>)
            ? type
            : type.GetInterfaces().FirstOrDefault(static i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IGrouping<,>));

    /// <summary>Whether a collection of <paramref name="element"/> is a dictionary (its entries: key / value pairs).</summary>
    private static bool IsDictionary([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.Interfaces)] Type type, Type element) =>
        element.IsGenericType && element.GetGenericTypeDefinition() == typeof(KeyValuePair<,>)
        && (type.IsInterface ? [type, .. type.GetInterfaces()] : type.GetInterfaces()).Any(static i => i.IsGenericType
            && (i.GetGenericTypeDefinition() == typeof(IDictionary<,>) || i.GetGenericTypeDefinition() == typeof(IReadOnlyDictionary<,>)));

    /// <summary>
    /// The paths of the dictionary columns under <paramref name="node"/> at <paramref name="path"/>, as the Parquet writer
    /// names columns: struct members joined by '.', a list's item as <c>[]</c>, a map's key and value as <c>.key</c> /
    /// <c>.value</c>.
    /// </summary>
    public static IEnumerable<string> MapPaths(RowNode node, string path)
    {
        if (node.IsMap)
        {
            yield return path;
            RowNode entry = node.Children[0];
            foreach (string inner in MapPaths(entry.Children[0], path + ".key")) yield return inner;
            foreach (string inner in MapPaths(entry.Children[1], path + ".value")) yield return inner;
            yield break;
        }
        if (node.Type is LargeListType)
        {
            foreach (string inner in MapPaths(node.Children[0], path + "[]")) yield return inner;
            yield break;
        }
        if (node.Type is StructType structType)
        {
            for (int i = 0; i < node.Children.Length; i++)
                foreach (string inner in MapPaths(node.Children[i], $"{path}.{structType.Fields[i].Name}")) yield return inner;
        }
    }

    /// <summary>The element type when <paramref name="type"/> is laid out as a list (strings and byte arrays are not).</summary>
    private static Type? ElementType([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.Interfaces)] Type type) =>
        type == typeof(string) || type == typeof(byte[]) ? null : ClrTypeHelper.TryGetEnumerableElementType(type);

    /// <summary>The types laid out as one value of their own; their nodes are made when first asked for.</summary>
    private static readonly FrozenDictionary<Type, Func<RowNode>> Scalars = new Dictionary<Type, Func<RowNode>>
    {
        [typeof(sbyte)] = static () => FixedNode<sbyte>(Int8Type.Default),
        [typeof(short)] = static () => FixedNode<short>(Int16Type.Default),
        [typeof(int)] = static () => FixedNode<int>(Int32Type.Default),
        [typeof(long)] = static () => FixedNode<long>(Int64Type.Default),
        [typeof(byte)] = static () => FixedNode<byte>(UInt8Type.Default),
        [typeof(ushort)] = static () => FixedNode<ushort>(UInt16Type.Default),
        [typeof(uint)] = static () => FixedNode<uint>(UInt32Type.Default),
        [typeof(ulong)] = static () => FixedNode<ulong>(UInt64Type.Default),
        [typeof(Half)] = static () => FixedNode<Half>(HalfFloatType.Default),
        [typeof(float)] = static () => FixedNode<float>(FloatType.Default),
        [typeof(double)] = static () => FixedNode<double>(DoubleType.Default),
        [typeof(decimal)] = static () => FixedNode<decimal, Int128, DecimalToScaled>(new Decimal128Type(38, 18)),
        [typeof(DateTime)] = static () => FixedNode<DateTime, long, DateTimeToMicros>(new TimestampType(TimeUnit.Microsecond, (string?)null)),
        [typeof(DateTimeOffset)] = static () => FixedNode<DateTimeOffset, long, DateTimeOffsetToMicros>(new TimestampType(TimeUnit.Microsecond, "UTC")),
        [typeof(TimeSpan)] = static () => FixedNode<TimeSpan, long, TimeSpanToMicros>(DurationType.Microsecond),
        [typeof(TimeOnly)] = static () => FixedNode<TimeOnly, long, TimeOnlyToNanos>(new Time64Type(TimeUnit.Nanosecond)),
        [typeof(DateOnly)] = static () => FixedNode<DateOnly, int, DateOnlyToDays>(Date32Type.Default),
        [typeof(bool)] = static () => ValueNode<bool, BooleanWriter>(BooleanType.Default, static b => new(b)),
        [typeof(string)] = static () => ValueNode<string, StringWriter>(StringViewType.Default, static b => new(b)),
        [typeof(char)] = static () => ValueNode<char, CharWriter>(StringViewType.Default, static b => new(b)),
        [typeof(byte[])] = static () => ValueNode<byte[], BinaryWriter>(BinaryViewType.Default, static b => new(b)),
        [typeof(Guid)] = static () => ValueNode<Guid, GuidWriter>(BinaryViewType.Default, static b => new(b)),
        [typeof(Int128)] = static () => FixedNode<Int128>(WideIntegers.Type),
        [typeof(UInt128)] = static () => FixedNode<UInt128, Int128, UInt128Bits>(WideIntegers.Type),
        [typeof(BigInteger)] = static () => FixedNode<BigInteger, Int128, BigIntegerToInt128>(WideIntegers.Type),
        [typeof(Variant)] = static () => ValueNode<Variant, VariantWriter>(
            new StructType([new Field("metadata", BinaryViewType.Default, false), new Field("value", BinaryViewType.Default, false)]), static b => new(b)),
        [typeof(Wkb)] = static () => ValueNode<Wkb, WkbWriter>(BinaryViewType.Default, static b => new(b)),
    }.ToFrozenDictionary();

    /// <summary>Whether <paramref name="type"/> is one value of its own: a scalar of the table, or an enum.</summary>
    public static bool IsScalar(Type type) => Scalars.ContainsKey(type) || type.IsEnum;

    private const string VariantExtension = "arrow.parquet.variant";

    private static Dictionary<string, string>? Metadata(Type core) =>
        WideIntegers.KindOf(core) is { } kind ? new() { [WideIntegers.MetadataKey] = kind }
        : core == typeof(Variant) ? new() { [GeoArrowWkb.NameKey] = VariantExtension }
        : core == typeof(Wkb) ? Geometry(GeoCrs.Crs84, null)
        : EnumCategories.TryGetArrowFieldMetadata(core);

    private static Dictionary<string, string> Geometry(GeoCrs crs, string? edges) =>
        new() { [GeoArrowWkb.NameKey] = GeoArrowWkb.ExtensionName, [GeoArrowWkb.MetadataKey] = GeoArrowWkb.Metadata(crs, edges) };

    private static readonly FrozenSet<string> EdgeAlgorithms = ((string[])["spherical", "vincenty", "thomas", "andoyer", "karney"]).ToFrozenSet(StringComparer.Ordinal);

    /// <summary>
    /// The field metadata of the member <paramref name="name"/> of <paramref name="row"/> laid out as <paramref name="node"/>:
    /// the node's, or for a <see cref="Wkb"/> member with <see cref="GeometryAttribute"/> or <see cref="GeographyAttribute"/>
    /// the CRS and edges they give.
    /// </summary>
    /// <exception cref="NotSupportedException">The attribute is on a member that is no Wkb, or names a CRS or edges it cannot write.</exception>
    public static Dictionary<string, string>? MemberMetadata(Type? row, string name, Type type, RowNode node, GeometryAttribute? geometry, GeographyAttribute? geography)
    {
        if (geometry is null && geography is null) return node.Metadata;
        string where = $"{row?.Name}.{name}";
        if (geometry is not null && geography is not null) throw new NotSupportedException($"{where} is marked [Geometry] and [Geography]: a column is one or the other.");
        if (node.Metadata?.GetValueOrDefault(GeoArrowWkb.NameKey) != GeoArrowWkb.ExtensionName || node.Type is not BinaryViewType)
            throw new NotSupportedException($"{where} is marked [{(geometry is not null ? "Geometry" : "Geography")}], which applies to Wkb members (Wkb, Wkb?, options of Wkb), not to {type.Name}.");
        string? crs = geometry is not null ? geometry.Crs : geography!.Crs;
        if (crs?.StartsWith("projjson:", StringComparison.Ordinal) == true)
            throw new NotSupportedException($"{where} names the CRS '{crs}', a key of a file's metadata: give the PROJJSON object itself.");
        string? edges = null;
        if (geography is not null)
        {
            edges = geography.Edges;
            if (!EdgeAlgorithms.Contains(edges))
                throw new NotSupportedException($"{where} has edges '{edges}', which Parquet names no algorithm for (spherical, vincenty, thomas, andoyer, karney).");
        }
        return Geometry(GeoArrowWkb.FromParquet(crs), edges);
    }
}

// =====================================================================================================================
// Writers: each appends one slot per value to its builder (nested writers append to their children first).
// =====================================================================================================================
