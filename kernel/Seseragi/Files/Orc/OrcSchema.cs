using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// The Arrow schema of an ORC file's type tree. Columns map as pyarrow reads them: integers of their width, floats,
/// strings (CHAR and VARCHAR too, as stored), binaries, dates, timestamps in nanoseconds (TIMESTAMP as the writer's
/// wall clock, zone-less; TIMESTAMP_INSTANT in UTC), decimals of their precision and scale (Hive 0.11's unbounded
/// decimals as decimal(38, 6)), lists, maps and structs; a union is a struct of its tag (Int8) and a field per member
/// (<c>field0</c>, <c>field1</c>, …), only the tag's member set. A file whose root is not a struct reads as one column,
/// <c>value</c>. A struct without fields reads as nulls (Arrow has no struct without fields). Type attributes become field metadata; an <c>iceberg.id</c> also becomes the field id
/// (<see cref="ArrowFieldIds.MetadataKey"/>).
/// </summary>
internal sealed class OrcSchema
{
    /// <summary>The precision and scale of decimals whose type has no precision (Hive 0.11), as pyarrow reads them.</summary>
    internal const int UnboundedPrecision = 38, UnboundedScale = 6;

    /// <summary>The name of the column of a file whose root type is not a struct.</summary>
    internal const string ValueColumn = "value";

    /// <summary>
    /// The most levels a type lies below the root (the root at 0): the tree is walked recursively, and a deeper one (a
    /// damaged file, or one made to exhaust the stack) is refused, as Parquet's schema is past 200 levels.
    /// </summary>
    internal const int MaxDepth = 200;

    private OrcSchema(Schema schema, int[] columns, OrcType[] types)
    {
        Schema = schema;
        Columns = columns;
        Types = types;
    }

    /// <summary>The Arrow schema of the file's columns.</summary>
    public Schema Schema { get; }

    /// <summary>Per field of <see cref="Schema"/>, its ORC column id (the root of its subtree).</summary>
    public int[] Columns { get; }

    /// <summary>The file's types, by column id.</summary>
    public OrcType[] Types { get; }

    /// <summary>The column after the last of the subtree rooted at <paramref name="column"/> (ids are preorder).</summary>
    public int SubtreeEnd(int column)
    {
        int end = column + 1;
        foreach (int child in Types[column].Subtypes) end = Math.Max(end, SubtreeEnd(child));
        return end;
    }

    /// <exception cref="OrcFormatException">The type tree is damaged.</exception>
    public static OrcSchema Of(OrcType[] types)
    {
        if (types.Length == 0) throw new OrcFormatException("The ORC footer holds no types.");
        Check(types);
        OrcType root = types[0];
        if (root.Kind != OrcTypeKind.Struct)
            return new OrcSchema(new Schema([Field(types, ValueColumn, 0)], null), [0], types);
        List<Field> fields = [];
        for (int i = 0; i < root.Subtypes.Length; i++) fields.Add(Field(types, root.FieldNames[i], root.Subtypes[i]));
        return new OrcSchema(new Schema(fields, null), root.Subtypes, types);
    }

    /// <summary>
    /// Every subtype points to a later column and every column has exactly one parent (a preorder tree), at most
    /// <see cref="MaxDepth"/> levels below the root.
    /// </summary>
    private static void Check(OrcType[] types)
    {
        bool[] seen = new bool[types.Length];
        int[] depths = new int[types.Length];
        for (int column = 0; column < types.Length; column++)
        {
            OrcType type = types[column];
            if (!Enum.IsDefined(type.Kind)) throw new OrcFormatException($"ORC column {column} has type kind {(int)type.Kind}, which this reader does not know.");
            int expected = type.Kind switch
            {
                OrcTypeKind.List => 1,
                OrcTypeKind.Map => 2,
                OrcTypeKind.Struct or OrcTypeKind.Union => type.Subtypes.Length,
                _ => 0,
            };
            if (type.Subtypes.Length != expected || type.Kind == OrcTypeKind.Union && expected is 0 or > 127)
                throw new OrcFormatException($"ORC column {column} ({type.Kind}) has {type.Subtypes.Length} subtypes.");
            if (type.Kind == OrcTypeKind.Struct && type.FieldNames.Length != type.Subtypes.Length)
                throw new OrcFormatException($"ORC struct column {column} has {type.Subtypes.Length} fields but {type.FieldNames.Length} names.");
            foreach (int child in type.Subtypes)
            {
                if (child <= column || child >= types.Length || seen[child])
                    throw new OrcFormatException($"ORC column {column} ({type.Kind}) has a subtype {child} that is not a column of its own after it.");
                seen[child] = true;
                // (a child comes after its parent: the parent's depth is known)
                if ((depths[child] = depths[column] + 1) > MaxDepth)
                    throw new OrcFormatException($"ORC column {child} lies more than {MaxDepth} levels below the root of the file's types, more than this reader reads: the file is damaged.");
            }
        }
    }

    private static Field Field(OrcType[] types, string name, int column) =>
        new(name, ArrowType(types, column), nullable: true, Metadata(types[column]));

    private static IArrowType ArrowType(OrcType[] types, int column)
    {
        OrcType type = types[column];
        return type.Kind switch
        {
            OrcTypeKind.Boolean => BooleanType.Default,
            OrcTypeKind.Byte => Int8Type.Default,
            OrcTypeKind.Short => Int16Type.Default,
            OrcTypeKind.Int => Int32Type.Default,
            OrcTypeKind.Long => Int64Type.Default,
            OrcTypeKind.Float => FloatType.Default,
            OrcTypeKind.Double => DoubleType.Default,
            OrcTypeKind.String or OrcTypeKind.Varchar or OrcTypeKind.Char => StringType.Default,
            OrcTypeKind.Binary => BinaryType.Default,
            OrcTypeKind.Date => Date32Type.Default,
            OrcTypeKind.Timestamp => new TimestampType(TimeUnit.Nanosecond, (string?)null),
            OrcTypeKind.TimestampInstant => new TimestampType(TimeUnit.Nanosecond, "UTC"),
            OrcTypeKind.Decimal => Decimal(type, column),
            OrcTypeKind.List => new ListType(Field(types, "item", type.Subtypes[0])),
            OrcTypeKind.Map => new MapType(new Field("key", ArrowType(types, type.Subtypes[0]), nullable: false, Metadata(types[type.Subtypes[0]])),
                Field(types, "value", type.Subtypes[1])),
            // Arrow (Apache.Arrow) has no struct without fields: one reads as nulls, as the Avro reader reads a record without fields.
            OrcTypeKind.Struct when type.Subtypes.Length == 0 => NullType.Default,
            OrcTypeKind.Struct => new StructType([.. type.Subtypes.Select((child, i) => Field(types, type.FieldNames[i], child))]),
            OrcTypeKind.Union => new StructType([new Field("tag", Int8Type.Default, nullable: true),
                .. type.Subtypes.Select((child, i) => Field(types, $"field{i}", child))]),
            _ => throw new OrcFormatException($"ORC column {column} has type kind {(int)type.Kind}, which this reader does not know."),
        };
    }

    private static Decimal128Type Decimal(OrcType type, int column)
    {
        if (type.Precision is null or 0) return new Decimal128Type(UnboundedPrecision, UnboundedScale);
        int precision = (int)type.Precision.Value, scale = (int)(type.Scale ?? 0);
        if (precision > 38 || scale > precision)
            throw new OrcFormatException($"ORC decimal column {column} declares decimal({precision}, {scale}): precision 38 is the most, and the scale cannot exceed the precision.");
        return new Decimal128Type(precision, scale);
    }

    private static Dictionary<string, string>? Metadata(OrcType type)
    {
        if (type.Attributes.Length == 0) return null;
        Dictionary<string, string> metadata = [];
        foreach (var (key, value) in type.Attributes) metadata[key] = value;
        if (metadata.TryGetValue("iceberg.id", out string? id) && int.TryParse(id, out _)) metadata[ArrowFieldIds.MetadataKey] = id;
        return metadata;
    }
}
