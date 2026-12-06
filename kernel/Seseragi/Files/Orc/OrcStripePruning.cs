using System.Buffers.Binary;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Pruning;
using Kaminari.Seseragi.Files.Parquet.Schema;
using ParquetLogicalType = Kaminari.Seseragi.Files.Parquet.Metadata.LogicalType;
using ArrowTimeUnit = Apache.Arrow.Types.TimeUnit;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// Decides, from a stripe's statistics, whether the stripe may hold a row a filter keeps (the file's footer statistics
/// first, as a unit of the whole file). The filter, over the reader's columns as it decodes them, is compiled by the
/// Parquet reader's statistics pruning: the columns' primitive values laid out as Parquet leaves (struct fields
/// through their structs), each stripe a unit whose statistics are its columns'. A filter on anything else (lists, maps,
/// unions, decimals, booleans, CHAR, binaries, the row index) cannot rule a stripe out.
/// </summary>
/// <remarks>
/// Only statistics whose meaning is settled are taken, by the rules ORC's Java reader reads them with (a wrong bound
/// would lose rows): integers and dates as stored; floating-point bounds when both are numbers (NaN, which the writers
/// leave out of the bounds, is never ruled out); strings, as UTF-8 bytes, only from ORC's Java writer past HIVE-8732
/// (its earlier bounds compared otherwise) and from ORC's C++ writer, a bound cut short (<c>lowerBound</c>,
/// <c>upperBound</c>) still a bound; timestamps from their UTC milliseconds and the nanoseconds stored with them (plus
/// one, negative below a millisecond cut toward zero; none stored: within a millisecond either side), TIMESTAMP_INSTANT
/// as the instants they are, TIMESTAMP (the writer's wall clock) widened by a day each side (how a writer turned its
/// wall clock into those milliseconds is not settled for zones with daylight saving). Of the nulls only that a
/// top-level column has none (<c>hasNull</c> false) is taken: the counts of values of old writers are wrong.
/// </remarks>
internal sealed class OrcStripePruning
{
    private const long NanosPerMilli = 1_000_000L, NanosPerDay = 86_400_000_000_000L;

    private readonly PruneNode _root;
    private readonly Leaf[] _leaves;

    private OrcStripePruning(PruneNode root, Leaf[] leaves) => (_root, _leaves) = (root, leaves);

    /// <summary>
    /// The filter compiled for the columns <paramref name="fields"/>: each as the file holds it (named as read: its
    /// struct fields in the file's order), as decoded (a struct's fields found by name: a decoding may leave some out
    /// or order them otherwise) and its ORC column; null when nothing can rule a stripe out.
    /// </summary>
    public static OrcStripePruning? Create(OrcFile file, IReadOnlyList<(Field Named, Field Decoded, int Column)> fields, ScalarExpr filter)
    {
        OrcType[] types = file.OrcSchema.Types;
        bool strings = TrustsStrings(file.Footer.Writer, file.PostScript.WriterVersion);
        List<Leaf> leaves = [];
        List<SchemaElement> elements = [new() { Name = "schema", NumChildren = 0 }];
        int top = 0;
        foreach ((Field named, Field decoded, int column) in fields)
        {
            if (Add([decoded.Name], named.DataType, decoded.DataType, column, types, strings, elements, leaves)) top++;
        }
        if (leaves.Count == 0) return null;
        elements[0] = new SchemaElement { Name = "schema", NumChildren = top };
        SchemaElement[] all = [.. elements];
        var meta = new FileMetaData
        {
            Version = 1,
            Schema = all,
            NumRows = 0,
            RowGroups = [],
            ColumnOrders = [.. leaves.Select(_ => ColumnOrder.TypeDefinedOrder)],
        };
        var compiler = new FilterCompiler(ParquetSchemaTree.Build(all), meta, new ParquetReadOptions());
        return compiler.Compile(FilterShapes.normalize(filter)) is { } root ? new OrcStripePruning(root, [.. leaves]) : null;
    }

    /// <summary>
    /// Whether string bounds of a file by <paramref name="writer"/> (the footer's writer implementation; none: ORC's
    /// Java writer) at <paramref name="version"/> (the postscript's writer version) are UTF-8 byte bounds: ORC Java's
    /// from HIVE-8732 (version 1) on, ORC C++'s, this library's own (<see cref="OrcWriter.WriterId"/>); none of another
    /// writer's (unknown: never ruled on).
    /// </summary>
    internal static bool TrustsStrings(uint? writer, uint? version) => (writer ?? 0) switch
    {
        0 => version is >= 1,
        1 or OrcWriter.WriterId => true,
        _ => false,
    };

    /// <summary>Whether the file may hold a row the filter keeps, by its footer's statistics.</summary>
    public bool MightMatch(OrcColumnStatistics[] statistics, long rows) =>
        (_root.Evaluate(new StripeStatistics(_leaves, statistics, rows)) & Outcomes.True) != 0;

    /// <summary>The leaves statistics are taken for: each one's path (column, then struct fields), ORC column and decoded type (for tests).</summary>
    internal IEnumerable<(string[] Path, int Column, IArrowType Type)> Leaves => _leaves.Select(static l => (l.Path, l.Column, l.Type));

    /// <summary>A leaf's statistics in a stripe of <paramref name="rows"/> rows, as the filter reads them (for tests).</summary>
    internal bool TryGetLeaf(int leaf, OrcColumnStatistics[] statistics, long rows, out LeafStatistics result) =>
        new StripeStatistics(_leaves, statistics, rows).TryGet(leaf, null!, out result);

    /// <summary>A primitive column of the filter: its path, its ORC column, its ORC type and the type it is decoded as.</summary>
    private sealed record Leaf(string[] Path, int Column, OrcTypeKind Kind, IArrowType Type);

    /// <summary>Adds the field's elements and leaves; false when the field has no leaf statistics can tell of (and adds nothing).</summary>
    private static bool Add(string[] path, IArrowType named, IArrowType type, int column, OrcType[] types, bool strings, List<SchemaElement> elements,
        List<Leaf> leaves)
    {
        string name = path[^1];
        if ((uint)column >= (uint)types.Length) return false;
        OrcType orc = types[column];
        if (type is StructType st)
        {
            // The file's fields by position (their ORC columns), each decoded as the decoded struct's field of its name.
            if (orc.Kind != OrcTypeKind.Struct || named is not StructType file || orc.Subtypes.Length != file.Fields.Count) return false;
            int at = elements.Count;
            elements.Add(null!); // the group, once its children are known
            int children = 0;
            for (int i = 0; i < file.Fields.Count; i++)
            {
                Field held = file.Fields[i];
                if (st.GetFieldIndex(held.Name) is int d and >= 0
                    && Add([.. path, held.Name], held.DataType, st.Fields[d].DataType, orc.Subtypes[i], types, strings, elements, leaves)) children++;
            }
            if (children == 0)
            {
                elements.RemoveAt(at);
                return false;
            }
            elements[at] = new SchemaElement { Name = name, Repetition = FieldRepetition.Optional, NumChildren = children };
            return true;
        }
        if (Element(name, orc.Kind, type, strings) is not { } element) return false;
        elements.Add(element);
        leaves.Add(new Leaf(path, column, orc.Kind, type));
        return true;
    }

    /// <summary>The Parquet element a column of this ORC type, decoded as <paramref name="type"/>, is compared as; null: none.</summary>
    private static SchemaElement? Element(string name, OrcTypeKind kind, IArrowType type, bool strings)
    {
        SchemaElement Make(ParquetType physical, ParquetLogicalType? logical = null, ConvertedType? converted = null) => new()
        {
            Name = name, Type = physical, Repetition = FieldRepetition.Optional, LogicalType = logical, ConvertedType = converted,
        };
        static ParquetLogicalType Integer(sbyte bits) => new(LogicalTypeKind.Integer) { BitWidth = bits, IsSigned = true };
        return (kind, type) switch
        {
            (OrcTypeKind.Byte, Int8Type) => Make(ParquetType.Int32, Integer(8), ConvertedType.Int8),
            (OrcTypeKind.Byte or OrcTypeKind.Short, Int16Type) => Make(ParquetType.Int32, Integer(16), ConvertedType.Int16),
            (OrcTypeKind.Byte or OrcTypeKind.Short or OrcTypeKind.Int, Int32Type) => Make(ParquetType.Int32),
            (OrcTypeKind.Byte or OrcTypeKind.Short or OrcTypeKind.Int or OrcTypeKind.Long, Int64Type) => Make(ParquetType.Int64),
            (OrcTypeKind.Float, FloatType) => Make(ParquetType.Float),
            (OrcTypeKind.Float or OrcTypeKind.Double, DoubleType) => Make(ParquetType.Double),
            (OrcTypeKind.String or OrcTypeKind.Varchar, StringType or StringViewType) when strings
                => Make(ParquetType.ByteArray, new ParquetLogicalType(LogicalTypeKind.String), ConvertedType.Utf8),
            (OrcTypeKind.Date, Date32Type) => Make(ParquetType.Int32, new ParquetLogicalType(LogicalTypeKind.Date), ConvertedType.Date),
            (OrcTypeKind.Timestamp or OrcTypeKind.TimestampInstant, TimestampType ts) when Unit(ts.Unit) is { } unit
                => Make(ParquetType.Int64, new ParquetLogicalType(LogicalTypeKind.Timestamp)
                {
                    IsAdjustedToUtc = !string.IsNullOrEmpty(ts.Timezone),
                    Unit = unit,
                    UnitMember = (short)(unit switch { ParquetTimeUnit.Millis => 1, ParquetTimeUnit.Micros => 2, _ => 3 }),
                }),
            _ => null, // decimals, booleans, CHAR, binaries, and decodings into other types: no bounds taken
        };

        static ParquetTimeUnit? Unit(ArrowTimeUnit unit) => unit switch
        {
            ArrowTimeUnit.Millisecond => ParquetTimeUnit.Millis,
            ArrowTimeUnit.Microsecond => ParquetTimeUnit.Micros,
            ArrowTimeUnit.Nanosecond => ParquetTimeUnit.Nanos,
            _ => null,
        };
    }

    /// <summary>A stripe's (or the file's) statistics as the statistics of the leaves (by ORC column).</summary>
    private sealed class StripeStatistics(Leaf[] leaves, OrcColumnStatistics[] statistics, long rows) : IUnitStatistics
    {
        public bool TryGet(int leaf, LeafDomain domain, out LeafStatistics result)
        {
            result = default;
            if ((uint)leaf >= (uint)leaves.Length || rows < 0) return false;
            Leaf column = leaves[leaf];
            if ((uint)column.Column >= (uint)statistics.Length || statistics[column.Column] is not { } s) return false;
            // No null at a top-level column that has none (hasNull false). Nothing else is told of the nulls: the count
            // of values is not to be trusted (ORC Java of HIVE-8732 counted 100 fewer than the stripe's rows, none null),
            // and hasNull says nothing of the structs above a field that are null.
            long? nulls = s.HasNull == false && column.Path.Length == 1 ? 0 : null;
            (byte[]? min, byte[]? max) = nulls == rows ? (null, null) : Bounds(column, s);
            if (min is null && max is null && nulls is null) return false;
            result = new LeafStatistics(min, max, nulls, rows, NanCount: null); // NaN never ruled out
            return true;
        }

        private static (byte[]? Min, byte[]? Max) Bounds(Leaf column, OrcColumnStatistics s)
        {
            switch (column.Type)
            {
                case Int8Type or Int16Type or Int32Type:
                    return s is { IntMin: long lo, IntMax: long hi } && lo >= int.MinValue && hi <= int.MaxValue ? (Plain4((int)lo), Plain4((int)hi)) : (null, null);
                case Int64Type:
                    return s is { IntMin: long lo64, IntMax: long hi64 } ? (Plain8(lo64), Plain8(hi64)) : (null, null);
                case FloatType:
                    return s is { DoubleMin: double flo, DoubleMax: double fhi } && !double.IsNaN(flo) && !double.IsNaN(fhi)
                        ? (PlainF((float)flo), PlainF((float)fhi)) : (null, null);
                case DoubleType:
                    return s is { DoubleMin: double dlo, DoubleMax: double dhi } && !double.IsNaN(dlo) && !double.IsNaN(dhi)
                        ? (PlainD(dlo), PlainD(dhi)) : (null, null);
                case StringType or StringViewType:
                    return (s.StringMin ?? s.StringLower, s.StringMax ?? s.StringUpper);
                case Date32Type:
                    return s is { DateMin: int dmin, DateMax: int dmax } ? (Plain4(dmin), Plain4(dmax)) : (null, null);
                case TimestampType ts:
                {
                    if (s is not { TimestampMinUtc: long minMs, TimestampMaxUtc: long maxMs }) return (null, null);
                    // The UTC milliseconds and the nanoseconds from them, stored plus one (0: none stored). ORC C++ cuts
                    // a value before 1970 to its millisecond toward zero and stores the nanoseconds below it as negative
                    // (-413999 for -414000), ORC Java to the millisecond below and positive: the value is the same sum.
                    // None stored: the value lies within a millisecond either side.
                    long low, high;
                    try
                    {
                        low = checked(minMs * NanosPerMilli + (s.TimestampMinNanos is int a and not 0 ? a - 1 : -(NanosPerMilli - 1)));
                        high = checked(maxMs * NanosPerMilli + (s.TimestampMaxNanos is int b and not 0 ? b - 1 : NanosPerMilli - 1));
                        if (column.Kind == OrcTypeKind.Timestamp) // the wall clock: widened by a day each side
                        {
                            low = checked(low - NanosPerDay);
                            high = checked(high + NanosPerDay);
                        }
                    }
                    catch (OverflowException)
                    {
                        return (null, null);
                    }
                    long per = ts.Unit switch { ArrowTimeUnit.Millisecond => NanosPerMilli, ArrowTimeUnit.Microsecond => 1_000L, _ => 1L };
                    // To the column's unit: the least value at or below the low bound, the greatest at or above the high one.
                    return (Plain8(Math.DivRem(low, per) is var (ql, rl) && rl < 0 ? ql - 1 : ql),
                            Plain8(Math.DivRem(high, per) is var (qh, rh) && rh > 0 ? qh + 1 : qh));
                }
                default:
                    return (null, null);
            }
        }
    }

    private static byte[] Plain4(int value)
    {
        var bytes = new byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(bytes, value);
        return bytes;
    }

    private static byte[] Plain8(long value)
    {
        var bytes = new byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(bytes, value);
        return bytes;
    }

    private static byte[] PlainF(float value)
    {
        var bytes = new byte[4];
        BinaryPrimitives.WriteSingleLittleEndian(bytes, value);
        return bytes;
    }

    private static byte[] PlainD(double value)
    {
        var bytes = new byte[8];
        BinaryPrimitives.WriteDoubleLittleEndian(bytes, value);
        return bytes;
    }
}
