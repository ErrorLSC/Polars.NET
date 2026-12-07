using System.Buffers.Binary;
using System.Collections.Frozen;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Hashing;
using Kaminari.Sazanami.Rows;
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
/// top-level column has none (<c>hasNull</c> false) is taken: the counts of values of old writers are wrong. The row
/// groups of a stripe are ruled on by the same rules, each a unit whose statistics are its row index entries', and by
/// the Bloom filters of its columns (equality only: integers and dates as longs, floating-point values as doubles,
/// strings as UTF-8 bytes; the filters of ORC Java's and this library's writers, and of ORC C++'s but the versions ORC
/// Java's reader does not trust).
/// </remarks>
internal sealed class OrcStripePruning
{
    private const long NanosPerMilli = 1_000_000L, NanosPerDay = 86_400_000_000_000L;

    private readonly PruneNode _root;
    private readonly Leaf[] _leaves;

    private OrcStripePruning(PruneNode root, Leaf[] leaves, int[] columns, int[] bloomColumns) =>
        (_root, _leaves, Columns, BloomColumns) = (root, leaves, columns, bloomColumns);

    /// <summary>The ORC columns of the leaves the filter reads (those whose row indexes a stripe's row groups are ruled on by).</summary>
    public int[] Columns { get; }

    /// <summary>The ORC columns of the leaves the filter tests for equality with a value (those whose Bloom filters can rule a row group out).</summary>
    public int[] BloomColumns { get; }

    /// <summary>
    /// The versions of ORC C++ whose Bloom filters ORC Java's reader does not use (<c>BAD_CPP_BLOOM_FILTER_VERSIONS</c>
    /// of ORC Java 2.2.1: hashed otherwise), by their software version cut at its first '-'.
    /// </summary>
    private static readonly FrozenSet<string> BadCppBloomVersions = FrozenSet.ToFrozenSet<string>(
        ["1.6.0", "1.6.1", "1.6.2", "1.6.3", "1.6.4", "1.6.5", "1.6.6", "1.6.7", "1.6.8", "1.6.9", "1.6.10", "1.6.11", "1.7.0"]);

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
        if (compiler.Compile(FilterShapes.normalize(filter)) is not { } root) return null;
        // The leaves the compiler took the rules of: those the filter reads; of them, those it tests for equality.
        return new OrcStripePruning(root, [.. leaves], [.. compiler.Leaves.Select(d => leaves[d.Leaf].Column).Distinct()],
            [.. compiler.EqualityLeaves.Select(l => leaves[l].Column).Distinct()]);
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

    /// <summary>
    /// Whether the Bloom filters of a file by <paramref name="writer"/> (the footer's writer implementation; none: ORC's
    /// Java writer) of <paramref name="softwareVersion"/> are hashed as ORC Java hashes them: ORC Java's, this library's,
    /// ORC C++'s but those ORC Java's reader refuses (a version it lists, or none given); no other writer's.
    /// </summary>
    internal static bool TrustsBlooms(uint? writer, string? softwareVersion) => (writer ?? 0) switch
    {
        0 or OrcWriter.WriterId => true,
        1 => softwareVersion is not null && !BadCppBloomVersions.Contains(softwareVersion.IndexOf('-') is int dash and >= 0 ? softwareVersion[..dash] : softwareVersion),
        _ => false,
    };

    /// <summary>
    /// The rows (numbered from the stripe's first) of the row groups of <paramref name="stripe"/> that may hold a row the
    /// filter keeps, groups of <paramref name="stride"/> rows, read with the row indexes of <see cref="Columns"/> (and
    /// the Bloom filters of <see cref="BloomColumns"/>); null when every group may, or nothing tells. Bloom filters are
    /// taken only when <paramref name="blooms"/> (see <see cref="TrustsBlooms"/>). A column's index or filters that are missing, do not
    /// read, or do not give one entry per group tell nothing. <paramref name="ruledOut"/>: the groups ruled out.
    /// </summary>
    public RowRanges? KeptGroups(OrcStripe stripe, long stride, bool blooms, int types, out int ruledOut)
    {
        ruledOut = 0;
        if (stride <= 0 || stripe.Rows <= 0) return null;
        int groups = (int)((stripe.Rows + stride - 1) / stride); // a stripe holds fewer than 2^31 rows
        using var index = GroupIndex.Read(stripe, Columns, groups, blooms ? BloomColumns : [], types);
        if (index is null) return null;
        var statistics = new OrcColumnStatistics?[types];
        List<(long Start, long Count)> kept = [];
        for (int g = 0; g < groups; g++)
        {
            index.Fill(g, statistics);
            long first = g * stride, rows = Math.Min(stride, stripe.Rows - first);
            if ((_root.Evaluate(new StripeStatistics(_leaves, statistics, rows, index, g)) & Outcomes.True) == 0)
            {
                ruledOut++;
                continue;
            }
            if (kept.Count > 0 && kept[^1].Start + kept[^1].Count == first) kept[^1] = (kept[^1].Start, kept[^1].Count + rows);
            else kept.Add((first, rows));
        }
        return ruledOut == 0 ? null : RowRanges.Of([.. kept]);
    }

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

    /// <summary>
    /// A stripe's (or the file's, or a row group's) statistics as the statistics of the leaves (by ORC column); a row
    /// group's Bloom filters in <paramref name="index"/> (none: no filter rules a value out).
    /// </summary>
    private sealed class StripeStatistics(Leaf[] leaves, OrcColumnStatistics?[] statistics, long rows, GroupIndex? index = null, int group = 0) : IUnitStatistics
    {
        public bool MightContain(int leaf, LeafDomain domain, in Bound literal) =>
            index is null || (uint)leaf >= (uint)leaves.Length || index.MightContain(leaves[leaf], group, domain, literal);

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

    /// <summary>
    /// The row indexes and Bloom filters of a stripe's columns, read from the stripe's index streams (decompressed
    /// into buffers it owns): per column, each group's statistics and filter.
    /// </summary>
    private sealed class GroupIndex : IDisposable
    {
        private readonly OrcStripe _stripe;
        private readonly int[] _columns;
        private readonly OrcColumnStatistics?[]?[] _statistics; // by position in _columns: per group (null: the column's index tells nothing)
        private readonly (int Functions, int Start, int Length)[]?[] _blooms; // the same: per group, where its bits lie in the stream
        private readonly NativeByteBuffer?[] _bloomBytes; // the same: the stream decompressed (null: as stored, or none)

        private GroupIndex(OrcStripe stripe, int[] columns)
        {
            _stripe = stripe;
            _columns = columns;
            _statistics = new OrcColumnStatistics?[columns.Length][];
            _blooms = new (int, int, int)[columns.Length][];
            _bloomBytes = new NativeByteBuffer?[columns.Length];
        }

        /// <summary>The index of <paramref name="columns"/> in <paramref name="stripe"/> of <paramref name="groups"/> groups; null when no column's tells anything.</summary>
        public static GroupIndex? Read(OrcStripe stripe, int[] columns, int groups, int[] blooms, int types)
        {
            var index = new GroupIndex(stripe, columns);
            bool any = false;
            using var scratch = new NativeByteBuffer(0, pooled: true);
            for (int i = 0; i < columns.Length; i++)
            {
                int column = columns[i];
                if ((uint)column >= (uint)types) continue;
                try
                {
                    if (stripe.Has(column, OrcStreamKind.RowIndex)
                        && OrcProto.RowIndex(stripe.Stream(column, OrcStreamKind.RowIndex, scratch)) is { } entries && entries.Length == groups)
                    {
                        index._statistics[i] = entries;
                        any = true;
                    }
                }
                catch (OrcFormatException)
                {
                    // A row index that does not read tells nothing (the data may still read).
                }
                // UTF-8 filters of a known encoding only (bloomEncoding 0 or 1; later ones ORC Java's reader leaves alone).
                if (!blooms.Contains(column) || !stripe.Has(column, OrcStreamKind.BloomFilterUtf8) || stripe.Footer.Encodings[column].BloomEncoding > 1) continue;
                NativeByteBuffer? bytes = stripe.Codec == OrcCompression.None ? null : new NativeByteBuffer(0, pooled: true);
                try
                {
                    var filters = OrcProto.BloomFilterIndex(bytes is null ? stripe.Raw(column, OrcStreamKind.BloomFilterUtf8)
                        : stripe.Stream(column, OrcStreamKind.BloomFilterUtf8, bytes));
                    if (filters.Length == groups)
                    {
                        index._blooms[i] = filters;
                        index._bloomBytes[i] = bytes;
                        bytes = null;
                        any = true;
                    }
                }
                catch (OrcFormatException)
                {
                    // Filters that do not read tell nothing.
                }
                finally
                {
                    bytes?.Release();
                }
            }
            if (any) return index;
            index.Dispose();
            return null;
        }

        /// <summary>Puts group <paramref name="group"/>'s statistics of the columns into <paramref name="statistics"/> (by column id).</summary>
        public void Fill(int group, OrcColumnStatistics?[] statistics)
        {
            for (int i = 0; i < _columns.Length; i++)
            {
                if ((uint)_columns[i] < (uint)statistics.Length) statistics[_columns[i]] = _statistics[i]?[group];
            }
        }

        /// <summary>False only when group <paramref name="group"/>'s Bloom filter of the leaf's column says no value of the leaf equals <paramref name="literal"/>.</summary>
        public bool MightContain(Leaf leaf, int group, LeafDomain domain, in Bound literal)
        {
            int i = System.Array.IndexOf(_columns, leaf.Column);
            if (i < 0 || _blooms[i] is not { } filters) return true;
            var (functions, start, length) = filters[group];
            if (functions < 1 || length == 0 || length % 8 != 0) return true;
            ReadOnlySpan<byte> stream = _bloomBytes[i] is { } bytes ? bytes.Span : _stripe.Raw(leaf.Column, OrcStreamKind.BloomFilterUtf8);
            if ((uint)start > (uint)stream.Length || (uint)length > (uint)(stream.Length - start)) return true;
            ReadOnlySpan<byte> bits = stream.Slice(start, length);
            // As ORC Java hashes them: integers and dates as longs, floats widened to doubles by their bits (both zeros: the
            // filter's equality does not tell them apart, their bits differ; a FLOAT column also the literal rounded to a
            // float, whichever width the values are compared in; NaN never), strings by their UTF-8 bytes.
            return (leaf.Kind, domain.Kind) switch
            {
                (OrcTypeKind.Byte or OrcTypeKind.Short or OrcTypeKind.Int or OrcTypeKind.Long or OrcTypeKind.Date, DomainKind.Integer)
                    when !literal.Half && literal.Integer >= long.MinValue && literal.Integer <= long.MaxValue =>
                    Test(bits, functions, HiveBloomFilter.LongHash((long)literal.Integer)),
                (OrcTypeKind.Float or OrcTypeKind.Double, DomainKind.Floating) when !double.IsNaN(literal.Float) => literal.Float == 0
                    ? TestDouble(bits, functions, 0.0) || TestDouble(bits, functions, -0.0)
                    : TestDouble(bits, functions, literal.Float) || leaf.Kind == OrcTypeKind.Float && TestDouble(bits, functions, (float)literal.Float),
                (OrcTypeKind.String or OrcTypeKind.Varchar, DomainKind.Bytes) when literal.Bytes is { } utf8 => Test(bits, functions, Murmur3.Hash64(utf8)),
                _ => true, // timestamps, decimals, … : not looked up
            };

            static bool Test(ReadOnlySpan<byte> bits, int functions, long hash) => HiveBloomFilter.TestHash(bits, functions, hash);

            static bool TestDouble(ReadOnlySpan<byte> bits, int functions, double value) => Test(bits, functions, HiveBloomFilter.LongHash(HiveBloomFilter.DoubleBits(value)));
        }

        public void Dispose()
        {
            foreach (NativeByteBuffer? bytes in _bloomBytes) bytes?.Release();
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
