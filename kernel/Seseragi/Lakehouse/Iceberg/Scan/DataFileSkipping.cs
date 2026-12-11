using System.Buffers.Binary;
using Kaminari.Samidare.IR;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.Pruning;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Scan;

/// <summary>
/// Decides, from a data file's manifest entry alone (its partition values and metrics), whether the file may hold a
/// row a filter keeps.
/// The filter is the query compiler's IR (columns by the names of the schema the rows are read in, struct fields
/// through <c>StructFieldByName</c>): it is compiled by the Parquet reader's statistics pruning, each data file one
/// unit whose statistics are its metrics, found by field id. The schema's primitive columns are laid out as Parquet
/// leaves (lists, maps, variants and geospatial columns left out: nothing is known of their values here).
/// </summary>
/// <remarks>
/// Metrics are read by the spec's rules, which only widen what a file may hold: bounds in the single-value binary
/// serialization; a bound written before a type promotion in the type of then, told by its length (a long's 4-byte
/// bound is an int, a double's 4-byte bound a float, a timestamp's 4-byte bound a date; a decimal's precision does
/// not change its bytes); string and binary bounds may be cut (still bounds); NaN is never a bound (NaN counts say
/// whether a file holds one); a column without metrics (metrics mode <c>none</c>, a column added after the file
/// was written, read as its initial default) may hold anything.
/// <para>
/// A partition value tells the range of its source column in every row of the file (the spec's inclusive projection):
/// identity its value; truncate <c>[p, p + W - 1]</c> of integers and decimals, the strings and binaries that start
/// with <c>p</c>; year, month, day and hour the instants (or dates) of that period, in UTC for timestamps with a zone,
/// on the wall clock without; a null value a source null in every row. Each partition field of the file's spec is a
/// unit of its own, the metrics another: a file is left out when one of them rules a matching row out. A bucket says
/// which bucket every non-null source value hashes to: a file whose bucket is not the bucket of a value an equality
/// asks for holds no such row (as a Bloom filter tells it).
/// </para>
/// </remarks>
internal sealed class DataFileSkipping
{
    private const long MicrosPerDay = 86_400_000_000L, NanosPerDay = 86_400_000_000_000L;
    private static readonly int EpochDay = DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber;

    private readonly PruneNode _root;
    private readonly Leaf[] _leaves;
    private readonly TableMetadata? _metadata;
    private readonly Dictionary<int, Derived[]> _derived = [];

    private DataFileSkipping(PruneNode root, Leaf[] leaves, TableMetadata? metadata) => (_root, _leaves, _metadata) = (root, leaves, metadata);

    /// <summary>
    /// The filter compiled for the schema the rows are read in (with the table's partition specs, for the partition
    /// values: null for metrics alone); null when nothing can rule a file out.
    /// </summary>
    public static DataFileSkipping? Create(TableMetadata? metadata, IcebergSchema schema, ScalarExpr filter)
    {
        ArgumentNullException.ThrowIfNull(schema);
        ArgumentNullException.ThrowIfNull(filter);
        List<Leaf> leaves = [];
        var tree = new PruneTree();
        foreach (IcebergField field in schema.Fields) Add(tree, null, field, leaves);
        if (leaves.Count == 0) return null;
        var compiler = new FilterCompiler(tree);
        // The canonical shapes the compiler reads (a StartsWith call as the operator, constants folded), as a reader's filter.
        return compiler.Compile(FilterShapes.normalize(filter)) is { } root ? new DataFileSkipping(root, [.. leaves], metadata) : null;
    }

    /// <summary>Whether <paramref name="file"/> may hold a row the filter keeps.</summary>
    public bool MightMatch(ContentFile file)
    {
        if ((_root.Evaluate(new FileStatistics(_leaves, file)) & Outcomes.True) == 0) return false;
        foreach (Derived derived in DerivedOf(file.SpecId))
        {
            if (derived.Index >= file.Partition.Length) continue;
            object? value = file.Partition[derived.Index];
            IUnitStatistics? unit = derived.Transform.Kind == TransformKind.Bucket
                ? Bucketed(derived.Leaf, _leaves[derived.Leaf].Type, value, derived.Transform.Parameter, file.RecordCount)
                : Range(value, derived.Transform, _leaves[derived.Leaf].Type, file.RecordCount) is { } range ? new OneLeaf(derived.Leaf, range) : null;
            if (unit is not null && (_root.Evaluate(unit) & Outcomes.True) == 0) return false;
        }
        return true;
    }

    /// <summary>
    /// Whether the files of <paramref name="manifest"/> may hold a row the filter keeps, by the summaries of its
    /// partition fields (the least and greatest value, whether one is null or NaN) as ranges of their sources.
    /// </summary>
    public bool MightMatch(ManifestFile manifest)
    {
        if (manifest.Partitions is not { } summaries) return true;
        foreach (Derived derived in DerivedOf(manifest.SpecId))
        {
            if (derived.Index >= summaries.Count) continue;
            if (Summarized(summaries[derived.Index], derived) is { } unit && (_root.Evaluate(unit) & Outcomes.True) == 0) return false;
        }
        return true;
    }

    /// <summary>
    /// A partition field's summary over a manifest's files as a unit of its source leaf (the counts relative: one value
    /// stands for them all); null when it tells nothing.
    /// </summary>
    private IUnitStatistics? Summarized(FieldSummary summary, Derived derived)
    {
        IcebergPrimitive source = _leaves[derived.Leaf].Type;
        bool floating = source.Kind is PrimitiveKind.Float or PrimitiveKind.Double;
        if (summary.Lower is null || summary.Upper is null)
        {
            // No bounds: every value null (or NaN), or none written. Null in every row only when no NaN is.
            return summary.Lower is null && summary.Upper is null && summary.ContainsNull && (summary.ContainsNan == false || !floating)
                ? new OneLeaf(derived.Leaf, new LeafStatistics(null, null, 1, 1, floating ? 0 : null))
                : null;
        }
        if (Decode(summary.Lower, derived.Transform, source) is not { } low || Decode(summary.Upper, derived.Transform, source) is not { } high) return null;
        long? nulls = summary.ContainsNull ? null : 0;
        // NaN is no bound; an identity source may hold one where the summary says so (or does not say).
        long? nans = floating ? (derived.Transform.Kind == TransformKind.Identity && summary.ContainsNan != false ? null : 0) : null;
        if (derived.Transform.Kind == TransformKind.Bucket)
            return low is int b0 && high is int b1 && derived.Transform.Parameter > 0
                ? new OneBucket(derived.Leaf, source, b0, b1, derived.Transform.Parameter, new LeafStatistics(null, null, nulls, 1, nans))
                : null;
        if (Range(low, derived.Transform, source, 1) is not { } from || Range(high, derived.Transform, source, 1) is not { } to) return null;
        return new OneLeaf(derived.Leaf, new LeafStatistics(from.Min, to.Max, nulls, 1, nans));
    }

    /// <summary>A partition value in the single-value serialization, as <see cref="Range"/> takes it; null when it does not decode.</summary>
    internal static object? Decode(byte[] bytes, Transform transform, IcebergPrimitive source)
    {
        if (transform.Kind is TransformKind.Year or TransformKind.Month or TransformKind.Day or TransformKind.Hour or TransformKind.Bucket)
            return bytes.Length == 4 ? BinaryPrimitives.ReadInt32LittleEndian(bytes) : null;
        return (source.Kind, bytes.Length) switch
        {
            (PrimitiveKind.Boolean, 1) => bytes[0] != 0,
            (PrimitiveKind.Int or PrimitiveKind.Date, 4) => BinaryPrimitives.ReadInt32LittleEndian(bytes),
            (PrimitiveKind.Long or PrimitiveKind.Time or PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz
                or PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs, 8) => BinaryPrimitives.ReadInt64LittleEndian(bytes),
            (PrimitiveKind.Long or PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz or PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs, 4)
                => BinaryPrimitives.ReadInt32LittleEndian(bytes), // written as an int or a date
            (PrimitiveKind.Float, 4) or (PrimitiveKind.Double, 4) => BinaryPrimitives.ReadSingleLittleEndian(bytes),
            (PrimitiveKind.Double, 8) => BinaryPrimitives.ReadDoubleLittleEndian(bytes),
            (PrimitiveKind.String, _) => System.Text.Encoding.UTF8.GetString(bytes),
            (PrimitiveKind.Binary or PrimitiveKind.Fixed or PrimitiveKind.Uuid, _) => bytes,
            (PrimitiveKind.Decimal, > 0 and <= 16) => new IcebergDecimal(Unscaled(bytes), source.Scale),
            _ => null,
        };

        // 1 to 16 bytes (checked above): always holds.
        static Int128 Unscaled(byte[] bigEndian)
        {
            TwosComplement.TryReadInt128(bigEndian, out Int128 value);
            return value;
        }
    }

    /// <summary>The tasks whose data files may hold a row the filter keeps, in their order.</summary>
    public List<ScanTask> Matching(IReadOnlyList<ScanTask> tasks) => [.. tasks.Where(t => MightMatch(t.File))];

    // ------------------------------------------------------------------ the schema as leaves

    /// <summary>A partition field whose values tell its source column's range: its place in the partition tuple, the source's leaf, its transform.</summary>
    private readonly record struct Derived(int Index, int Leaf, Transform Transform);

    /// <summary>The partition fields of spec <paramref name="specId"/> that tell a leaf's range (none without the specs).</summary>
    private Derived[] DerivedOf(int specId)
    {
        if (_metadata is null) return [];
        lock (_derived)
        {
            if (_derived.TryGetValue(specId, out Derived[]? known)) return known;
            List<Derived> derived = [];
            if (_metadata.Specs.FirstOrDefault(s => s.SpecId == specId) is { } spec)
            {
                for (int i = 0; i < spec.Fields.Count; i++)
                {
                    PartitionField field = spec.Fields[i];
                    if (field.SourceIds.Count != 1 || field.Transform.Kind is not (TransformKind.Identity or TransformKind.Truncate
                        or TransformKind.Year or TransformKind.Month or TransformKind.Day or TransformKind.Hour or TransformKind.Bucket)) continue;
                    int leaf = Array.FindIndex(_leaves, l => l.FieldId == field.SourceId); // a dropped source has none
                    if (leaf >= 0) derived.Add(new Derived(i, leaf, field.Transform));
                }
            }
            return _derived[specId] = [.. derived];
        }
    }

    /// <param name="FieldId">The field's id: the key of its metrics.</param>
    /// <param name="Type">Its type in the schema the rows are read in.</param>
    private sealed record Leaf(int FieldId, IcebergPrimitive Type);

    /// <summary>Adds the field's leaves under <paramref name="parent"/>; a struct's fields under it, those metrics cannot tell of left out.</summary>
    private static void Add(PruneTree tree, PruneColumn? parent, IcebergField field, List<Leaf> leaves)
    {
        if (field.Type is IcebergStruct nested)
        {
            PruneColumn group = tree.AddStruct(parent, field.Name);
            foreach (IcebergField child in nested.Fields) Add(tree, group, child, leaves);
            return;
        }
        if (field.Type is not IcebergPrimitive primitive || Compared(primitive) is not { } column) return;
        tree.AddLeaf(parent, field.Name, column);
        leaves.Add(new Leaf(field.Id, primitive));
    }

    /// <summary>
    /// How a column of this type is compared (its metrics in the single-value serialization, read as Parquet's plain
    /// statistics); null for types whose bounds are not compared (binary, fixed, uuid, a decimal past 38 digits,
    /// unknown, variant, geometry, geography).
    /// </summary>
    private static LeafColumn? Compared(IcebergPrimitive type) => type.Kind switch
    {
        PrimitiveKind.Boolean => new(BooleanType.Default, StoredBounds.Boolean),
        PrimitiveKind.Int => new(Int32Type.Default, StoredBounds.Int32),
        PrimitiveKind.Long => new(Int64Type.Default, StoredBounds.Int64),
        PrimitiveKind.Float => new(FloatType.Default, StoredBounds.Float),
        PrimitiveKind.Double => new(DoubleType.Default, StoredBounds.Double),
        PrimitiveKind.Decimal when type.Precision is >= 1 and <= 38 && type.Scale >= 0 && type.Scale <= type.Precision =>
            new(new Decimal128Type(type.Precision, type.Scale), StoredBounds.BigEndianFixed, 16),
        PrimitiveKind.Date => new(Date32Type.Default, StoredBounds.Int32),
        PrimitiveKind.Time => new(new Time64Type(TimeUnit.Microsecond), StoredBounds.Int64),
        PrimitiveKind.Timestamp => new(new TimestampType(TimeUnit.Microsecond, (string?)null), StoredBounds.Int64),
        PrimitiveKind.TimestampTz => new(new TimestampType(TimeUnit.Microsecond, "UTC"), StoredBounds.Int64),
        PrimitiveKind.TimestampNs => new(new TimestampType(TimeUnit.Nanosecond, (string?)null), StoredBounds.Int64),
        PrimitiveKind.TimestampTzNs => new(new TimestampType(TimeUnit.Nanosecond, "UTC"), StoredBounds.Int64),
        PrimitiveKind.String => new(StringType.Default, StoredBounds.Bytes),
        _ => null,
    };

    // ------------------------------------------------------------------ a file's metrics

    /// <summary>A data file's metrics as the statistics of the leaves (by field id).</summary>
    private sealed class FileStatistics(Leaf[] leaves, ContentFile file) : IUnitStatistics
    {
        public bool TryGet(int leaf, LeafDomain domain, out LeafStatistics statistics)
        {
            statistics = default;
            if ((uint)leaf >= (uint)leaves.Length || file.RecordCount < 0) return false;
            Leaf column = leaves[leaf];
            long? nulls = Count(file.NullValueCounts, column.FieldId) is long n && n <= file.RecordCount ? n : null;
            long? nans = column.Type.Kind is PrimitiveKind.Float or PrimitiveKind.Double ? Count(file.NanValueCounts, column.FieldId) : null;
            byte[]? min = Bound(file.LowerBounds, column), max = Bound(file.UpperBounds, column);
            if (min is null && max is null && nulls is null && nans is null) return false; // no metrics: anything
            statistics = new LeafStatistics(min, max, nulls, file.RecordCount, nans);
            return true;
        }

        private static long? Count((int Id, long Value)[] counts, int id)
        {
            foreach (var (key, value) in counts)
            {
                if (key == id) return value >= 0 ? value : null;
            }
            return null;
        }

        private static byte[]? Bound((int Id, byte[] Value)[] bounds, Leaf column)
        {
            foreach (var (key, value) in bounds)
            {
                if (key == column.FieldId) return Plain(value, column.Type);
            }
            return null;
        }
    }

    /// <summary>The statistics of one leaf (from a partition value), none of the others.</summary>
    private sealed class OneLeaf(int leaf, LeafStatistics statistics) : IUnitStatistics
    {
        public bool TryGet(int other, LeafDomain domain, out LeafStatistics result)
        {
            result = other == leaf ? statistics : default;
            return other == leaf;
        }
    }

    /// <summary>
    /// A bucket partition value as a unit: the source is null in every row (a null value) or in none, its range unknown;
    /// an equality with a value whose bucket is another holds for no row. Null when the bucket count is not valid.
    /// </summary>
    private static IUnitStatistics? Bucketed(int leaf, IcebergPrimitive source, object? value, int buckets, long records)
    {
        if (buckets <= 0 || records < 0) return null;
        long? noNaN = source.Kind is PrimitiveKind.Float or PrimitiveKind.Double ? 0 : null;
        if (value is null) return new OneLeaf(leaf, new LeafStatistics(null, null, records, records, noNaN));
        return value is int bucket ? new OneBucket(leaf, source, bucket, bucket, buckets, new LeafStatistics(null, null, 0, records, noNaN)) : null;
    }

    /// <summary>One leaf's unit from its buckets (from <paramref name="low"/> to <paramref name="high"/>): values of other buckets are not in it.</summary>
    private sealed class OneBucket(int leaf, IcebergPrimitive source, int low, int high, int buckets, LeafStatistics statistics) : IUnitStatistics
    {
        public bool TryGet(int other, LeafDomain domain, out LeafStatistics result)
        {
            result = other == leaf ? statistics : default;
            return other == leaf;
        }

        public bool MightContain(int other, LeafDomain domain, in Bound literal)
        {
            if (other != leaf) return true;
            int? hash = source.Kind switch
            {
                // The literal as the leaf stores it: an integer (days, microseconds, nanoseconds, a decimal's unscaled
                // value at the column's scale) or UTF-8 bytes.
                PrimitiveKind.Int or PrimitiveKind.Long or PrimitiveKind.Date or PrimitiveKind.Time or PrimitiveKind.Timestamp
                    or PrimitiveKind.TimestampTz when !literal.Half && literal.Integer >= long.MinValue && literal.Integer <= long.MaxValue
                    => IcebergBuckets.Hash((long)literal.Integer),
                PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs when !literal.Half && literal.Integer >= long.MinValue && literal.Integer <= long.MaxValue
                    => IcebergBuckets.HashNanos((long)literal.Integer),
                PrimitiveKind.Decimal when !literal.Half => IcebergBuckets.HashDecimal(literal.Integer),
                PrimitiveKind.String when literal.Bytes is { } utf8 => IcebergBuckets.Hash(utf8),
                _ => null, // no literal of the others reaches here: their buckets are not told apart
            };
            return hash is not int h || IcebergBuckets.Of(h, buckets) is var b && b >= low && b <= high;
        }
    }

    // ------------------------------------------------------------------ partition values as ranges of their sources

    /// <summary>
    /// The range of the source column (of type <paramref name="source"/>) in every row of a file whose partition value
    /// of a field with transform <paramref name="transform"/> is <paramref name="value"/>; null when it tells none here.
    /// </summary>
    internal static LeafStatistics? Range(object? value, Transform transform, IcebergPrimitive source, long records)
    {
        if (records < 0) return null;
        long? noNaN = source.Kind is PrimitiveKind.Float or PrimitiveKind.Double ? 0 : null;
        // A transform of a null is null, of a value never: a null partition value is a null source in every row.
        if (value is null) return new LeafStatistics(null, null, records, records, noNaN);
        if (transform.Kind == TransformKind.Identity && value is double.NaN or float.NaN)
            return new LeafStatistics(null, null, 0, records, records);
        (byte[] Low, byte[]? High)? range;
        try
        {
            range = transform.Kind switch
            {
                TransformKind.Identity => Encode(value, source) is { } exact ? (exact, exact) : null,
                TransformKind.Truncate => Truncated(value, transform.Parameter, source),
                TransformKind.Year or TransformKind.Month or TransformKind.Day or TransformKind.Hour => Period(value, transform.Kind, source),
                _ => null,
            };
        }
        catch (OverflowException)
        {
            return null; // a period beyond the source's range: no range told
        }
        return range is var (low, high) ? new LeafStatistics(low, high, 0, records, noNaN) : null;
    }

    /// <summary>The values a truncated value stands for: <c>[p, p + W - 1]</c>, or those starting with <c>p</c>.</summary>
    private static (byte[], byte[]?)? Truncated(object value, int width, IcebergPrimitive source)
    {
        if (width <= 0) return null;
        switch (source.Kind, value)
        {
            case (PrimitiveKind.Int, int v):
                return (LittleEndianBytes.Int32(v), LittleEndianBytes.Int32((int)Math.Min(int.MaxValue, (long)v + width - 1)));
            case (PrimitiveKind.Long, int or long):
            {
                long v = Convert.ToInt64(value, System.Globalization.CultureInfo.InvariantCulture);
                return (LittleEndianBytes.Int64(v), LittleEndianBytes.Int64(v > long.MaxValue - (width - 1) ? long.MaxValue : v + width - 1));
            }
            case (PrimitiveKind.Decimal, IcebergDecimal d) when d.Scale == source.Scale:
                return (Big16(d.Unscaled), Big16(d.Unscaled > Int128.MaxValue - (width - 1) ? Int128.MaxValue : d.Unscaled + width - 1));
            case (PrimitiveKind.String, string p):
            {
                byte[] bytes = System.Text.Encoding.UTF8.GetBytes(p);
                return (bytes, Successor(bytes));
            }
            case (PrimitiveKind.Binary, byte[] p):
                return (p, Successor(p));
            default:
                return null;
        }
    }

    /// <summary>
    /// The least byte string above every string that starts with <paramref name="prefix"/> (its last byte below 0xFF
    /// raised, the bytes after it dropped); null when there is none.
    /// </summary>
    private static byte[]? Successor(byte[] prefix)
    {
        for (int i = prefix.Length - 1; i >= 0; i--)
        {
            if (prefix[i] == 0xFF) continue;
            byte[] next = prefix[..(i + 1)];
            next[i]++;
            return next;
        }
        return null;
    }

    /// <summary>The first and last instant (or date) of period <paramref name="value"/> of a temporal transform, in the source's unit.</summary>
    private static (byte[], byte[]?)? Period(object value, TransformKind kind, IcebergPrimitive source)
    {
        if (value is not int n) return null;
        bool date = source.Kind == PrimitiveKind.Date;
        long? perDay = source.Kind switch
        {
            PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz => MicrosPerDay,
            PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs => NanosPerDay,
            _ => null,
        };
        if (!date && perDay is null) return null;
        // The period's first day and the first day after it (days from 1970-01-01).
        (long first, long after)? days = kind switch
        {
            TransformKind.Year when n is > -1900 and < 8000 => (Day(new DateOnly(1970 + n, 1, 1)), Day(new DateOnly(1971 + n, 1, 1))),
            TransformKind.Month when n is > -1900 * 12 and < 8000 * 12 => (Day(new DateOnly(1970, 1, 1).AddMonths(n)), Day(new DateOnly(1970, 1, 1).AddMonths(n + 1))),
            TransformKind.Day => (n, (long)n + 1),
            _ => null,
        };
        if (date) return days is var (d0, d1) ? (LittleEndianBytes.Int32((int)d0), LittleEndianBytes.Int32((int)(d1 - 1))) : null;
        long unitsPerDay = perDay!.Value;
        if (kind == TransformKind.Hour)
        {
            long perHour = unitsPerDay / 24;
            return (LittleEndianBytes.Int64(checked(n * perHour)), LittleEndianBytes.Int64(checked((n + 1L) * perHour - 1)));
        }
        return days is var (t0, t1) ? (LittleEndianBytes.Int64(checked(t0 * unitsPerDay)), LittleEndianBytes.Int64(checked(t1 * unitsPerDay - 1))) : null;

        static long Day(DateOnly d) => d.DayNumber - EpochDay;
    }

    /// <summary>A partition value of an identity field as the plain statistics of its source column; null when its type is not the source's.</summary>
    private static byte[]? Encode(object value, IcebergPrimitive source) => (source.Kind, value) switch
    {
        (PrimitiveKind.Boolean, bool b) => [(byte)(b ? 1 : 0)],
        (PrimitiveKind.Int or PrimitiveKind.Date, int v) => LittleEndianBytes.Int32(v),
        (PrimitiveKind.Long, int v) => LittleEndianBytes.Int64(v),
        (PrimitiveKind.Long or PrimitiveKind.Time or PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz
            or PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs, long v) => LittleEndianBytes.Int64(v),
        (PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz, int days) => LittleEndianBytes.Int64(checked(days * MicrosPerDay)), // a date promoted
        (PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs, int days) => LittleEndianBytes.Int64(checked(days * NanosPerDay)),
        (PrimitiveKind.Float, float v) => LittleEndianBytes.Single(v),
        (PrimitiveKind.Double, float v) => LittleEndianBytes.Double(v),
        (PrimitiveKind.Double, double v) => LittleEndianBytes.Double(v),
        (PrimitiveKind.Decimal, IcebergDecimal d) when d.Scale == source.Scale => Big16(d.Unscaled),
        (PrimitiveKind.String, string v) => System.Text.Encoding.UTF8.GetBytes(v),
        (PrimitiveKind.Binary, byte[] v) => v,
        (PrimitiveKind.Fixed, byte[] v) when v.Length == source.Length => v,
        (PrimitiveKind.Uuid, byte[] v) when v.Length == 16 => v,
        _ => null,
    };


    private static byte[] Big16(Int128 v)
    {
        var b = new byte[16];
        BinaryPrimitives.WriteInt128BigEndian(b, v);
        return b;
    }

    /// <summary>
    /// A bound in the single-value binary serialization as Parquet's plain statistics of the column's element; null
    /// when it is not one this type's bounds can be (then the bound tells nothing). A bound written before a type
    /// promotion is in the type of then (told by its length) and is converted.
    /// </summary>
    internal static byte[]? Plain(byte[] bound, IcebergPrimitive type)
    {
        switch (type.Kind)
        {
            case PrimitiveKind.Boolean:
                return bound.Length == 1 ? [(byte)(bound[0] == 0 ? 0 : 1)] : null;
            case PrimitiveKind.Int or PrimitiveKind.Date or PrimitiveKind.Float:
                return bound.Length == 4 ? bound : null;
            case PrimitiveKind.Long:
                return bound.Length switch
                {
                    8 => bound,
                    4 => LittleEndianBytes.Int64(BinaryPrimitives.ReadInt32LittleEndian(bound)), // written as an int
                    _ => null,
                };
            case PrimitiveKind.Double:
                return bound.Length switch
                {
                    8 => bound,
                    4 => LittleEndianBytes.Double(BinaryPrimitives.ReadSingleLittleEndian(bound)), // written as a float
                    _ => null,
                };
            case PrimitiveKind.Time:
                return bound.Length == 8 ? bound : null;
            case PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz or PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs:
                long perDay = type.Kind is PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs ? NanosPerDay : MicrosPerDay;
                return bound.Length switch
                {
                    8 => bound,
                    4 => LittleEndianBytes.Int64(checked(BinaryPrimitives.ReadInt32LittleEndian(bound) * perDay)), // written as a date
                    _ => null,
                };
            case PrimitiveKind.Decimal:
            {
                // The unscaled value in the fewest bytes (big-endian two's complement), sign-extended to 16.
                if (bound.Length is 0 or > 16) return null;
                byte[] wide = GC.AllocateUninitializedArray<byte>(16);
                TwosComplement.TryResizeBigEndian(bound, wide); // at most 16 bytes: always holds
                return wide;
            }
            case PrimitiveKind.Uuid:
                return bound.Length == 16 ? bound : null;
            case PrimitiveKind.Fixed:
                return bound.Length == type.Length ? bound : null;
            case PrimitiveKind.String or PrimitiveKind.Binary:
                return bound;
            default:
                return null;
        }
    }
}
