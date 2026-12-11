using System.Buffers.Binary;
using System.Buffers.Text;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Text;
using Kaminari.Seseragi.Files.Pruning;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using DecimalType = Kaminari.Seseragi.Lakehouse.Delta.Schema.DecimalType;
using StructType = Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType;
using Arrow = Apache.Arrow.Types;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Seseragi.Lakehouse.Delta.Skipping;

/// <summary>
/// Decides, from a file's partition values and statistics alone, whether a data file may hold a row a filter keeps.
/// The filter is the query compiler's IR (<see cref="ScalarExpr"/>, columns by logical name, struct fields through
/// <c>StructFieldByName</c>): it is compiled by the Parquet reader's statistics pruning, with each data file as one
/// unit whose statistics are the log's. The table's columns are laid out as Spark writes them in Parquet (the
/// statistics' types), arrays, maps and variants left out (nothing is known of their values).
/// </summary>
/// <remarks>
/// The log's statistics are read by Delta's rules, all of which only widen what a file may hold: timestamps are cut
/// to milliseconds (the maximum may be 999 µs later); a string minimum may be cut (still a lower bound; a cut
/// maximum would be no upper bound, so writers leave it out); integers and floats written as text are not trusted; the statistics of files from before a float was
/// widened to double are float values (their bounds are widened by a float step); a file without a column's
/// statistics, or without statistics, may hold anything. A partition column holds the file's partition value in
/// every row.
/// </remarks>
internal sealed class FileSkipping
{
    private const long MicrosPerMilli = 1000;

    private readonly PruneNode _root;
    private readonly Leaf[] _leaves;
    private readonly StatsPaths _paths;
    private readonly TimeZoneInfo _zone;

    private FileSkipping(PruneNode root, Leaf[] leaves, StatsPaths paths, TimeZoneInfo zone) =>
        (_root, _leaves, _paths, _zone) = (root, leaves, paths, zone);

    /// <summary>The filter compiled for the table; null when the statistics can rule no file out.</summary>
    /// <param name="schema">The table's schema.</param>
    /// <param name="partitionColumns">The partition columns, by logical name.</param>
    /// <param name="filter">The rows a query keeps.</param>
    /// <param name="zone">
    /// The zone timestamps written without one are read in (the session time zone, <see cref="DeltaSession.Zone"/>, when
    /// not given).
    /// </param>
    public static FileSkipping? Create(StructType schema, IReadOnlyList<string> partitionColumns, ScalarExpr filter, TimeZoneInfo? zone = null)
    {
        ArgumentNullException.ThrowIfNull(schema);
        ArgumentNullException.ThrowIfNull(partitionColumns);
        ArgumentNullException.ThrowIfNull(filter);
        List<Leaf> leaves = [];
        var tree = new PruneTree();
        foreach (StructField field in schema.Fields)
        {
            Add(tree, null, field, [], partitionColumns.Contains(field.Name), leaves);
        }
        if (leaves.Count == 0) return null;
        var compiler = new FilterCompiler(tree);
        // The canonical shapes the compiler reads (a StartsWith call as the operator, constants folded), as a reader's filter.
        if (compiler.Compile(FilterShapes.normalize(filter)) is not { } root) return null;
        // Only the leaves the filter tests are looked for in a file's statistics (partition values are elsewhere).
        int[] tested = [.. compiler.Leaves.Select(static d => d.Leaf).Distinct().Where(l => !leaves[l].IsPartition).Order()];
        Leaf[] tableLeaves = [.. leaves];
        return new FileSkipping(root, tableLeaves, new StatsPaths(tableLeaves, tested), zone ?? DeltaSession.Zone);
    }

    /// <summary>Whether <paramref name="file"/> may hold a row the filter keeps.</summary>
    public bool MightMatch(AddAction file)
    {
        using var statistics = new FileStatistics(this);
        return statistics.MightMatch(file);
    }

    /// <summary>The files that may hold a row the filter keeps, in their order (judged on several threads when many).</summary>
    public List<AddAction> Matching(IReadOnlyList<AddAction> files)
    {
        const int Chunk = 4096;
        var keep = new bool[files.Count];
        if (files.Count <= Chunk)
        {
            using var statistics = new FileStatistics(this);
            for (int i = 0; i < files.Count; i++) keep[i] = statistics.MightMatch(files[i]);
        }
        else
        {
            WorkGroup.For(0, (files.Count + Chunk - 1) / Chunk, Environment.ProcessorCount, () => new FileStatistics(this), (chunk, statistics) =>
            {
                for (int i = chunk * Chunk, end = Math.Min(files.Count, i + Chunk); i < end; i++) keep[i] = statistics.MightMatch(files[i]);
            }, static statistics => statistics.Dispose());
        }
        List<AddAction> matching = [];
        for (int i = 0; i < files.Count; i++)
            if (keep[i]) matching.Add(files[i]);
        return matching;
    }

    // ------------------------------------------------------------------ the table as leaves

    /// <summary>How a leaf's statistics are read.</summary>
    private enum Kind { Integer, Float, Double, Decimal, String, Boolean, Date, Timestamp }

    /// <param name="Physical">The path of physical names (the keys of the statistics and partition values).</param>
    /// <param name="Kind">How the leaf's statistics are read.</param>
    /// <param name="IsPartition">A partition column: its value is in the file's partition values.</param>
    /// <param name="Float32Stats">A double column widened from float: older files' statistics are float values.</param>
    /// <param name="Scale">The scale of a decimal.</param>
    /// <param name="Storage">The stored width of an integer or decimal: 4, 8, or the bytes of a fixed-length decimal.</param>
    /// <param name="Wall">A timestamp without a time zone (a zone is left out of its partition values, refused in its statistics).</param>
    private sealed record Leaf(string[] Physical, Kind Kind, bool IsPartition, bool Float32Stats, int Scale, int Storage, bool Wall = false);

    /// <summary>Adds the field's leaves under <paramref name="parent"/>; a struct's fields under it, those with no testable leaf left out.</summary>
    private static void Add(PruneTree tree, PruneColumn? parent, StructField field, string[] parentPath, bool partition, List<Leaf> leaves)
    {
        string[] physical = [.. parentPath, field.PhysicalName];
        if (field.Type is StructType nested)
        {
            PruneColumn group = tree.AddStruct(parent, field.Name);
            foreach (StructField child in nested.Fields) Add(tree, group, child, physical, partition: false, leaves);
            return;
        }
        if (Compared(field, physical, partition) is not var (column, leaf)) return;
        tree.AddLeaf(parent, field.Name, column);
        leaves.Add(leaf);
    }

    /// <summary>
    /// How a primitive field is compared, as Spark writes it to Parquet (its statistics in that form), and how its
    /// statistics are read; null for a field without statistics of its values.
    /// </summary>
    private static (LeafColumn?, Leaf)? Compared(StructField field, string[] physical, bool partition)
    {
        Leaf L(Kind kind, int storage = 0, int scale = 0, bool float32 = false, bool wall = false) => new(physical, kind, partition, float32, scale, storage, wall);

        switch (field.Type)
        {
            case DecimalType d:
            {
                Arrow.IArrowType? type = d.Precision >= 1 && d.Scale >= 0 && d.Scale <= d.Precision
                    ? d.Precision <= 38 ? new Arrow.Decimal128Type(d.Precision, d.Scale) : new Arrow.Decimal256Type(d.Precision, d.Scale)
                    : null;
                // Spark's widths: INT32 up to 9 digits, INT64 up to 18, 16 bytes past (which hold 38 digits).
                if (d.Precision <= 9) return (new LeafColumn(type ?? Arrow.Int32Type.Default, StoredBounds.Int32), L(Kind.Decimal, 4, d.Scale));
                if (d.Precision <= 18) return (new LeafColumn(type ?? Arrow.Int64Type.Default, StoredBounds.Int64), L(Kind.Decimal, 8, d.Scale));
                return (type is not null && d.Precision <= 38 ? new LeafColumn(type, StoredBounds.BigEndianFixed, 16) : null, L(Kind.Decimal, 16, d.Scale));
            }
            case PrimitiveType p:
                return p.Name switch
                {
                    PrimitiveType.Byte => (new LeafColumn(Arrow.Int8Type.Default, StoredBounds.Int32), L(Kind.Integer, 4)),
                    PrimitiveType.Short => (new LeafColumn(Arrow.Int16Type.Default, StoredBounds.Int32), L(Kind.Integer, 4)),
                    PrimitiveType.Integer => (new LeafColumn(Arrow.Int32Type.Default, StoredBounds.Int32), L(Kind.Integer, 4)),
                    PrimitiveType.Long => (new LeafColumn(Arrow.Int64Type.Default, StoredBounds.Int64), L(Kind.Integer, 8)),
                    PrimitiveType.Float => (new LeafColumn(Arrow.FloatType.Default, StoredBounds.Float), L(Kind.Float)),
                    PrimitiveType.Double => (new LeafColumn(Arrow.DoubleType.Default, StoredBounds.Double), L(Kind.Double, float32: WidenedFrom(field, PrimitiveType.Float))),
                    PrimitiveType.String => (new LeafColumn(Arrow.StringType.Default, StoredBounds.Bytes), L(Kind.String)),
                    PrimitiveType.Boolean => (new LeafColumn(Arrow.BooleanType.Default, StoredBounds.Boolean), L(Kind.Boolean)),
                    PrimitiveType.Date => (new LeafColumn(Arrow.Date32Type.Default, StoredBounds.Int32), L(Kind.Date, 4)),
                    PrimitiveType.Timestamp => (new LeafColumn(new Arrow.TimestampType(Arrow.TimeUnit.Microsecond, "UTC"), StoredBounds.Int64), L(Kind.Timestamp, 8)),
                    PrimitiveType.TimestampNtz => (new LeafColumn(new Arrow.TimestampType(Arrow.TimeUnit.Microsecond, (string?)null), StoredBounds.Int64), L(Kind.Timestamp, 8, wall: true)),
                    _ => null, // binary, variant: no statistics of their values
                };
            default:
                return null; // arrays and maps: many values per row
        }
    }

    /// <summary>
    /// Whether the field itself (not an element or entry inside it) once had the type <paramref name="fromType"/>,
    /// as its type widening history (<c>delta.typeChanges</c>) records.
    /// </summary>
    private static bool WidenedFrom(StructField field, string fromType) =>
        // An unreadable history: assume the worst. A change inside an array or map is not the field's own.
        SchemaEvolution.TypeChanges(field) is not { } changes || changes.Any(c => c.FieldPath is null && c.FromType == fromType);

    // ------------------------------------------------------------------ a file's statistics

    /// <summary>
    /// The paths of the leaves a filter tests, as a tree of the statistics' field names (physical names, UTF-8): where a
    /// file's <c>minValues</c>, <c>maxValues</c> and <c>nullCount</c> hold their values. Each tested leaf has a number
    /// (its place among them).
    /// </summary>
    private sealed class StatsPaths
    {
        public StatsPaths(Leaf[] leaves, int[] tested)
        {
            Root = new Node([]);
            Numbers = new int[leaves.Length];
            Array.Fill(Numbers, -1);
            Count = tested.Length;
            for (int number = 0; number < tested.Length; number++)
            {
                int leaf = tested[number];
                Numbers[leaf] = number;
                Node node = Root;
                foreach (string name in leaves[leaf].Physical)
                {
                    node.Below.Add(number);
                    byte[] bytes = Encoding.UTF8.GetBytes(name);
                    Node? child = node.Find(bytes);
                    if (child is null) node.Children.Add(child = new Node(bytes));
                    node = child;
                }
                node.Below.Add(number);
                node.Number = number;
            }
        }

        public Node Root { get; }

        /// <summary>The number of each leaf of the table among the tested ones; -1 for the others.</summary>
        public int[] Numbers { get; }

        public int Count { get; }

        public sealed class Node(byte[] name)
        {
            public byte[] Name { get; } = name;

            public List<Node> Children { get; } = [];

            /// <summary>The numbers of the tested leaves at or under this node.</summary>
            public List<int> Below { get; } = [];

            /// <summary>The leaf's number when the node is a tested leaf; -1 when it is a struct.</summary>
            public int Number { get; set; } = -1;

            public Node? Find(ReadOnlySpan<byte> name)
            {
                foreach (Node child in Children)
                    if (name.SequenceEqual(child.Name)) return child;
                return null;
            }
        }
    }

    /// <summary>
    /// Data files as units, one at a time: their statistics by leaf, in the stored representation of Parquet
    /// statistics. A file's statistics text is read (once, token by token, UTF-8) only when the filter asks for a leaf
    /// that is not a partition column, and only the tested leaves' values are kept (where they are in the text).
    /// </summary>
    /// <remarks>
    /// The text is read as a JSON document reader reads it: it must be one valid JSON object nested at most 64 levels
    /// deep (else the file has no statistics); of fields named more than once the last counts, a struct's whole object
    /// included; a null value is no value.
    /// </remarks>
    private sealed class FileStatistics(FileSkipping skipping) : IUnitStatistics, IDisposable
    {
        private const int Min = 0, Max = 1, Nulls = 2, MaxDepth = 64;

        private readonly Leaf[] _leaves = skipping._leaves;
        private readonly StatsPaths _paths = skipping._paths;
        private readonly TimeZoneInfo _zone = skipping._zone;
        private readonly Value[] _values = new Value[3 * skipping._paths.Count];
        private NativeArray<byte>? _transcoded;    // a string's statistics as UTF-8
        private AddAction? _file;
        private ReadOnlyMemory<byte> _text;         // the statistics read from the log, as UTF-8
        private int _transcodedLength = -1;         // or, when not negative, the transcoded ones
        private bool _read, _readable;
        private long? _records;

        /// <summary>Where a value is in the text: a string's content, a number's text, or another kind (no usable value).</summary>
        private readonly record struct Value(JsonTokenType Type, int Start, int Length, bool Escaped);

        public bool MightMatch(AddAction file)
        {
            _file = file;
            _read = false;
            return (skipping._root.Evaluate(this) & Outcomes.True) != 0;
        }

        public bool TryGet(int leaf, LeafDomain domain, out LeafStatistics statistics)
        {
            statistics = default;
            if ((uint)leaf >= (uint)_leaves.Length) return false;
            Leaf column = _leaves[leaf];
            AddAction file = _file!;

            if (column.IsPartition)
            {
                // Every row holds the partition value; a missing entry tells nothing. The row count is any positive
                // number: with no nulls, or all rows null, what the filter decides does not depend on it, so the
                // statistics are not read for it.
                if (!file.PartitionValues.TryGetValue(column.Physical[0], out string? partition)) return false;
                // An empty value is null, as the protocol says and the scan reads it.
                if (string.IsNullOrEmpty(partition))
                {
                    statistics = new LeafStatistics(null, null, 1, 1, 0);
                    return true;
                }
                if (FromText(partition, column, _zone) is not { } value) return false;
                statistics = new LeafStatistics(value, value, 0, 1, 0);
                return true;
            }

            if (!_read) Read(file);
            int number = _paths.Numbers[leaf];
            if (!_readable || number < 0 || _records is not long count || count < 0) return false;
            ReadOnlySpan<byte> text = Text;
            long? nulls = Integer(text, _values[3 * number + Nulls]) is long k && k >= 0 && k <= count ? k : null;
            byte[]? min = FromStat(text, _values[3 * number + Min], column, _zone);
            byte[]? max = FromStat(text, _values[3 * number + Max], column, _zone);
            switch (column.Kind)
            {
                case Kind.Timestamp when max is not null:
                    // Cut to milliseconds: the true maximum may be up to 999 microseconds later.
                    max = LittleEndianBytes.Int64(BinaryPrimitives.ReadInt64LittleEndian(max) + MicrosPerMilli - 1);
                    break;
                case Kind.Double when column.Float32Stats:
                    // Statistics of a file from before the widening are float values, as their decimal text.
                    if (min is not null) min = LittleEndianBytes.Double(MathF.BitDecrement((float)BitConverter.ToDouble(min)));
                    if (max is not null) max = LittleEndianBytes.Double(MathF.BitIncrement((float)BitConverter.ToDouble(max)));
                    break;
            }
            statistics = new LeafStatistics(min, max, nulls, count, null); // NaN counts are not written
            return true;
        }

        // The file's statistics text (UTF-8 as read from the log, or its string's UTF-8), and the tested leaves' values.
        private void Read(AddAction file)
        {
            _read = true;
            _readable = false;
            _records = null;
            Array.Clear(_values);
            _transcodedLength = -1;
            if (file.StatsText is { } utf8) _text = utf8;
            else if (file.Stats is { Length: > 0 } stats)
            {
                _transcoded ??= new NativeArray<byte>();
                _transcoded.Reserve(Encoding.UTF8.GetMaxByteCount(stats.Length));
                _transcodedLength = Encoding.UTF8.GetBytes(stats, _transcoded.Span);
            }
            else return;
            if (Text.IsEmpty) return;
            try
            {
                _readable = Walk(Text);
            }
            catch (JsonSyntaxException)
            {
                _readable = false; // unreadable statistics are the same as none
            }
        }

        private ReadOnlySpan<byte> Text => _transcodedLength >= 0 ? _transcoded!.AsSpan(0, _transcodedLength) : _text.Span;

        [SkipLocalsInit] // the name scratch is written before it is read
        private bool Walk(ReadOnlySpan<byte> text)
        {
            var reader = JsonTokenReader.Value(text);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                Skip(ref reader);
                return false;
            }
            Span<byte> scratch = stackalloc byte[256];
            while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
            {
                ReadOnlySpan<byte> name = Name(in reader, scratch);
                int section = name.SequenceEqual("minValues"u8) ? Min : name.SequenceEqual("maxValues"u8) ? Max : name.SequenceEqual("nullCount"u8) ? Nulls : -1;
                bool records = section < 0 && name.SequenceEqual("numRecords"u8);
                reader.Read();
                if (records) _records = reader.TokenType == JsonTokenType.Number && reader.TryGetInt64(out long n) ? n : null;
                if (section >= 0)
                {
                    // The last object of a section counts as a whole.
                    Reset(_paths.Root, section);
                    if (reader.TokenType == JsonTokenType.StartObject)
                    {
                        Within(ref reader, _paths.Root, section, scratch);
                        continue;
                    }
                }
                Skip(ref reader);
            }
            // One value, nothing but white space after it.
            return text[reader.BytesConsumed..].IndexOfAnyExcept(" \t\r\n"u8) < 0;
        }

        // The fields of an object of a section (the reader on its start, left on its end) at node.
        private void Within(ref JsonTokenReader reader, StatsPaths.Node node, int section, scoped Span<byte> scratch)
        {
            if (reader.CurrentDepth >= MaxDepth) throw TooDeep(reader.TokenStartIndex);
            while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
            {
                StatsPaths.Node? child = node.Find(Name(in reader, scratch));
                reader.Read();
                if (child is null)
                {
                    Skip(ref reader);
                    continue;
                }
                if (child.Number >= 0)
                {
                    int start = reader.TokenType == JsonTokenType.String ? reader.TokenStartIndex + 1 : reader.TokenStartIndex;
                    _values[3 * child.Number + section] = new Value(reader.TokenType, start, reader.ValueSpan.Length, reader.ValueIsEscaped);
                    Skip(ref reader);
                    continue;
                }
                // A struct: its last object counts as a whole; anything else holds none of its leaves.
                Reset(child, section);
                if (reader.TokenType == JsonTokenType.StartObject) Within(ref reader, child, section, scratch);
                else Skip(ref reader);
            }
        }

        private void Reset(StatsPaths.Node node, int section)
        {
            foreach (int number in node.Below) _values[3 * number + section] = default;
        }

        public void Dispose() => _transcoded?.Dispose();

        // The name the reader stands on, unescaped (empty when too long to be a column's).
        private static ReadOnlySpan<byte> Name(in JsonTokenReader reader, Span<byte> scratch) =>
            !reader.ValueIsEscaped ? reader.ValueSpan
            : reader.ValueSpan.Length > scratch.Length ? [] : scratch[..reader.CopyString(scratch)];

        // Past the value the reader stands on, refusing nesting deeper than a JSON document allows.
        private static void Skip(ref JsonTokenReader reader)
        {
            if (reader.TokenType is not (JsonTokenType.StartObject or JsonTokenType.StartArray)) return;
            if (reader.CurrentDepth >= MaxDepth) throw TooDeep(reader.TokenStartIndex);
            int depth = reader.CurrentDepth;
            while (reader.Read())
            {
                switch (reader.TokenType)
                {
                    case JsonTokenType.StartObject or JsonTokenType.StartArray:
                        if (reader.CurrentDepth >= MaxDepth) throw TooDeep(reader.TokenStartIndex);
                        break;
                    case JsonTokenType.EndObject or JsonTokenType.EndArray when reader.CurrentDepth == depth:
                        return;
                }
            }
        }

        private static JsonSyntaxException TooDeep(int position) => new($"Nesting deeper than {MaxDepth} levels.", position);

        // A whole 64-bit integer; null for anything else.
        private static long? Integer(ReadOnlySpan<byte> text, Value value) =>
            value.Type == JsonTokenType.Number && TryInt64(text.Slice(value.Start, value.Length), out long n) ? n : null;

        // A JSON number as a JSON document reader reads it as Int64 / as Double.
        private static bool TryInt64(ReadOnlySpan<byte> raw, out long value) =>
            JsonNumbers.TryInt64(raw, out value) || (Utf8Parser.TryParse(raw, out value, out int used) && used == raw.Length);

        private static bool TryDouble(ReadOnlySpan<byte> raw, out double value) =>
            JsonNumbers.TryExactDouble(raw, out value) || (Utf8Parser.TryParse(raw, out value, out int used) && used == raw.Length);

        /// <summary>A statistics value (a JSON number, or text for dates, timestamps, strings and decimals) as stored bytes; null when unusable.</summary>
        private static byte[]? FromStat(ReadOnlySpan<byte> text, Value value, Leaf column, TimeZoneInfo zone)
        {
            ReadOnlySpan<byte> raw = text.Slice(value.Start, value.Length);
            switch (value.Type)
            {
                case JsonTokenType.Number:
                    return column.Kind switch
                    {
                        Kind.Integer when TryInt64(raw, out long l) => IntegerBytes(l, column.Storage),
                        Kind.Float when TryDouble(raw, out double d) && float.IsFinite((float)d) && double.IsFinite(d) => LittleEndianBytes.Single((float)d),
                        Kind.Double when TryDouble(raw, out double d) && double.IsFinite(d) => LittleEndianBytes.Double(d),
                        Kind.Decimal => DecimalBytes(raw, column),
                        _ => null,
                    };
                // Integers and floats as text are not trusted; booleans have no statistics.
                case JsonTokenType.String when column.Kind is Kind.String or Kind.Date or Kind.Timestamp or Kind.Decimal:
                    if (!value.Escaped) return column.Kind switch { Kind.String => raw.ToArray(), Kind.Decimal => DecimalBytes(raw, column), _ => Temporal(raw, column, zone) };
                    byte[] unescaped = new byte[raw.Length];
                    int length;
                    try
                    {
                        length = JsonStrings.Unescape(raw, unescaped, value.Start);
                    }
                    catch (JsonSyntaxException)
                    {
                        return null; // half a surrogate pair: no value, as unreadable statistics are none
                    }
                    return column.Kind switch
                    {
                        Kind.String => unescaped[..length],
                        Kind.Decimal => DecimalBytes(unescaped.AsSpan(0, length), column),
                        _ => Temporal(unescaped.AsSpan(0, length), column, zone),
                    };
                default:
                    return null;
            }
        }
    }

    /// <summary>A value as the log writes partition values (text) as stored bytes; null when unusable.</summary>
    private static byte[]? FromText(string text, Leaf column, TimeZoneInfo zone) => column.Kind switch
    {
        Kind.Integer when long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out long l) => IntegerBytes(l, column.Storage),
        Kind.Float when float.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out float f) && float.IsFinite(f) => LittleEndianBytes.Single(f),
        Kind.Double when double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out double d) && double.IsFinite(d) => LittleEndianBytes.Double(d),
        Kind.Decimal => DecimalBytes(text, column),
        Kind.String => Encoding.UTF8.GetBytes(text),
        Kind.Boolean when bool.TryParse(text, out bool b) => [b ? (byte)1 : (byte)0],
        Kind.Date or Kind.Timestamp => Temporal(text, column, zone),
        _ => null,
    };

    /// <summary>
    /// A date or timestamp as Spark reads it (its cast for a partition value, its JSON reader for statistics: a wall
    /// time's zone left out of a partition value, refused in statistics; an instant without a zone read in
    /// <paramref name="zone"/>) as stored bytes; null when Spark reads none.
    /// </summary>
    private static byte[]? Temporal(ReadOnlySpan<char> text, Leaf column, TimeZoneInfo zone)
    {
        if (column.Kind == Kind.Date) return SparkDates.TryParseDate(text, out int days) ? LittleEndianBytes.Int32(days) : null;
        long micros;
        bool read = column.Wall
            ? SparkDates.TryParseTimestampNtz(text, allowZone: column.IsPartition, out micros)
            : SparkDates.TryParseTimestamp(text, zone, historicOffsets: false, out micros);
        return read ? LittleEndianBytes.Int64(micros) : null;
    }

    /// <summary>A date or timestamp of the statistics, from its UTF-8 (decoded on the stack).</summary>
    [SkipLocalsInit] // per bound: decoded before it is read
    private static byte[]? Temporal(ReadOnlySpan<byte> utf8, Leaf column, TimeZoneInfo zone)
    {
        if (utf8.Length > 128) return Temporal(Encoding.UTF8.GetString(utf8), column, zone);
        Span<char> text = stackalloc char[128];
        return Temporal(text[..Encoding.UTF8.GetChars(utf8, text)], column, zone);
    }

    private static byte[]? IntegerBytes(long value, int width)
    {
        if (width == 4)
        {
            if (value is < int.MinValue or > int.MaxValue) return null;
            return LittleEndianBytes.Int32((int)value);
        }
        return LittleEndianBytes.Int64(value);
    }

    /// <summary>A decimal's text (a partition value) as <see cref="DecimalBytes(ReadOnlySpan{byte}, Leaf)"/> reads it.</summary>
    [SkipLocalsInit] // the text's bytes are written before they are read
    private static byte[]? DecimalBytes(string text, Leaf column)
    {
        if (text.Length > MaxDecimalText || !Ascii.IsValid(text)) return null;
        Span<byte> utf8 = stackalloc byte[MaxDecimalText];
        Ascii.FromUtf16(text, utf8, out int written);
        return DecimalBytes(utf8[..written], column);
    }

    /// <summary>The longest decimal text read: 38 digits with a sign, a point and an exponent, and room to spare.</summary>
    private const int MaxDecimalText = 128;

    /// <summary>
    /// A decimal's text (digits with an optional fraction and exponent, as the log writes it) as its unscaled value in the
    /// column's storage; null when it does not fit exactly.
    /// </summary>
    private static byte[]? DecimalBytes(ReadOnlySpan<byte> text, Leaf column)
    {
        if (!DecimalText.TryParse(text, 38, column.Scale, out Int128 unscaled)) return null;
        switch (column.Storage)
        {
            case 4 or 8:
                return unscaled >= long.MinValue && unscaled <= long.MaxValue ? IntegerBytes((long)unscaled, column.Storage) : null;
            default:
            {
                // Big-endian two's complement of 16 bytes.
                byte[] fixedLength = GC.AllocateUninitializedArray<byte>(16);
                BinaryPrimitives.WriteInt128BigEndian(fixedLength, unscaled);
                return fixedLength;
            }
        }
    }
}
