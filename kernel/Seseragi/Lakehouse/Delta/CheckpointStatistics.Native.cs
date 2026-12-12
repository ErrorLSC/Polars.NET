using System.Buffers.Text;
using System.Runtime.CompilerServices;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Text;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;

namespace Kaminari.Seseragi.Lakehouse.Delta;

internal sealed partial class CheckpointStatistics
{
    /// <summary>How a typed column's values are appended (the Arrow builder its node gives).</summary>
    private enum ValueKind { Int8, Int16, Int32, Int64, Float, Double, Date, Timestamp, WallTimestamp, Boolean, String, Binary, Decimal }

    /// <summary>
    /// Appends the typed columns of add actions straight into native Arrow builders (the <c>partitionValues_parsed</c>
    /// and <c>stats_parsed</c> builders of a checkpoint batch): partition values typed, and each file's JSON statistics
    /// read into the struct as Spark's <c>from_json</c> reads them (a value missing, or not readable as the column's
    /// type, is null; a struct the JSON lacks is null as a whole). The statistics are read with a <see cref="JsonTokenReader"/>, text is parsed as
    /// spans, nothing is boxed.
    /// </summary>
    /// <param name="statistics">The table's typed columns.</param>
    /// <param name="partitions">The <c>partitionValues_parsed</c> builder (null when the table has no partition columns).</param>
    /// <param name="stats">The <c>stats_parsed</c> builder.</param>
    public sealed class NativeWriter(CheckpointStatistics statistics, NativeStructBuilder? partitions, NativeStructBuilder stats) : IDisposable
    {
        /// <summary>A struct of the statistics: its children by JSON name, each a nested struct or a leaf.</summary>
        private sealed class Node(byte[] name, Node[] children, ValueKind kind, bool nullCount, DecimalType? decimalType)
        {
            public byte[] Name { get; } = name;
            public Node[] Children { get; } = children;
            public ValueKind Kind { get; } = kind;
            public bool NullCount { get; } = nullCount;
            public DecimalType? Decimal { get; } = decimalType;
            public bool[] Seen { get; } = new bool[children.Length]; // per struct, reused row after row
            public byte[][] Names { get; } = [.. children.Select(static c => c.Name)];
            public bool IsLeaf => Children.Length == 0;
        }

        // The root's members read, at these indices.
        private static readonly byte[][] RootNames = JsonFields.Names("numRecords", "minValues", "maxValues", "nullCount", "tightBounds");

        /// <summary>The deepest nesting of statistics text read (a JSON document reader's, as every reader of statistics takes it).</summary>
        private const int MaxDepth = FileStats.MaxDepth;

        // The positions of the sections among stats_parsed's children (-1: absent), as StatsNode orders them.
        private readonly int _min = statistics._bounds.Length > 0 ? 1 : -1;
        private readonly int _max = statistics._bounds.Length > 0 ? 2 : -1;
        private readonly int _nullCount = statistics._nullCounts.Length > 0 ? (statistics._bounds.Length > 0 ? 3 : 1) : -1;
        private readonly int _tight = statistics._tightBounds
            ? 1 + (statistics._bounds.Length > 0 ? 2 : 0) + (statistics._nullCounts.Length > 0 ? 1 : 0) : -1;

        // minValues and maxValues share one tree: they are read one after the other.
        private readonly Node? _bounds = statistics._bounds.Length > 0
            ? Tree([.. statistics._bounds.Select(l => (l.Path, l.Kind, false, l.Type as DecimalType))]) : null;
        private readonly Node? _nullCounts = statistics._nullCounts.Length > 0
            ? Tree([.. statistics._nullCounts.Select(p => (p, ValueKind.Int64, true, (DecimalType?)null))]) : null;
        private readonly bool[] _rootSeen = new bool[stats.Children.Length];

        private NativeByteBuffer? _utf8;      // the statistics text as UTF-8
        private NativeByteBuffer? _unescaped; // a string value unescaped

        /// <summary>Frees the scratch buffers.</summary>
        public void Dispose()
        {
            _utf8?.Release();
            _unescaped?.Release();
        }

        /// <summary>The struct nodes of leaves at their paths, nested in first-seen order (as <see cref="StatsNode"/> nests them).</summary>
        private static Node Tree((string[] Path, ValueKind Kind, bool NullCount, DecimalType? Decimal)[] leaves)
        {
            List<Node> children = [];
            foreach (var group in leaves.GroupBy(l => l.Path[0]))
            {
                (string[] Path, ValueKind Kind, bool NullCount, DecimalType? Decimal)[] items = [.. group];
                byte[] name = Encoding.UTF8.GetBytes(group.Key);
                children.Add(items is [{ Path.Length: 1 } single]
                    ? new Node(name, [], single.Kind, single.NullCount, single.Decimal)
                    : new Node(name, Tree([.. items.Select(i => (i.Path[1..], i.Kind, i.NullCount, i.Decimal))]).Children, default, false, null));
            }
            return new Node([], [.. children], default, false, null);
        }

        /// <summary>Appends the file's <c>partitionValues_parsed</c> (one struct slot).</summary>
        public void AppendPartitionValues(AddAction add)
        {
            if (partitions is null) return;
            Leaf[] leaves = statistics._partitions;
            for (int i = 0; i < leaves.Length; i++)
            {
                Leaf leaf = leaves[i];
                string? text = add.PartitionValues is { } values && values.TryGetValue(leaf.Path[0], out string? v) ? v : null;
                NativeColumnBuilder builder = partitions.Children[i];
                if (string.IsNullOrEmpty(text) || !AppendPartitionText(builder, text, leaf, statistics._zone)) builder.AppendNull();
            }
            partitions.EndStruct();
        }

        /// <summary>
        /// A partition value typed (the log's text, read by <see cref="PartitionText"/>); false when it does not read
        /// (Spark's checkpoint then holds what its cast reads, often null) or is binary (readers take the
        /// <c>partitionValues</c> map for it).
        /// </summary>
        private static bool AppendPartitionText(NativeColumnBuilder builder, string text, Leaf leaf, TimeZoneInfo zone)
        {
            if (!PartitionText.TryParse(text, leaf.Type, zone, historicOffsets: false, out PartitionValue value)) return false;
            switch (value.Kind)
            {
                case PartitionKind.Boolean:
                    ((NativeBooleanBuilder)builder).Append(value.Boolean);
                    return true;
                case PartitionKind.Integer when leaf.Kind == ValueKind.Int64:
                    ((NativeFixedWidthBuilder<long>)builder).Append(value.Integer);
                    return true;
                case PartitionKind.Integer:
                    return AppendInt(builder, leaf.Kind, (int)value.Integer);
                case PartitionKind.Float:
                    ((NativeFixedWidthBuilder<float>)builder).Append((float)value.Real);
                    return true;
                case PartitionKind.Double:
                    ((NativeFixedWidthBuilder<double>)builder).Append(value.Real);
                    return true;
                case PartitionKind.Decimal:
                    ((NativeFixedWidthBuilder<Int128>)builder).Append(value.Unscaled);
                    return true;
                case PartitionKind.String:
                    ((NativeBinaryBuilder)builder).AppendUtf8(value.Text);
                    return true;
                case PartitionKind.Date:
                    ((NativeFixedWidthBuilder<int>)builder).Append((int)value.Integer);
                    return true;
                case PartitionKind.Timestamp or PartitionKind.TimestampNtz:
                    ((NativeFixedWidthBuilder<long>)builder).Append(value.Integer);
                    return true;
                default:
                    return false;
            }
        }

        /// <summary>
        /// A statistic's text as the column's value: strings, decimals, dates, timestamps (an instant without a zone read
        /// in <paramref name="zone"/>), doubles; false when it does not read.
        /// </summary>
        private static bool AppendText(NativeColumnBuilder builder, ReadOnlySpan<char> text, ValueKind kind, DecimalType? decimalType, TimeZoneInfo zone)
        {
            switch (kind)
            {
                case ValueKind.Decimal:
                    if (Unscaled(text, decimalType!) is not { } unscaled) return false;
                    ((NativeFixedWidthBuilder<Int128>)builder).Append(unscaled);
                    return true;
                case ValueKind.String:
                    ((NativeBinaryBuilder)builder).AppendUtf8(text);
                    return true;
                // Dates and timestamps as Spark's JSON reader types statistics (a wall time's zone refused).
                case ValueKind.Date:
                    if (!SparkDates.TryParseDate(text, out int days)) return false;
                    ((NativeFixedWidthBuilder<int>)builder).Append(days);
                    return true;
                case ValueKind.Timestamp or ValueKind.WallTimestamp:
                    long micros;
                    if (!(kind == ValueKind.Timestamp
                            ? SparkDates.TryParseTimestamp(text, zone, historicOffsets: false, out micros)
                            : SparkDates.TryParseTimestampNtz(text, allowZone: false, out micros)))
                        return false;
                    ((NativeFixedWidthBuilder<long>)builder).Append(micros);
                    return true;
                case ValueKind.Double:
                    // A float column widened to double keeps its old statistics as text in some writers.
                    if (!double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out double d)) return false;
                    ((NativeFixedWidthBuilder<double>)builder).Append(d);
                    return true;
                default:
                    return false;
            }
        }

        /// <summary>An integer as the column's width; false (nothing appended) when the width does not hold it.</summary>
        private static bool AppendInt(NativeColumnBuilder builder, ValueKind kind, int value)
        {
            switch (kind)
            {
                case ValueKind.Int8 when value is >= sbyte.MinValue and <= sbyte.MaxValue:
                    ((NativeFixedWidthBuilder<sbyte>)builder).Append((sbyte)value);
                    return true;
                case ValueKind.Int16 when value is >= short.MinValue and <= short.MaxValue:
                    ((NativeFixedWidthBuilder<short>)builder).Append((short)value);
                    return true;
                case ValueKind.Int32:
                    ((NativeFixedWidthBuilder<int>)builder).Append(value);
                    return true;
                default:
                    return false;
            }
        }

        /// <summary>Appends the file's <c>stats_parsed</c> (one struct slot), read from its JSON statistics; null when it has none.</summary>
        public void AppendStats(string? text)
        {
            if (string.IsNullOrEmpty(text))
            {
                stats.AppendNull();
                return;
            }
            _utf8 ??= new NativeByteBuffer(4096, pooled: true);
            _utf8.EnsureCapacity(Encoding.UTF8.GetMaxByteCount(text.Length));
            int length = Encoding.UTF8.GetBytes(text, _utf8.Span);
            switch (Check(_utf8.Span[..length]))
            {
                case Shape.Clean:
                    AppendParsed(_utf8.Span[..length]);
                    break;
                case Shape.Repeats:
                    // A name given twice takes its last value (as a parse into a document, and Spark's from_json, read
                    // it); the reader keeps the first, so such text (rare) is rewritten without repeats, and read as is.
                    using (NativeBufferWriter? unique = Deduplicated(_utf8.Span[..length]))
                    {
                        if (unique is not null) AppendParsed(unique.WrittenSpan);
                        else stats.AppendNull();
                    }
                    break;
                default:
                    stats.AppendNull();
                    break;
            }
        }

        /// <summary>What the statistics text is: not valid JSON or not an object; clean; or naming a column it reads twice.</summary>
        private enum Shape { Invalid, Clean, Repeats }

        /// <summary>
        /// Checks the whole text (valid JSON, an object at the root, nothing after it, as a parse does) and, against the
        /// columns read, whether an object names one twice (names compared unescaped; names not read never matter).
        /// </summary>
        private Shape Check(ReadOnlySpan<byte> json)
        {
            try
            {
                var reader = JsonTokenReader.Value(json);
                if (!reader.Read()) return Shape.Invalid;
                bool isObject = reader.TokenType == JsonTokenType.StartObject;
                bool repeats = isObject ? RootRepeats(ref reader) : SkipAll(ref reader);
                if (json[reader.BytesConsumed..].IndexOfAnyExcept(" \t\r\n"u8) >= 0) return Shape.Invalid; // text after the root
                return !isObject ? Shape.Invalid : repeats ? Shape.Repeats : Shape.Clean;
            }
            catch (JsonSyntaxException)
            {
                return Shape.Invalid;
            }

            static bool SkipAll(ref JsonTokenReader reader)
            {
                JsonFields.Skip(ref reader, MaxDepth);
                return false;
            }
        }

        /// <summary>The root's properties: whether a column read is named twice, at any depth (every value read through).</summary>
        private bool RootRepeats(ref JsonTokenReader reader)
        {
            bool repeats = false;
            Array.Clear(_rootSeen);
            while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
            {
                int child = RootChild(ref reader);
                reader.Read();
                if (child >= 0 && _rootSeen[child]) repeats = true;
                if (child >= 0) _rootSeen[child] = true;
                if (child >= 0 && child != 0 && child != _tight && reader.TokenType == JsonTokenType.StartObject)
                    repeats |= SectionRepeats(ref reader, child == _nullCount ? _nullCounts! : _bounds!);
                else JsonFields.Skip(ref reader, MaxDepth);
            }
            return repeats;
        }

        private bool SectionRepeats(ref JsonTokenReader reader, Node node)
        {
            if (reader.CurrentDepth >= MaxDepth) throw new JsonSyntaxException($"Nesting deeper than {MaxDepth} levels.", reader.TokenStartIndex);
            bool repeats = false;
            bool[] seen = node.Seen;
            Array.Clear(seen);
            while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
            {
                int child = ChildOf(ref reader, node);
                reader.Read();
                if (child >= 0 && seen[child]) repeats = true;
                if (child >= 0) seen[child] = true;
                if (child >= 0 && !node.Children[child].IsLeaf && reader.TokenType == JsonTokenType.StartObject)
                    repeats |= SectionRepeats(ref reader, node.Children[child]);
                else JsonFields.Skip(ref reader, MaxDepth);
            }
            return repeats;
        }

        /// <summary>The stats_parsed child a root property names (-1: none read).</summary>
        private int RootChild(ref JsonTokenReader reader) => JsonFields.IndexOfName(in reader, RootNames) switch
        {
            0 => 0,
            1 => _min,
            2 => _max,
            3 => _nullCount,
            4 => _tight,
            _ => -1,
        };

        /// <summary>The child of a struct node a property names (-1: none read).</summary>
        private static int ChildOf(ref JsonTokenReader reader, Node node) => JsonFields.IndexOfName(in reader, node.Names);

        /// <summary>Appends checked statistics text (an object, each column read named once at most).</summary>
        private void AppendParsed(ReadOnlySpan<byte> json)
        {
            var reader = JsonTokenReader.Value(json);
            reader.Read(); // {
            Array.Clear(_rootSeen);
            while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
            {
                int child = RootChild(ref reader);
                reader.Read();
                if (child < 0 || _rootSeen[child])
                {
                    reader.Skip();
                    continue;
                }
                _rootSeen[child] = true;
                NativeColumnBuilder builder = stats.Children[child];
                if (child == 0)
                {
                    if (reader.TokenType == JsonTokenType.Number && reader.TryGetInt64(out long rows)) ((NativeFixedWidthBuilder<long>)builder).Append(rows);
                    else
                    {
                        builder.AppendNull();
                        reader.Skip();
                    }
                }
                else if (child == _tight)
                {
                    if (reader.TokenType is JsonTokenType.True or JsonTokenType.False) ((NativeBooleanBuilder)builder).Append(reader.TokenType == JsonTokenType.True);
                    else
                    {
                        builder.AppendNull();
                        reader.Skip();
                    }
                }
                else
                {
                    Node section = child == _nullCount ? _nullCounts! : _bounds!;
                    AppendSection(ref reader, (NativeStructBuilder)builder, section);
                }
            }
            for (int i = 0; i < _rootSeen.Length; i++)
            {
                if (!_rootSeen[i]) stats.Children[i].AppendNull();
            }
            stats.EndStruct();
        }

        /// <summary>
        /// The JSON with every object's repeated names dropped but the last (each kept where its name first came,
        /// values copied as written); null when it cannot be rewritten (a name with an escaped lone surrogate).
        /// </summary>
        private static NativeBufferWriter? Deduplicated(ReadOnlySpan<byte> json)
        {
            var output = new NativeBufferWriter(json.Length + 16);
            try
            {
                using (var writer = new Utf8JsonWriter(output, ActionWriter.JsonOptions)) Write(writer, json, JsonFields.Root(json));
                return output;
            }
            catch (JsonSyntaxException)
            {
                output.Dispose();
                return null;
            }

            static void Write(Utf8JsonWriter writer, ReadOnlySpan<byte> json, JsonSlot value)
            {
                if (value.Type != JsonTokenType.StartObject)
                {
                    JsonFields.WriteRaw(writer, json, value);
                    return;
                }
                var last = new Dictionary<string, JsonSlot>(StringComparer.Ordinal);
                foreach (var (name, member) in JsonFields.Members(json, value, "The statistics")) last[name] = member;
                writer.WriteStartObject();
                foreach (var (name, member) in last)
                {
                    writer.WritePropertyName(name);
                    Write(writer, json, member);
                }
                writer.WriteEndObject();
            }
        }

        /// <summary>A section (or nested struct) of the statistics: the struct slot when the JSON holds an object, else null.</summary>
        private void AppendSection(ref JsonTokenReader reader, NativeStructBuilder builder, Node node)
        {
            if (reader.TokenType != JsonTokenType.StartObject)
            {
                // A struct the JSON lacks, or holds as something else, is null as a whole (Spark's from_json).
                builder.AppendNull();
                reader.Skip();
                return;
            }
            bool[] seen = node.Seen;
            Array.Clear(seen);
            while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
            {
                int child = ChildOf(ref reader, node);
                reader.Read();
                if (child < 0 || seen[child])
                {
                    reader.Skip();
                    continue;
                }
                seen[child] = true;
                Node target = node.Children[child];
                NativeColumnBuilder childBuilder = builder.Children[child];
                if (reader.TokenType == JsonTokenType.Null)
                {
                    childBuilder.AppendNull();
                }
                else if (!target.IsLeaf)
                {
                    AppendSection(ref reader, (NativeStructBuilder)childBuilder, target); // the child has its own Seen
                }
                else if (!AppendStat(ref reader, childBuilder, target))
                {
                    childBuilder.AppendNull();
                    reader.Skip();
                }
            }
            for (int i = 0; i < seen.Length; i++)
            {
                if (!seen[i]) builder.Children[i].AppendNull();
            }
            builder.EndStruct();
        }

        /// <summary>A statistic as the column's value (a number, or text for decimals, dates, timestamps, strings); false (nothing appended) when it is not one.</summary>
        [SkipLocalsInit] // the text's characters are written before they are read
        private bool AppendStat(ref JsonTokenReader reader, NativeColumnBuilder builder, Node leaf)
        {
            if (leaf.NullCount)
            {
                if (reader.TokenType != JsonTokenType.Number || !reader.TryGetInt64(out long count)) return false;
                ((NativeFixedWidthBuilder<long>)builder).Append(count);
                return true;
            }
            if (reader.TokenType == JsonTokenType.Number)
            {
                switch (leaf.Kind)
                {
                    case ValueKind.Decimal:
                        if (Unscaled(reader.ValueSpan, leaf.Decimal!) is not { } unscaled) return false;
                        ((NativeFixedWidthBuilder<Int128>)builder).Append(unscaled);
                        return true;
                    case ValueKind.Int8 or ValueKind.Int16 or ValueKind.Int32:
                        return reader.TryGetInt64(out long i32) && i32 is >= int.MinValue and <= int.MaxValue && AppendInt(builder, leaf.Kind, (int)i32);
                    case ValueKind.Int64:
                        if (!reader.TryGetInt64(out long i64)) return false;
                        ((NativeFixedWidthBuilder<long>)builder).Append(i64);
                        return true;
                    // Negative zero becomes zero, as Spark's typed statistics hold it (the two compare equal).
                    case ValueKind.Float:
                        if (!Utf8Parser.TryParse(reader.ValueSpan, out float f, out int used) || used != reader.ValueSpan.Length) return false; // as Utf8JsonReader reads a float
                        ((NativeFixedWidthBuilder<float>)builder).Append(f + 0f);
                        return true;
                    case ValueKind.Double:
                        if (!reader.TryGetDouble(out double d)) return false;
                        ((NativeFixedWidthBuilder<double>)builder).Append(d + 0d);
                        return true;
                    default:
                        return false;
                }
            }
            if (reader.TokenType != JsonTokenType.String) return false;

            // The string unescaped, as UTF-8.
            ReadOnlySpan<byte> utf8 = reader.ValueSpan;
            if (reader.ValueIsEscaped)
            {
                _unescaped ??= new NativeByteBuffer(256, pooled: true);
                _unescaped.EnsureCapacity(utf8.Length);
                int written;
                try
                {
                    written = reader.CopyString(_unescaped.Span);
                }
                catch (JsonSyntaxException)
                {
                    return false; // an escaped lone surrogate: not text
                }
                utf8 = _unescaped.Span[..written];
            }
            if (leaf.Kind == ValueKind.String)
            {
                ((NativeBinaryBuilder)builder).Append(utf8);
                return true;
            }
            if (leaf.Kind is not (ValueKind.Decimal or ValueKind.Date or ValueKind.Timestamp or ValueKind.WallTimestamp or ValueKind.Double)) return false;
            if (utf8.Length > 256) return false; // longer than any date, timestamp or 38-digit decimal
            Span<char> text = stackalloc char[256];
            int length = Encoding.UTF8.GetChars(utf8, text);
            return AppendText(builder, text[..length], leaf.Kind, leaf.Decimal, statistics._zone);
        }

        /// <summary>
        /// The unscaled value of decimal text (<c>-12.5</c> at scale 2 is -1250, <c>1.25E+1</c> 1250); null when it has
        /// more fraction digits than the scale, more digits than the precision, or is not a number.
        /// </summary>
        private static Int128? Unscaled(ReadOnlySpan<byte> utf8, DecimalType type) =>
            type.Precision is >= 1 and <= 38 && DecimalText.TryParse(utf8, type.Precision, type.Scale, out Int128 unscaled) ? unscaled : null;

        /// <inheritdoc cref="Unscaled(ReadOnlySpan{byte}, DecimalType)"/>
        [SkipLocalsInit] // the text's bytes are written before they are read
        private static Int128? Unscaled(ReadOnlySpan<char> text, DecimalType type)
        {
            text = text.Trim();
            if (text.Length > 256 || !Ascii.IsValid(text)) return null;
            Span<byte> utf8 = stackalloc byte[256];
            Ascii.FromUtf16(text, utf8, out int written);
            return Unscaled(utf8[..written], type);
        }
    }
}
