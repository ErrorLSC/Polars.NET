using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Text;

namespace Kaminari.Seseragi.Files.Csv.Reading;

/// <summary>
/// The columns' types inferred from records in file order, as the engine's CSV reader infers them: each field's kind
/// (<see cref="ValueInference"/>, on the text inside the quotes, not unescaped; nulls, empty and missing fields left
/// out), the kinds of a column merged (Int64 with Float64 is Float64, with Int128 Int128, dates with naive datetimes
/// of the same day-month-year order datetimes, other mixes String; none String); a datetime needing nanoseconds makes its column datetime[ns]. The true and false values given are booleans,
/// numbers grouped by the thousands separator given are numbers, and a number written with a leading zero (0001) is a string unless the rules say otherwise. Every temporal column's pattern group is the group of
/// its first value that reads (file order), so the decoders of every unit read it alike. Records may be taken in apart,
/// side by side, and united in file order (<see cref="Absorb(CsvInference)"/>).
/// </summary>
internal sealed class CsvInference(int columns, CsvValueRules rules, bool parseDates) : IDisposable
{
    private CsvFieldText _text;

    public void Dispose() => _text.Dispose();

    private readonly List<Column> _columns = [.. Enumerable.Range(0, columns).Select(_ => new Column())];

    /// <summary>More columns from now on (a wider record without a header): the records before lack them.</summary>
    public void Widen(int count)
    {
        while (_columns.Count < count) _columns.Add(new Column());
    }

    private sealed class Column
    {
        public readonly HashSet<TextKind> Kinds = [];
        public bool Nanoseconds;

        /// <summary>Whether a string was seen: the column's type, whatever its other values.</summary>
        public bool Text;
        public TextKind? Last;
        public TemporalColumn Date, Datetime, Zoned;
    }

    /// <summary>The records taken in so far.</summary>
    public long Records { get; private set; }

    /// <summary>The columns observed.</summary>
    public int Columns => _columns.Count;

    /// <summary>
    /// Takes in column <paramref name="from"/> of a later file's inference as column <paramref name="column"/> of this one
    /// (a dataset's files united by name, in file order): the kinds seen are united, the formats stay the first file's
    /// that saw one — as if the files were one.
    /// </summary>
    public void Absorb(int column, CsvInference other, int from)
    {
        Column into = _columns[column], seen = other._columns[from];
        into.Kinds.UnionWith(seen.Kinds);
        into.Text |= seen.Text;
        into.Nanoseconds |= seen.Nanoseconds;
        into.Date.Group ??= seen.Date.Group;
        into.Datetime.Group ??= seen.Datetime.Group;
        into.Zoned.Group ??= seen.Zoned.Group;
    }

    /// <summary>Takes in the inference of the same file's next records (as many columns or fewer), as if these had observed them.</summary>
    public void Absorb(CsvInference next)
    {
        for (int c = 0; c < next.Columns; c++) Absorb(c, next, c);
        AbsorbRecords(next);
    }

    /// <summary>Counts the records of a later file taken in (<see cref="Absorb(int, CsvInference, int)"/>).</summary>
    public void AbsorbRecords(CsvInference other) => Records += other.Records;

    /// <summary>Takes in one record's fields (in file order; a blank line has none).</summary>
    public void Observe(ReadOnlySpan<byte> unit, IReadOnlyList<CsvField> fields, bool clean)
    {
        Records++;
        for (int c = 0; c < fields.Count && c < _columns.Count; c++)
        {
            CsvField field = fields[c];
            // A column that holds a string is one, whatever else it holds.
            if (field.Bits <= 0 || _columns[c].Text) continue;
            ReadOnlySpan<byte> raw = unit.Slice(field.Start, field.Length);
            if (raw.IsEmpty) continue;
            // Text in another encoding (or lossy UTF-8) is decoded first: inference sees what a UTF-8 file would hold.
            if (!clean && !System.Text.Ascii.IsValid(raw)) raw = _text.Decoded(raw, rules.Charset, out _);
            // Null and boolean values are compared with the value (quotes undoubled); the kind is inferred from the field
            // as the engine infers it, quotes still doubled: """2024-01-01""" holds "2024-01-01", a string, which
            // undoubled text would make a date (ValueInference reads a date inside quotes).
            ReadOnlySpan<byte> text = field.IsEscaped ? _text.Undoubled(raw, rules.Tokenizer) : raw;
            if (rules.NullValues.Length > 0 && rules.IsNullValue(text)) continue;
            Column column = _columns[c];
            if ((rules.TrueValues.Length > 0 && CsvValueRules.In(rules.TrueValues, text)) || (rules.FalseValues.Length > 0 && CsvValueRules.In(rules.FalseValues, text)))
            {
                column.Kinds.Add(TextKind.Boolean);
                continue;
            }
            bool ns = false;
            TextKind kind = rules.Thousands is { } sep && raw.IndexOf(sep) >= 0 ? Grouped(raw) : ValueInference.Infer(raw, parseDates, rules.DecimalComma, out ns);
            if (!rules.LeadingZerosAreNumbers && kind is TextKind.Int64 or TextKind.Int128 or TextKind.Float64 && ValueInference.HasLeadingZero(raw)) kind = TextKind.String;
            if (kind is TextKind.Datetime or TextKind.DatetimeUtc) column.Nanoseconds |= ns;
            if (kind != column.Last) column.Kinds.Add(kind);
            column.Last = kind;
            column.Text = kind == TextKind.String;
            // The first value that reads fixes the column's group (in file order).
            switch (kind)
            {
                case TextKind.Date when column.Date.Group is null:
                    column.Date.ReadDate(raw, out _);
                    break;
                case TextKind.Datetime when column.Datetime.Group is null:
                    column.Datetime.ReadDatetime(raw, TimeUnit.Nanosecond, out _);
                    break;
                case TextKind.DatetimeUtc when column.Zoned.Group is null:
                    column.Zoned.ReadDatetime(raw, TimeUnit.Nanosecond, out _);
                    break;
            }
        }
    }

    // A number grouped by thousands: its kind once the groups are removed (numbers only), else a string.
    private TextKind Grouped(ReadOnlySpan<byte> raw)
    {
        Span<byte> buffer = raw.Length <= 256 ? stackalloc byte[256] : _text.Scratch(raw.Length);
        if (!rules.Rewrite(raw, buffer, out int written)) return TextKind.String;
        // The rewritten number has a decimal point (a decimal comma became one).
        TextKind kind = ValueInference.Infer(buffer[..written], false, false, out _);
        return kind is TextKind.Int64 or TextKind.Int128 or TextKind.Float64 ? kind : TextKind.String;
    }

    /// <summary>
    /// The inferred fields named <paramref name="names"/> (strings as Utf8View with <paramref name="viewTypes"/>) and
    /// each temporal column's group.
    /// </summary>
    public (Field[] Fields, TemporalPattern?[] Groups) Finish(IReadOnlyList<string> names, bool viewTypes)
    {
        var fields = new Field[_columns.Count];
        var groups = new TemporalPattern?[_columns.Count];
        for (int c = 0; c < _columns.Count; c++)
        {
            Column column = _columns[c];
            TextKind kind = Merged(column);
            TimeUnit unit = column.Nanoseconds ? TimeUnit.Nanosecond : TimeUnit.Microsecond;
            (IArrowType type, TemporalPattern? group) = kind switch
            {
                TextKind.Boolean => ((IArrowType)BooleanType.Default, (TemporalPattern?)null),
                TextKind.Int64 => (Int64Type.Default, null),
                TextKind.Int128 => (WideIntegers.Type, null),
                TextKind.Float64 => (DoubleType.Default, null),
                TextKind.Date => (Date32Type.Default, column.Date.Group),
                TextKind.Datetime => (new TimestampType(unit, (string?)null), column.Datetime.Group),
                TextKind.DatetimeUtc => (new TimestampType(unit, "UTC"), column.Zoned.Group),
                TextKind.Time => (new Time64Type(TimeUnit.Nanosecond), null),
                _ => (viewTypes ? StringViewType.Default : StringType.Default, null),
            };
            fields[c] = kind == TextKind.Int128
                ? new Field(names[c], type, true, [new(WideIntegers.MetadataKey, WideIntegers.Signed)])
                : new Field(names[c], type, true);
            groups[c] = group;
        }
        return (fields, groups);
    }

    // The column's kind: the kinds merged (TextValues.Finish), but dates with naive datetimes in the same order of day,
    // month and year are datetimes (a date read as its midnight: no value changes).
    private static TextKind Merged(Column column) =>
        column.Kinds.Count == 2 && column.Kinds.Contains(TextKind.Date) && column.Kinds.Contains(TextKind.Datetime)
            && (column.Date.Group, column.Datetime.Group) is (TemporalPattern.DateYmd, TemporalPattern.DatetimeYmd) or (TemporalPattern.DateDmy, TemporalPattern.DatetimeDmy)
            ? TextKind.Datetime
            : TextValues.Finish(column.Kinds) ?? TextKind.String;
}
