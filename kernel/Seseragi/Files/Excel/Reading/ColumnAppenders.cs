using System.Globalization;
using System.Numerics;
using System.Text;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Identifiers;
using Kaminari.Sazanami.Marshalling;
using Kaminari.Sazanami.Text;
using Kaminari.Sazanami.Text.Xml;
using Kaminari.Seseragi.Files.Excel.Xml;

namespace Kaminari.Seseragi.Files.Excel.Reading;

/// <summary>What the appenders need besides the cell: the date system, whether text keeps the leading zeros numbers are shown with, and where the cell is, for errors.</summary>
internal sealed class AppendContext(string sheet, bool date1904, bool zeros)
{
    public string Sheet { get; } = sheet;

    public bool Date1904 { get; } = date1904;

    public bool Zeros { get; } = zeros;

    public ExcelValueException Mismatch(int row, in Cell cell, string what, bool inferred = false) =>
        new($"Cell {ExcelCellReference.Format(row, cell.Column)} of sheet '{Sheet}' {what}"
            + (inferred ? "; the column type was inferred from the first rows: read with a larger InferSchemaLength or a schema override (in SQL sample_size or types)." : "."),
            Sheet, ExcelCellReference.Format(row, cell.Column));
}

/// <summary>How a column is read for a member of a row type.</summary>
/// <param name="Type">The type its values come in (<see cref="Of"/>).</param>
/// <param name="IsGuid">Whether they are GUIDs, 16 bytes each, which a cell holds as text.</param>
/// <param name="EnumType">The enum whose members' names they are, which a cell holds in any case, or as the member's number.</param>
internal readonly record struct SheetMember(IArrowType Type, bool IsGuid, Type? EnumType)
{
    /// <summary>The reading of a member as rows in memory lay it out.</summary>
    public static SheetMember Of(IArrowType type, bool isGuid, Type? enumType) =>
        new(!isGuid && type is DictionaryType or StringType or LargeStringType or StringViewType ? StringType.Default : type, isGuid, enumType);
}

/// <summary>
/// Appends cells to one Arrow column of a fixed type. Error and empty cells are nulls; a value the type cannot hold
/// raises <see cref="ExcelValueException"/>. Text into a column of another type is parsed when the type was given
/// (trimmed; ISO 8601 for temporal types), refused when it was inferred.
/// </summary>
internal abstract class ColumnAppender(NativeColumnBuilder builder) : IDisposable
{
    public NativeColumnBuilder Builder { get; } = builder;

    /// <summary>The type was inferred (text is not parsed into it, and errors suggest a remedy), not given.</summary>
    public bool Inferred { get; set; }

    public void AppendNull() => Builder.AppendNull();

    /// <summary>Lets go of what the appender holds itself (the builder is the struct's it is a column of).</summary>
    public virtual void Dispose() { }

    /// <summary>Appends a cell of type Number, String, SharedString, Boolean or Temporal.</summary>
    public abstract void Append(RowBuffer row, in Cell cell, AppendContext context);

    /// <summary>The appender for a member's column, or null when Excel values cannot be read as it.</summary>
    public static ColumnAppender? Create(SheetMember member) =>
        member.IsGuid ? new GuidAppender(member.Type) :
        member.EnumType is { } names ? new EnumAppender(names) :
        Create(member.Type);

    /// <summary>The appender for an Arrow type, or null when Excel values cannot be read as it.</summary>
    public static ColumnAppender? Create(IArrowType type) => type switch
    {
        BooleanType => new BooleanAppender(),
        Int8Type => new IntegerAppender<sbyte>(type),
        Int16Type => new IntegerAppender<short>(type),
        Int32Type => new IntegerAppender<int>(type),
        Int64Type => new IntegerAppender<long>(type),
        UInt8Type => new IntegerAppender<byte>(type),
        UInt16Type => new IntegerAppender<ushort>(type),
        UInt32Type => new IntegerAppender<uint>(type),
        UInt64Type => new IntegerAppender<ulong>(type),
        FloatType => new FloatAppender<float>(type),
        DoubleType => new FloatAppender<double>(type),
        StringType or LargeStringType or StringViewType => new StringAppender(),
        Decimal128Type d => new DecimalAppender(d),
        Date32Type => new DateAppender(type, 1),
        Date64Type => new DateAppender(type, 86_400_000),
        TimestampType t => new TimestampAppender(t),
        Time32Type t => new TimeAppender(t, t.Unit),
        Time64Type t => new TimeAppender(t, t.Unit),
        DurationType t => new DurationAppender(t),
        NullType => new NullAppender(),
        _ => null,
    };

    /// <summary>The column's type as messages show it.</summary>
    protected string TypeText => ArrowTypes.Describe(Builder.Type);

    protected ExcelValueException Fail(AppendContext context, RowBuffer row, in Cell cell, string what) =>
        context.Mismatch(row.Row, cell, what, Inferred);

    /// <summary>The text of a string cell to parse into the column (trimmed); refused when the type was inferred.</summary>
    protected ReadOnlySpan<byte> ParseText(AppendContext context, RowBuffer row, in Cell cell)
    {
        if (Inferred) throw Fail(context, row, cell, $"holds text '{Shown(row, cell)}' in a column of type {TypeText}");
        return XmlText.Trim(row.GetText(cell));
    }

    /// <summary>Nanoseconds as a value of the column's unit; refused when finer than the unit or out of its range.</summary>
    protected long ToUnit(Int128 nanos, TimeUnit unit, AppendContext context, RowBuffer row, in Cell cell)
    {
        if (ExcelDates.TryToUnit(nanos, unit, out long value)) return value;
        throw Fail(context, row, cell, nanos % ArrowTypes.NanosPerUnit(unit) != 0
            ? $"holds a value finer than its {TypeText} column holds"
            : $"holds a value outside what its {TypeText} column holds");
    }

    /// <summary>A string cell's text for a message (shortened).</summary>
    protected static string Shown(RowBuffer row, in Cell cell) => Utf8Text.Shown(row.GetText(cell));

    protected static string Describe(in Cell cell) => cell.Type switch
    {
        CellType.Boolean => "holds a boolean",
        CellType.String or CellType.SharedString => "holds text",
        CellType.Temporal => cell.Kind == ExcelValueKind.Duration ? "holds a duration" : "holds a date or time",
        _ => cell.Kind == ExcelValueKind.Number ? "holds a number" : "holds a date or time",
    };
}

internal sealed class NullAppender() : ColumnAppender(new NativeNullBuilder())
{
    public override void Append(RowBuffer row, in Cell cell, AppendContext context) => Builder.AppendNull();
}

internal sealed class BooleanAppender() : ColumnAppender(new NativeBooleanBuilder())
{
    public override void Append(RowBuffer row, in Cell cell, AppendContext context)
    {
        var b = (NativeBooleanBuilder)Builder;
        switch (cell.Type)
        {
            case CellType.Boolean:
                b.Append(cell.Number != 0);
                return;
            case CellType.String or CellType.SharedString:
                var text = ParseText(context, row, cell);
                if (Ascii.EqualsIgnoreCase(text, "true"u8)) b.Append(true);
                else if (Ascii.EqualsIgnoreCase(text, "false"u8)) b.Append(false);
                else throw Fail(context, row, cell, $"holds '{Shown(row, cell)}', not a boolean");
                return;
            default:
                throw Fail(context, row, cell, $"{Describe(cell)}, not a boolean");
        }
    }
}

internal sealed class IntegerAppender<T>(IArrowType type) : ColumnAppender(NativeColumnBuilder.Create(type))
    where T : unmanaged, IBinaryInteger<T>, IMinMaxValue<T>
{
    private static readonly double Min = double.CreateTruncating(T.MinValue);
    private static readonly double MaxExclusive = double.CreateTruncating(T.MaxValue) + 1.0;

    // As the CSV and JSON readers name the types in their refusals.
    private readonly string _label = ArrowTypes.ValueLabel(type);

    public override void Append(RowBuffer row, in Cell cell, AppendContext context)
    {
        var b = (NativeFixedWidthBuilder<T>)Builder;
        switch (cell.Type)
        {
            case CellType.Number:
                double v = cell.Number;
                if (v != Math.Floor(v) || !(v >= Min && v < MaxExclusive))
                    throw Fail(context, row, cell, $"holds {v.ToString(CultureInfo.InvariantCulture)}, which is not {_label}");
                b.Append(T.CreateTruncating(v));
                return;
            case CellType.String or CellType.SharedString:
                if (!T.TryParse(ParseText(context, row, cell), NumberStyles.Integer, CultureInfo.InvariantCulture, out T parsed))
                    throw Fail(context, row, cell, $"holds '{Shown(row, cell)}', not {_label}");
                b.Append(parsed);
                return;
            default:
                throw Fail(context, row, cell, $"{Describe(cell)}, not an integer");
        }
    }
}

internal sealed class FloatAppender<T>(IArrowType type) : ColumnAppender(NativeColumnBuilder.Create(type))
    where T : unmanaged, IBinaryFloatingPointIeee754<T>
{
    public override void Append(RowBuffer row, in Cell cell, AppendContext context)
    {
        var b = (NativeFixedWidthBuilder<T>)Builder;
        switch (cell.Type)
        {
            case CellType.Number:
                b.Append(T.CreateTruncating(cell.Number));
                return;
            case CellType.String or CellType.SharedString:
                if (!T.TryParse(ParseText(context, row, cell), NumberStyles.Float, CultureInfo.InvariantCulture, out T parsed))
                    throw Fail(context, row, cell, $"holds '{Shown(row, cell)}', not a number");
                b.Append(parsed);
                return;
            default:
                throw Fail(context, row, cell, $"{Describe(cell)}, not a number");
        }
    }
}

internal sealed class StringAppender() : ColumnAppender(new NativeBinaryBuilder(StringType.Default))
{
    public override void Append(RowBuffer row, in Cell cell, AppendContext context)
    {
        var b = (NativeBinaryBuilder)Builder;
        if (cell.Type is CellType.String or CellType.SharedString)
        {
            b.Append(row.GetText(cell));
            return;
        }
        Span<byte> text = stackalloc byte[CellText.MaxLength];
        if (CellText.TryFormat(cell, context.Date1904, context.Zeros, text, out int n)) b.Append(text[..n]);
        else b.AppendNull();
    }
}

/// <summary>GUIDs as rows in memory hold them, from their text.</summary>
internal sealed class GuidAppender(IArrowType type) : ColumnAppender(NativeColumnBuilder.Create(type))
{
    public override void Append(RowBuffer row, in Cell cell, AppendContext context)
    {
        if (cell.Type is not (CellType.String or CellType.SharedString)) throw Fail(context, row, cell, $"{Describe(cell)}, not a GUID");
        if (!GuidText.TryParse(ParseText(context, row, cell), out Guid value))
            throw Fail(context, row, cell, $"holds '{Shown(row, cell)}', not a GUID (such as 0f8fad5b-d9cb-469f-a165-70867728950e)");
        Span<byte> bytes = stackalloc byte[16];
        value.TryWriteBytes(bytes);
        ((IBytesBuilder)Builder).Append(bytes);
    }
}

/// <summary>The names of an enum's members, from those in any case and from the members' numbers.</summary>
internal sealed class EnumAppender(Type enumType) : ColumnAppender(new NativeBinaryBuilder(StringType.Default))
{
    private EnumNameLookup? _names; // native memory: made with the first cell, let go with the reader

    public override void Append(RowBuffer row, in Cell cell, AppendContext context)
    {
        _names ??= new(EnumNameLookup.Members(enumType));
        Span<byte> buffer = stackalloc byte[CellText.MaxLength];
        scoped ReadOnlySpan<byte> text = default;
        if (cell.Type is CellType.String or CellType.SharedString) text = ParseText(context, row, cell);
        else if (cell.Type == CellType.Number && CellText.TryFormat(cell, context.Date1904, zeros: false, buffer, out int n)) text = buffer[..n];
        int member = text.IsEmpty ? -1 : _names.Find(text);
        if (member < 0) throw Fail(context, row, cell, text.IsEmpty ? $"{Describe(cell)}, no member of {enumType.Name}" : $"holds '{Utf8Text.Shown(text)}', no member of {enumType.Name}");
        ((NativeBinaryBuilder)Builder).Append(_names.Name(member));
    }

    public override void Dispose() => _names?.Dispose();
}

/// <summary>Decimal128: numbers through their shortest round-trip text, strings parsed; exact at the scale or refused.</summary>
internal sealed class DecimalAppender(Decimal128Type type) : ColumnAppender(NativeColumnBuilder.Create(type))
{
    public override void Append(RowBuffer row, in Cell cell, AppendContext context)
    {
        var b = (NativeFixedWidthBuilder<Int128>)Builder;
        Span<byte> buffer = stackalloc byte[CellText.MaxLength];
        scoped ReadOnlySpan<byte> text;
        switch (cell.Type)
        {
            case CellType.Number:
                cell.Number.TryFormat(buffer, out int n, default, CultureInfo.InvariantCulture);
                text = buffer[..n];
                break;
            case CellType.String or CellType.SharedString:
                text = ParseText(context, row, cell);
                break;
            default:
                throw Fail(context, row, cell, $"{Describe(cell)}, not a decimal");
        }
        if (!DecimalText.TryParse(text, type.Precision, type.Scale, out Int128 unscaled))
            throw Fail(context, row, cell, $"holds '{Utf8Text.Shown(text)}', which {TypeText} cannot hold exactly");
        b.Append(unscaled);
    }
}

/// <summary>Date32 (days) or Date64 (milliseconds at midnight): a time part other than midnight is refused.</summary>
internal sealed class DateAppender(IArrowType type, long perDay) : ColumnAppender(NativeColumnBuilder.Create(type))
{
    public override void Append(RowBuffer row, in Cell cell, AppendContext context)
    {
        long micros;
        switch (cell.Type)
        {
            case CellType.Number:
                if (!ExcelDates.TryToUnixMicros(cell.Number, context.Date1904, out micros))
                    throw Fail(context, row, cell, $"holds {cell.Number.ToString(CultureInfo.InvariantCulture)}, outside Excel's dates");
                break;
            case CellType.Temporal when cell.Kind is ExcelValueKind.Date or ExcelValueKind.DateTime:
                micros = cell.Micros;
                break;
            case CellType.String or CellType.SharedString:
                if (!IsoTemporal.TryParseDate(ParseText(context, row, cell), out int parsed))
                    throw Fail(context, row, cell, $"holds '{Shown(row, cell)}', not a yyyy-mm-dd date");
                micros = parsed * ExcelDates.MicrosPerDay;
                break;
            default:
                throw Fail(context, row, cell, $"{Describe(cell)}, not a date");
        }
        var (days, ofDay) = ExcelDates.SplitMicros(micros);
        if (ofDay != 0) throw Fail(context, row, cell, "holds a time of day besides the date; read the column as a datetime");
        if (perDay == 1) ((NativeFixedWidthBuilder<int>)Builder).Append((int)days);
        else ((NativeFixedWidthBuilder<long>)Builder).Append(days * perDay);
    }
}

/// <summary>
/// Timestamps: the workbook's wall-clock value; with a time zone it is that zone's local time (stored as the UTC
/// instant). Text with an offset (or <c>Z</c>) is that instant, other text a wall-clock time. A part finer than the
/// unit is refused.
/// </summary>
internal sealed class TimestampAppender(TimestampType type) : ColumnAppender(NativeColumnBuilder.Create(type))
{
    private const long NanosPerSecond = 1_000_000_000;

    private readonly TimeZoneOffsets? _zone = string.IsNullOrEmpty(type.Timezone) ? null
        : TimeZoneOffsets.For(type.Timezone) ?? throw new ArgumentException($"Unknown time zone '{type.Timezone}'.");

    public override void Append(RowBuffer row, in Cell cell, AppendContext context)
    {
        Int128 nanos;
        bool wall = true;
        switch (cell.Type)
        {
            case CellType.Number:
                if (!ExcelDates.TryToUnixMicros(cell.Number, context.Date1904, out long micros))
                    throw Fail(context, row, cell, $"holds {cell.Number.ToString(CultureInfo.InvariantCulture)}, outside Excel's dates");
                nanos = (Int128)micros * 1000;
                break;
            case CellType.Temporal when cell.Kind != ExcelValueKind.Duration:
                nanos = (Int128)(cell.Kind == ExcelValueKind.Time
                    ? ExcelDates.UnixDays(0, context.Date1904) * ExcelDates.MicrosPerDay + cell.Micros
                    : cell.Micros) * 1000;
                break;
            case CellType.String or CellType.SharedString:
                if (!IsoTemporal.TryParseDatetime(ParseText(context, row, cell), out nanos, out bool zoned))
                    throw Fail(context, row, cell, $"holds '{Shown(row, cell)}', not an ISO 8601 datetime");
                wall = !zoned;
                break;
            default:
                throw Fail(context, row, cell, $"{Describe(cell)}, not a datetime");
        }
        if (_zone is not null && wall) nanos = ToUtc(nanos, row, cell, context);
        ((NativeFixedWidthBuilder<long>)Builder).Append(ToUnit(nanos, type.Unit, context, row, cell));
    }

    private Int128 ToUtc(Int128 wallNanos, RowBuffer row, in Cell cell, AppendContext context)
    {
        var (seconds, rest) = Int128.DivRem(wallNanos, NanosPerSecond);
        if (rest < 0)
        {
            seconds--;
            rest += NanosPerSecond;
        }
        if (!_zone!.TryUtcOf((long)seconds, out long utc))
        {
            var wall = DateTime.UnixEpoch.AddSeconds((double)seconds);
            throw Fail(context, row, cell, $"holds {wall:yyyy-MM-dd HH:mm:ss}, which does not exist in time zone {type.Timezone}");
        }
        return (Int128)utc * NanosPerSecond + rest;
    }
}

/// <summary>Time of day: values in [0, 1) days only (one that rounds to a whole day is the day's last microsecond).</summary>
internal sealed class TimeAppender(IArrowType type, TimeUnit unit) : ColumnAppender(NativeColumnBuilder.Create(type))
{
    public override void Append(RowBuffer row, in Cell cell, AppendContext context)
    {
        Int128 nanos;
        switch (cell.Type)
        {
            case CellType.Number:
                if (cell.Number is not (>= 0 and < 1))
                    throw Fail(context, row, cell, $"holds {cell.Number.ToString(CultureInfo.InvariantCulture)} days, not a time of day");
                nanos = (Int128)ExcelDates.TimeOfDayMicros(cell.Number) * 1000;
                break;
            case CellType.Temporal when cell.Kind == ExcelValueKind.Time:
                nanos = (Int128)cell.Micros * 1000;
                break;
            case CellType.String or CellType.SharedString:
                if (!IsoTemporal.TryParseTime(ParseText(context, row, cell), out long parsed))
                    throw Fail(context, row, cell, $"holds '{Shown(row, cell)}', not an HH:mm[:ss] time");
                nanos = parsed;
                break;
            default:
                throw Fail(context, row, cell, $"{Describe(cell)}, not a time of day");
        }
        long value = ToUnit(nanos, unit, context, row, cell);
        if (Builder is NativeFixedWidthBuilder<int> b32) b32.Append((int)value);
        else ((NativeFixedWidthBuilder<long>)Builder).Append(value);
    }
}

/// <summary>Durations: the serial number counts days (any sign); text as <see cref="CellText.TryParseDuration"/> reads it.</summary>
internal sealed class DurationAppender(DurationType type) : ColumnAppender(NativeColumnBuilder.Create(type))
{
    public override void Append(RowBuffer row, in Cell cell, AppendContext context)
    {
        Int128 nanos;
        switch (cell.Type)
        {
            case CellType.Number:
                if (!ExcelDates.TryToDurationMicros(cell.Number, out long micros))
                    throw Fail(context, row, cell, $"holds {cell.Number.ToString(CultureInfo.InvariantCulture)}, not a duration");
                nanos = (Int128)micros * 1000;
                break;
            case CellType.Temporal when cell.Kind is ExcelValueKind.Time or ExcelValueKind.Duration:
                nanos = (Int128)cell.Micros * 1000;
                break;
            case CellType.String or CellType.SharedString:
                if (!CellText.TryParseDuration(ParseText(context, row, cell), out nanos))
                    throw Fail(context, row, cell, $"holds '{Shown(row, cell)}', not a duration");
                break;
            default:
                throw Fail(context, row, cell, $"{Describe(cell)}, not a duration");
        }
        ((NativeFixedWidthBuilder<long>)Builder).Append(ToUnit(nanos, type.Unit, context, row, cell));
    }
}
