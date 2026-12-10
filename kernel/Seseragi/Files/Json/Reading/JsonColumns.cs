using System.Buffers;
using System.Buffers.Text;
using System.Collections.Frozen;
using System.Numerics;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Encodings;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Marshalling;
using Kaminari.Sazanami.Text;

namespace Kaminari.Seseragi.Files.Json.Reading;

/// <summary>
/// Decodes JSON values into one Arrow column (in native memory, see <see cref="NativeColumnBuilder"/>). A value that
/// does not fit the column's type is a <see cref="JsonValueException"/>, or a null with <c>IgnoreErrors</c>.
/// </summary>
internal abstract class JsonColumn(NativeColumnBuilder builder, string path, JsonColumnContext context) : IDisposable
{
    public NativeColumnBuilder Builder { get; } = builder;

    /// <summary>The column's name (dotted through struct fields) for errors.</summary>
    public string Path { get; } = path;

    /// <summary>How the unit's columns read their values, and the scratch they unescape strings into.</summary>
    public JsonColumnContext Context { get; } = context;

    protected bool IgnoreErrors => Context.IgnoreErrors;

    /// <summary>
    /// Reads the value the reader stands on (its first token) and leaves the reader on its last token.
    /// </summary>
    public abstract void Read(ref JsonTokenReader reader);

    /// <summary>A record without the field.</summary>
    public virtual void Missing() => Builder.AppendNull();

    /// <summary>
    /// Expects <paramref name="rows"/> more values (and about <paramref name="dataBytes"/> of variable-length data), so
    /// that buffers grow once instead of doubling up as they fill.
    /// </summary>
    public virtual void Reserve(long rows, long dataBytes) => Builder.Reserve(rows, dataBytes);

    /// <summary>After each exported batch (columns with per-batch state reset it).</summary>
    public virtual void EndBatch() { }

    /// <summary>Frees what the decoder holds (not its builder).</summary>
    public virtual void Dispose() { }

    /// <summary>A value that does not fit: a null (its tokens passed over) or an error.</summary>
    protected void Mismatch(ref JsonTokenReader reader, string type, string? why = null)
    {
        if (IgnoreErrors)
        {
            if (reader.TokenType is JsonTokenType.StartObject or JsonTokenType.StartArray) reader.Skip();
            Builder.AppendNull();
            return;
        }
        throw new JsonValueException($"Column '{Path}': {Describe(ref reader)} is not {type}{(why is null ? "" : $" ({why})")}.");
    }

    /// <summary>The value the reader stands on, for errors: its token kind and (shortened) text.</summary>
    protected static string Describe(ref JsonTokenReader reader)
    {
        string kind = reader.TokenType switch
        {
            JsonTokenType.String => "the string",
            JsonTokenType.Number => "the number",
            JsonTokenType.True or JsonTokenType.False => "the boolean",
            JsonTokenType.StartObject => "an object",
            JsonTokenType.StartArray => "an array",
            _ => reader.TokenType.ToString(),
        };
        if (reader.TokenType is JsonTokenType.StartObject or JsonTokenType.StartArray) return kind;
        ReadOnlySpan<byte> text = reader.ValueSpan;
        string shown = Utf8Text.Shown(text);
        return reader.TokenType == JsonTokenType.String ? $"{kind} \"{shown}\"" : $"{kind} {shown}";
    }

    /// <summary>
    /// The unescaped UTF-8 of the string (or number) the reader stands on: its bytes in the input when nothing is
    /// escaped, else a copy in the unit's scratch (valid until the next value is read).
    /// </summary>
    protected ReadOnlySpan<byte> Text(in JsonTokenReader reader) =>
        reader.ValueIsEscaped ? Context.Scratch.Unescaped(in reader) : reader.ValueSpan;

    /// <summary>
    /// The decoder of a column of <paramref name="field"/>'s type over <paramref name="builder"/>, read as
    /// <paramref name="context"/> says. A field that is not nullable takes no nulls (unless errors are ignored).
    /// </summary>
    public static JsonColumn For(Field field, NativeColumnBuilder builder, string path, JsonColumnContext context)
    {
        JsonColumn column = Of(field, builder, path, context);
        return field.IsNullable || context.IgnoreErrors ? column : new RequiredColumn(column);
    }

    /// <summary>The metadata key of a binary column of 16-byte GUIDs (as .NET lays them out) written and read as GUID strings.</summary>
    public const string GuidKey = "kaminari.json.guid";

    /// <summary>The metadata key of a map column written as an array of <c>{"Key": …, "Value": …}</c> objects (keys that are not strings).</summary>
    public const string EntriesKey = "kaminari.json.entries";

    /// <summary>The metadata key of a string column of an enum's member names, the members as <see cref="EnumNameColumn.Members"/> lists them.</summary>
    public const string EnumKey = "kaminari.json.enum";

    private static JsonColumn Of(Field field, NativeColumnBuilder builder, string path, JsonColumnContext c) => field.DataType switch
    {
        NullType => new NullColumn(builder, path, c),
        BooleanType => new BooleanColumn(builder, path, c),
        Int8Type => new IntegerColumn<sbyte>(builder, path, c, "an Int8 integer"),
        Int16Type => new IntegerColumn<short>(builder, path, c, "an Int16 integer"),
        Int32Type => new IntegerColumn<int>(builder, path, c, "an Int32 integer"),
        Int64Type => new IntegerColumn<long>(builder, path, c, "an Int64 integer"),
        UInt8Type => new IntegerColumn<byte>(builder, path, c, "a UInt8 integer"),
        UInt16Type => new IntegerColumn<ushort>(builder, path, c, "a UInt16 integer"),
        UInt32Type => new IntegerColumn<uint>(builder, path, c, "a UInt32 integer"),
        UInt64Type => new UInt64Column(builder, path, c),
        HalfFloatType => new FloatColumn<Half>(builder, path, c, "a Float16 number"),
        FloatType => new FloatColumn<float>(builder, path, c, "a Float32 number"),
        DoubleType => new FloatColumn<double>(builder, path, c, "a Float64 number"),
        Decimal128Type when WideIntegers.KindOf(field) is { } kind => new WideIntegerColumn(builder, path, c, kind == WideIntegers.Unsigned),
        Decimal128Type d => new DecimalColumn(d, builder, path, c),
        StringType or LargeStringType or StringViewType when field.Metadata?.TryGetValue(EnumKey, out string? members) == true
            => new EnumNameColumn(builder, path, c, members),
        StringType or LargeStringType or StringViewType => new StringColumn(builder, path, c),
        BinaryType or LargeBinaryType or BinaryViewType when field.Metadata?.ContainsKey(GuidKey) == true => new GuidColumn(builder, path, c),
        BinaryType or LargeBinaryType or BinaryViewType => new BinaryColumn(builder, path, c),
        Date32Type => new DateColumn(builder, path, c, millis: false),
        Date64Type => new DateColumn(builder, path, c, millis: true),
        TimestampType t => new TemporalColumn(builder, path, c, TemporalKind.Timestamp, ArrowTypes.NanosPerUnit(t.Unit)),
        Time32Type t => new TemporalColumn(builder, path, c, TemporalKind.Time32, ArrowTypes.NanosPerUnit(t.Unit)),
        Time64Type t => new TemporalColumn(builder, path, c, TemporalKind.Time64, ArrowTypes.NanosPerUnit(t.Unit)),
        DurationType t => new TemporalColumn(builder, path, c, TemporalKind.Duration, ArrowTypes.NanosPerUnit(t.Unit)),
        DictionaryType { ValueType: StringType or BinaryType } d => new DictionaryColumn((NativeDictionaryBuilder)builder, path, c, d.ValueType is BinaryType),
        MapType m => new MapColumn(m, (NativeListBuilder)builder, path, c),
        ListType l => new ListColumn(builder, ((NativeListBuilder)builder).Values, l.ValueField, path, c, fixedSize: -1),
        LargeListType l => new ListColumn(builder, ((NativeLargeListBuilder)builder).Values, l.ValueField, path, c, fixedSize: -1),
        FixedSizeListType l => new ListColumn(builder, ((NativeFixedSizeListBuilder)builder).Values, l.ValueField, path, c, l.ListSize),
        StructType s => new StructColumn(s, (NativeStructBuilder)builder, path, c),
        _ => throw new NotSupportedException($"Column '{path}': JSON cannot be read as {ArrowTypes.Describe(field.DataType)}."),
    };
}

/// <summary>
/// How the columns of a unit read their values: errors ignored, an object's fields its (inferred) struct type lacks
/// refused (<paramref name="Strict"/>), fields matched ignoring case when none matches exactly; and the unit's scratch.
/// </summary>
internal sealed record JsonColumnContext(bool IgnoreErrors, bool Strict, bool KeysIgnoreCase, JsonScratch Scratch);

/// <summary>
/// The native memory a unit's decoders unescape strings (and decode base64) into: one growable block, reused for every
/// value (a value's bytes are valid until the next value is read). Not thread-safe: a unit's own.
/// </summary>
internal sealed class JsonScratch : IDisposable
{
    private NativeScratch<byte> _bytes;

    /// <summary>At least <paramref name="bytes"/> bytes (their contents undefined).</summary>
    public Span<byte> Room(int bytes)
    {
        _bytes.Reserve(bytes);
        return _bytes.Span[..bytes];
    }

    /// <summary>The unescaped UTF-8 of the string (or property name) the reader stands on.</summary>
    public ReadOnlySpan<byte> Unescaped(in JsonTokenReader reader)
    {
        Span<byte> room = Room(reader.ValueSpan.Length);
        return room[..reader.CopyString(room)];
    }

    public void Dispose() => _bytes.Dispose();
}

/// <summary>Names of fields, looked up by their UTF-8 bytes without making strings (read by many threads at once).</summary>
internal sealed class JsonNames
{
    private readonly FrozenDictionary<uint, byte[][]> _byHash;

    public JsonNames(IEnumerable<string> names) =>
        _byHash = names.Select(Encoding.UTF8.GetBytes).GroupBy(n => ByteHash.Of(n)).ToFrozenDictionary(g => g.Key, g => g.ToArray());

    public bool Contains(ReadOnlySpan<byte> name)
    {
        if (!_byHash.TryGetValue(ByteHash.Of(name), out byte[][]? candidates)) return false;
        foreach (byte[] candidate in candidates)
            if (name.SequenceEqual(candidate)) return true;
        return false;
    }
}

internal sealed class NullColumn(NativeColumnBuilder b, string path, JsonColumnContext context) : JsonColumn(b, path, context)
{
    public override void Read(ref JsonTokenReader reader)
    {
        if (reader.TokenType == JsonTokenType.Null) Builder.AppendNull();
        else Mismatch(ref reader, "null", "the column held only nulls in the records its type was inferred from");
    }
}

internal sealed class BooleanColumn(NativeColumnBuilder b, string path, JsonColumnContext context) : JsonColumn(b, path, context)
{
    private readonly NativeBooleanBuilder _b = (NativeBooleanBuilder)b;

    public override void Read(ref JsonTokenReader reader)
    {
        switch (reader.TokenType)
        {
            case JsonTokenType.True: _b.Append(true); break;
            case JsonTokenType.False: _b.Append(false); break;
            case JsonTokenType.Null: _b.AppendNull(); break;
            default: Mismatch(ref reader, "a boolean"); break;
        }
    }
}

/// <summary>Integers up to 64 bits (signed, or unsigned below 2^63): whole numbers in range only, never fractions or exponents.</summary>
internal sealed class IntegerColumn<T>(NativeColumnBuilder b, string path, JsonColumnContext context, string type) : JsonColumn(b, path, context)
    where T : unmanaged, IBinaryInteger<T>, IMinMaxValue<T>
{
    private static readonly long Min = long.CreateSaturating(T.MinValue), Max = long.CreateSaturating(T.MaxValue);
    private readonly NativeFixedWidthBuilder<T> _b = (NativeFixedWidthBuilder<T>)b;

    public override void Read(ref JsonTokenReader reader)
    {
        if (reader.TokenType == JsonTokenType.Number && reader.TryGetInt64(out long v) && v >= Min && v <= Max)
            _b.Append(T.CreateTruncating(v));
        else if (reader.TokenType == JsonTokenType.Null) _b.AppendNull();
        else Mismatch(ref reader, type, reader.TokenType == JsonTokenType.Number ? "out of range, or not a whole number" : null);
    }
}

internal sealed class UInt64Column(NativeColumnBuilder b, string path, JsonColumnContext context) : JsonColumn(b, path, context)
{
    private readonly NativeFixedWidthBuilder<ulong> _b = (NativeFixedWidthBuilder<ulong>)b;

    public override void Read(ref JsonTokenReader reader)
    {
        if (reader.TokenType == JsonTokenType.Number && reader.TryGetUInt64(out ulong v)) _b.Append(v);
        else if (reader.TokenType == JsonTokenType.Null) _b.AppendNull();
        else Mismatch(ref reader, "a UInt64 integer", reader.TokenType == JsonTokenType.Number ? "out of range, or not a whole number" : null);
    }
}

/// <summary>128-bit integers (Sazanami's <see cref="WideIntegers"/> layout): whole numbers in range.</summary>
internal sealed class WideIntegerColumn(NativeColumnBuilder b, string path, JsonColumnContext context, bool unsigned) : JsonColumn(b, path, context)
{
    private readonly NativeFixedWidthBuilder<Int128> _b = (NativeFixedWidthBuilder<Int128>)b;

    public override void Read(ref JsonTokenReader reader)
    {
        if (reader.TokenType == JsonTokenType.Null)
        {
            _b.AppendNull();
            return;
        }
        if (reader.TokenType == JsonTokenType.Number)
        {
            if (reader.TryGetInt64(out long small) && (!unsigned || small >= 0))
            {
                _b.Append(small);
                return;
            }
            if (unsigned && UInt128.TryParse(reader.ValueSpan, System.Globalization.NumberStyles.None, null, out UInt128 u))
            {
                _b.Append((Int128)u);
                return;
            }
            if (!unsigned && Int128.TryParse(reader.ValueSpan, System.Globalization.NumberStyles.AllowLeadingSign, null, out Int128 wide))
            {
                _b.Append(wide);
                return;
            }
        }
        Mismatch(ref reader, unsigned ? "a UInt128 integer" : "an Int128 integer", reader.TokenType == JsonTokenType.Number ? "out of range, or not a whole number" : null);
    }
}

/// <summary>Floating-point numbers (finite; rounded to the type as any decimal text is).</summary>
internal sealed class FloatColumn<T>(NativeColumnBuilder b, string path, JsonColumnContext context, string type) : JsonColumn(b, path, context)
    where T : unmanaged, IFloatingPoint<T>
{
    private readonly NativeFixedWidthBuilder<T> _b = (NativeFixedWidthBuilder<T>)b;

    public override void Read(ref JsonTokenReader reader)
    {
        if (reader.TokenType == JsonTokenType.Number && reader.TryGetDouble(out double v) && T.CreateSaturating(v) is var value && T.IsFinite(value))
            _b.Append(value);
        else if (reader.TokenType == JsonTokenType.Null) _b.AppendNull();
        else Mismatch(ref reader, type, reader.TokenType == JsonTokenType.Number ? "out of range" : null);
    }
}

/// <summary>Decimal128: numbers and strings of decimal text, exact at the scale (more fraction digits or precision is refused).</summary>
internal sealed class DecimalColumn(Decimal128Type type, NativeColumnBuilder b, string path, JsonColumnContext context) : JsonColumn(b, path, context)
{
    private readonly NativeFixedWidthBuilder<Int128> _b = (NativeFixedWidthBuilder<Int128>)b;

    public override void Read(ref JsonTokenReader reader)
    {
        if (reader.TokenType == JsonTokenType.Null)
        {
            _b.AppendNull();
            return;
        }
        if (reader.TokenType is JsonTokenType.Number or JsonTokenType.String)
        {
            if (DecimalText.TryParse(Text(in reader), type.Precision, type.Scale, out Int128 unscaled))
            {
                _b.Append(unscaled);
                return;
            }
        }
        Mismatch(ref reader, $"a decimal({type.Precision}, {type.Scale})", "not decimal text, or more digits than the type holds");
    }
}

/// <summary>
/// Strings: JSON strings unescaped; any other value as its text in the input (numbers and booleans as written,
/// objects and arrays as their source text).
/// </summary>
internal sealed class StringColumn(NativeColumnBuilder b, string path, JsonColumnContext context) : JsonColumn(b, path, context)
{
    private readonly IBytesBuilder _b = (IBytesBuilder)b;

    public override void Read(ref JsonTokenReader reader)
    {
        switch (reader.TokenType)
        {
            case JsonTokenType.String:
                _b.Append(Text(in reader));
                break;
            case JsonTokenType.Null:
                Builder.AppendNull();
                break;
            case JsonTokenType.StartObject or JsonTokenType.StartArray:
            {
                int start = reader.TokenStartIndex;
                reader.Skip();
                _b.Append(reader.Source[start..reader.BytesConsumed]);
                break;
            }
            default:
                _b.Append(reader.ValueSpan);
                break;
        }
    }
}

/// <summary>Binaries: strings of base64 text.</summary>
internal sealed class BinaryColumn(NativeColumnBuilder b, string path, JsonColumnContext context) : JsonColumn(b, path, context)
{
    private readonly IBytesBuilder _b = (IBytesBuilder)b;

    public override void Read(ref JsonTokenReader reader)
    {
        if (reader.TokenType == JsonTokenType.Null)
        {
            Builder.AppendNull();
            return;
        }
        if (reader.TokenType == JsonTokenType.String)
        {
            // Decoded into the scratch: from the input, or in place over the unescaped text there.
            OperationStatus status;
            int written;
            if (reader.ValueIsEscaped)
            {
                Span<byte> text = Context.Scratch.Room(reader.ValueSpan.Length);
                text = text[..reader.CopyString(text)];
                status = Base64.DecodeFromUtf8InPlace(text, out written);
                if (status == OperationStatus.Done) _b.Append(text[..written]);
            }
            else
            {
                Span<byte> bytes = Context.Scratch.Room(Base64.GetMaxDecodedFromUtf8Length(reader.ValueSpan.Length));
                status = Base64.DecodeFromUtf8(reader.ValueSpan, bytes, out _, out written);
                if (status == OperationStatus.Done) _b.Append(bytes[..written]);
            }
            if (status == OperationStatus.Done) return;
        }
        Mismatch(ref reader, "a binary", reader.TokenType == JsonTokenType.String ? "not base64 text" : "binaries are base64 strings");
    }
}

/// <summary>GUIDs: strings such as <c>0f8fad5b-d9cb-469f-a165-70867728950e</c>, kept as .NET's 16 bytes.</summary>
internal sealed class GuidColumn(NativeColumnBuilder b, string path, JsonColumnContext context) : JsonColumn(b, path, context)
{
    private readonly IBytesBuilder _b = (IBytesBuilder)b;

    public override void Read(ref JsonTokenReader reader)
    {
        if (reader.TokenType == JsonTokenType.Null)
        {
            Builder.AppendNull();
            return;
        }
        if (reader.TokenType == JsonTokenType.String && !reader.ValueIsEscaped
            && Utf8Parser.TryParse(reader.ValueSpan, out Guid value, out int used, 'D') && used == reader.ValueSpan.Length)
        {
            Span<byte> bytes = stackalloc byte[16];
            value.TryWriteBytes(bytes);
            _b.Append(bytes);
            return;
        }
        Mismatch(ref reader, "a GUID", "GUIDs are strings such as 0f8fad5b-d9cb-469f-a165-70867728950e");
    }
}

/// <summary>
/// An enum's member names (a string column marked <see cref="JsonColumn.EnumKey"/>): a member's name (exactly, else
/// ignoring case) or number (a JSON number or numeric text), written as the member's name, so that the column holds
/// member names exactly (EnumCategories), as readers' filters compare them and the rows read them. Any other value,
/// a number no member has too, is a mismatch.
/// </summary>
internal sealed class EnumNameColumn : JsonColumn
{
    private readonly IBytesBuilder _b;
    private readonly EnumNameLookup _members;

    public EnumNameColumn(NativeColumnBuilder b, string path, JsonColumnContext context, string members) : base(b, path, context)
    {
        _b = (IBytesBuilder)b;
        _members = new EnumNameLookup(members);
    }

    /// <inheritdoc cref="EnumNameLookup.Members"/>
    public static string Members(Type enumType) => EnumNameLookup.Members(enumType);

    public override void Read(ref JsonTokenReader reader)
    {
        switch (reader.TokenType)
        {
            case JsonTokenType.Null:
                Builder.AppendNull();
                return;
            case JsonTokenType.Number:
                if (reader.TryGetInt64(out long signed) && Append(_members.Find(signed))) return;
                if (reader.TryGetUInt64(out ulong unsigned) && Append(_members.Find(unsigned))) return;
                break;
            case JsonTokenType.String:
                if (Append(_members.Find(Text(in reader).Trim(" \t\r\n"u8)))) return;
                break;
        }
        Mismatch(ref reader, "a member of the enum", "an enum is read from a member's name, in any case, or its number");
    }

    private bool Append(int member)
    {
        if (member < 0) return false;
        _b.Append(_members.Name(member));
        return true;
    }

    public override void Dispose() => _members.Dispose();
}

/// <summary>A column that takes no nulls: a null or a missing field is an error.</summary>
internal sealed class RequiredColumn(JsonColumn inner) : JsonColumn(inner.Builder, inner.Path, inner.Context)
{
    public override void Read(ref JsonTokenReader reader)
    {
        if (reader.TokenType == JsonTokenType.Null) throw new JsonValueException($"Column '{Path}': null, but the column takes no nulls.");
        inner.Read(ref reader);
    }

    public override void Missing() => throw new JsonValueException($"Column '{Path}': the field is missing, but the column takes no nulls.");

    public override void Reserve(long rows, long dataBytes) => inner.Reserve(rows, dataBytes);

    public override void EndBatch() => inner.EndBatch();

    public override void Dispose() => inner.Dispose();
}

/// <summary>Dates: <c>yyyy-MM-dd</c> strings.</summary>
internal sealed class DateColumn(NativeColumnBuilder b, string path, JsonColumnContext context, bool millis) : JsonColumn(b, path, context)
{
    public override void Read(ref JsonTokenReader reader)
    {
        if (reader.TokenType == JsonTokenType.Null)
        {
            Builder.AppendNull();
            return;
        }
        if (reader.TokenType == JsonTokenType.String)
        {
            if (IsoTemporal.TryParseDate(Text(in reader), out int days))
            {
                if (millis) ((NativeFixedWidthBuilder<long>)Builder).Append(days * 86_400_000L);
                else ((NativeFixedWidthBuilder<int>)Builder).Append(days);
                return;
            }
        }
        Mismatch(ref reader, "a date", "dates are yyyy-MM-dd strings");
    }
}

internal enum TemporalKind { Timestamp, Time32, Time64, Duration }

/// <summary>
/// Timestamps (ISO 8601 date-times; with an offset or Z the instant, else the wall-clock time read as UTC), times of
/// day (<c>HH:mm[:ss[.f]]</c>) and durations (ISO 8601, <c>PT1.5S</c>), in the column's unit exactly: a finer
/// fraction than the unit holds is refused, never cut.
/// </summary>
internal sealed class TemporalColumn(NativeColumnBuilder b, string path, JsonColumnContext context, TemporalKind kind, long unitNanos) : JsonColumn(b, path, context)
{
    public override void Read(ref JsonTokenReader reader)
    {
        if (reader.TokenType == JsonTokenType.Null)
        {
            Builder.AppendNull();
            return;
        }
        string? why = null;
        if (reader.TokenType == JsonTokenType.String)
        {
            ReadOnlySpan<byte> text = Text(in reader);
            Int128 nanos;
            bool parsed = kind switch
            {
                TemporalKind.Timestamp => IsoTemporal.TryParseDatetime(text, out nanos, out _),
                TemporalKind.Duration => IsoTemporal.TryParseDuration(text, out nanos) || IsoTemporal.TryParseClockDuration(text, out nanos),
                _ => TryTime(text, out nanos),
            };
            if (parsed)
            {
                Int128 value = Int128.DivRem(nanos, unitNanos).Quotient;
                if (value * unitNanos != nanos) why = "a finer fraction of a second than the column's unit holds";
                else if (kind == TemporalKind.Time32)
                {
                    ((NativeFixedWidthBuilder<int>)Builder).Append((int)value);
                    return;
                }
                else if (value >= long.MinValue && value <= long.MaxValue)
                {
                    ((NativeFixedWidthBuilder<long>)Builder).Append((long)value);
                    return;
                }
                else why = "out of the column's range";
            }
        }
        string type = kind switch
        {
            TemporalKind.Timestamp => "a date-time",
            TemporalKind.Duration => "a duration",
            _ => "a time of day",
        };
        Mismatch(ref reader, type, why ?? (kind switch
        {
            TemporalKind.Timestamp => "date-times are ISO 8601 strings",
            TemporalKind.Duration => "durations are ISO 8601 strings such as PT1.5S, or [-][d.]hh:mm:ss[.f]",
            _ => "times are HH:mm:ss[.f] strings",
        }));

        // A time of day (HH:mm[:ss[.f]]) as nanoseconds.
        static bool TryTime(ReadOnlySpan<byte> text, out Int128 nanos)
        {
            bool ok = IsoTemporal.TryParseTime(text, out long n);
            nanos = n;
            return ok;
        }
    }
}

/// <summary>Dictionary-encoded strings (or base64 binaries): each batch's distinct values in order of first appearance.</summary>
internal sealed class DictionaryColumn(NativeDictionaryBuilder b, string path, JsonColumnContext context, bool binary) : JsonColumn(b, path, context)
{
    private readonly ByteArrayDictionary _values = new();

    public override void Read(ref JsonTokenReader reader)
    {
        if (reader.TokenType == JsonTokenType.Null)
        {
            b.AppendNull();
            return;
        }
        if (reader.TokenType != JsonTokenType.String || binary)
        {
            Mismatch(ref reader, "a dictionary-encoded string", binary ? "dictionary-encoded binaries are not read" : null);
            return;
        }
        ReadOnlySpan<byte> text = Text(in reader);
        int count = _values.Count;
        int index = _values.GetOrAdd(text);
        if (index == count) b.Entries.Append(text);
        b.Append(index);
    }

    public override void EndBatch() => _values.Clear();

    public override void Dispose() => _values.Dispose();
}

/// <summary>Lists (and fixed-size lists, whose arrays must have exactly their size): JSON arrays.</summary>
internal sealed class ListColumn : JsonColumn
{
    private readonly JsonColumn _items;
    private readonly int _fixedSize;

    public ListColumn(NativeColumnBuilder builder, NativeColumnBuilder values, Field item, string path, JsonColumnContext context, int fixedSize)
        : base(builder, path, context)
    {
        _items = For(item, values, path + "[]", context);
        _fixedSize = fixedSize;
    }

    public override void Read(ref JsonTokenReader reader)
    {
        if (reader.TokenType == JsonTokenType.Null)
        {
            Builder.AppendNull();
            return;
        }
        if (reader.TokenType != JsonTokenType.StartArray)
        {
            Mismatch(ref reader, "a list");
            return;
        }
        int count = 0;
        while (reader.Read() && reader.TokenType != JsonTokenType.EndArray)
        {
            _items.Read(ref reader);
            count++;
        }
        switch (Builder)
        {
            case NativeListBuilder list: list.EndList(); break;
            case NativeLargeListBuilder large: large.EndList(); break;
            case NativeFixedSizeListBuilder fixedList:
                if (count != _fixedSize)
                    throw new JsonValueException($"Column '{Path}': an array of {count} values is not an array of {_fixedSize}.");
                fixedList.AppendSlots(1);
                break;
        }
    }

    public override void Reserve(long rows, long dataBytes) => Builder.Reserve(rows);

    public override void EndBatch() => _items.EndBatch();

    public override void Dispose() => _items.Dispose();
}

/// <summary>Maps: JSON objects, their names the keys (strings) and their values the map's values.</summary>
internal sealed class MapColumn : JsonColumn
{
    private readonly NativeListBuilder _list;
    private readonly NativeStructBuilder _entries;
    private readonly IBytesBuilder _keys;
    private readonly JsonColumn _values;

    public MapColumn(MapType type, NativeListBuilder builder, string path, JsonColumnContext context) : base(builder, path, context)
    {
        if (type.KeyField.DataType is not (StringType or LargeStringType or StringViewType))
            throw new NotSupportedException($"Column '{path}': the keys of a map read from JSON are strings, not {ArrowTypes.Describe(type.KeyField.DataType)}.");
        _list = builder;
        _entries = (NativeStructBuilder)builder.Values;
        _keys = (IBytesBuilder)_entries.Children[0];
        _values = For(type.ValueField, _entries.Children[1], path + "{}", context with { Strict = false });
    }

    public override void Read(ref JsonTokenReader reader)
    {
        if (reader.TokenType == JsonTokenType.Null)
        {
            _list.AppendNull();
            return;
        }
        if (reader.TokenType != JsonTokenType.StartObject)
        {
            Mismatch(ref reader, "a map (an object)");
            return;
        }
        while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
        {
            _keys.Append(Text(in reader));
            reader.Read();
            _values.Read(ref reader);
            _entries.EndStruct();
        }
        _list.EndList();
    }

    public override void Reserve(long rows, long dataBytes) => Builder.Reserve(rows);

    public override void EndBatch() => _values.EndBatch();

    public override void Dispose() => _values.Dispose();
}

/// <summary>
/// Structs: JSON objects, fields matched by name (the first of repeated names kept), fields the struct does not have
/// passed over, fields an object lacks null. The field after the one just read is tried first (objects mostly keep
/// their fields in one order).
/// </summary>
internal sealed class StructColumn : JsonColumn
{
    private const int LinearFields = 12;

    private readonly NativeStructBuilder _b;
    private readonly byte[][] _names;
    private readonly JsonColumn[] _children;
    private readonly bool[] _seen;
    private readonly ByteArrayDictionary? _lookup;
    private readonly JsonNames? _passedOver;
    // Ignoring case: the members by name, and the field names met so far with the member each matches (-1: none).
    private readonly Dictionary<string, int>? _folded;
    private readonly ByteArrayDictionary? _met;
    private readonly List<int>? _metMember;
    private const int MostMet = 1024;

    /// <param name="type">The struct type (the records' columns at the top).</param>
    /// <param name="builder">Its builder.</param>
    /// <param name="path">The struct's path ("" for the records).</param>
    /// <param name="context">How the values are read: strictly, an object's field the type lacks is an error (the type was
    /// inferred from other objects); ignoring case, a field matches a member when none matches exactly.</param>
    /// <param name="passedOver">Fields passed over without an error even when strict (columns left out of a read).</param>
    public StructColumn(StructType type, NativeStructBuilder builder, string path, JsonColumnContext context, JsonNames? passedOver = null)
        : base(builder, path, context)
    {
        _b = builder;
        _passedOver = passedOver;
        _names = [.. type.Fields.Select(f => Encoding.UTF8.GetBytes(f.Name))];
        _children = [.. type.Fields.Select((f, i) => For(f, builder.Children[i], path.Length == 0 ? f.Name : path + "." + f.Name, context))];
        if (context.KeysIgnoreCase)
        {
            _folded = new(StringComparer.OrdinalIgnoreCase);
            for (int i = 0; i < type.Fields.Count; i++) _folded.TryAdd(type.Fields[i].Name, i);
            _met = new ByteArrayDictionary();
            _metMember = [];
        }
        _seen = new bool[_names.Length];
        if (_names.Length > LinearFields)
        {
            _lookup = new ByteArrayDictionary();
            foreach (byte[] name in _names) _lookup.GetOrAdd(name);
        }
    }

    public new NativeStructBuilder Builder => _b;

    public override void Read(ref JsonTokenReader reader)
    {
        if (reader.TokenType == JsonTokenType.StartObject) ReadObject(ref reader);
        else if (reader.TokenType == JsonTokenType.Null) _b.AppendNull();
        else Mismatch(ref reader, "a struct (an object)");
    }

    /// <summary>One object (the reader on its start), its fields into the children, then the struct's slot.</summary>
    public void ReadObject(ref JsonTokenReader reader)
    {
        Span<bool> seen = _seen;
        seen.Clear();
        int expected = 0, found = 0;
        while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
        {
            int index = Find(in reader, expected);
            if (index < 0 || seen[index])
            {
                if (index < 0 && Context.Strict) Unknown(in reader);
                reader.Skip();
                continue;
            }
            reader.Read();
            _children[index].Read(ref reader);
            seen[index] = true;
            found++;
            expected = index + 1;
        }
        if (found < _children.Length)
            for (int i = 0; i < _children.Length; i++)
                if (!seen[i]) _children[i].Missing();
        _b.EndStruct();
    }

    // A field the inferred type lacks: an error, unless it is a column left out of the read.
    private void Unknown(in JsonTokenReader reader)
    {
        ReadOnlySpan<byte> name = Text(in reader);
        if (_passedOver?.Contains(name) != true) throw Extra(Path, Encoding.UTF8.GetString(name));
    }

    /// <summary>The error of a field first seen after the records the columns were inferred from.</summary>
    public static JsonValueException Extra(string path, string name) =>
        new($"{(path.Length == 0 ? "The" : $"Column '{path}': the")} field '{name}' is not in the records the columns were inferred from (infer from more records, or give the schema to pass such fields over).");

    private int Find(in JsonTokenReader reader, int expected)
    {
        if (!reader.ValueIsEscaped)
        {
            ReadOnlySpan<byte> name = reader.ValueSpan;
            if (expected < _names.Length && name.SequenceEqual(_names[expected])) return expected;
            int found = Exact(name);
            return found < 0 && _folded is not null ? IgnoringCase(name) : found;
        }
        return FindEscaped(in reader);
    }

    private int Exact(ReadOnlySpan<byte> name)
    {
        if (_lookup is not null) return _lookup.IndexOf(name);
        for (int i = 0; i < _names.Length; i++)
            if (name.SequenceEqual(_names[i])) return i;
        return -1;
    }

    private int FindEscaped(in JsonTokenReader reader)
    {
        ReadOnlySpan<byte> unescaped = Context.Scratch.Unescaped(in reader);
        int found = Exact(unescaped);
        return found < 0 && _folded is not null ? IgnoringCase(unescaped) : found;
    }

    // The member a field matches ignoring case (-1: none), remembered for the field names met (records repeat them).
    private int IgnoringCase(ReadOnlySpan<byte> name)
    {
        int met = _met!.IndexOf(name);
        if (met >= 0) return _metMember![met];
        int found = _folded!.TryGetValue(Encoding.UTF8.GetString(name), out int member) ? member : -1;
        if (_metMember!.Count < MostMet)
        {
            _met.GetOrAdd(name);
            _metMember.Add(found);
        }
        return found;
    }

    public override void Reserve(long rows, long dataBytes)
    {
        _b.Reserve(rows);
        long each = dataBytes / Math.Max(1, _children.Length);
        foreach (JsonColumn child in _children) child.Reserve(rows, each);
    }

    public override void EndBatch()
    {
        foreach (JsonColumn child in _children) child.EndBatch();
    }

    public override void Dispose()
    {
        _lookup?.Dispose();
        _met?.Dispose();
        foreach (JsonColumn child in _children) child.Dispose();
    }
}
