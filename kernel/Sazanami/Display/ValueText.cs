using System.Globalization;
using System.Numerics;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Data.Mapping;
using Kaminari.Sazanami.Geo;
using Kaminari.Sazanami.Text;
using Kaminari.Sazanami.Variants;

namespace Kaminari.Sazanami.Display;

/// <summary>
/// Values of Arrow arrays as people read them, the same in every culture: <c>12.50</c>, <c>2024-02-29 13:45:00</c>, <c>x'00ff'</c>, <c>[1, null]</c>, <c>{Name: "oslo", Zip: 10}</c>.
/// Of a long one only what is asked for is read.
/// </summary>
internal static class ValueText
{
    /// <summary>What stands for the rest of something cut short.</summary>
    public const string Rest = "…";

    /// <summary>A value as text; a null is <c>null</c>.</summary>
    /// <param name="array">The values.</param>
    /// <param name="row">Which of them.</param>
    /// <param name="field">Their column, whose marks tell what its type does not (a variant, a geometry, an unsigned number of 128 bits); null: there is none.</param>
    /// <param name="node">How the .NET type of the values is laid out, which tells a <see cref="Guid"/>, whose bytes lie as .NET has them; null: there is none.</param>
    /// <param name="quoted">Whether a text is quoted; those inside lists, records and maps always are, and so are those that would be taken for nothing or for a null. Where texts are, decimals are without the zeros at their end.</param>
    /// <param name="most">About how many characters are wanted: a longer value ends in <see cref="Rest"/>, somewhere behind them.</param>
    public static string Of(IArrowArray array, int row, Field? field = null, RowNode? node = null, bool quoted = true, int most = 256)
    {
        StringBuilder to = new();
        Write(to, array, row, field, node, quoted, most);
        return to.ToString();
    }

    private static void Write(StringBuilder to, IArrowArray array, int row, Field? field, RowNode? node, bool quoted, int most)
    {
        if (array is DictionaryArray dictionary)
        {
            if (dictionary.Indices.GetInt64Value(row) is not { } entry) to.Append("null");
            else Write(to, dictionary.Dictionary, (int)entry, null, node, quoted, most);
            return;
        }
        if (array.IsNull(row))
        {
            to.Append("null");
            return;
        }
        string? mark = field?.Metadata?.GetValueOrDefault(GeoArrowWkb.NameKey);
        switch (array)
        {
            // (Before the binaries: a Guid of .NET's is stored as one.)
            case BinaryArray or LargeBinaryArray or BinaryViewArray or FixedSizeBinaryArray when node?.IsGuid == true && ArrowBytes.Of(array, row) is { Length: 16 } guid: to.Append(new Guid(guid).ToString()); break;
            case StringArray or LargeStringArray or StringViewArray: Text(ArrowBytes.Of(array, row)); break;
            case BooleanArray values: to.Append(values.GetValue(row) == true ? "true" : "false"); break;
            case HalfFloatArray values: Float(values.GetValue(row)!.Value); break;
            case FloatArray values: Float(values.GetValue(row)!.Value); break;
            case DoubleArray values: Float(values.GetValue(row)!.Value); break;
            case UInt64Array values: to.Append(CultureInfo.InvariantCulture, $"{values.GetValue(row)!.Value}"); break;
            case Int8Array or Int16Array or Int32Array or Int64Array or UInt8Array or UInt16Array or UInt32Array: to.Append(CultureInfo.InvariantCulture, $"{array.GetInt64Value(row)!.Value}"); break;
            case Decimal32Array or Decimal64Array or Decimal128Array or Decimal256Array:
                bool isUnsigned = field is not null && WideIntegers.KindOf(field) == WideIntegers.Unsigned;
                to.Append(DecimalText.Format(new BigInteger(ArrowBytes.Of(array, row), isUnsigned), ArrowTypes.DecimalParameters(array.Data.DataType).Scale, strip: quoted));
                break;
            case Date32Array or Date64Array or TimestampArray or Time32Array or Time64Array or DurationArray: Time(array.GetInt64Value(row)!.Value); break;
            case BinaryArray or LargeBinaryArray or BinaryViewArray when mark == GeoArrowWkb.ExtensionName && Geometry(ArrowBytes.Of(array, row)) is { } geometry: to.Append(geometry); break;
            case FixedSizeBinaryArray when ArrowTypes.IsUuid(array.Data.DataType): to.Append(new Guid(ArrowBytes.Of(array, row), bigEndian: true).ToString()); break;
            case BinaryArray or LargeBinaryArray or BinaryViewArray or FixedSizeBinaryArray: Bytes(ArrowBytes.Of(array, row)); break;
            case MapArray maps:
                StructArray entries = maps.KeyValues;
                IReadOnlyList<Field> both = ((StructType)entries.Data.DataType).Fields;
                RowNode[] nodes = node is { IsMap: true, Children: [{ Children: { Length: 2 } two }] } ? two : [];
                Items('{', maps.ValueOffsets[row], maps.ValueOffsets[row + 1], '}', at =>
                {
                    Write(to, entries.Fields[0], at, both[0], nodes.ElementAtOrDefault(0), quoted: true, most);
                    to.Append(": ");
                    Write(to, entries.Fields[1], at, both[1], nodes.ElementAtOrDefault(1), quoted: true, most);
                });
                break;
            case ListArray lists: List(lists.Values, lists.ValueOffsets[row], lists.ValueOffsets[row + 1]); break;
            case LargeListArray lists: List(lists.Values, checked((int)lists.ValueOffsets[row]), checked((int)lists.ValueOffsets[row + 1])); break;
            case FixedSizeListArray lists:
                int size = ((FixedSizeListType)lists.Data.DataType).ListSize;
                List(lists.Values, (lists.Offset + row) * size, (lists.Offset + row + 1) * size);
                break;
            // (One written in parts, some of its fields as columns of their own, is shown as the record it is stored as.)
            case StructArray { Fields: [var metadata, var value] } when mark == "arrow.parquet.variant" && metadata.IsValid(row) && value.IsValid(row):
                to.Append(VariantJson.ToJson(ArrowBytes.Of(metadata, row), ArrowBytes.Of(value, row)));
                break;
            case StructArray records:
                IReadOnlyList<Field> fields = ((StructType)records.Data.DataType).Fields;
                Items('{', 0, fields.Count, '}', at =>
                {
                    to.Append(fields[at].Name).Append(": ");
                    Write(to, records.Fields[at], row, fields[at], node?.Children.Length == fields.Count ? node.Children[at] : null, quoted: true, most);
                });
                break;
            default: to.Append($"<{array.Data.DataType.Name}>"); break;
        }

        void Text(ReadOnlySpan<byte> utf8)
        {
            // (A character has four bytes at most.)
            int end = Utf8Text.CharacterEnd(utf8, (int)Math.Min(Left() * 4L, int.MaxValue));
            string text = Encoding.UTF8.GetString(utf8[..end]);
            bool isQuoted = quoted || text is "" or "null";
            if (isQuoted) to.Append('"');
            to.Append(text);
            if (end < utf8.Length) to.Append(Rest);
            if (isQuoted) to.Append('"');
        }

        void Float<T>(T value) where T : IFloatingPointIeee754<T>, IUtf8SpanFormattable
        {
            Span<byte> text = stackalloc byte[FloatText.MaxShortestBytes];
            if (T.IsFinite(value)) to.Append(Encoding.ASCII.GetString(text[..FloatText.Shortest(value, text)]));
            else to.Append(CultureInfo.InvariantCulture, $"{value}");
        }

        void Time(long value)
        {
            Span<byte> text = stackalloc byte[64];
            to.Append(Encoding.ASCII.GetString(text[..TimeOf(array.Data.DataType, value, text)]));
        }

        void Bytes(ReadOnlySpan<byte> bytes)
        {
            int shown = Math.Min(bytes.Length, Left());
            to.Append("x'").Append(Convert.ToHexString(bytes[..shown]).ToLowerInvariant()).Append(shown < bytes.Length ? $"{Rest}'" : "'");
        }

        void List(IArrowArray values, int start, int end)
        {
            Field item = ArrowTypes.ListItem(array.Data.DataType)!;
            RowNode? of = node?.Children is [var only] ? only : null;
            Items('[', start, end, ']', at => Write(to, values, at, item, of, quoted: true, most));
        }

        void Items(char open, int start, int end, char close, Action<int> write)
        {
            to.Append(open);
            for (int at = start; at < end; at++)
            {
                if (at > start) to.Append(", ");
                if (to.Length > most)
                {
                    to.Append(Rest);
                    break;
                }
                write(at);
            }
            to.Append(close);
        }

        int Left() => Math.Max(most - to.Length, 0) + 1;
    }

    // Dates and times as SQL writes them; a duration as .NET does: 1.02:03:04.500.
    private static int TimeOf(IArrowType type, long value, Span<byte> to)
    {
        switch (type)
        {
            case Date32Type: return IsoTemporal.FormatDate(value, to);
            case Time32Type or Time64Type: return Clock(value, ((TimeType)type).Unit, to);
            case DurationType duration:
                int at = 0;
                if (value < 0) to[at++] = (byte)'-';
                // (The smallest number has no positive one: its last digit is left out.)
                long length = value == long.MinValue ? long.MaxValue : Math.Abs(value), days = IsoTemporal.DaysOf(length, duration.Unit);
                if (days > 0)
                {
                    days.TryFormat(to[at..], out int written, default, CultureInfo.InvariantCulture);
                    at += written;
                    to[at++] = (byte)'.';
                }
                return at + Clock(length - days * PerSecond(duration.Unit) * 86_400, duration.Unit, to[at..]);
        }
        TimestampType? time = type as TimestampType;
        TimeUnit unit = time?.Unit ?? TimeUnit.Millisecond;
        long seconds = IsoTemporal.FloorSeconds(value, PerSecond(unit), out long rest);
        int offset = time?.Timezone is { Length: > 0 } name ? TimeZoneOffsets.For(name)?.OffsetAt(seconds) ?? 0 : 0;
        long day = IsoTemporal.FloorDays(seconds + offset, out int second);
        int end = IsoTemporal.FormatDate(day, to);
        if (time is null && second == 0 && rest == 0) return end;
        to[end++] = (byte)' ';
        end += IsoTemporal.FormatTime(second, (int)(rest * (1_000_000_000 / PerSecond(unit))), to[end..]);
        return time?.Timezone is { Length: > 0 } ? end + IsoTemporal.FormatOffset(offset, to[end..]) : end;

        static int Clock(long value, TimeUnit unit, Span<byte> to)
        {
            long seconds = IsoTemporal.FloorSeconds(value, PerSecond(unit), out long rest);
            // (What is no time of day: the number as it is.)
            if (seconds is < 0 or >= 86_400) return value.TryFormat(to, out int written, default, CultureInfo.InvariantCulture) ? written : 0;
            return IsoTemporal.FormatTime((int)seconds, (int)(rest * (1_000_000_000 / PerSecond(unit))), to);
        }

        static long PerSecond(TimeUnit unit) => unit switch
        {
            TimeUnit.Second => 1,
            TimeUnit.Millisecond => 1_000,
            TimeUnit.Microsecond => 1_000_000,
            _ => 1_000_000_000,
        };
    }

    // A geometry's type and size; null where the bytes are none, which are then shown as they are.
    private static string? Geometry(ReadOnlySpan<byte> wkb)
    {
        try
        {
            return $"{new Wkb(wkb).Type} ({wkb.Length} bytes)";
        }
        catch (InvalidDataException)
        {
            return null;
        }
    }
}
