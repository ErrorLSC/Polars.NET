using System.Buffers;
using System.Buffers.Binary;
using System.Buffers.Text;
using System.Globalization;
using System.Text;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Variants;

/// <summary>
/// Renders values in the Parquet Variant binary encoding (Delta's <c>variantType</c>, Iceberg v3's variant) as JSON,
/// byte for byte as Spark's <c>to_json</c> renders them (<c>org.apache.spark.types.variant.Variant.toJson</c>):
/// compact, object fields in their stored order, integers and decimals as plain numbers, doubles and floats as
/// Java prints them (non-finite ones quoted), dates, timestamps, binaries (base64) and UUIDs as strings.
/// Timestamps with a time zone are rendered in UTC. Times and nanosecond timestamps, which Spark does not have, are
/// rendered in the same style (as DuckDB renders them): <c>HH:mm:ss</c> and up to nine fraction digits.
/// </summary>
public static class VariantJson
{
    /// <summary>The value as JSON text.</summary>
    /// <param name="metadata">The variant's metadata (its dictionary of field names).</param>
    /// <param name="value">The variant's value.</param>
    /// <exception cref="InvalidDataException">The bytes do not follow the encoding.</exception>
    public static string ToJson(ReadOnlySpan<byte> metadata, ReadOnlySpan<byte> value)
    {
        using var buffer = new NativeBufferWriter(value.Length * 2 + 16); // the text in native memory: the string the one copy
        Write(metadata, value, buffer);
        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    /// <summary>Writes the value as UTF-8 JSON text.</summary>
    /// <param name="metadata">The variant's metadata (its dictionary of field names).</param>
    /// <param name="value">The variant's value.</param>
    /// <param name="output">Where the text goes.</param>
    /// <exception cref="InvalidDataException">The bytes do not follow the encoding (checked whole first: see <see cref="VariantValue.Validate"/>).</exception>
    public static void Write(ReadOnlySpan<byte> metadata, ReadOnlySpan<byte> value, IBufferWriter<byte> output)
    {
        ArgumentNullException.ThrowIfNull(output);
        VariantValue.Validate(metadata, value);
        try
        {
            var dictionary = new VariantMetadata(metadata);
            Value(dictionary, value, output);
        }
        catch (Exception e) when (e is IndexOutOfRangeException or ArgumentOutOfRangeException or OverflowException)
        {
            throw new InvalidDataException("The variant value is damaged.", e);
        }
    }

    private const int Primitive = 0, ShortString = 1, ObjectType = 2, ArrayType = 3;

    private const int Null = 0, True = 1, False = 2, Int8 = 3, Int16 = 4, Int32 = 5, Int64 = 6, Double = 7, Decimal4 = 8,
        Decimal8 = 9, Decimal16 = 10, Date = 11, Timestamp = 12, TimestampNtz = 13, Float = 14, Binary = 15, String = 16,
        Time = 17, TimestampNanos = 18, TimestampNtzNanos = 19, Uuid = 20;

    private static void Value(in VariantMetadata dictionary, ReadOnlySpan<byte> value, IBufferWriter<byte> output)
    {
        byte header = value[0];
        int argument = header >> 2;
        switch (header & 0x3)
        {
            case ShortString:
                JsonString(value.Slice(1, argument), output);
                break;
            case ObjectType:
                Object(dictionary, value, argument, output);
                break;
            case ArrayType:
                Array(dictionary, value, argument, output);
                break;
            default:
                Scalar(value, argument, output);
                break;
        }

        static void Object(in VariantMetadata dictionary, ReadOnlySpan<byte> value, int argument, IBufferWriter<byte> output)
        {
            int offsetSize = (argument & 0x3) + 1;
            int idSize = ((argument >> 2) & 0x3) + 1;
            bool large = (argument & 0x10) != 0;
            int countSize = large ? 4 : 1;
            int count = checked((int)VariantBytes.Unsigned(value[1..], countSize));
            int ids = 1 + countSize;
            int offsets = ids + count * idSize;
            int values = offsets + (count + 1) * offsetSize;

            Raw(output, "{"u8);
            for (int i = 0; i < count; i++)
            {
                if (i > 0) Raw(output, ","u8);
                int id = checked((int)VariantBytes.Unsigned(value[(ids + i * idSize)..], idSize));
                JsonString(dictionary.Name(id), output);
                Raw(output, ":"u8);
                int offset = checked((int)VariantBytes.Unsigned(value[(offsets + i * offsetSize)..], offsetSize));
                Value(dictionary, value[(values + offset)..], output);
            }
            Raw(output, "}"u8);
        }

        static void Array(in VariantMetadata dictionary, ReadOnlySpan<byte> value, int argument, IBufferWriter<byte> output)
        {
            int offsetSize = (argument & 0x3) + 1;
            bool large = (argument & 0x4) != 0;
            int countSize = large ? 4 : 1;
            int count = checked((int)VariantBytes.Unsigned(value[1..], countSize));
            int offsets = 1 + countSize;
            int values = offsets + (count + 1) * offsetSize;

            Raw(output, "["u8);
            for (int i = 0; i < count; i++)
            {
                if (i > 0) Raw(output, ","u8);
                int offset = checked((int)VariantBytes.Unsigned(value[(offsets + i * offsetSize)..], offsetSize));
                Value(dictionary, value[(values + offset)..], output);
            }
            Raw(output, "]"u8);
        }

        static void Scalar(ReadOnlySpan<byte> value, int type, IBufferWriter<byte> output)
        {
            ReadOnlySpan<byte> data = value[1..];
            Span<byte> temporal = stackalloc byte[JavaTime.MaxBytes];
            switch (type)
            {
                case Null:
                    Raw(output, "null"u8);
                    break;
                case True:
                    Raw(output, "true"u8);
                    break;
                case False:
                    Raw(output, "false"u8);
                    break;
                case Int8:
                    Integer(output, (sbyte)data[0]);
                    break;
                case Int16:
                    Integer(output, BinaryPrimitives.ReadInt16LittleEndian(data));
                    break;
                case Int32:
                    Integer(output, BinaryPrimitives.ReadInt32LittleEndian(data));
                    break;
                case Int64:
                    Integer(output, BinaryPrimitives.ReadInt64LittleEndian(data));
                    break;
                case Double:
                {
                    double d = BinaryPrimitives.ReadDoubleLittleEndian(data);
                    if (!double.IsFinite(d)) Raw(output, "\""u8); // Spark quotes NaN and the infinities
                    output.Advance(JavaNumbers.Double(d, output.GetSpan(JavaNumbers.MaxBytes)));
                    if (!double.IsFinite(d)) Raw(output, "\""u8);
                    break;
                }
                case Float:
                {
                    float f = BinaryPrimitives.ReadSingleLittleEndian(data);
                    if (!float.IsFinite(f)) Raw(output, "\""u8);
                    output.Advance(JavaNumbers.Float(f, output.GetSpan(JavaNumbers.MaxBytes)));
                    if (!float.IsFinite(f)) Raw(output, "\""u8);
                    break;
                }
                case Decimal4:
                    output.Advance(DecimalText.Format(BinaryPrimitives.ReadInt32LittleEndian(data[1..]), data[0], strip: true, output.GetSpan(DecimalText.MaxFormatBytes)));
                    break;
                case Decimal8:
                    output.Advance(DecimalText.Format(BinaryPrimitives.ReadInt64LittleEndian(data[1..]), data[0], strip: true, output.GetSpan(DecimalText.MaxFormatBytes)));
                    break;
                case Decimal16:
                    output.Advance(DecimalText.Format(BinaryPrimitives.ReadInt128LittleEndian(data[1..]), data[0], strip: true, output.GetSpan(DecimalText.MaxFormatBytes)));
                    break;
                case Date:
                    Temporal(output, temporal[..JavaTime.Date(BinaryPrimitives.ReadInt32LittleEndian(data), temporal)], offset: false);
                    break;
                case Timestamp:
                    Temporal(output, temporal[..JavaTime.DateTime(BinaryPrimitives.ReadInt64LittleEndian(data), temporal)], offset: true);
                    break;
                case TimestampNtz:
                    Temporal(output, temporal[..JavaTime.DateTime(BinaryPrimitives.ReadInt64LittleEndian(data), temporal)], offset: false);
                    break;
                case Time:
                    Temporal(output, temporal[..JavaTime.Time(BinaryPrimitives.ReadInt64LittleEndian(data), temporal)], offset: false);
                    break;
                case TimestampNanos:
                    Temporal(output, temporal[..JavaTime.DateTimeNanos(BinaryPrimitives.ReadInt64LittleEndian(data), temporal)], offset: true);
                    break;
                case TimestampNtzNanos:
                    Temporal(output, temporal[..JavaTime.DateTimeNanos(BinaryPrimitives.ReadInt64LittleEndian(data), temporal)], offset: false);
                    break;
                case Binary:
                {
                    int length = BinaryPrimitives.ReadInt32LittleEndian(data);
                    ReadOnlySpan<byte> bytes = data.Slice(4, length);
                    Span<byte> room = output.GetSpan(Base64.GetMaxEncodedToUtf8Length(length) + 2);
                    room[0] = (byte)'"';
                    Base64.EncodeToUtf8(bytes, room[1..], out _, out int written);
                    room[1 + written] = (byte)'"';
                    output.Advance(written + 2);
                    break;
                }
                case String:
                {
                    int length = BinaryPrimitives.ReadInt32LittleEndian(data);
                    JsonString(data.Slice(4, length), output);
                    break;
                }
                case Uuid:
                {
                    Span<byte> room = output.GetSpan(38);
                    room[0] = (byte)'"';
                    new Guid(data[..16], bigEndian: true).TryFormat(room[1..], out int written, "D");
                    room[1 + written] = (byte)'"';
                    output.Advance(written + 2);
                    break;
                }
                default:
                    throw new InvalidDataException($"The variant primitive type {type} is not supported.");
            }
        }

        static void Integer(IBufferWriter<byte> output, long value)
        {
            value.TryFormat(output.GetSpan(20), out int written, default, CultureInfo.InvariantCulture);
            output.Advance(written);
        }

        // A date or time quoted, with Spark's "+00:00" after an instant.
        static void Temporal(IBufferWriter<byte> output, ReadOnlySpan<byte> text, bool offset)
        {
            Span<byte> room = output.GetSpan(text.Length + 8);
            room[0] = (byte)'"';
            text.CopyTo(room[1..]);
            int at = 1 + text.Length;
            if (offset)
            {
                "+00:00"u8.CopyTo(room[at..]);
                at += 6;
            }
            room[at++] = (byte)'"';
            output.Advance(at);
        }
    }

    /// <summary>Text as a JSON string, escaped as Jackson's <c>JsonGenerator.writeString</c> escapes it.</summary>
    private static void JsonString(ReadOnlySpan<byte> utf8, IBufferWriter<byte> output)
    {
        Raw(output, "\""u8);
        int start = 0;
        for (int i = 0; i < utf8.Length; i++)
        {
            byte b = utf8[i];
            if (b >= 0x20 && b != (byte)'"' && b != (byte)'\\') continue;
            Raw(output, utf8[start..i]);
            ReadOnlySpan<byte> escape = b switch
            {
                (byte)'"' => "\\\""u8,
                (byte)'\\' => "\\\\"u8,
                (byte)'\n' => "\\n"u8,
                (byte)'\r' => "\\r"u8,
                (byte)'\t' => "\\t"u8,
                (byte)'\b' => "\\b"u8,
                (byte)'\f' => "\\f"u8,
                _ => default,
            };
            if (escape.IsEmpty)
            {
                // Written straight into the output: \u00XX.
                Span<byte> unicode = output.GetSpan(6);
                "\\u00"u8.CopyTo(unicode);
                unicode[4] = HexDigits[b >> 4];
                unicode[5] = HexDigits[b & 0xF];
                output.Advance(6);
            }
            else
            {
                Raw(output, escape);
            }
            start = i + 1;
        }
        Raw(output, utf8[start..]);
        Raw(output, "\""u8);
    }

    private static ReadOnlySpan<byte> HexDigits => "0123456789ABCDEF"u8;

    private static void Raw(IBufferWriter<byte> output, ReadOnlySpan<byte> bytes)
    {
        bytes.CopyTo(output.GetSpan(bytes.Length));
        output.Advance(bytes.Length);
    }
}
