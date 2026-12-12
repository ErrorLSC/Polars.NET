using System.Globalization;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Json;

namespace Kaminari.Sazanami.Variants;

/// <summary>
/// JSON text as a Variant, as Spark's <c>parse_json</c> encodes it (its bytes, checked against Spark 4.1): the metadata a
/// dictionary of the object keys in the order they first appear (never declared sorted), each object's fields listed by
/// their names; integers in the narrowest of int8, int16, int32, int64, beyond that a decimal of up to 38 digits, then
/// a double; numbers with a fraction and no exponent decimals (decimal4, decimal8, decimal16 by the larger of their
/// digits and scale, beyond 38 a double); numbers with an exponent doubles (out of range: infinities, as Java parses
/// them); strings, booleans and null as themselves. Refused, as Spark refuses them: text that is not one JSON value
/// (NaN, Infinity, leading zeros, single quotes, trailing commas, an empty text), and an object with a key twice; and,
/// where Spark reads the first value and ignores the rest, text after the value (<c>1 2</c>). Nested deeper than
/// <see cref="MaxDepth"/> is refused (as <see cref="VariantJson"/> reads no deeper). Not thread-safe; reused, its
/// buffers are kept.
/// </summary>
public sealed class VariantJsonParser : IDisposable
{
    /// <summary>The deepest nesting of arrays and objects taken.</summary>
    public const int MaxDepth = 500;

    private readonly VariantBuilder _value = new();
    private readonly NativeBufferWriter _metadata = new(64);
    private readonly List<string> _names = [];
    private readonly Dictionary<string, int> _ids = new(StringComparer.Ordinal);
    private readonly NativeByteBuffer _scratch = new(256, pooled: true);

    /// <summary>The metadata of the last value parsed.</summary>
    public ReadOnlySpan<byte> Metadata => _metadata.WrittenSpan;

    /// <summary>The value of the last value parsed.</summary>
    public ReadOnlySpan<byte> Value => _value.Written;

    /// <summary>Returns the buffers.</summary>
    public void Dispose()
    {
        _value.Dispose();
        _metadata.Dispose();
        _scratch.Release();
    }

    /// <summary>Parses UTF-8 JSON text into <see cref="Metadata"/> and <see cref="Value"/>.</summary>
    /// <exception cref="FormatException">The text is not one JSON value, nests too deep, or has an object with a key twice.</exception>
    public void Parse(ReadOnlySpan<byte> json)
    {
        _names.Clear();
        _ids.Clear();
        _metadata.ResetWrittenCount();
        _value.Clear();
        try
        {
            // The keys first (the metadata the objects are closed against), the whole text checked; then the value.
            var keys = JsonTokenReader.Value(json);
            if (!keys.Read()) throw new JsonSyntaxException("The text holds no JSON value.", 0);
            do
            {
                switch (keys.TokenType)
                {
                    case JsonTokenType.PropertyName:
                        string name = keys.GetString()!;
                        if (_ids.TryAdd(name, _names.Count)) _names.Add(name);
                        break;
                    case JsonTokenType.StartObject or JsonTokenType.StartArray when keys.CurrentDepth >= MaxDepth:
                        throw new JsonSyntaxException($"Nesting deeper than {MaxDepth} levels.", keys.TokenStartIndex);
                }
            } while (keys.Read());
            if (json[keys.BytesConsumed..].IndexOfAnyExcept(" \t\r\n"u8) is >= 0 and int extra)
                throw new JsonSyntaxException("Only whitespace may follow the JSON value.", keys.BytesConsumed + extra);
            VariantMetadataWriter.Write(_names, _metadata, declareSorted: false);
            var reader = JsonTokenReader.Value(json);
            reader.Read();
            Write(ref reader, new VariantMetadata(_metadata.WrittenSpan));
        }
        catch (JsonSyntaxException e)
        {
            throw new FormatException($"The text is not JSON (at byte {e.Position.ToString(CultureInfo.InvariantCulture)}): {Reason(e.Message)}", e);
        }
        catch (InvalidOperationException e) when (e.Message.Contains("twice", StringComparison.Ordinal))
        {
            throw new FormatException($"The text is not a variant: {e.Message} (Spark's parse_json refuses a key twice).", e);
        }

        // The reader's message, ending in one full stop.
        static string Reason(string message) => message.TrimEnd('.', ' ') + ".";
    }

    /// <summary>
    /// A column of JSON texts (UTF-8 strings: utf8, large utf8 or a view) as variants: a struct of <c>metadata</c> and
    /// <c>value</c> binaries, null where the text is null.
    /// </summary>
    /// <exception cref="ArgumentException">The column is not of strings.</exception>
    /// <exception cref="FormatException">A text is not a variant (its row named).</exception>
    public StructArray ParseColumn(IArrowArray texts)
    {
        ArgumentNullException.ThrowIfNull(texts);
        if (texts.Data.DataType is not (StringType or LargeStringType or StringViewType))
            throw new ArgumentException($"JSON texts come as strings, not {texts.Data.DataType.Name}.", nameof(texts));
        var type = new StructType([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, false)]);
        var root = (NativeStructBuilder)NativeColumnBuilder.Create(type);
        try
        {
            var metadata = (IBytesBuilder)root.Children[0];
            var value = (IBytesBuilder)root.Children[1];
            for (int row = 0; row < texts.Length; row++)
            {
                if (texts.IsNull(row))
                {
                    root.AppendNull();
                    continue;
                }
                try
                {
                    Parse(Kaminari.Sazanami.Arrow.Compute.ArrowBytes.Of(texts, row));
                }
                catch (FormatException e)
                {
                    throw new FormatException($"Row {row.ToString(CultureInfo.InvariantCulture)}: {e.Message}", e);
                }
                metadata.Append(Metadata);
                value.Append(Value);
                root.EndStruct();
            }
            return (StructArray)root.ExportArray();
        }
        finally
        {
            root.Dispose();
        }
    }

    /// <summary>The value at the reader (on its first token), and all inside it.</summary>
    private void Write(ref JsonTokenReader reader, in VariantMetadata metadata)
    {
        switch (reader.TokenType)
        {
            case JsonTokenType.StartObject:
            {
                int mark = _value.BeginObject();
                while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
                {
                    _value.Field(_ids[reader.GetString()!]);
                    reader.Read();
                    Write(ref reader, metadata);
                }
                _value.EndObject(mark, metadata);
                break;
            }
            case JsonTokenType.StartArray:
            {
                int mark = _value.BeginArray();
                while (reader.Read() && reader.TokenType != JsonTokenType.EndArray) Write(ref reader, metadata);
                _value.EndArray(mark);
                break;
            }
            case JsonTokenType.String:
                _value.String(Unescaped(ref reader));
                break;
            case JsonTokenType.Number:
                Number(reader.ValueSpan); // a reader over one span: never a sequence
                break;
            case JsonTokenType.True or JsonTokenType.False:
                _value.Boolean(reader.TokenType == JsonTokenType.True);
                break;
            case JsonTokenType.Null:
                _value.Null();
                break;
            default:
                throw new FormatException($"The text has an unexpected {reader.TokenType}.");
        }
    }

    /// <summary>A string's bytes with its escapes undone (in native scratch memory when it has escapes).</summary>
    private ReadOnlySpan<byte> Unescaped(ref JsonTokenReader reader)
    {
        if (!reader.ValueIsEscaped) return reader.ValueSpan;
        _scratch.EnsureCapacity(reader.ValueSpan.Length); // unescaped text is never longer
        int written = reader.CopyString(_scratch.Span);
        return _scratch.Span[..written];
    }

    /// <summary>A number as Spark's parse_json types it (see the class).</summary>
    private void Number(ReadOnlySpan<byte> text)
    {
        if (text.IndexOfAny("eE"u8) >= 0)
        {
            _value.Double(Double(text));
            return;
        }
        bool negative = text[0] == '-';
        ReadOnlySpan<byte> digits = negative ? text[1..] : text;
        int point = digits.IndexOf((byte)'.');
        int scale = point < 0 ? 0 : digits.Length - point - 1;
        // The unscaled digits without leading zeros: their count is the decimal's precision (at least 1).
        Int128 unscaled = 0;
        int precision = 0;
        foreach (byte b in digits)
        {
            if (b == '.') continue;
            if (precision > 0 || b != '0') precision++;
            if (precision > 38)
            {
                _value.Double(Double(text));
                return;
            }
            unscaled = unscaled * 10 + (b - '0');
        }
        if (negative) unscaled = -unscaled;
        if (scale == 0 && unscaled >= long.MinValue && unscaled <= long.MaxValue)
        {
            long v = (long)unscaled;
            if (v is >= sbyte.MinValue and <= sbyte.MaxValue) _value.Int8((sbyte)v);
            else if (v is >= short.MinValue and <= short.MaxValue) _value.Int16((short)v);
            else if (v is >= int.MinValue and <= int.MaxValue) _value.Int32((int)v);
            else _value.Int64(v);
            return;
        }
        int width = Math.Max(Math.Max(precision, 1), scale);
        if (width <= 9) _value.Decimal4((int)unscaled, scale);
        else if (width <= 18) _value.Decimal8((long)unscaled, scale);
        else if (width <= 38) _value.Decimal16(unscaled, scale);
        else _value.Double(Double(text));
    }

    /// <summary>A number as the double nearest it (infinities beyond the range, as Java's Double.parseDouble).</summary>
    private static double Double(ReadOnlySpan<byte> text) => double.Parse(text, NumberStyles.Float, CultureInfo.InvariantCulture);
}
