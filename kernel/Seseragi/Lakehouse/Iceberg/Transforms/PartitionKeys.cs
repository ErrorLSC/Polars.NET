using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Sazanami.Text;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;

/// <summary>
/// The partition of each row, as a spec's transforms give it: per partition field a key column computed from the
/// rows (identity, bucket, truncate, year, month, day, hour, void), in native memory. Floats and doubles of an identity
/// field are keyed by their bits (the spec tells partitions apart by them: -0.0 and 0.0 are two; NaN is one), so
/// grouping keys never merge values the spec keeps apart. The partition values (as the manifests hold them) and the
/// partition's path (as Iceberg's Java library names it) are read back from a row of the keys.
/// </summary>
internal sealed class PartitionKeys
{
    private const long MicrosPerHour = 3_600_000_000L, NanosPerHour = 3_600_000_000_000L;

    // Java's canonical NaNs (Float.NaN, Double.NaN): positive quiet NaNs. .NET's float.NaN and double.NaN have the sign bit set.
    private const int FloatNaN = 0x7FC00000;
    private const long DoubleNaN = 0x7FF8000000000000L;
    private static readonly DateOnly Epoch = new(1970, 1, 1);

    /// <summary>How a field's key column holds its values.</summary>
    private enum Held : byte { Null, Int, Long, FloatBits, DoubleBits, Bool, String, Binary, Decimal }

    private readonly record struct Key(PartitionField Field, int[] Path, IcebergPrimitive Source, IcebergPrimitive Result, Held Held);

    private readonly Key[] _keys;

    /// <summary>
    /// A partition tuple (values as the manifests read them, of the types the table binds them to) as a key: equal for
    /// tuples the spec counts as one partition (floats and doubles by their bits, NaN by one, as Java's
    /// <c>floatToIntBits</c>). Each value's text is length-prefixed: no string value makes two tuples one key.
    /// </summary>
    public static string TupleKey(object?[] values)
    {
        var key = new StringBuilder();
        foreach (object? v in values)
        {
            string text = v switch
            {
                null => "",
                byte[] b => "b" + Convert.ToHexString(b),
                float f => "f" + BitConverter.SingleToInt32Bits(float.IsNaN(f) ? float.NaN : f).ToString(CultureInfo.InvariantCulture),
                double d => "d" + BitConverter.DoubleToInt64Bits(double.IsNaN(d) ? double.NaN : d).ToString(CultureInfo.InvariantCulture),
                IFormattable x => x.GetType().Name + x.ToString(null, CultureInfo.InvariantCulture),
                _ => v.GetType().Name + v,
            };
            if (v is null) key.Append('-');
            else key.Append(text.Length.ToString(CultureInfo.InvariantCulture));
            key.Append(':').Append(text);
        }
        return key.ToString();
    }

    /// <summary>A file's partition as a key: its spec and its tuple's <see cref="TupleKey"/>.</summary>
    public static (int SpecId, string Tuple) FileKey(ContentFile file) => (file.SpecId, TupleKey(file.Partition));

    /// <param name="spec">The spec.</param>
    /// <param name="schema">The table's schema; the rows' columns are its columns, in its order.</param>
    /// <exception cref="IcebergException">A source is not a column of the rows (or inside a list or map), or a transform this writer does not apply.</exception>
    public PartitionKeys(PartitionSpec spec, IcebergSchema schema)
    {
        _keys = [.. spec.Fields.Select(f =>
        {
            int[] path = PathOf(schema.Struct, f.SourceIds[0])
                         ?? throw new IcebergException($"The source of partition field '{f.Name}' is not a column of the table (nor a field of one of its structs).");
            var source = schema.FindField(f.SourceIds[0])!.Type as IcebergPrimitive
                         ?? throw new IcebergException($"The source of partition field '{f.Name}' ({f.Transform.Text}) is a {Kind(schema.FindField(f.SourceIds[0])!.Type)}: "
                                                       + "a partition source is a primitive column.");
            IcebergPrimitive result = Writing.ManifestWriter.ResultType(f, schema);
            Held held = f.Transform.Kind == TransformKind.Void ? Held.Null : result.Kind switch
            {
                PrimitiveKind.Int or PrimitiveKind.Date => Held.Int,
                PrimitiveKind.Long or PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz or PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs
                    or PrimitiveKind.Time => Held.Long,
                PrimitiveKind.Float => Held.FloatBits,
                PrimitiveKind.Double => Held.DoubleBits,
                PrimitiveKind.Boolean => Held.Bool,
                PrimitiveKind.String => Held.String,
                PrimitiveKind.Binary or PrimitiveKind.Fixed or PrimitiveKind.Uuid => Held.Binary,
                PrimitiveKind.Decimal => Held.Decimal,
                _ => throw new IcebergException($"The partition field '{f.Name}' has values of type {result}, which this writer does not partition by."),
            };
            return new Key(f, path, source, result, held);
        })];
    }

    /// <summary>The number of key columns (the spec's fields).</summary>
    public int Count => _keys.Length;

    /// <summary>The key columns of a chunk of the rows, one per field (the caller disposes them).</summary>
    public IArrowArray[] Compute(RecordBatch chunk)
    {
        var keys = new IArrowArray[_keys.Length];
        try
        {
            for (int k = 0; k < _keys.Length; k++) keys[k] = Compute(_keys[k], Source(chunk, _keys[k].Path), chunk.Length);
            return keys;
        }
        catch
        {
            foreach (IArrowArray? key in keys) key?.Dispose();
            throw;
        }
    }

    /// <summary>The Arrow fields of the key columns (named apart from any column).</summary>
    public Field[] KeyFields(IReadOnlyList<IArrowArray> keys) =>
        [.. keys.Select((k, i) => new Field($"__iceberg_partition_{i}", k.Data.DataType, true))];

    /// <summary>The partition values of a row of the key columns, as the manifests hold them.</summary>
    public object?[] Values(IReadOnlyList<IArrowArray> keys, int row)
    {
        var values = new object?[_keys.Length];
        for (int k = 0; k < _keys.Length; k++)
        {
            IArrowArray a = keys[k];
            if (a.IsNull(row)) continue;
            values[k] = _keys[k].Held switch
            {
                Held.Int => ((Int32Array)a).GetValue(row),
                Held.Long => ((Int64Array)a).GetValue(row),
                Held.FloatBits => BitConverter.Int32BitsToSingle(((Int32Array)a).GetValue(row)!.Value),
                Held.DoubleBits => BitConverter.Int64BitsToDouble(((Int64Array)a).GetValue(row)!.Value),
                Held.Bool => ((BooleanArray)a).GetValue(row),
                Held.String => Encoding.UTF8.GetString(ArrowBytes.Of(a, row)),
                Held.Binary => ArrowBytes.Of(a, row).ToArray(),
                Held.Decimal => new IcebergDecimal(Unscaled((Decimal128Array)a, row), _keys[k].Result.Scale),
                _ => null,
            };
        }
        return values;
    }

    /// <summary>
    /// The directory of a partition's files under <c>data/</c>, as Java's <c>PartitionSpec.partitionToPath</c> names
    /// it: <c>name=value</c> per field, the names and values URL-encoded, values in their human form (dates
    /// <c>2026-01-02</c>, hours <c>2026-01-02-05</c>, months <c>2026-01</c>, binaries in base64, nulls <c>null</c>).
    /// </summary>
    public string PathOf(object?[] values) => PathOf(_keys, values);

    /// <summary>
    /// <see cref="PathOf(object?[])"/> of a tuple of <paramref name="spec"/> as the manifests read it: of the types the
    /// table binds the spec to (<see cref="Writing.ManifestWriter.PartitionType(PartitionSpec, TableMetadata)"/>), for
    /// files of a spec whose source columns the current schema may have dropped.
    /// </summary>
    public static string PathOf(PartitionSpec spec, TableMetadata metadata, object?[] values) =>
        PathOf([.. spec.Fields.Select(f =>
        {
            IcebergPrimitive result = Writing.ManifestWriter.ResultType(f, metadata);
            return new Key(f, [], result, result, Held.Null); // only the field and its result type name the directory
        })], values);

    private static string PathOf(Key[] keys, object?[] values)
    {
        var path = new StringBuilder();
        for (int k = 0; k < keys.Length; k++)
        {
            if (k > 0) path.Append('/');
            path.Append(UrlEncode(keys[k].Field.Name)).Append('=').Append(UrlEncode(Human(keys[k], values[k])));
        }
        return path.ToString();
    }

    // ------------------------------------------------------------------ computing keys

    private static IArrowArray Compute(Key key, IArrowArray source, int length)
    {
        Transform t = key.Field.Transform;
        if (key.Held == Held.Null)
        {
            using var nulls = new NativeNullBuilder();
            for (int i = 0; i < length; i++) nulls.AppendNull();
            return nulls.ExportArray();
        }
        using NativeColumnBuilder builder = NativeColumnBuilder.Create(key.Held switch
        {
            Held.Int or Held.FloatBits => Int32Type.Default,
            Held.Long or Held.DoubleBits => Int64Type.Default,
            Held.Bool => BooleanType.Default,
            Held.String => StringType.Default,
            Held.Binary => BinaryType.Default,
            Held.Decimal => new Decimal128Type(key.Result.Precision, key.Result.Scale),
            _ => throw new InvalidOperationException(),
        });
        builder.Reserve(length);
        if (t.Kind == TransformKind.Identity && source.NullCount == 0 && Copied(builder, key.Held, source, length)) return builder.ExportArray();
        for (int i = 0; i < length; i++)
        {
            if (source.IsNull(i))
            {
                builder.AppendNull();
                continue;
            }
            switch (t.Kind)
            {
                case TransformKind.Identity:
                    Identity(builder, key, source, i);
                    break;
                case TransformKind.Bucket:
                    ((NativeFixedWidthBuilder<int>)builder).Append(IcebergBuckets.Of(IcebergBuckets.HashAt(key.Source, source, i), t.Parameter));
                    break;
                case TransformKind.Truncate:
                    Truncate(builder, key, source, i, t.Parameter);
                    break;
                default:
                    ((NativeFixedWidthBuilder<int>)builder).Append(Temporal(t.Kind, key.Source, source, i, key.Field.Name));
                    break;
            }
        }
        return builder.ExportArray();
    }

    /// <summary>
    /// The identity keys of a column without nulls whose values are the keys themselves (integers, dates and timestamps
    /// held at their own width), copied at once; false for the others, made row by row.
    /// </summary>
    private static bool Copied(NativeColumnBuilder b, Held held, IArrowArray source, int length)
    {
        return (held, source) switch
        {
            (Held.Int, Int32Array x) => Copy(b, x.Values, length),
            (Held.Int, Date32Array x) => Copy(b, x.Values, length),
            (Held.Long, Int64Array x) => Copy(b, x.Values, length),
            (Held.Long, TimestampArray x) => Copy(b, x.Values, length),
            _ => false,
        };

        static bool Copy<T>(NativeColumnBuilder b, ReadOnlySpan<T> values, int length) where T : unmanaged
        {
            values[..length].CopyTo(((NativeFixedWidthBuilder<T>)b).AppendSlots(length));
            return true;
        }
    }

    private static void Identity(NativeColumnBuilder b, Key key, IArrowArray source, int i)
    {
        switch (key.Held)
        {
            case Held.Int: ((NativeFixedWidthBuilder<int>)b).Append((int)Integer(source, i, key.Field.Name)); break;
            case Held.Long: ((NativeFixedWidthBuilder<long>)b).Append(Integer(source, i, key.Field.Name)); break;
            case Held.FloatBits:
            {
                float f = ((FloatArray)source).GetValue(i)!.Value;
                ((NativeFixedWidthBuilder<int>)b).Append(float.IsNaN(f) ? FloatNaN : BitConverter.SingleToInt32Bits(f));
                break;
            }
            case Held.DoubleBits:
            {
                double d = ((DoubleArray)source).GetValue(i)!.Value;
                ((NativeFixedWidthBuilder<long>)b).Append(double.IsNaN(d) ? DoubleNaN : BitConverter.DoubleToInt64Bits(d));
                break;
            }
            case Held.Bool: ((NativeBooleanBuilder)b).Append(((BooleanArray)source).GetValue(i)!.Value); break;
            case Held.String or Held.Binary: ((NativeBinaryBuilder)b).Append(ArrowBytes.Of(source, i)); break;
            case Held.Decimal: ((NativeFixedWidthBuilder<Int128>)b).Append(Unscaled((Decimal128Array)source, i)); break;
        }
    }

    private static void Truncate(NativeColumnBuilder b, Key key, IArrowArray source, int i, int width)
    {
        switch (key.Source.Kind)
        {
            case PrimitiveKind.Int:
            {
                int v = (int)Integer(source, i, key.Field.Name);
                ((NativeFixedWidthBuilder<int>)b).Append(v - (((v % width) + width) % width));
                break;
            }
            case PrimitiveKind.Long:
            {
                long v = Integer(source, i, key.Field.Name);
                ((NativeFixedWidthBuilder<long>)b).Append(v - (((v % width) + width) % width));
                break;
            }
            case PrimitiveKind.Decimal:
            {
                Int128 v = Unscaled((Decimal128Array)source, i);
                ((NativeFixedWidthBuilder<Int128>)b).Append(v - (((v % width) + width) % width));
                break;
            }
            case PrimitiveKind.String:
            {
                // The first `width` code points: their bytes end before the width-th lead byte after the first.
                ReadOnlySpan<byte> s = ArrowBytes.Of(source, i);
                int points = 0, end = 0;
                for (; end < s.Length; end++)
                {
                    if ((s[end] & 0xC0) != 0x80 && points++ == width) break;
                }
                ((NativeBinaryBuilder)b).Append(s[..end]);
                break;
            }
            case PrimitiveKind.Binary:
            {
                ReadOnlySpan<byte> s = ArrowBytes.Of(source, i);
                ((NativeBinaryBuilder)b).Append(s[..Math.Min(width, s.Length)]);
                break;
            }
            default:
                throw new IcebergException($"The partition field '{key.Field.Name}' ({key.Field.Transform.Text}) cannot truncate its source column of type "
                                           + $"{key.Source}: truncate takes int, long, decimal, string and binary columns.");
        }
    }

    /// <summary>The year, month, day or hour of a date or timestamp (microseconds or nanoseconds) since the epoch, floored.</summary>
    private static int Temporal(TransformKind kind, IcebergPrimitive type, IArrowArray source, int i, string field)
    {
        long value = Integer(source, i, field);
        long perHour = type.Kind is PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs ? NanosPerHour : MicrosPerHour;
        long days = type.Kind == PrimitiveKind.Date ? value : Floor(value, perHour * 24);
        if (kind == TransformKind.Hour) return checked((int)Floor(value, perHour));
        if (kind == TransformKind.Day) return checked((int)days);
        DateOnly date = Epoch.AddDays(checked((int)days));
        return kind == TransformKind.Year ? date.Year - 1970 : (date.Year - 1970) * 12 + date.Month - 1;

        static long Floor(long value, long unit) => Math.DivRem(value, unit, out long r) - (r < 0 ? 1 : 0);
    }

    /// <summary>An integer, date (days), time (microseconds) or timestamp (in its column's unit: the table's) value of the source of partition field <paramref name="field"/> (null: a column bucketed elsewhere).</summary>
    internal static long Integer(IArrowArray a, int i, string? field = null) => a switch
    {
        Int32Array x => x.GetValue(i)!.Value,
        Int64Array x => x.GetValue(i)!.Value,
        Date32Array x => x.Values[i],
        TimestampArray x => x.Values[i],
        Time64Array x => ((Time64Type)x.Data.DataType).Unit == TimeUnit.Nanosecond ? x.Values[i] / 1000 : x.Values[i], // in microseconds
        Int16Array x => x.GetValue(i)!.Value,
        Int8Array x => x.GetValue(i)!.Value,
        _ => throw new IcebergException($"The source column{(field is null ? "" : $" of partition field '{field}'")} came as {a.Data.DataType.Name}, not "
                                        + "as the integers, dates, times or timestamps its transform takes."),
    };

    internal static Int128 Unscaled(Decimal128Array a, int i) =>
        MemoryMarshal.Cast<byte, Int128>(a.ValueBuffer.Span)[a.Offset + i];

    /// <summary>The column at a path of struct field indices (a null struct makes its fields null).</summary>
    private static IArrowArray Source(RecordBatch chunk, int[] path)
    {
        IArrowArray array = chunk.Column(path[0]);
        for (int d = 1; d < path.Length; d++)
        {
            var parent = (StructArray)array;
            if (parent.NullCount > 0)
                throw new IcebergException("A partition source inside a struct that is null in some rows is not partitioned by yet.");
            array = parent.Fields[path[d]];
        }
        return array;
    }

    private static int[]? PathOf(IcebergStruct s, int id)
    {
        for (int i = 0; i < s.Fields.Count; i++)
        {
            if (s.Fields[i].Id == id) return [i];
            if (s.Fields[i].Type is IcebergStruct inner && PathOf(inner, id) is { } rest) return [i, .. rest];
        }
        return null;
    }

    // ------------------------------------------------------------------ paths

    private static string Human(Key key, object? value)
    {
        if (value is null) return "null";
        TransformKind t = key.Field.Transform.Kind;
        return t switch
        {
            TransformKind.Year => (1970 + (int)value).ToString(CultureInfo.InvariantCulture),
            TransformKind.Month => $"{1970 + Math.Floor((int)value / 12.0):0000}-{(((int)value % 12) + 12) % 12 + 1:00}",
            TransformKind.Day => Epoch.AddDays((int)value).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
            TransformKind.Hour => HourText((int)value),
            TransformKind.Bucket => ((int)value).ToString(CultureInfo.InvariantCulture),
            _ => key.Result.Kind switch
            {
                PrimitiveKind.Date => Epoch.AddDays((int)value).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
                PrimitiveKind.Timestamp => Timestamp((long)value, zoned: false),
                PrimitiveKind.TimestampTz => Timestamp((long)value, zoned: true),
                PrimitiveKind.TimestampNs => TimestampNanos((long)value, zoned: false),
                PrimitiveKind.TimestampTzNs => TimestampNanos((long)value, zoned: true),
                PrimitiveKind.Time => TimeText((long)value),
                PrimitiveKind.Float => JavaFloat((float)value),
                PrimitiveKind.Double => JavaFloat((double)value),
                PrimitiveKind.Boolean => (bool)value ? "true" : "false",
                PrimitiveKind.Uuid => new Guid((byte[])value, bigEndian: true).ToString("D", CultureInfo.InvariantCulture), // as Java's UUID.toString()
                PrimitiveKind.Binary or PrimitiveKind.Fixed => Convert.ToBase64String((byte[])value),
                PrimitiveKind.Decimal => DecimalText.Format(((IcebergDecimal)value).Unscaled, ((IcebergDecimal)value).Scale, strip: false),
                _ => Convert.ToString(value, CultureInfo.InvariantCulture) ?? "",
            },
        };

        static string HourText(int hours)
        {
            DateTime at = DateTime.UnixEpoch.AddHours(hours);
            return at.ToString("yyyy-MM-dd-HH", CultureInfo.InvariantCulture);
        }

        static string Timestamp(long micros, bool zoned)
        {
            DateTime at = DateTime.UnixEpoch.AddTicks(micros * 10);
            string fraction = (micros % 1_000_000 + 1_000_000) % 1_000_000 is long f and > 0 ? "." + f.ToString("000000", CultureInfo.InvariantCulture).TrimEnd('0') : "";
            return at.ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture) + fraction + (zoned ? "+00:00" : "");
        }

        // Nanoseconds as Iceberg's Java library writes them: the fraction's trailing zeros cut (none when whole seconds).
        static string TimestampNanos(long nanos, bool zoned)
        {
            long seconds = Math.DivRem(nanos, 1_000_000_000L, out long fraction);
            if (fraction < 0)
            {
                seconds--;
                fraction += 1_000_000_000L;
            }
            DateTime at = DateTime.UnixEpoch.AddSeconds(seconds);
            string text = fraction > 0 ? "." + fraction.ToString("000000000", CultureInfo.InvariantCulture).TrimEnd('0') : "";
            return at.ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture) + text + (zoned ? "+00:00" : "");
        }

        // As Java's LocalTime.toString: HH:mm, then :ss unless zero, then the fraction in groups of three digits.
        static string TimeText(long micros)
        {
            long seconds = Math.DivRem(micros, 1_000_000, out long fraction);
            string text = $"{seconds / 3600:00}:{seconds / 60 % 60:00}";
            if (seconds % 60 == 0 && fraction == 0) return text;
            text += $":{seconds % 60:00}";
            return fraction == 0 ? text : fraction % 1000 == 0 ? $"{text}.{fraction / 1000:000}" : $"{text}.{fraction:000000}";
        }

        static string JavaFloat(double v)
        {
            if (double.IsNaN(v)) return "NaN";
            if (double.IsInfinity(v)) return v > 0 ? "Infinity" : "-Infinity";
            if (v == 0) return double.IsNegative(v) ? "-0.0" : "0.0";
            string r = v.ToString("R", CultureInfo.InvariantCulture);
            return r.Contains('.') || r.Contains('E') ? r : r + ".0";
        }
    }

    /// <summary>URL-encodes as Java's <c>URLEncoder.encode(s, UTF_8)</c>: letters, digits and <c>.-*_</c> kept, spaces as <c>+</c>, the rest as UTF-8 <c>%XX</c>.</summary>
    internal static string UrlEncode(string s)
    {
        var text = new StringBuilder(s.Length);
        foreach (byte b in Encoding.UTF8.GetBytes(s))
        {
            char c = (char)b;
            if (char.IsAsciiLetterOrDigit(c) || c is '.' or '-' or '*' or '_') text.Append(c);
            else if (c == ' ') text.Append('+');
            else text.Append('%').Append(b.ToString("X2", CultureInfo.InvariantCulture));
        }
        return text.ToString();
    }

    private static string Kind(IcebergType type) => type switch { IcebergStruct => "struct", IcebergList => "list", IcebergMap => "map", _ => type.ToString() };
}
