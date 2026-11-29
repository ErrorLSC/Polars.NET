using System.Buffers;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Variants;

/// <summary>
/// The values at a <see cref="VariantPath"/> of a Variant column (shredded or not), as Spark's
/// <c>try_variant_get</c> gives them: as variants, or converted to a type (<see cref="VariantCast"/>), null where the
/// path finds nothing or the value does not convert. A shredded column is followed through its typed fields as far
/// as the path goes into them; only where the path leaves them are values decoded (a shredded field's value read
/// alone, a residual object's field, the bytes below).
/// </summary>
public static class VariantGet
{
    /// <summary>The value at <paramref name="path"/> of one value (decoding the bytes).</summary>
    public static bool TryGet(scoped in VariantValue value, VariantPath path, out VariantValue found)
    {
        ArgumentNullException.ThrowIfNull(path);
        return From(value, path, 0, out found);
    }

    /// <summary>
    /// The values at <paramref name="path"/>, each a variant of its row's metadata: <c>struct&lt;metadata, value&gt;</c>,
    /// null where the path finds nothing (a Variant null found is a variant, as Spark gives it).
    /// </summary>
    /// <exception cref="ArgumentException">The struct is not a Variant layout.</exception>
    /// <exception cref="InvalidDataException">A row breaks the Variant specification.</exception>
    public static StructArray Variants(StructArray variants, VariantPath path, bool views = false)
    {
        IArrowType binary = views ? BinaryViewType.Default : BinaryType.Default;
        NativeColumnBuilder metadata = NativeColumnBuilder.Create(binary), values = NativeColumnBuilder.Create(binary);
        var valid = new ArrowBuffer.BitmapBuilder(variants.Length);
        int nulls = 0;
        try
        {
            Each(variants, path, (in VariantValue found, ReadOnlySpan<byte> meta) =>
            {
                ((IBytesBuilder)metadata).Append(meta);
                ((IBytesBuilder)values).Append(found.Bytes);
                valid.Append(true);
            }, () =>
            {
                metadata.AppendDefault();
                values.AppendDefault();
                valid.Append(false);
                nulls++;
            });
            var type = new StructType([new Field("metadata", binary, false), new Field("value", binary, false)]);
            IArrowArray m = metadata.ExportArray(), v = values.ExportArray();
            return new StructArray(type, variants.Length, [m, v], nulls == 0 ? ArrowBuffer.Empty : valid.Build(PooledArrowAllocator.Instance), nulls);
        }
        finally
        {
            metadata.Dispose();
            values.Dispose();
        }
    }

    /// <summary>
    /// The values at <paramref name="path"/> converted to <paramref name="type"/>: boolean, 8- to 64-bit integers,
    /// float, double, decimal (up to 38 digits), string, binary (or their large and view layouts), date, timestamp of
    /// microseconds (with a zone: an instant; without: a wall time).
    /// </summary>
    /// <exception cref="ArgumentException">The struct is not a Variant layout, or the type is none of those.</exception>
    /// <exception cref="InvalidDataException">A row breaks the Variant specification.</exception>
    public static IArrowArray As(StructArray variants, VariantPath path, IArrowType type)
    {
        ArgumentNullException.ThrowIfNull(type);
        Converter convert = Converters.For(type);
        NativeColumnBuilder output = NativeColumnBuilder.Create(type);
        using var scratch = new NativeBufferWriter(256); // a value's text, made again for each one
        try
        {
            Each(variants, path, (in VariantValue found, ReadOnlySpan<byte> _) =>
            {
                if (!convert(found, output, scratch)) output.AppendNull();
            }, output.AppendNull);
            return output.ExportArray();
        }
        finally
        {
            output.Dispose();
        }
    }

    /// <summary>Checks that values convert to <paramref name="type"/> (<see cref="As"/> takes it).</summary>
    /// <exception cref="ArgumentException">They do not.</exception>
    public static void CheckType(IArrowType type) => Converters.For(type ?? throw new ArgumentNullException(nameof(type)));

    private delegate void Found(in VariantValue value, ReadOnlySpan<byte> metadata);

    private delegate bool Converter(in VariantValue value, NativeColumnBuilder output, NativeBufferWriter scratch);

    /// <summary>Finds each row's value at the path; a missing one (or a null row) is none.</summary>
    private static void Each(StructArray variants, VariantPath path, Found found, Action none)
    {
        ArgumentNullException.ThrowIfNull(variants);
        ArgumentNullException.ThrowIfNull(path);
        var type = (StructType)variants.Data.DataType;
        VariantShredding.Bound bound = VariantShredding.Bind(VariantShredding.Layout(type, "", root: true), variants);
        IArrowArray metadata = variants.Fields[VariantShredding.Index(type, "metadata")];
        using var scratch = new VariantBuilder();
        for (int row = 0; row < variants.Length; row++)
        {
            if (variants.IsNull(row))
            {
                none();
                continue;
            }
            ReadOnlySpan<byte> meta = VariantShredding.Bytes(metadata, row);
            var dictionary = new VariantMetadata(meta);
            scratch.Clear();
            bool hit;
            VariantValue value;
            try
            {
                hit = Locate(bound, row, path, 0, dictionary, scratch, out value);
            }
            catch (InvalidDataException e)
            {
                throw new InvalidDataException($"Row {row}: {e.Message}", e);
            }
            if (hit) found(value, meta); // a Variant null too: a variant of it, a null of any type converted
            else none();
        }
    }

    /// <summary>The value at steps <paramref name="k"/>… of a slot at a row: through typed fields and elements, then bytes.</summary>
    private static bool Locate(VariantShredding.Bound b, int row, VariantPath path, int k, VariantMetadata metadata, VariantBuilder scratch, out VariantValue found)
    {
        found = default;
        bool hasValue = b.Value is { } v && !v.IsNull(row);
        bool hasTyped = b.Typed is { } t && !t.IsNull(row);
        if (k == path.Steps.Count)
        {
            if (hasTyped)
            {
                VariantShredding.Write(b, row, scratch, metadata); // this slot put together
                found = new VariantValue(metadata, scratch.Written);
                return true;
            }
            if (!hasValue) return false;
            found = new VariantValue(metadata, Unshredded(b, row, path, k));
            return true;
        }
        if (!hasTyped)
        {
            if (!hasValue) return false;
            return From(new VariantValue(metadata, Unshredded(b, row, path, k)), path, k, out found);
        }
        VariantPathStep step = path.Steps[k];
        switch (b.Slot.Shape)
        {
            case VariantShredding.Shape.Object when !step.IsIndex:
                int f = Find(b.Slot.Fields, path.Names[k]);
                if (f >= 0) return Locate(b.Fields[f], row, path, k + 1, metadata, scratch, out found);
                if (!hasValue) return false; // not shredded, no residual: not there
                var residual = new VariantValue(metadata, VariantShredding.Bytes(b.Value!, row));
                if (residual.Kind != VariantKind.Object) throw VariantShredding.NoObjectResidual(Where(path, k), residual.Kind);
                if (VariantShredding.ShreddedIn(b, residual) is >= 0 and var twice) throw VariantShredding.ShreddedInValue(Where(path, k), residual.FieldName(twice));
                return residual.TryGetField(path.Names[k], out VariantValue field) && From(field, path, k + 1, out found);
            case VariantShredding.Shape.Array when step.IsIndex:
                var (start, end) = b.Typed switch
                {
                    ListArray l => (l.ValueOffsets[row], l.ValueOffsets[row + 1]),
                    LargeListArray l => ((int)l.ValueOffsets[row], (int)l.ValueOffsets[row + 1]),
                    _ => throw new InvalidOperationException(),
                };
                return step.Index < end - start && Locate(b.Element!, start + step.Index, path, k + 1, metadata, scratch, out found);
            default:
                return false; // a primitive, or a step of the other kind
        }
    }

    /// <summary>The value of a slot whose typed value is null, refused when an object should have been shredded.</summary>
    private static ReadOnlySpan<byte> Unshredded(VariantShredding.Bound b, int row, VariantPath path, int k)
    {
        ReadOnlySpan<byte> value = VariantShredding.Bytes(b.Value!, row);
        return VariantShredding.IsUnshreddedObject(b, value) ? throw VariantShredding.UnshreddedObject(Where(path, k)) : value;
    }

    /// <summary>Where a slot sits: the steps before <paramref name="k"/>, as the shredded layout names them.</summary>
    private static string Where(VariantPath path, int k) =>
        string.Join('.', path.Steps.Take(k).Select(static s => s.Name ?? "element"));

    /// <summary>The value at steps <paramref name="k"/>… of encoded bytes.</summary>
    private static bool From(VariantValue value, VariantPath path, int k, out VariantValue found)
    {
        for (; k < path.Steps.Count; k++)
        {
            VariantPathStep step = path.Steps[k];
            if (step.IsIndex)
            {
                if (value.Kind != VariantKind.Array || step.Index >= value.Count)
                {
                    found = default;
                    return false;
                }
                value = value[step.Index];
            }
            else if (value.Kind != VariantKind.Object || !value.TryGetField(path.Names[k], out value))
            {
                found = default;
                return false;
            }
        }
        found = value;
        return true;
    }

    private static int Find((byte[] Name, VariantShredding.Slot Slot)[] fields, ReadOnlySpan<byte> name)
    {
        int lo = 0, hi = fields.Length - 1;
        while (lo <= hi)
        {
            int mid = (lo + hi) >>> 1;
            int c = fields[mid].Name.AsSpan().SequenceCompareTo(name);
            if (c == 0) return mid;
            if (c < 0) lo = mid + 1;
            else hi = mid - 1;
        }
        return -1;
    }

    // ---- conversions into builders ---------------------------------------------------------------------------------

    private static class Converters
    {
        public static VariantGet.Converter For(IArrowType type) => type switch
        {
            BooleanType => static (in VariantValue v, NativeColumnBuilder o, NativeBufferWriter _) => Put(VariantCast.TryBoolean(v, out bool x), x, o),
            Int8Type => static (in VariantValue v, NativeColumnBuilder o, NativeBufferWriter _) => Put(VariantCast.TryInteger(v, sbyte.MinValue, sbyte.MaxValue, out long x), (sbyte)x, o),
            Int16Type => static (in VariantValue v, NativeColumnBuilder o, NativeBufferWriter _) => Put(VariantCast.TryInteger(v, short.MinValue, short.MaxValue, out long x), (short)x, o),
            Int32Type => static (in VariantValue v, NativeColumnBuilder o, NativeBufferWriter _) => Put(VariantCast.TryInteger(v, int.MinValue, int.MaxValue, out long x), (int)x, o),
            Int64Type => static (in VariantValue v, NativeColumnBuilder o, NativeBufferWriter _) => Put(VariantCast.TryInteger(v, long.MinValue, long.MaxValue, out long x), x, o),
            FloatType => static (in VariantValue v, NativeColumnBuilder o, NativeBufferWriter _) => Put(VariantCast.TryFloat(v, out float x), x, o),
            DoubleType => static (in VariantValue v, NativeColumnBuilder o, NativeBufferWriter _) => Put(VariantCast.TryDouble(v, out double x), x, o),
            Decimal128Type d when d.Precision <= 38 => (in VariantValue v, NativeColumnBuilder o, NativeBufferWriter _) => Put(VariantCast.TryDecimal(v, d.Precision, d.Scale, out Int128 x), x, o),
            Date32Type => static (in VariantValue v, NativeColumnBuilder o, NativeBufferWriter _) => Put(VariantCast.TryDate(v, out int x), x, o),
            TimestampType { Unit: TimeUnit.Microsecond } t => string.IsNullOrEmpty(t.Timezone)
                ? static (in VariantValue v, NativeColumnBuilder o, NativeBufferWriter _) => Put(VariantCast.TryTimestamp(v, local: true, out long x), x, o)
                : static (in VariantValue v, NativeColumnBuilder o, NativeBufferWriter _) => Put(VariantCast.TryTimestamp(v, local: false, out long x), x, o),
            _ when type.TypeId is ArrowTypeId.String or ArrowTypeId.LargeString or ArrowTypeId.StringView => static (in VariantValue v, NativeColumnBuilder o, NativeBufferWriter text) =>
            {
                text.ResetWrittenCount();
                if (!VariantCast.TryText(v, text)) return false;
                ((IBytesBuilder)o).Append(text.WrittenSpan);
                return true;
            },
            _ when type.TypeId is ArrowTypeId.Binary or ArrowTypeId.LargeBinary or ArrowTypeId.BinaryView => static (in VariantValue v, NativeColumnBuilder o, NativeBufferWriter _) =>
            {
                if (!VariantCast.TryBinary(v, out ReadOnlySpan<byte> bytes)) return false;
                ((IBytesBuilder)o).Append(bytes);
                return true;
            },
            _ => throw new ArgumentException($"Variant values do not convert to {type.Name} (boolean, integers, float, double, decimal, string, binary, date and timestamps of microseconds do).", nameof(type)),
        };

        private static bool Put(bool ok, bool value, NativeColumnBuilder o)
        {
            if (ok) ((NativeBooleanBuilder)o).Append(value);
            return ok;
        }

        private static bool Put<T>(bool ok, T value, NativeColumnBuilder o) where T : unmanaged
        {
            if (ok) ((NativeFixedWidthBuilder<T>)o).Append(value);
            return ok;
        }
    }
}
