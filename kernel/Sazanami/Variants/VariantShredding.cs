using System.Buffers.Binary;
using System.Globalization;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Arrow.Builders;

namespace Kaminari.Sazanami.Variants;

/// <summary>
/// Shredded Variant columns put back together (the Parquet Variant shredding specification, as Arrow's
/// <c>arrow.parquet.variant</c> extension may hold them): a struct of <c>metadata</c>, an optional <c>value</c>
/// binary and an optional <c>typed_value</c> (a primitive of a shredding type, a list of element groups, or a struct of
/// field groups, each group a <c>value</c> / <c>typed_value</c> pair again) becomes one encoded value per row. A
/// missing value where one is required (the variant itself, an array element) reads as Variant null; a field missing
/// from an object is left out of it. Data the specification forbids is refused: a <c>value</c> beside a primitive or
/// array <c>typed_value</c>, a non-object <c>value</c> beside shredded fields, a field name the metadata lacks, a field both
/// shredded and in the <c>value</c> object (the specification forbids writing it twice).
/// </summary>
public static class VariantShredding
{
    /// <summary>The primitive shredding types, by the Variant type they hold.</summary>
    internal enum Primitive
    {
        Boolean, Int8, Int16, Int32, Int64, Float, Double, Decimal4, Decimal8, Decimal16, Date, Time, Timestamp, TimestampNtz,
        TimestampNanos, TimestampNtzNanos, Binary, String, Uuid,
    }

    internal enum Shape { None, Primitive, Object, Array }

    /// <summary>The layout of a <c>value</c> / <c>typed_value</c> pair, checked once per type.</summary>
    internal sealed class Slot
    {
        public int Value = -1, Typed = -1;
        public Shape Shape;
        public Primitive Primitive;
        public (byte[] Name, Slot Slot)[] Fields = []; // an object's, in the order of their names' bytes
        public Slot? Element;

        /// <summary>Where the slot sits in a value, for messages: its fields' names and <c>element</c>, dotted ("" at the top).</summary>
        public string Where = "";
    }

    /// <summary>A slot with its arrays: the struct holding the pair, the value and typed arrays.</summary>
    internal sealed class Bound(Slot slot, IArrowArray? value, IArrowArray? typed)
    {
        public Slot Slot { get; } = slot;
        public IArrowArray? Value { get; } = value;
        public IArrowArray? Typed { get; } = typed;
        public Bound[] Fields { get; init; } = [];
        public Bound? Element { get; init; }

        // An object's: per shredded field its id in the metadata last met, and per id whether it names a shredded
        // field; made again only when a row's metadata differs from that (rows mostly share one).
        private byte[] _metadata = [];
        private int _metadataLength = -1;
        public int[] Ids { get; private set; } = [];
        public bool[] ShreddedById { get; private set; } = [];

        public void Refresh(in VariantMetadata metadata)
        {
            ReadOnlySpan<byte> bytes = metadata.Bytes;
            if (_metadataLength == bytes.Length && bytes.SequenceEqual(_metadata.AsSpan(0, _metadataLength))) return;
            if (_metadata.Length < bytes.Length) _metadata = new byte[Math.Max(bytes.Length, 2 * _metadata.Length)];
            bytes.CopyTo(_metadata);
            _metadataLength = bytes.Length;
            if (Ids.Length != Slot.Fields.Length) Ids = new int[Slot.Fields.Length];
            for (int f = 0; f < Ids.Length; f++) Ids[f] = metadata.Find(Slot.Fields[f].Name);
            int count = metadata.Count;
            if (ShreddedById.Length < count) ShreddedById = new bool[count];
            for (int id = 0; id < count; id++) ShreddedById[id] = IsShredded(Slot.Fields, metadata.Name(id));
        }
    }

    /// <summary>
    /// The column unshredded: a struct of <c>metadata</c> and <c>value</c> binaries (or binary views), the rows the
    /// input's, nulls where it has them.
    /// </summary>
    /// <exception cref="ArgumentException">The struct is not a Variant layout, or shreds a type the specification does not allow.</exception>
    /// <exception cref="InvalidDataException">A row breaks the specification (the message names the row and where).</exception>
    public static StructArray Unshred(StructArray variant, bool views = false)
    {
        ArgumentNullException.ThrowIfNull(variant);
        IArrowArray values = UnshredValues(variant, views);
        IArrowType binary = views ? BinaryViewType.Default : BinaryType.Default;
        NativeColumnBuilder metadata = NativeColumnBuilder.Create(binary);
        try
        {
            IArrowArray source = variant.Fields[Index((StructType)variant.Data.DataType, "metadata")];
            for (int i = 0; i < variant.Length; i++)
            {
                if (variant.IsNull(i)) metadata.AppendDefault();
                else ((IBytesBuilder)metadata).Append(Bytes(source, i));
            }
            var type = new StructType([new Field("metadata", binary, false), new Field("value", binary, false)]);
            return new StructArray(type, variant.Length, [metadata.ExportArray(), values], Validity(variant), variant.NullCount);
        }
        catch
        {
            values.Dispose();
            throw;
        }
        finally
        {
            metadata.Dispose();
        }

        static ArrowBuffer Validity(StructArray variant)
        {
            if (variant.NullCount == 0) return ArrowBuffer.Empty;
            var bits = new ArrowBuffer.BitmapBuilder(variant.Length);
            for (int i = 0; i < variant.Length; i++) bits.Append(!variant.IsNull(i));
            return bits.Build(PooledArrowAllocator.Instance);
        }
    }

    /// <summary>
    /// The encoded values of a Variant column (shredded or not), one per row: what <see cref="Unshred"/> puts beside
    /// the metadata (null rows hold an empty placeholder: the value field is not nullable, the struct is).
    /// </summary>
    /// <inheritdoc cref="Unshred"/>
    public static IArrowArray UnshredValues(StructArray variant, bool views = false)
    {
        ArgumentNullException.ThrowIfNull(variant);
        var type = (StructType)variant.Data.DataType;
        Slot top = Layout(type, "", root: true);
        IArrowArray metadata = variant.Fields[Index(type, "metadata")];
        Bound bound = Bind(top, variant);
        NativeColumnBuilder output = NativeColumnBuilder.Create(views ? BinaryViewType.Default : BinaryType.Default);
        using var builder = new VariantBuilder();
        try
        {
            var bytes = (IBytesBuilder)output;
            for (int row = 0; row < variant.Length; row++)
            {
                if (variant.IsNull(row))
                {
                    output.AppendDefault();
                    continue;
                }
                builder.Clear();
                try
                {
                    var dictionary = new VariantMetadata(Bytes(metadata, row));
                    if (!Write(bound, row, builder, dictionary)) builder.Null(); // missing: Variant null
                }
                catch (InvalidDataException e)
                {
                    throw new InvalidDataException(string.Create(CultureInfo.InvariantCulture, $"Row {row}: {e.Message}"), e);
                }
                bytes.Append(builder.Written);
            }
            return output.ExportArray();
        }
        finally
        {
            output.Dispose();
        }
    }

    /// <summary>Checks that <paramref name="type"/> is a Variant layout of allowed shredding types (as <see cref="Unshred"/> requires).</summary>
    /// <exception cref="ArgumentException">The first problem, and where.</exception>
    public static void CheckLayout(StructType type) => Layout(type ?? throw new ArgumentNullException(nameof(type)), "", root: true);

    /// <summary>Whether the layout shreds nothing: <c>metadata</c> and <c>value</c> alone.</summary>
    public static bool IsUnshredded(StructType type) =>
        type is not null && type.Fields.Count == 2 && type.GetFieldIndex("metadata") >= 0 && type.GetFieldIndex("value") >= 0;

    // ---- layout ---------------------------------------------------------------------------------------------------

    internal static int Index(StructType type, string name) =>
        type.GetFieldIndex(name) is >= 0 and var i ? i : throw new ArgumentException($"The Variant layout has no '{name}' field.");

    internal static Slot Layout(StructType type, string path, bool root, string where = "")
    {
        var slot = new Slot { Where = where };
        for (int i = 0; i < type.Fields.Count; i++)
        {
            Field f = type.Fields[i];
            switch (f.Name)
            {
                case "metadata" when root:
                    if (!IsBinary(f.DataType)) throw Bad(path, "its 'metadata' is no binary");
                    break;
                case "value":
                    if (!IsBinary(f.DataType)) throw Bad(path, "its 'value' is no binary");
                    slot.Value = i;
                    break;
                case "typed_value":
                    slot.Typed = i;
                    Typed(slot, f.DataType, Join(path, "typed_value"), where);
                    break;
                default:
                    throw Bad(path, $"it has a field '{f.Name}' the Variant layout does not define");
            }
        }
        if (root && type.GetFieldIndex("metadata") < 0) throw Bad(path, "it has no 'metadata'");
        return slot; // a group has a field: one of value and typed_value (Arrow has no empty structs)
    }

    private static void Typed(Slot slot, IArrowType type, string path, string where)
    {
        switch (type)
        {
            case StructType s:
                slot.Shape = Shape.Object;
                slot.Fields = [.. s.Fields.Select(f => f.DataType is StructType group
                        ? (Encoding.UTF8.GetBytes(f.Name), Layout(group, Join(path, f.Name), root: false, Join(where, f.Name)))
                        : throw Bad(Join(path, f.Name), "a shredded field is a group of 'value' and 'typed_value'"))
                    .OrderBy(static f => f.Item1, ByteOrder.Instance)];
                for (int i = 1; i < slot.Fields.Length; i++)
                {
                    if (slot.Fields[i].Name.AsSpan().SequenceEqual(slot.Fields[i - 1].Name)) throw Bad(path, "it shreds one field twice");
                }
                break;
            case ListType or LargeListType:
                slot.Shape = Shape.Array;
                IArrowType element = ((NestedType)type).Fields[0].DataType;
                slot.Element = element is StructType e ? Layout(e, Join(path, "element"), root: false, Join(where, "element")) : throw Bad(path, "a shredded array's element is a group of 'value' and 'typed_value'");
                break;
            default:
                slot.Shape = Shape.Primitive;
                slot.Primitive = type switch
                {
                    BooleanType => Primitive.Boolean,
                    Int8Type => Primitive.Int8,
                    Int16Type => Primitive.Int16,
                    Int32Type => Primitive.Int32,
                    Int64Type => Primitive.Int64,
                    FloatType => Primitive.Float,
                    DoubleType => Primitive.Double,
                    Decimal128Type { Precision: <= 9 } => Primitive.Decimal4,
                    Decimal128Type { Precision: <= 18 } => Primitive.Decimal8,
                    Decimal128Type { Precision: <= 38 } => Primitive.Decimal16,
                    Decimal32Type or Decimal64Type when ArrowTypes.DecimalParameters(type) is var (precision, scale) =>
                        throw Bad(path, $"{ArrowTypes.Describe(type)} is not taken: declare it as decimal128({precision}, {scale}), whose values are stored in as few bytes"),
                    Decimal128Type or Decimal256Type => throw Bad(path, $"{Describe(type)} has more digits than a Variant decimal"),
                    Date32Type => Primitive.Date,
                    Time64Type { Unit: TimeUnit.Microsecond } => Primitive.Time,
                    TimestampType { Unit: TimeUnit.Microsecond } t => string.IsNullOrEmpty(t.Timezone) ? Primitive.TimestampNtz : Primitive.Timestamp,
                    TimestampType { Unit: TimeUnit.Nanosecond } t => string.IsNullOrEmpty(t.Timezone) ? Primitive.TimestampNtzNanos : Primitive.TimestampNanos,
                    FixedSizeBinaryType { ByteWidth: 16 } => Primitive.Uuid,
                    _ when type.TypeId is ArrowTypeId.Binary or ArrowTypeId.LargeBinary or ArrowTypeId.BinaryView => Primitive.Binary,
                    _ when type.TypeId is ArrowTypeId.String or ArrowTypeId.LargeString or ArrowTypeId.StringView => Primitive.String,
                    _ => throw Bad(path, $"{Describe(type)} is not a type Variant values are shredded as"),
                };
                break;
        }
    }

    private static string Describe(IArrowType type) => type switch
    {
        Decimal128Type d => $"decimal({d.Precision}, {d.Scale})", // a fixed-size binary too: first
        FixedSizeBinaryType f => $"fixed-size binary of {f.ByteWidth} bytes",
        TimestampType t => $"timestamp of {t.Unit}s",
        Time32Type or Time64Type => $"time of {((TimeType)type).Unit}s",
        _ => type.Name,
    };

    private static bool IsBinary(IArrowType type) => type.TypeId is ArrowTypeId.Binary or ArrowTypeId.LargeBinary or ArrowTypeId.BinaryView;

    private static string Join(string path, string name) => path.Length == 0 ? name : $"{path}.{name}";

    private static ArgumentException Bad(string path, string what) =>
        new($"The Variant layout {(path.Length == 0 ? "" : $"at '{path}' ")}is refused: {what}.");

    private sealed class ByteOrder : IComparer<byte[]>
    {
        public static readonly ByteOrder Instance = new();

        public int Compare(byte[]? x, byte[]? y) => x.AsSpan().SequenceCompareTo(y);
    }

    internal static Bound Bind(Slot slot, StructArray pair)
    {
        IArrowArray? value = slot.Value >= 0 ? pair.Fields[slot.Value] : null;
        IArrowArray? typed = slot.Typed >= 0 ? pair.Fields[slot.Typed] : null;
        return slot.Shape switch
        {
            Shape.Object => new Bound(slot, value, typed)
            {
                Fields = [.. slot.Fields.Select(f => Bind(f.Slot, (StructArray)((StructArray)typed!).Fields[((StructType)typed!.Data.DataType).GetFieldIndex(Encoding.UTF8.GetString(f.Name))]))],
            },
            Shape.Array => new Bound(slot, value, typed) { Element = Bind(slot.Element!, (StructArray)Values(typed!)) },
            _ => new Bound(slot, value, typed),
        };

        static IArrowArray Values(IArrowArray list) => list switch
        {
            ListArray l => l.Values,
            LargeListArray l => l.Values,
            _ => throw new InvalidOperationException(),
        };
    }

    // ---- rows -----------------------------------------------------------------------------------------------------

    /// <summary>Writes the value of a slot at <paramref name="row"/>; false when it is missing (neither value nor typed value).</summary>
    internal static bool Write(Bound b, int row, VariantBuilder builder, in VariantMetadata metadata)
    {
        string path = b.Slot.Where;
        bool hasValue = b.Value is { } v && !v.IsNull(row);
        bool hasTyped = b.Typed is { } t && !t.IsNull(row);
        if (!hasTyped)
        {
            if (!hasValue) return false;
            ReadOnlySpan<byte> value = Bytes(b.Value!, row);
            if (IsUnshreddedObject(b, value)) throw UnshreddedObject(path);
            builder.Value(value);
            return true;
        }
        switch (b.Slot.Shape)
        {
            case Shape.Object:
                WriteObject(b, row, hasValue, builder, metadata);
                return true;
            case Shape.Array:
                if (hasValue) throw Invalid(path, "has both a value and a shredded array");
                WriteArray(b, row, builder, metadata);
                return true;
            default:
                if (hasValue) throw Invalid(path, "has both a value and a shredded value (only an object may)");
                WritePrimitive(b.Slot.Primitive, b.Typed!, row, builder, path);
                return true;
        }
    }

    private static void WriteObject(Bound b, int row, bool hasValue, VariantBuilder builder, in VariantMetadata metadata)
    {
        string path = b.Slot.Where;
        b.Refresh(metadata);
        VariantValue.ObjectFields residual = default;
        if (hasValue)
        {
            var value = new VariantValue(metadata, Bytes(b.Value!, row));
            if (value.Kind != VariantKind.Object) throw NoObjectResidual(path, value.Kind);
            residual = value.Fields();
            bool[] shredded = b.ShreddedById;
            for (int k = 0; k < residual.Count; k++)
            {
                int id = residual.Id(k);
                if ((uint)id < (uint)shredded.Length && shredded[id]) throw ShreddedInValue(path, metadata.Name(id));
            }
        }
        int mark = builder.BeginObject();
        int[] ids = b.Ids;
        for (int f = 0; f < b.Fields.Length; f++)
        {
            Bound field = b.Fields[f];
            if (!Present(field, row)) continue; // missing: not in the object
            int id = ids[f];
            if (id < 0) throw Invalid(path, $"shreds field '{Encoding.UTF8.GetString(b.Slot.Fields[f].Name)}', which the metadata does not name");
            builder.Field(id);
            Write(field, row, builder, metadata);
        }
        if (hasValue)
        {
            for (int k = 0; k < residual.Count; k++)
            {
                builder.Field(residual.Id(k));
                builder.Value(residual.Value(k).Bytes);
            }
        }
        try
        {
            builder.EndObject(mark, metadata);
        }
        catch (InvalidOperationException e)
        {
            throw Invalid(path, $"has a value object that names a field twice ({e.Message.TrimEnd('.')})");
        }

        static bool Present(Bound b, int row) => b.Value is { } v && !v.IsNull(row) || b.Typed is { } t && !t.IsNull(row);
    }

    /// <summary>
    /// Whether a slot whose typed value is null holds an object in its value although it shreds an object: the
    /// specification requires an object's typed value (readers may skip the value column, so such a row would read one
    /// way whole and another by path).
    /// </summary>
    internal static bool IsUnshreddedObject(Bound b, ReadOnlySpan<byte> value) =>
        b.Slot.Shape == Shape.Object && !value.IsEmpty && (value[0] & 3) == ObjectBasic;

    internal static InvalidDataException UnshreddedObject(string path) =>
        Invalid(path, "holds an object in its value while its typed_value is null (an object must be shredded into typed_value)");

    /// <summary>
    /// The first field of a shredded object's value that the slot shreds, or -1: the specification forbids it (a field
    /// is in typed_value or in the value, never in both), so such a row is refused, not read one way or the other.
    /// </summary>
    internal static int ShreddedIn(Bound b, in VariantValue residual)
    {
        for (int k = 0; k < residual.Count; k++)
        {
            if (IsShredded(b.Slot.Fields, residual.FieldName(k))) return k;
        }
        return -1;
    }

    internal static InvalidDataException ShreddedInValue(string path, ReadOnlySpan<byte> name) =>
        Invalid(path, $"holds the shredded field '{Encoding.UTF8.GetString(name)}' in its value too (a shredded field must not be in the value)");

    internal static InvalidDataException NoObjectResidual(string path, VariantKind kind) =>
        Invalid(path, $"shreds fields of a value that is no object ({kind})");

    private const int ObjectBasic = 2;

    private static bool IsShredded((byte[] Name, Slot Slot)[] fields, ReadOnlySpan<byte> name)
    {
        int lo = 0, hi = fields.Length - 1;
        while (lo <= hi)
        {
            int mid = (lo + hi) >>> 1;
            int c = fields[mid].Name.AsSpan().SequenceCompareTo(name);
            if (c == 0) return true;
            if (c < 0) lo = mid + 1;
            else hi = mid - 1;
        }
        return false;
    }

    private static void WriteArray(Bound b, int row, VariantBuilder builder, in VariantMetadata metadata)
    {
        var (start, end) = b.Typed switch
        {
            ListArray l => (l.ValueOffsets[row], l.ValueOffsets[row + 1]),
            LargeListArray l => (checked((int)l.ValueOffsets[row]), checked((int)l.ValueOffsets[row + 1])),
            _ => throw new InvalidOperationException(),
        };
        int mark = builder.BeginArray();
        for (int e = start; e < end; e++)
        {
            // Writers must not leave an element missing; where one is, a value is required: Variant null.
            if (!Write(b.Element!, e, builder, metadata)) builder.Null();
        }
        builder.EndArray(mark);
    }

    private static void WritePrimitive(Primitive kind, IArrowArray typed, int row, VariantBuilder builder, string path)
    {
        switch (kind)
        {
            case Primitive.Boolean: builder.Boolean(((BooleanArray)typed).GetValue(row)!.Value); break;
            case Primitive.Int8: builder.Int8(((Int8Array)typed).Values[row]); break;
            case Primitive.Int16: builder.Int16(((Int16Array)typed).Values[row]); break;
            case Primitive.Int32: builder.Int32(((Int32Array)typed).Values[row]); break;
            case Primitive.Int64: builder.Int64(((Int64Array)typed).Values[row]); break;
            case Primitive.Float: builder.Float(((FloatArray)typed).Values[row]); break;
            case Primitive.Double: builder.Double(((DoubleArray)typed).Values[row]); break;
            case Primitive.Decimal4: builder.Decimal4((int)Unscaled(typed, row), Scale(typed)); break;
            case Primitive.Decimal8: builder.Decimal8((long)Unscaled(typed, row), Scale(typed)); break;
            case Primitive.Decimal16: builder.Decimal16(Unscaled(typed, row), Scale(typed)); break;
            case Primitive.Date: builder.Date(((Date32Array)typed).Values[row]); break;
            case Primitive.Time:
                long micros = ((Time64Array)typed).Values[row];
                if (micros is < 0 or >= 86_400_000_000) throw Invalid(path, string.Create(CultureInfo.InvariantCulture, $"holds a time of {micros} µs, outside a day"));
                builder.Time(micros);
                break;
            case Primitive.Timestamp: builder.Timestamp(((TimestampArray)typed).Values[row]); break;
            case Primitive.TimestampNtz: builder.TimestampNtz(((TimestampArray)typed).Values[row]); break;
            case Primitive.TimestampNanos: builder.TimestampNanos(((TimestampArray)typed).Values[row]); break;
            case Primitive.TimestampNtzNanos: builder.TimestampNtzNanos(((TimestampArray)typed).Values[row]); break;
            case Primitive.Binary: builder.Binary(Bytes(typed, row)); break;
            case Primitive.String: builder.String(Bytes(typed, row)); break;
            default: builder.Uuid(new Guid(((FixedSizeBinaryArray)typed).GetBytes(row), bigEndian: true)); break;
        }

        static Int128 Unscaled(IArrowArray decimals, int row) => Kaminari.Sazanami.Arrow.Compute.ArrowBytes.Unscaled((Decimal128Array)decimals, row);

        static int Scale(IArrowArray decimals) => ((Decimal128Type)decimals.Data.DataType).Scale;
    }

    /// <summary>The bytes of a binary or string array's value (any of their layouts).</summary>
    internal static ReadOnlySpan<byte> Bytes(IArrowArray array, int row) => array switch
    {
        BinaryViewArray view => view.GetBytes(row), // string views too
        LargeBinaryArray large => large.GetBytes(row), // large strings too
        BinaryArray binary => binary.GetBytes(row), // strings too
        _ => throw new InvalidOperationException($"{array.Data.DataType.Name} is not a binary."),
    };

    private static InvalidDataException Invalid(string path, string what) =>
        new($"The shredded variant {(path.Length == 0 ? "" : $"at '{path}' ")}{what}.");
}
