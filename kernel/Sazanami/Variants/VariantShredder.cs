using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;

namespace Kaminari.Sazanami.Variants;

/// <summary>
/// Variant values shredded into a layout (the Parquet Variant shredding specification): a struct of
/// <c>metadata</c>, <c>value</c> and <c>typed_value</c> as <see cref="VariantShredding.CheckLayout"/> takes it. A value
/// goes into a primitive <c>typed_value</c> when it is of exactly that type (a decimal of that scale and no more
/// digits), into a shredded object's field groups when it is an object (the fields the layout does not shred kept in
/// <c>value</c> as an object of their own, none when none are left), into a shredded array's elements when it is an
/// array; anything else, Variant null included, into <c>value</c> as it is. <see cref="VariantShredding.Unshred"/>
/// puts back what this takes apart.
/// </summary>
public static class VariantShredder
{
    /// <summary>The values of <paramref name="variants"/> (shredded or not) in <paramref name="layout"/>.</summary>
    /// <exception cref="ArgumentException">The layout is not a Variant layout, or shreds a type the specification does not allow.</exception>
    /// <exception cref="InvalidDataException">A value does not fit a layout without a <c>value</c> where it must go, or breaks the encoding.</exception>
    public static StructArray Shred(StructArray variants, StructType layout)
    {
        ArgumentNullException.ThrowIfNull(variants);
        ArgumentNullException.ThrowIfNull(layout);
        VariantShredding.Slot top = VariantShredding.Layout(layout, "", root: true);
        using IArrowArray values = VariantShredding.UnshredValues(variants);
        IArrowArray metadata = variants.Fields[VariantShredding.Index((StructType)variants.Data.DataType, "metadata")];
        var root = (NativeStructBuilder)NativeColumnBuilder.Create(layout);
        using var residual = new VariantBuilder();
        try
        {
            Writer writer = Writer.Of(top, root, layout, "");
            int metadataChild = layout.GetFieldIndex("metadata");
            for (int row = 0; row < variants.Length; row++)
            {
                if (variants.IsNull(row))
                {
                    root.AppendNull();
                    continue;
                }
                ReadOnlySpan<byte> meta = VariantShredding.Bytes(metadata, row);
                ((IBytesBuilder)root.Children[metadataChild]).Append(meta);
                var value = new VariantValue(new VariantMetadata(meta), VariantShredding.Bytes(values, row));
                try
                {
                    writer.Write(value, residual);
                }
                catch (InvalidDataException e)
                {
                    throw new InvalidDataException($"Row {row}: {e.Message}", e);
                }
                root.EndStruct();
            }
            return (StructArray)root.ExportArray();
        }
        finally
        {
            root.Dispose();
        }
    }

    /// <summary>The builders of one value / typed value group, and how its values go in.</summary>
    private sealed class Writer
    {
        private NativeColumnBuilder? _value, _typed;
        private VariantShredding.Slot _slot = null!;
        private (byte[] Name, Writer Writer, NativeStructBuilder Group)[] _fields = [];
        private Writer? _element;
        private NativeStructBuilder? _elementGroup;
        private IArrowType? _typedType;
        private string _path = "";

        public static Writer Of(VariantShredding.Slot slot, NativeStructBuilder group, StructType type, string path)
        {
            var w = new Writer { _slot = slot, _path = path };
            if (slot.Value >= 0) w._value = group.Children[slot.Value];
            if (slot.Typed >= 0)
            {
                w._typed = group.Children[slot.Typed];
                w._typedType = type.Fields[slot.Typed].DataType;
                switch (slot.Shape)
                {
                    case VariantShredding.Shape.Object:
                        var typed = (NativeStructBuilder)w._typed;
                        var objectType = (StructType)w._typedType;
                        w._fields = [.. slot.Fields.Select(f =>
                        {
                            int at = objectType.GetFieldIndex(Encoding.UTF8.GetString(f.Name));
                            var group = (NativeStructBuilder)typed.Children[at];
                            return (f.Name, Of(f.Slot, group, (StructType)objectType.Fields[at].DataType, $"{path}.{Encoding.UTF8.GetString(f.Name)}"), group);
                        })];
                        break;
                    case VariantShredding.Shape.Array:
                        var values = w._typed switch
                        {
                            NativeListBuilder l => l.Values,
                            NativeLargeListBuilder l => l.Values,
                            _ => throw new InvalidOperationException(),
                        };
                        w._elementGroup = (NativeStructBuilder)values;
                        w._element = Of(slot.Element!, w._elementGroup, (StructType)((NestedType)w._typedType).Fields[0].DataType, path + ".element");
                        break;
                }
            }
            return w;
        }

        /// <summary>Writes a missing value: neither value nor typed value (an object's field the value lacks).</summary>
        public void Missing()
        {
            _value?.AppendNull();
            _typed?.AppendNull();
        }

        public void Write(in VariantValue v, VariantBuilder residual)
        {
            switch (_slot.Shape)
            {
                case VariantShredding.Shape.Object when v.Kind == VariantKind.Object:
                    WriteObject(v, residual);
                    return;
                case VariantShredding.Shape.Array when v.Kind == VariantKind.Array:
                    for (int i = 0; i < v.Count; i++)
                    {
                        _element!.Write(v[i], residual);
                        _elementGroup!.EndStruct();
                    }
                    EndList(_typed!);
                    _value?.AppendNull();
                    return;
                case VariantShredding.Shape.Primitive when Fits(v):
                    AppendTyped(v);
                    _value?.AppendNull();
                    return;
            }
            AsValue(v.Bytes);
            _typed?.AppendNull();
        }

        private void WriteObject(in VariantValue v, VariantBuilder residual)
        {
            foreach (var (name, writer, group) in _fields)
            {
                if (v.TryGetField(name, out VariantValue field)) writer.Write(field, residual);
                else writer.Missing();
                group.EndStruct();
            }
            ((NativeStructBuilder)_typed!).EndStruct();
            // The fields not shredded: an object of their own in value, none when none are left.
            residual.Clear();
            int mark = residual.BeginObject();
            int kept = 0;
            for (int i = 0; i < v.Count; i++)
            {
                if (Shredded(v.FieldName(i))) continue;
                residual.Field(v.FieldId(i));
                residual.Value(v.FieldValue(i).Bytes);
                kept++;
            }
            residual.EndObject(mark, v.Metadata);
            if (kept > 0) AsValue(residual.Written);
            else _value?.AppendNull();
        }

        private bool Shredded(ReadOnlySpan<byte> name)
        {
            foreach (var (n, _, _) in _fields)
            {
                if (name.SequenceEqual(n)) return true;
            }
            return false;
        }

        private void AsValue(ReadOnlySpan<byte> bytes)
        {
            if (_value is null)
                throw new InvalidDataException($"The variant {(_path.Length == 0 ? "" : $"at '{_path}' ")}holds a value its layout has no 'value' for.");
            ((IBytesBuilder)_value).Append(bytes);
        }

        private static void EndList(NativeColumnBuilder list)
        {
            if (list is NativeListBuilder l) l.EndList();
            else ((NativeLargeListBuilder)list).EndList();
        }

        /// <summary>Whether a value is of exactly the typed value's type.</summary>
        private bool Fits(in VariantValue v) => (_slot.Primitive, v.Kind) switch
        {
            (VariantShredding.Primitive.Boolean, VariantKind.Boolean) => true,
            (VariantShredding.Primitive.Int8, VariantKind.Int8) or (VariantShredding.Primitive.Int16, VariantKind.Int16)
                or (VariantShredding.Primitive.Int32, VariantKind.Int32) or (VariantShredding.Primitive.Int64, VariantKind.Int64) => true,
            (VariantShredding.Primitive.Float, VariantKind.Float) or (VariantShredding.Primitive.Double, VariantKind.Double) => true,
            (VariantShredding.Primitive.Decimal4 or VariantShredding.Primitive.Decimal8 or VariantShredding.Primitive.Decimal16,
                VariantKind.Decimal4 or VariantKind.Decimal8 or VariantKind.Decimal16) => FitsDecimal(v),
            (VariantShredding.Primitive.Date, VariantKind.Date) or (VariantShredding.Primitive.Time, VariantKind.Time) => true,
            (VariantShredding.Primitive.Timestamp, VariantKind.Timestamp) or (VariantShredding.Primitive.TimestampNtz, VariantKind.TimestampNtz)
                or (VariantShredding.Primitive.TimestampNanos, VariantKind.TimestampNanos)
                or (VariantShredding.Primitive.TimestampNtzNanos, VariantKind.TimestampNtzNanos) => true,
            (VariantShredding.Primitive.Binary, VariantKind.Binary) or (VariantShredding.Primitive.String, VariantKind.String) => true,
            (VariantShredding.Primitive.Uuid, VariantKind.Uuid) => true,
            _ => false,
        };

        private bool FitsDecimal(in VariantValue v)
        {
            var type = (Decimal128Type)_typedType!;
            Int128 unscaled = v.GetDecimal(out int scale);
            if (scale != type.Scale) return false;
            Int128 limit = 1;
            for (int i = 0; i < type.Precision; i++) limit *= 10;
            return Int128.Abs(unscaled) < limit;
        }

        private void AppendTyped(in VariantValue v)
        {
            switch (_slot.Primitive)
            {
                case VariantShredding.Primitive.Boolean: ((NativeBooleanBuilder)_typed!).Append(v.GetBoolean()); break;
                case VariantShredding.Primitive.Int8: ((NativeFixedWidthBuilder<sbyte>)_typed!).Append((sbyte)v.GetInt64()); break;
                case VariantShredding.Primitive.Int16: ((NativeFixedWidthBuilder<short>)_typed!).Append((short)v.GetInt64()); break;
                case VariantShredding.Primitive.Int32: ((NativeFixedWidthBuilder<int>)_typed!).Append((int)v.GetInt64()); break;
                case VariantShredding.Primitive.Int64: ((NativeFixedWidthBuilder<long>)_typed!).Append(v.GetInt64()); break;
                case VariantShredding.Primitive.Float: ((NativeFixedWidthBuilder<float>)_typed!).Append(v.GetFloat()); break;
                case VariantShredding.Primitive.Double: ((NativeFixedWidthBuilder<double>)_typed!).Append(v.GetDouble()); break;
                case VariantShredding.Primitive.Decimal4 or VariantShredding.Primitive.Decimal8 or VariantShredding.Primitive.Decimal16:
                    ((NativeFixedWidthBuilder<Int128>)_typed!).Append(v.GetDecimal(out _));
                    break;
                case VariantShredding.Primitive.Date: ((NativeFixedWidthBuilder<int>)_typed!).Append(v.GetDate()); break;
                case VariantShredding.Primitive.Time or VariantShredding.Primitive.Timestamp or VariantShredding.Primitive.TimestampNtz
                    or VariantShredding.Primitive.TimestampNanos or VariantShredding.Primitive.TimestampNtzNanos:
                    ((NativeFixedWidthBuilder<long>)_typed!).Append(v.GetTemporal());
                    break;
                case VariantShredding.Primitive.Binary or VariantShredding.Primitive.String: ((IBytesBuilder)_typed!).Append(v.GetBytes()); break;
                default:
                    Span<byte> uuid = stackalloc byte[16];
                    v.GetUuid().TryWriteBytes(uuid, bigEndian: true, out _);
                    ((NativeFixedSizeBinaryBuilder)_typed!).Append(uuid);
                    break;
            }
        }
    }
}
