using System.Diagnostics.CodeAnalysis;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Geo;
using Kaminari.Sazanami.Variants;

namespace Kaminari.Sazanami.Data.Mapping;

/// <summary>The bytes of binary values of any layout (binary, large binary, binary view).</summary>
internal static class BinaryValues
{
    public static ReadOnlySpan<byte> Of(IArrowArray array, int index) => array switch
    {
        BinaryViewArray v => v.GetBytes(index),
        LargeBinaryArray l => l.GetBytes(index),
        BinaryArray b => b.GetBytes(index),
        _ => throw new InvalidCastException($"Expected binary values, got {array.GetType().Name}."),
    };

    public static bool Is(IArrowType type) => type.TypeId is ArrowTypeId.Binary or ArrowTypeId.LargeBinary or ArrowTypeId.BinaryView;
}

/// <summary>
/// A VARIANT column (<c>struct&lt;metadata, value&gt;</c> of binaries) read as <see cref="Variant"/>s pointing
/// into the batch (<see cref="BorrowedValues"/>: nothing copied or allocated per row).
/// </summary>
internal sealed class VariantAccessor : TypedColumnAccessor<Variant>
{
    private readonly int _metadataIndex, _valueIndex;
    private StructArray? _array;
    private BorrowedValues? _values;

    public VariantAccessor(Field field)
    {
        (_metadataIndex, _valueIndex) = Layout(field);
    }

    /// <summary>The positions of <c>metadata</c> and <c>value</c> in a Variant column.</summary>
    /// <exception cref="NotSupportedException">The column is not a struct of binary <c>metadata</c> and <c>value</c>.</exception>
    internal static (int Metadata, int Value) Layout(Field field)
    {
        if (field.DataType is StructType s && s.GetFieldIndex("metadata") is >= 0 and var m && s.GetFieldIndex("value") is >= 0 and var v
            && BinaryValues.Is(s.Fields[m].DataType) && BinaryValues.Is(s.Fields[v].DataType))
            return (m, v);
        throw new NotSupportedException($"Column '{field.Name}' of type {field.DataType} is not read as Variant values: a Variant column is a struct of binary 'metadata' and 'value' (shredded variants put together, as the Parquet reader gives them).");
    }

    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicFields | DynamicallyAccessedMemberTypes.PublicProperties)]
    public override Type TargetType => typeof(Variant);

    public override bool Borrows => true;

    public override void SetBatch(IArrowArray array)
    {
        _values?.End(keep: false);
        _array = (StructArray)array;
        _values = new BorrowedValues(_array.Fields[_valueIndex], _array.Fields[_metadataIndex]);
    }

    public override bool IsNull(int index) => _array!.IsNull(index);

    public override Variant GetTypedValue(int index) => new(_values!, index);

    public override void KeepValues() => _values?.End(keep: true);

    public override void Dispose()
    {
        _values?.End(keep: false);
        (_values, _array) = (null, null);
        base.Dispose();
    }
}

/// <summary>A VARIANT column read as JSON text (<see cref="Kaminari.Sazanami.Variants.VariantJson.ToJson"/>).</summary>
internal sealed class VariantJsonAccessor(Field field) : TypedColumnAccessor<string>
{
    private readonly (int Metadata, int Value) _layout = VariantAccessor.Layout(field);
    private StructArray? _array;
    private IArrowArray? _metadata, _value;

    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicFields | DynamicallyAccessedMemberTypes.PublicProperties)]
    public override Type TargetType => typeof(string);

    public override void SetBatch(IArrowArray array)
    {
        _array = (StructArray)array;
        _metadata = _array.Fields[_layout.Metadata];
        _value = _array.Fields[_layout.Value];
    }

    public override bool IsNull(int index) => _array!.IsNull(index);

    public override string GetTypedValue(int index) =>
        Kaminari.Sazanami.Variants.VariantJson.ToJson(BinaryValues.Of(_metadata!, index), BinaryValues.Of(_value!, index));
}

/// <summary>
/// A column of well-known binaries (GEOMETRY, GEOGRAPHY, or any binary column) read as <see cref="Wkb"/>s pointing
/// into the batch (<see cref="BorrowedValues"/>: nothing copied or allocated per row).
/// </summary>
internal sealed class WkbAccessor : TypedColumnAccessor<Wkb>
{
    private IArrowArray? _array;
    private BorrowedValues? _values;

    public WkbAccessor(Field field)
    {
        if (!BinaryValues.Is(field.DataType))
            throw new NotSupportedException($"Column '{field.Name}' of type {field.DataType} is not read as Wkb values: geometries are binary columns of well-known binary.");
    }

    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicFields | DynamicallyAccessedMemberTypes.PublicProperties)]
    public override Type TargetType => typeof(Wkb);

    public override bool Borrows => true;

    public override void SetBatch(IArrowArray array)
    {
        _values?.End(keep: false);
        _array = array;
        _values = new BorrowedValues(array);
    }

    public override bool IsNull(int index) => _array!.IsNull(index);

    public override Wkb GetTypedValue(int index) => new(_values!, index);

    public override void KeepValues() => _values?.End(keep: true);

    public override void Dispose()
    {
        _values?.End(keep: false);
        (_values, _array) = (null, null);
        base.Dispose();
    }
}
