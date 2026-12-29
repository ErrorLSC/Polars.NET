using System.Numerics;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Arrow.TypeSystem;

namespace Kaminari.Sazanami.Arrow.Compute;

/// <summary>
/// A conversion of arrays of one Arrow type into another, compiled by <see cref="ArrowWidening"/> once per pair of
/// types and applied to every array. The result lives in native memory of its own (as the arrays of
/// <see cref="NativeBatchExport"/>); parts that do not change (struct fields, a dictionary's values, buffers kept as
/// they are) are shared with the source when its memory is a native batch's, else copied. The source must stay alive
/// while it is converted; the caller disposes it afterwards.
/// </summary>
internal abstract unsafe class ArrowConversion(IArrowType target)
{
    /// <summary>The type of the arrays made.</summary>
    public IArrowType Target { get; } = target;

    /// <summary>Whether arrays come out as they went in.</summary>
    public virtual bool IsIdentity => false;

    /// <summary>The array converted; <paramref name="source"/> itself when nothing changes (<see cref="IsIdentity"/>).</summary>
    /// <exception cref="OverflowException">A value is beyond the target's range (a timestamp into a finer unit).</exception>
    public IArrowArray Convert(IArrowArray source)
    {
        ArgumentNullException.ThrowIfNull(source);
        if (IsIdentity) return source;
        var export = new NativeBatchExport();
        try
        {
            return export.ImportArray(Build(export, source.Data), Target);
        }
        catch
        {
            export.FreeAll();
            throw;
        }
    }

    /// <summary>
    /// The array in the target type, <paramref name="source"/> staying the caller's: where nothing is converted (<see cref="IsIdentity"/>: at most
    /// what the type is called) the same memory, which the one or the other is then to let go of; else memory of its own.
    /// </summary>
    public IArrowArray Retype(IArrowArray source) => IsIdentity
        ? ArrowArrayFactory.BuildArray(new ArrayData(Target, source.Length, source.NullCount, source.Offset, source.Data.Buffers))
        : Convert(source);

    /// <summary>The converted array of <paramref name="source"/> (its offset and length) in the export's memory.</summary>
    internal abstract NativeCArray* Build(NativeBatchExport export, ArrayData source);

    // ---- shared helpers -------------------------------------------------------------------------------------------

    /// <summary>The source as it is: its buffers shared with it (or copied), its offset kept.</summary>
    internal static NativeCArray* Share(NativeBatchExport export, ArrayData data)
    {
        var pointers = new nint[data.Buffers.Length];
        for (int b = 0; b < pointers.Length; b++)
        {
            ArrowBuffer buffer = data.Buffers[b];
            if (buffer.IsEmpty || export.TryShare(buffer, out pointers[b])) continue;
            byte* copy = (byte*)export.AllocateUninitialized(buffer.Length);
            buffer.Span.CopyTo(new Span<byte>(copy, buffer.Length));
            pointers[b] = (nint)copy;
        }
        var children = new nint[data.Children?.Length ?? 0];
        for (int c = 0; c < children.Length; c++) children[c] = (nint)Share(export, data.Children![c]);
        NativeCArray* dictionary = data.Dictionary is null ? null : Share(export, data.Dictionary);
        NativeCArray* array = export.NewArray(data.Length, NullCount(data), pointers, children, dictionary);
        array->Offset = data.Offset;
        return array;
    }

    /// <summary>The source's validity from bit 0 (null when every slot is valid), and its null count.</summary>
    internal static (nint Bits, long Nulls) Validity(NativeBatchExport export, ArrayData data)
    {
        int nulls = NullCount(data);
        if (nulls == 0) return (0, 0);
        long bytes = Masks.Words(data.Length) * 8L;
        byte* bits = (byte*)export.AllocateUninitialized(bytes);
        ((ulong*)bits)[bytes / 8 - 1] = 0; // the bits past the last row clear (the copy leaves them as they are)
        Bits.Copy(data.Buffers[0].Span, data.Offset, new Span<byte>(bits, (int)bytes), 0, data.Length);
        return ((nint)bits, nulls);
    }

    /// <summary>The null slots of an array (counted when not known).</summary>
    internal static int NullCount(ArrayData data)
    {
        if (data.DataType is NullType) return data.Length;
        if (data.Buffers.Length == 0 || data.Buffers[0].IsEmpty) return 0;
        if (data.NullCount >= 0) return data.NullCount;
        return data.Length - (int)Bits.Count(data.Buffers[0].Span, data.Offset, data.Length);
    }

    /// <summary>Whether slot <paramref name="index"/> of the source is valid.</summary>
    internal static bool IsValid(ArrayData data, int index) =>
        data.Buffers.Length == 0 || data.Buffers[0].IsEmpty || Bits.Get(data.Buffers[0].Span, data.Offset + index);

    /// <summary>The source's values as <typeparamref name="T"/>, from its offset.</summary>
    internal static ReadOnlySpan<T> Values<T>(ArrayData data) where T : unmanaged =>
        MemoryMarshal.Cast<byte, T>(data.Buffers[1].Span).Slice(data.Offset, data.Length);
}

/// <summary>Arrays as they are.</summary>
internal sealed unsafe class IdentityConversion(IArrowType target) : ArrowConversion(target)
{
    public override bool IsIdentity => true;

    internal override NativeCArray* Build(NativeBatchExport export, ArrayData source) => Share(export, source);
}

/// <summary>Arrays of nulls of the target type, as long as the source (a field the source lacks, the null type).</summary>
internal sealed unsafe class NullsConversion(IArrowType target) : ArrowConversion(target)
{
    internal override NativeCArray* Build(NativeBatchExport export, ArrayData source) => NullArrays.Build(export, Target, source.Length);
}

/// <summary>Arrays repeating one value, as long as the source (a field the source lacks that has a default).</summary>
internal sealed unsafe class ConstantConversion(ArrowScalar value) : ArrowConversion(value.Type)
{
    /// <summary>The value repeated.</summary>
    public ArrowScalar Value { get; } = value;

    /// <summary><paramref name="length"/> rows of the value.</summary>
    public IArrowArray Of(int length) => ConstantArrays.Of(Value, length);

    internal override NativeCArray* Build(NativeBatchExport export, ArrayData source) => ConstantArrays.Build(export, Value, source.Length);
}

/// <summary>Numbers into numbers (integers, floats): each value converted as the CLR converts it.</summary>
internal static class NumericConversion
{
    public static ArrowConversion Create(IArrowType from, IArrowType to) => from switch
    {
        Int8Type => To<sbyte>(to),
        UInt8Type => To<byte>(to),
        Int16Type => To<short>(to),
        UInt16Type => To<ushort>(to),
        Int32Type => To<int>(to),
        UInt32Type => To<uint>(to),
        Int64Type => To<long>(to),
        UInt64Type => To<ulong>(to),
        HalfFloatType => To<Half>(to),
        FloatType => To<float>(to),
        DoubleType => To<double>(to),
        _ => throw new NotSupportedException(from.Name),
    };

    private static ArrowConversion To<TFrom>(IArrowType to) where TFrom : unmanaged, INumberBase<TFrom> => to switch
    {
        Int8Type => new NumericConversion<TFrom, sbyte>(to),
        UInt8Type => new NumericConversion<TFrom, byte>(to),
        Int16Type => new NumericConversion<TFrom, short>(to),
        UInt16Type => new NumericConversion<TFrom, ushort>(to),
        Int32Type => new NumericConversion<TFrom, int>(to),
        UInt32Type => new NumericConversion<TFrom, uint>(to),
        Int64Type => new NumericConversion<TFrom, long>(to),
        UInt64Type => new NumericConversion<TFrom, ulong>(to),
        HalfFloatType => new NumericConversion<TFrom, Half>(to),
        FloatType => new NumericConversion<TFrom, float>(to),
        DoubleType => new NumericConversion<TFrom, double>(to),
        _ => throw new NotSupportedException(to.Name),
    };
}

internal sealed unsafe class NumericConversion<TFrom, TTo>(IArrowType target) : ArrowConversion(target)
    where TFrom : unmanaged, INumberBase<TFrom>
    where TTo : unmanaged, INumberBase<TTo>
{
    internal override NativeCArray* Build(NativeBatchExport export, ArrayData source)
    {
        var (validity, nulls) = Validity(export, source);
        var values = (TTo*)export.AllocateUninitialized((long)source.Length * sizeof(TTo));
        NumericKernels.Convert(Values<TFrom>(source), new Span<TTo>(values, source.Length));
        return export.NewArray(source.Length, nulls, [validity, (nint)values], []);
    }
}

/// <summary>An integer beyond the range of the type it is converted into.</summary>
/// <param name="value">The value, as text.</param>
/// <param name="target">The type.</param>
/// <param name="path">Where it is, from the root (<c>s.b</c>, <c>l[]</c>).</param>
/// <param name="index">Its place in the array converted.</param>
internal sealed class IntegerRangeException(string value, IArrowType target, string path, int index)
    : OverflowException($"'{path}' holds {value}, beyond the range of {ArrowTypes.Describe(target)}.")
{
    /// <summary>The value, as text.</summary>
    public string Value => value;

    /// <summary>Where it is, from the root (<c>s.b</c>, <c>l[]</c>).</summary>
    public string Path => path;

    /// <summary>Its place in the array converted.</summary>
    public int Index => index;
}

/// <summary>Integers into integers that may not hold them: a value beyond the target's range fails the conversion, null slots aside.</summary>
internal static class CheckedConversion
{
    public static ArrowConversion Create(IArrowType from, IArrowType to, string path) => from switch
    {
        Int8Type => new CheckedConversion<sbyte>(from, (IntegerType)to, path),
        UInt8Type => new CheckedConversion<byte>(from, (IntegerType)to, path),
        Int16Type => new CheckedConversion<short>(from, (IntegerType)to, path),
        UInt16Type => new CheckedConversion<ushort>(from, (IntegerType)to, path),
        Int32Type => new CheckedConversion<int>(from, (IntegerType)to, path),
        UInt32Type => new CheckedConversion<uint>(from, (IntegerType)to, path),
        Int64Type => new CheckedConversion<long>(from, (IntegerType)to, path),
        UInt64Type => new CheckedConversion<ulong>(from, (IntegerType)to, path),
        _ => throw new NotSupportedException(from.Name),
    };
}

/// <summary>The bounds of all slots first; only where one is outside the range is a value looked for that is (what null slots hold is none).</summary>
internal sealed unsafe class CheckedConversion<TFrom>(IArrowType from, IntegerType target, string path) : ArrowConversion(target)
    where TFrom : unmanaged, IBinaryInteger<TFrom>
{
    // The part of the target's range that the source has.
    private readonly TFrom _least = TFrom.CreateSaturating(ArrowWidening.Range(target).Least);
    private readonly TFrom _greatest = TFrom.CreateSaturating(ArrowWidening.Range(target).Greatest);
    private readonly ArrowConversion _values = NumericConversion.Create(from, target);

    internal override NativeCArray* Build(NativeBatchExport export, ArrayData source)
    {
        if (source.Length > 0)
        {
            ReadOnlySpan<TFrom> values = Values<TFrom>(source);
            MinMax.Integers(values, out TFrom min, out TFrom max);
            if (min < _least || max > _greatest)
            {
                for (int i = 0; i < values.Length; i++)
                {
                    if ((values[i] < _least || values[i] > _greatest) && IsValid(source, i))
                        throw new IntegerRangeException(values[i].ToString(null, System.Globalization.CultureInfo.InvariantCulture), Target, path, i);
                }
            }
        }
        return _values.Build(export, source);
    }
}

/// <summary>
/// Integers of a time unit into another (dates into timestamps too): multiplied (failing beyond the target's range,
/// null slots aside) or divided rounding down.
/// </summary>
internal sealed unsafe class ScaleConversion(IArrowType target, int sourceWidth, int targetWidth, long multiply, long divide) : ArrowConversion(target)
{
    internal override NativeCArray* Build(NativeBatchExport export, ArrayData source)
    {
        var (validity, nulls) = Validity(export, source);
        int length = source.Length;
        void* values = export.AllocateUninitialized((long)length * targetWidth);
        ReadOnlySpan<int> narrow = sourceWidth == 4 ? Values<int>(source) : default;
        ReadOnlySpan<long> wide = sourceWidth == 8 ? Values<long>(source) : default;
        for (int i = 0; i < length; i++)
        {
            long value = sourceWidth == 4 ? narrow[i] : wide[i];
            long result;
            if (multiply != 1)
            {
                long high = Math.BigMul(value, multiply, out long low);
                if (high != low >> 63)
                {
                    if (IsValid(source, i))
                        throw new OverflowException($"{value} is beyond the range of {ArrowTypes.Describe(Target)}.");
                    low = 0;
                }
                result = low;
            }
            else
            {
                result = Math.DivRem(value, divide, out long remainder);
                if (remainder < 0) result--;
            }
            if (targetWidth == 4) ((int*)values)[i] = (int)result;
            else ((long*)values)[i] = result;
        }
        return export.NewArray(length, nulls, [validity, (nint)values], []);
    }
}

/// <summary>Integers and decimals into decimals (32 to 256 bits) of no smaller scale and no fewer integer digits.</summary>
internal sealed unsafe class DecimalConversion : ArrowConversion
{
    private readonly IArrowType _source;
    private readonly int _shift;

    public DecimalConversion(IArrowType source, IArrowType target) : base(target)
    {
        _source = source;
        int sourceScale = source is IntegerType ? 0 : ArrowTypes.DecimalParameters(source).Scale;
        _shift = ArrowTypes.DecimalParameters(target).Scale - sourceScale;
    }

    internal override NativeCArray* Build(NativeBatchExport export, ArrayData source)
    {
        var (validity, nulls) = Validity(export, source);
        int length = source.Length;
        if (Target is Decimal256Type)
        {
            var wide = (byte*)export.AllocateUninitialized(length * 32L);
            BigInteger wideFactor = BigInteger.Pow(10, _shift);
            for (int i = 0; i < length; i++)
                Decimals.Write256(IsValid(source, i) ? Decimals.ReadBig(_source, source, i) * wideFactor : BigInteger.Zero, new Span<byte>(wide + 32L * i, 32));
            return export.NewArray(length, nulls, [validity, (nint)wide], []);
        }

        Int128 factor = Decimals.Pow10(_shift);
        int width = Target switch { Decimal32Type => 4, Decimal64Type => 8, _ => 16 };
        void* values = export.AllocateUninitialized(length * (long)width);
        for (int i = 0; i < length; i++)
        {
            // Null slots hold anything: zero, never an overflow.
            Int128 value = IsValid(source, i) ? checked(Decimals.Read(_source, source, i) * factor) : 0;
            switch (width)
            {
                case 4: ((int*)values)[i] = checked((int)value); break;
                case 8: ((long*)values)[i] = checked((long)value); break;
                default: ((Int128*)values)[i] = value; break;
            }
        }
        return export.NewArray(length, nulls, [validity, (nint)values], []);
    }
}

/// <summary>Decimals into floats: the nearest float (exact for integers the float holds).</summary>
internal sealed unsafe class DecimalToFloatConversion(IArrowType source, IArrowType target) : ArrowConversion(target)
{
    private readonly int _scale = ArrowTypes.DecimalParameters(source).Scale;

    internal override NativeCArray* Build(NativeBatchExport export, ArrayData data)
    {
        var (validity, nulls) = Validity(export, data);
        int length = data.Length, width = Target switch { HalfFloatType => 2, FloatType => 4, _ => 8 };
        var values = (byte*)export.AllocateUninitialized((long)length * width);
        for (int i = 0; i < length; i++)
        {
            BigInteger unscaled = Decimals.ReadBig(source, data, i);
            switch (width)
            {
                case 2: ((Half*)values)[i] = Nearest<Half>(unscaled, _scale, 11, 4); break;
                case 4: ((float*)values)[i] = Nearest<float>(unscaled, _scale, 24, 10); break;
                default: ((double*)values)[i] = Nearest<double>(unscaled, _scale, 53, 22); break;
            }
        }
        return export.NewArray(length, nulls, [validity, (nint)values], []);

        // Rounded once, to the type itself: operands it holds exactly (integers of `bits` bits, powers of ten up to
        // `powers`) by one division; else through the decimal text.
        static T Nearest<T>(BigInteger unscaled, int scale, int bits, int powers) where T : IBinaryFloatingPointIeee754<T> =>
            scale >= 0 && scale <= powers && BigInteger.Abs(unscaled) <= BigInteger.One << bits
                ? T.CreateTruncating((long)unscaled) / T.CreateTruncating(Kernels.PowersOfTen.Int128s[scale])
                : T.Parse($"{unscaled}e{-scale}", System.Globalization.CultureInfo.InvariantCulture);
    }
}

/// <summary>Structs into structs: the target's fields by name from the source's (converted), missing ones null.</summary>
internal sealed unsafe class StructConversion(IArrowType target, (int Source, ArrowConversion Conversion)[] fields) : ArrowConversion(target)
{
    internal override NativeCArray* Build(NativeBatchExport export, ArrayData source)
    {
        var (validity, nulls) = Validity(export, source);
        var children = new nint[fields.Length];
        for (int i = 0; i < fields.Length; i++)
        {
            var (from, conversion) = fields[i];
            // A field the source lacks: nulls or its default, as long as the struct.
            children[i] = from < 0
                ? (nint)conversion.Build(export, source)
                : (nint)conversion.Build(export, source.Children[from].Slice(source.Offset, source.Length));
        }
        return export.NewArray(source.Length, nulls, [validity], children);
    }
}

/// <summary>
/// Lists of any layout (list, large list, list view, large list view; maps as lists of entries) into lists of any
/// layout, their elements converted. A view's elements are gathered row by row into a list (views may overlap or come
/// out of order); between layouts of one kind the elements are converted as a slice.
/// </summary>
internal sealed unsafe class ListConversion(IArrowType target, ArrowConversion elements) : ArrowConversion(target)
{
    internal override NativeCArray* Build(NativeBatchExport export, ArrayData source)
    {
        var (validity, nulls) = Validity(export, source);
        int length = source.Length;
        bool sourceView = source.DataType is ListViewType or LargeListViewType;
        bool sourceLarge = source.DataType is LargeListType or LargeListViewType;
        bool targetView = Target is ListViewType or LargeListViewType;
        bool targetLarge = Target is LargeListType or LargeListViewType;
        int width = targetLarge ? 8 : 4;
        // Offsets (length + 1 of them, or one per row for a view) and a view's sizes, in the target's width.
        var offsets = (byte*)export.AllocateUninitialized((length + 1L) * width);
        byte* sizes = targetView ? (byte*)export.AllocateUninitialized(Math.Max(1, length) * (long)width) : null;
        IntegerType width64 = sourceLarge ? Int64Type.Default : Int32Type.Default;
        var offsetsOf = new Slots(source, 1, width64);
        Slots counts = sourceView ? new Slots(source, 2, width64) : default;
        ArrayData child;
        if (!sourceView)
        {
            long first = offsetsOf[0];
            for (int i = 0; i < length; i++)
            {
                long start = offsetsOf[i], end = offsetsOf[i + 1];
                Put(offsets, targetLarge, i, start - first);
                if (targetView) Put(sizes, targetLarge, i, end - start);
            }
            long last = offsetsOf[length];
            if (!targetView) Put(offsets, targetLarge, length, last - first);
            child = source.Children[0].Slice(checked((int)first), checked((int)(last - first)));
        }
        else if (targetView)
        {
            // Views into views: the same rows over the whole child (a null row's offset and size are not looked at).
            for (int i = 0; i < length; i++)
            {
                bool valid = offsetsOf.IsValid(i);
                Put(offsets, targetLarge, i, valid ? offsetsOf[i] : 0);
                Put(sizes, targetLarge, i, valid ? counts[i] : 0);
            }
            child = source.Children[0];
        }
        else
        {
            // Views into a list: each row's elements gathered after the previous row's.
            long total = 0;
            for (int i = 0; i < length; i++)
            {
                Put(offsets, targetLarge, i, total);
                if (offsetsOf.IsValid(i)) total += counts[i];
            }
            Put(offsets, targetLarge, length, total);
            using var rows = new Buffers.NativeArray<int>(checked((int)total));
            for (int i = 0, at = 0; i < length; i++)
            {
                if (!offsetsOf.IsValid(i)) continue;
                long start = offsetsOf[i], size = counts[i];
                for (long k = 0; k < size; k++) rows[at++] = checked((int)(start + k));
            }
            IArrowArray gathered = ArrowTake.Take(ArrowArrayFactory.BuildArray(source.Children[0]), rows.AsSpan(0, (int)total));
            export.Hold(gathered);
            child = gathered.Data;
        }
        NativeCArray* converted = elements.Build(export, child);
        return targetView
            ? export.NewArray(length, nulls, [validity, (nint)offsets, (nint)sizes], [(nint)converted])
            : export.NewArray(length, nulls, [validity, (nint)offsets], [(nint)converted]);

        // A 32-bit target refuses elements past int.MaxValue.
        static void Put(byte* buffer, bool large, int i, long value)
        {
            if (large) ((long*)buffer)[i] = value;
            else ((int*)buffer)[i] = value <= int.MaxValue ? (int)value : throw new OverflowException("A list column holds more than 2^31 elements in one batch.");
        }
    }
}

/// <summary>Fixed-size lists into fixed-size lists of converted elements.</summary>
internal sealed unsafe class FixedSizeListConversion(FixedSizeListType target, ArrowConversion elements) : ArrowConversion(target)
{
    internal override NativeCArray* Build(NativeBatchExport export, ArrayData source)
    {
        var (validity, nulls) = Validity(export, source);
        int size = target.ListSize;
        NativeCArray* child = elements.Build(export, source.Children[0].Slice(source.Offset * size, source.Length * size));
        return export.NewArray(source.Length, nulls, [validity], [(nint)child]);
    }
}

/// <summary>A dictionary into its values' type (converted by <c>values</c>): each row's value, taken from the dictionary.</summary>
internal sealed unsafe class DictionaryDecodeConversion(IArrowType target, ArrowConversion values) : ArrowConversion(target)
{
    internal override NativeCArray* Build(NativeBatchExport export, ArrayData source)
    {
        var indexType = (IntegerType)((DictionaryType)source.DataType).IndexType;
        int entries = source.Dictionary!.Length;
        using var rows = new Buffers.NativeArray<int>(Math.Max(1, source.Length));
        var slots = new Slots(source, 1, indexType);
        for (int i = 0; i < source.Length; i++)
        {
            if (!slots.IsValid(i))
            {
                rows[i] = ArrowTake.NullRow;
                continue;
            }
            long index = slots[i];
            rows[i] = (ulong)index < (ulong)entries ? (int)index : throw new InvalidDataException($"Dictionary index {index} is past its {entries} entries.");
        }
        IArrowArray taken = ArrowTake.Take(ArrowArrayFactory.BuildArray(source.Dictionary), rows.AsSpan(0, source.Length));
        export.Hold(taken);
        return values.Build(export, taken.Data);
    }
}

/// <summary>
/// The slots of an array read row by row without going back to its buffers each time: whether a row is valid, and an
/// integer of a fixed-width buffer (offsets, sizes, dictionary indices) at the row.
/// </summary>
internal readonly ref struct Slots
{
    private readonly ReadOnlySpan<byte> _valid;
    private readonly ReadOnlySpan<byte> _values;
    private readonly int _offset;
    private readonly int _width;
    private readonly bool _signed;

    /// <param name="data">The array.</param>
    /// <param name="buffer">The buffer of integers (1: offsets or indices, 2: a view's sizes).</param>
    /// <param name="type">Their type.</param>
    public Slots(ArrayData data, int buffer, IntegerType type)
    {
        _valid = data.Buffers.Length == 0 || data.Buffers[0].IsEmpty ? default : data.Buffers[0].Span;
        _values = data.Buffers[buffer].Span;
        _offset = data.Offset;
        _width = type.BitWidth / 8;
        _signed = type.IsSigned;
    }

    public bool IsValid(int i) => _valid.IsEmpty || (_valid[(_offset + i) >> 3] >> ((_offset + i) & 7) & 1) != 0;

    public long this[int i]
    {
        get
        {
            int at = (_offset + i) * _width;
            return (_width, _signed) switch
            {
                (1, true) => (sbyte)_values[at],
                (1, false) => _values[at],
                (2, true) => System.Buffers.Binary.BinaryPrimitives.ReadInt16LittleEndian(_values[at..]),
                (2, false) => System.Buffers.Binary.BinaryPrimitives.ReadUInt16LittleEndian(_values[at..]),
                (4, true) => System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(_values[at..]),
                (4, false) => System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(_values[at..]),
                (_, true) => System.Buffers.Binary.BinaryPrimitives.ReadInt64LittleEndian(_values[at..]),
                _ => checked((long)System.Buffers.Binary.BinaryPrimitives.ReadUInt64LittleEndian(_values[at..])),
            };
        }
    }
}

/// <summary>A dictionary's indices read as numbers.</summary>
internal static class DictionaryIndices
{
    /// <summary>The index of row <paramref name="i"/> (from the array's offset).</summary>
    public static long Read(ArrayData data, IntegerType type, int i) => type.BitWidth switch
    {
        8 => type.IsSigned ? Values<sbyte>(data)[i] : Values<byte>(data)[i],
        16 => type.IsSigned ? Values<short>(data)[i] : Values<ushort>(data)[i],
        32 => type.IsSigned ? Values<int>(data)[i] : Values<uint>(data)[i],
        _ => type.IsSigned ? Values<long>(data)[i] : checked((long)Values<ulong>(data)[i]),
    };

    private static ReadOnlySpan<T> Values<T>(ArrayData data) where T : unmanaged => data.Buffers[1].Span.CastTo<T>().Slice(data.Offset, data.Length);
}

/// <summary>
/// A dictionary into one with wider indices (or the same) and its values converted: the indices widened, the
/// dictionary converted (shared with the source when its values stay as they are).
/// </summary>
internal sealed unsafe class DictionaryIndexConversion(DictionaryType target, ArrowConversion values) : ArrowConversion(target)
{
    internal override NativeCArray* Build(NativeBatchExport export, ArrayData source)
    {
        var (validity, nulls) = Validity(export, source);
        var from = (IntegerType)((DictionaryType)source.DataType).IndexType;
        int width = ((IntegerType)target.IndexType).BitWidth / 8;
        var indices = (byte*)export.AllocateUninitialized(Math.Max(1, source.Length) * (long)width);
        var slots = new Slots(source, 1, from);
        for (int i = 0; i < source.Length; i++)
        {
            long index = slots.IsValid(i) ? slots[i] : 0;
            switch (width)
            {
                case 1: ((sbyte*)indices)[i] = (sbyte)index; break;
                case 2: ((short*)indices)[i] = (short)index; break;
                case 4: ((int*)indices)[i] = (int)index; break;
                default: ((long*)indices)[i] = index; break;
            }
        }
        NativeCArray* dictionary = values.Build(export, source.Dictionary!);
        return export.NewArray(source.Length, nulls, [validity, (nint)indices], [], dictionary);
    }
}

/// <summary>
/// Values into a dictionary of them (converted by <c>values</c>): the values themselves, indexed in order (0, 1,
/// 2, …); the index type must reach the batch's length.
/// </summary>
internal sealed unsafe class DictionaryEncodeConversion(DictionaryType target, ArrowConversion values) : ArrowConversion(target)
{
    internal override NativeCArray* Build(NativeBatchExport export, ArrayData source)
    {
        var index = (IntegerType)target.IndexType;
        int width = index.BitWidth / 8;
        long most = width switch { 1 => index.IsSigned ? sbyte.MaxValue : byte.MaxValue, 2 => index.IsSigned ? short.MaxValue : ushort.MaxValue, _ => int.MaxValue };
        if (source.Length - 1 > most)
            throw new OverflowException($"{source.Length} values cannot be indexed by the dictionary's {index.Name} indices.");
        var (validity, nulls) = Validity(export, source);
        var indices = (byte*)export.AllocateUninitialized(Math.Max(1, source.Length) * (long)width);
        for (int i = 0; i < source.Length; i++)
        {
            switch (width)
            {
                case 1: indices[i] = (byte)i; break;
                case 2: ((short*)indices)[i] = (short)i; break;
                case 4: ((int*)indices)[i] = i; break;
                default: ((long*)indices)[i] = i; break;
            }
        }
        NativeCArray* dictionary = values.Build(export, source);
        return export.NewArray(source.Length, nulls, [validity, (nint)indices], [], dictionary);
    }
}

/// <summary>
/// Strings (binaries) from one layout into another (plain, large, view): between plain and large the offsets are
/// rewritten in the other width and the value bytes shared; otherwise the values are copied.
/// </summary>
internal sealed unsafe class RelayoutConversion(IArrowType target) : ArrowConversion(target)
{
    internal override NativeCArray* Build(NativeBatchExport export, ArrayData source) =>
        (source.DataType, Target) switch
        {
            (StringType or BinaryType, LargeStringType or LargeBinaryType) => Widen(export, source),
            (LargeStringType or LargeBinaryType, StringType or BinaryType) when Narrows(source) => Narrow(export, source),
            (StringType or BinaryType, StringViewType or BinaryViewType) => Views(export, source),
            _ => Copy(export, source, Target),
        };

    /// <summary>
    /// 32-bit offsets into views: values of up to 12 bytes inline, longer ones pointing into the source's value bytes
    /// (shared, or copied once when the source's memory is not a native batch's). No value is copied one by one.
    /// </summary>
    private static NativeCArray* Views(NativeBatchExport export, ArrayData source)
    {
        var (validity, nulls) = Validity(export, source);
        int length = source.Length;
        ReadOnlySpan<int> offsets = source.Buffers[1].Span.CastTo<int>().Slice(source.Offset, length + 1);
        ReadOnlySpan<byte> data = source.Buffers[2].Span;
        var views = (byte*)export.AllocateUninitialized(16L * length);
        bool pointing = false;
        for (int i = 0; i < length; i++)
        {
            int start = offsets[i], size = offsets[i + 1] - start;
            var view = new Span<byte>(views + 16L * i, 16);
            view.Clear();
            System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(view, size);
            if (size <= 12) data.Slice(start, size).CopyTo(view[4..]);
            else
            {
                data.Slice(start, 4).CopyTo(view[4..]);
                System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(view[12..], start); // buffer 0 at view[8..12]
                pointing = true;
            }
        }
        return pointing
            ? export.NewArray(length, nulls, [validity, (nint)views, Data(export, source.Buffers[2])], [])
            : export.NewArray(length, nulls, [validity, (nint)views], []);
    }

    /// <summary>The values of <paramref name="source"/> appended one by one to an array of <paramref name="target"/>.</summary>
    internal static NativeCArray* Copy(NativeBatchExport export, ArrayData source, IArrowType target)
    {
        IArrowArray values = ArrowArrayFactory.BuildArray(source);
        using NativeColumnBuilder builder = NativeColumnBuilder.Create(target);
        builder.Reserve(source.Length);
        var bytes = (IBytesBuilder)builder;
        for (int i = 0; i < source.Length; i++)
        {
            if (values.IsNull(i)) builder.AppendNull();
            else bytes.Append(ArrowBytes.Of(values, i));
        }
        return builder.Export(export);
    }

    /// <summary>32-bit offsets into 64-bit ones over the same bytes.</summary>
    private static NativeCArray* Widen(NativeBatchExport export, ArrayData source)
    {
        var (validity, nulls) = Validity(export, source);
        ReadOnlySpan<int> offsets = source.Buffers[1].Span.CastTo<int>().Slice(source.Offset, source.Length + 1);
        var wide = (long*)export.AllocateUninitialized((source.Length + 1) * 8L);
        for (int i = 0; i <= source.Length; i++) wide[i] = offsets[i];
        return export.NewArray(source.Length, nulls, [validity, (nint)wide, Data(export, source.Buffers[2])], []);
    }

    /// <summary>Whether a large array's offsets all fit 32 bits (its bytes then shared as they are).</summary>
    private static bool Narrows(ArrayData source) =>
        source.Buffers[1].Span.CastTo<long>()[source.Offset + source.Length] <= int.MaxValue;

    /// <summary>64-bit offsets into 32-bit ones over the same bytes (every offset fits).</summary>
    private static NativeCArray* Narrow(NativeBatchExport export, ArrayData source)
    {
        var (validity, nulls) = Validity(export, source);
        ReadOnlySpan<long> offsets = source.Buffers[1].Span.CastTo<long>().Slice(source.Offset, source.Length + 1);
        var narrow = (int*)export.AllocateUninitialized((source.Length + 1) * 4L);
        for (int i = 0; i <= source.Length; i++) narrow[i] = (int)offsets[i];
        return export.NewArray(source.Length, nulls, [validity, (nint)narrow, Data(export, source.Buffers[2])], []);
    }

    /// <summary>A value buffer shared with the source (or copied when its memory is not a native batch's).</summary>
    private static nint Data(NativeBatchExport export, ArrowBuffer buffer)
    {
        if (buffer.IsEmpty) return 0;
        if (export.TryShare(buffer, out nint pointer)) return pointer;
        byte* copy = (byte*)export.AllocateUninitialized(buffer.Length);
        buffer.Span.CopyTo(new Span<byte>(copy, buffer.Length));
        return (nint)copy;
    }
}

/// <summary>Arrays holding only nulls, of any type.</summary>
internal static unsafe class NullArrays
{
    /// <summary><paramref name="length"/> nulls of <paramref name="type"/> (struct fields null too, lists empty), in native memory.</summary>
    public static IArrowArray Of(IArrowType type, int length)
    {
        ArgumentNullException.ThrowIfNull(type);
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        if (type is NullType) return new NullArray(length);
        var export = new NativeBatchExport();
        try
        {
            return export.ImportArray(Build(export, type, length), type);
        }
        catch
        {
            export.FreeAll();
            throw;
        }
    }

    /// <summary>
    /// The nulls built here (export memory is zeroed: no bit valid, offsets and indices 0): nested types, so that their
    /// children may be of any type, dictionaries of any index and value type (over an empty dictionary), run-end
    /// encoded nulls (one run) and unions (nulls in their first child), fixed-width values zeroed; strings and binaries by their builders.
    /// </summary>
    internal static NativeCArray* Build(NativeBatchExport export, IArrowType type, int length)
    {
        switch (type)
        {
            case NullType:
                return export.NewArray(length, length, [], []);
            case ListViewType or LargeListViewType:
            {
                // Null rows of size 0 over an empty child.
                long width = type is LargeListViewType ? 8 : 4;
                nint offsets = (nint)export.Allocate(Math.Max(1, length) * width), sizes = (nint)export.Allocate(Math.Max(1, length) * width);
                return export.NewArray(length, length, [Validity(export, length), offsets, sizes], [(nint)Build(export, ArrowWidening.ListElement(type), 0)]);
            }
            case ListType or LargeListType or MapType:
            {
                // Null rows, every offset 0, over an empty child (a map's entries).
                long width = type is LargeListType ? 8 : 4;
                IArrowType child = type is MapType m ? m.KeyValueType : ArrowWidening.ListElement(type);
                nint offsets = (nint)export.Allocate((length + 1L) * width);
                return export.NewArray(length, length, [Validity(export, length), offsets], [(nint)Build(export, child, 0)]);
            }
            case FixedSizeListType f:
                return export.NewArray(length, length, [Validity(export, length)], [(nint)Build(export, f.ValueDataType, checked(length * f.ListSize))]);
            case StructType s:
            {
                var children = new nint[s.Fields.Count];
                for (int c = 0; c < children.Length; c++) children[c] = (nint)Build(export, s.Fields[c].DataType, length);
                return export.NewArray(length, length, [Validity(export, length)], children);
            }
            case DictionaryType d:
            {
                // Null indices over an empty dictionary.
                long width = ((IntegerType)d.IndexType).BitWidth / 8;
                nint indices = (nint)export.Allocate(Math.Max(1, length) * width);
                return export.NewArray(length, length, [Validity(export, length), indices], [], Build(export, d.ValueType, 0));
            }
            case RunEndEncodedType r:
            {
                // One run of nulls (run ends are positions: their type bounds the array's length).
                var ends = (IntegerType)r.RunEndsDataType;
                long most = ends.BitWidth switch { 16 => short.MaxValue, 32 => int.MaxValue, _ => long.MaxValue };
                if (length > most) throw new OverflowException($"{length} rows cannot be run-end encoded with {ends.Name} run ends.");
                int runs = length == 0 ? 0 : 1;
                byte* runEnds = (byte*)export.Allocate(ends.BitWidth / 8);
                switch (ends.BitWidth)
                {
                    case 16: *(short*)runEnds = (short)length; break;
                    case 32: *(int*)runEnds = length; break;
                    default: *(long*)runEnds = length; break;
                }
                NativeCArray* endsArray = export.NewArray(runs, 0, [0, (nint)runEnds], []);
                return export.NewArray(length, 0, [], [(nint)endsArray, (nint)Build(export, r.ValuesDataType, runs)]);
            }
            case UnionType u:
            {
                // Every slot in the first child, whose values are null (a union has no validity of its own).
                byte* typeIds = (byte*)export.Allocate(Math.Max(1, length));
                new Span<byte>(typeIds, length).Fill((byte)u.TypeIds[0]);
                var children = new nint[u.Fields.Count];
                if (u.Mode == UnionMode.Sparse)
                {
                    for (int c = 0; c < children.Length; c++) children[c] = (nint)Build(export, u.Fields[c].DataType, length);
                    return export.NewArray(length, 0, [(nint)typeIds], children);
                }
                var offsets = (int*)export.Allocate(Math.Max(1, length) * 4L);
                for (int i = 0; i < length; i++) offsets[i] = i;
                for (int c = 0; c < children.Length; c++) children[c] = (nint)Build(export, u.Fields[c].DataType, c == 0 ? length : 0);
                return export.NewArray(length, 0, [(nint)typeIds, (nint)offsets], children);
            }
            case FixedWidthType f:
            {
                // Any fixed width (intervals, decimals, fixed-size binaries and the rest): zeroed values, no bit valid.
                long bytes = ((long)length * f.BitWidth + 7) / 8;
                nint values = (nint)export.Allocate(Math.Max(1, bytes));
                return export.NewArray(length, length, [Validity(export, length), values], []);
            }
            default:
            {
                using NativeColumnBuilder builder = NativeColumnBuilder.Create(type);
                builder.Reserve(length);
                for (int i = 0; i < length; i++) builder.AppendNull();
                return builder.Export(export);
            }
        }

        static nint Validity(NativeBatchExport export, int length) => (nint)export.Allocate(Math.Max(1, Filters.Masks.Words(length)) * 8L);
    }
}

/// <summary>Decimal values read and written as integers.</summary>
internal static class Decimals
{
    public static Int128 Pow10(int exponent) => Kernels.PowersOfTen.Int128s[exponent];

    /// <summary>The unscaled value of slot <paramref name="i"/> of an integer or decimal array (a Decimal256 one narrowed).</summary>
    public static Int128 Read(IArrowType type, ArrayData data, int i) => type switch
    {
        Int8Type => ArrowConversion.Values<sbyte>(data)[i],
        UInt8Type => ArrowConversion.Values<byte>(data)[i],
        Int16Type => ArrowConversion.Values<short>(data)[i],
        UInt16Type => ArrowConversion.Values<ushort>(data)[i],
        Int32Type => ArrowConversion.Values<int>(data)[i],
        UInt32Type => ArrowConversion.Values<uint>(data)[i],
        Int64Type => ArrowConversion.Values<long>(data)[i],
        UInt64Type => ArrowConversion.Values<ulong>(data)[i],
        Decimal128Type => ArrowConversion.Values<Int128>(data)[i],
        Decimal32Type => ArrowConversion.Values<int>(data)[i],
        Decimal64Type => ArrowConversion.Values<long>(data)[i],
        Decimal256Type => (Int128)ReadBig(type, data, i), // narrowed: OverflowException when the value does not fit
        _ => throw new NotSupportedException(type.Name),
    };

    /// <summary>The unscaled value of slot <paramref name="i"/> of an integer or decimal array.</summary>
    public static BigInteger ReadBig(IArrowType type, ArrayData data, int i) => type is Decimal256Type
        ? new BigInteger(data.Buffers[1].Span.Slice((data.Offset + i) * 32, 32), isUnsigned: false, isBigEndian: false)
        : (BigInteger)Read(type, data, i);

    /// <summary>Writes a value as 32 bytes of two's complement, little-endian.</summary>
    public static void Write256(BigInteger value, Span<byte> target)
    {
        target.Fill(value.Sign < 0 ? (byte)0xFF : (byte)0);
        if (!value.TryWriteBytes(target, out _, isUnsigned: false, isBigEndian: false))
            throw new OverflowException($"{value} does not fit a 256-bit decimal.");
    }
}

/// <summary>Number conversions over spans: portable vector paths for the common widenings, the CLR's conversion otherwise.</summary>
internal static class NumericKernels
{
    public static void Convert<TFrom, TTo>(ReadOnlySpan<TFrom> source, Span<TTo> target)
        where TFrom : unmanaged, INumberBase<TFrom>
        where TTo : unmanaged, INumberBase<TTo>
    {
        int done = 0;
        if (Vector128.IsHardwareAccelerated)
        {
            if (typeof(TFrom) == typeof(int) && typeof(TTo) == typeof(long))
                done = WidenInt32(Cast<TFrom, int>(source), Cast<TTo, long>(target));
            else if (typeof(TFrom) == typeof(uint) && (typeof(TTo) == typeof(long) || typeof(TTo) == typeof(ulong)))
                done = WidenUInt32(Cast<TFrom, uint>(source), Cast<TTo, ulong>(target));
            else if (typeof(TFrom) == typeof(short) && typeof(TTo) == typeof(int))
                done = WidenInt16(Cast<TFrom, short>(source), Cast<TTo, int>(target));
            else if (typeof(TFrom) == typeof(float) && typeof(TTo) == typeof(double))
                done = WidenSingle(Cast<TFrom, float>(source), Cast<TTo, double>(target));
            else if (typeof(TFrom) == typeof(int) && typeof(TTo) == typeof(double))
                done = Int32ToDouble(Cast<TFrom, int>(source), Cast<TTo, double>(target));
            else if (typeof(TFrom) == typeof(long) && typeof(TTo) == typeof(double))
                done = Int64ToDouble(Cast<TFrom, long>(source), Cast<TTo, double>(target));
            else if (typeof(TFrom) == typeof(long) && typeof(TTo) == typeof(int))
                done = NarrowInt64(Cast<TFrom, long>(source), Cast<TTo, int>(target));
            else if (typeof(TFrom) == typeof(double) && typeof(TTo) == typeof(float))
                done = NarrowDouble(Cast<TFrom, double>(source), Cast<TTo, float>(target));
        }
        for (int i = done; i < source.Length; i++) target[i] = TTo.CreateTruncating(source[i]);
    }

    private static Span<TTo> Cast<TFrom, TTo>(Span<TFrom> span) where TFrom : unmanaged where TTo : unmanaged => MemoryMarshal.Cast<TFrom, TTo>(span);

    private static ReadOnlySpan<TTo> Cast<TFrom, TTo>(ReadOnlySpan<TFrom> span) where TFrom : unmanaged where TTo : unmanaged => MemoryMarshal.Cast<TFrom, TTo>(span);

    private static int WidenInt32(ReadOnlySpan<int> source, Span<long> target)
    {
        int i = 0;
        ref int s = ref MemoryMarshal.GetReference(source);
        ref long t = ref MemoryMarshal.GetReference(target);
        for (; i + Vector128<int>.Count <= source.Length; i += Vector128<int>.Count)
        {
            Vector128<int> v = Vector128.LoadUnsafe(ref s, (nuint)i);
            Vector128.WidenLower(v).StoreUnsafe(ref t, (nuint)i);
            Vector128.WidenUpper(v).StoreUnsafe(ref t, (nuint)(i + 2));
        }
        return i;
    }

    private static int WidenUInt32(ReadOnlySpan<uint> source, Span<ulong> target)
    {
        int i = 0;
        ref uint s = ref MemoryMarshal.GetReference(source);
        ref ulong t = ref MemoryMarshal.GetReference(target);
        for (; i + Vector128<uint>.Count <= source.Length; i += Vector128<uint>.Count)
        {
            Vector128<uint> v = Vector128.LoadUnsafe(ref s, (nuint)i);
            Vector128.WidenLower(v).StoreUnsafe(ref t, (nuint)i);
            Vector128.WidenUpper(v).StoreUnsafe(ref t, (nuint)(i + 2));
        }
        return i;
    }

    private static int WidenInt16(ReadOnlySpan<short> source, Span<int> target)
    {
        int i = 0;
        ref short s = ref MemoryMarshal.GetReference(source);
        ref int t = ref MemoryMarshal.GetReference(target);
        for (; i + Vector128<short>.Count <= source.Length; i += Vector128<short>.Count)
        {
            Vector128<short> v = Vector128.LoadUnsafe(ref s, (nuint)i);
            Vector128.WidenLower(v).StoreUnsafe(ref t, (nuint)i);
            Vector128.WidenUpper(v).StoreUnsafe(ref t, (nuint)(i + 4));
        }
        return i;
    }

    private static int WidenSingle(ReadOnlySpan<float> source, Span<double> target)
    {
        int i = 0;
        ref float s = ref MemoryMarshal.GetReference(source);
        ref double t = ref MemoryMarshal.GetReference(target);
        for (; i + Vector128<float>.Count <= source.Length; i += Vector128<float>.Count)
        {
            Vector128<float> v = Vector128.LoadUnsafe(ref s, (nuint)i);
            Vector128.WidenLower(v).StoreUnsafe(ref t, (nuint)i);
            Vector128.WidenUpper(v).StoreUnsafe(ref t, (nuint)(i + 2));
        }
        return i;
    }

    private static int Int32ToDouble(ReadOnlySpan<int> source, Span<double> target)
    {
        int i = 0;
        ref int s = ref MemoryMarshal.GetReference(source);
        ref double t = ref MemoryMarshal.GetReference(target);
        for (; i + Vector128<int>.Count <= source.Length; i += Vector128<int>.Count)
        {
            Vector128<int> v = Vector128.LoadUnsafe(ref s, (nuint)i);
            Vector128.ConvertToDouble(Vector128.WidenLower(v)).StoreUnsafe(ref t, (nuint)i);
            Vector128.ConvertToDouble(Vector128.WidenUpper(v)).StoreUnsafe(ref t, (nuint)(i + 2));
        }
        return i;
    }

    private static int Int64ToDouble(ReadOnlySpan<long> source, Span<double> target)
    {
        int i = 0;
        ref long s = ref MemoryMarshal.GetReference(source);
        ref double t = ref MemoryMarshal.GetReference(target);
        for (; i + Vector128<long>.Count <= source.Length; i += Vector128<long>.Count)
            Vector128.ConvertToDouble(Vector128.LoadUnsafe(ref s, (nuint)i)).StoreUnsafe(ref t, (nuint)i);
        return i;
    }

    private static int NarrowInt64(ReadOnlySpan<long> source, Span<int> target)
    {
        int i = 0;
        ref long s = ref MemoryMarshal.GetReference(source);
        ref int t = ref MemoryMarshal.GetReference(target);
        for (; i + 2 * Vector128<long>.Count <= source.Length; i += 2 * Vector128<long>.Count)
            Vector128.Narrow(Vector128.LoadUnsafe(ref s, (nuint)i), Vector128.LoadUnsafe(ref s, (nuint)(i + 2))).StoreUnsafe(ref t, (nuint)i);
        return i;
    }

    private static int NarrowDouble(ReadOnlySpan<double> source, Span<float> target)
    {
        int i = 0;
        ref double s = ref MemoryMarshal.GetReference(source);
        ref float t = ref MemoryMarshal.GetReference(target);
        for (; i + 2 * Vector128<double>.Count <= source.Length; i += 2 * Vector128<double>.Count)
        {
            Vector128<double> lower = Vector128.LoadUnsafe(ref s, (nuint)i), upper = Vector128.LoadUnsafe(ref s, (nuint)(i + 2));
            Vector128.Narrow(lower, upper).StoreUnsafe(ref t, (nuint)i);
        }
        return i;
    }
}

/// <summary>A value a conversion cannot convert: where it is (from the root, as <c>s.b</c>), and why.</summary>
internal sealed class ArrowValueException(string path, string message) : FormatException(message)
{
    /// <summary>The field the value is in, from the root (<c>s.b</c>, <c>l[]</c>).</summary>
    public string Path { get; } = path;
}

/// <summary>
/// UUIDs, 16 bytes big end first, as columns of Guids hold them (<see cref="Kernels.GuidOrder"/>).
/// </summary>
internal sealed unsafe class GuidConversion(IArrowType target) : ArrowConversion(target)
{
    internal override NativeCArray* Build(NativeBatchExport export, ArrayData source)
    {
        IArrowArray values = ArrowArrayFactory.BuildArray(source);
        using NativeBinaryViewBuilder builder = new((BinaryViewType)Target);
        builder.Reserve(source.Length, source.Length * 16L);
        Span<byte> guid = stackalloc byte[16];
        for (int i = 0; i < source.Length; i++)
        {
            if (values.IsNull(i))
            {
                builder.AppendNull();
                continue;
            }
            Kernels.GuidOrder.Swap(ArrowBytes.Of(values, i), guid);
            builder.Append(guid);
        }
        return builder.Export(export);
    }
}

/// <summary>
/// Binaries into fixed-size binaries of their width; into UUIDs (<paramref name="uuid"/>), binaries as their 16 bytes or
/// their text, and (<paramref name="text"/>) text as its text: the canonical form, written big-endian (see
/// <see cref="ArrowConversionRules.UuidPaths"/>). A value that does not fit fails the conversion.
/// </summary>
internal sealed unsafe class FixedBytesConversion(FixedSizeBinaryType target, bool uuid, bool text, string path) : ArrowConversion(target)
{
    internal override NativeCArray* Build(NativeBatchExport export, ArrayData source)
    {
        IArrowArray values = ArrowArrayFactory.BuildArray(source);
        using var builder = new NativeFixedSizeBinaryBuilder(target);
        builder.Reserve(source.Length);
        Span<byte> bytes = stackalloc byte[16];
        for (int i = 0; i < source.Length; i++)
        {
            if (values.IsNull(i))
            {
                builder.AppendNull();
                continue;
            }
            ReadOnlySpan<byte> value = ArrowBytes.Of(values, i);
            if (!uuid)
            {
                if (value.Length != target.ByteWidth)
                    throw new ArrowValueException(path, $"has a value of {value.Length} bytes (0x{Shown(value)}); every value must have {target.ByteWidth} bytes");
                builder.Append(value);
            }
            else if (!text && value.Length == 16)
            {
                builder.Append(value);
            }
            else if (Identifiers.UuidText.TryParse(value, bytes))
            {
                builder.Append(bytes);
            }
            else
            {
                string what = text || !value.ContainsAnyExceptInRange((byte)0x20, (byte)0x7E) ? $"'{System.Text.Encoding.UTF8.GetString(value[..Math.Min(value.Length, 64)])}{(value.Length > 64 ? "..." : "")}'"
                    : $"of {value.Length} bytes (0x{Shown(value)})";
                throw new ArrowValueException(path, $"has the value {what}, which is not a UUID: a UUID is given as its 16 bytes or as text of 8-4-4-4-12 "
                                                    + "hexadecimal digits, such as '8c5e2f1a-0b3c-4d5e-8f60-718293a4b5c6'");
            }
        }
        return builder.Export(export);

        static string Shown(ReadOnlySpan<byte> value) => System.Convert.ToHexString(value[..Math.Min(value.Length, 32)]) + (value.Length > 32 ? "..." : "");
    }
}
