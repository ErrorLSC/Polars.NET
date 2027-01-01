using System.Buffers;
using System.Numerics;
using System.Reflection;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Data.Building;

namespace Kaminari.Sazanami.Data.Mapping;

public interface ITypedAccessor<T>
{
    T GetTypedValue(int index);
}

public interface IBinarySpanAccessor
{
    ReadOnlySpan<byte> GetBytesSpan(int index);
}

public abstract unsafe class ColumnAccessor : IDisposable
{
    private static readonly Type? NativeMemoryManagerType =
        Type.GetType("Apache.Arrow.Memory.NativeMemoryManager, Apache.Arrow");

    private IArrowArray? _activeArray;
    private MemoryHandle _nullBitmapHandle;
    private MemoryHandle _valueBufferHandle;
    protected byte* _nullBitmapPtr;
    protected int _offset;
    protected bool _alwaysNull;

    public abstract Type TargetType { get; }
    public virtual bool UsesFastNullBitmap => false;

    /// <summary>The member of a generated row this accessor reads, for its errors; null elsewhere.</summary>
    internal ReadMember? Member { get; private set; }

    /// <summary>The name of the column, for the errors of the values within its lists and maps.</summary>
    internal virtual string? Column { get; set; }

    /// <summary>Whether a value of the batch may be null.</summary>
    internal bool MayHoldNulls => !UsesFastNullBitmap || _nullBitmapPtr != null || _alwaysNull;

    /// <summary><see cref="UsesFastNullBitmap"/>, asked once (<see cref="ReadsMember"/>).</summary>
    internal bool FastNulls { get; private set; }

    internal ColumnAccessor ReadsMember(ReadMember member)
    {
        (Member, FastNulls) = (member, UsesFastNullBitmap);
        return this;
    }

    public abstract void SetBatch(IArrowArray array);
    public abstract bool IsNull(int index);
    public abstract object? GetValue(int index);

    /// <summary>
    /// The value for a reader that says no type of its own: as <see cref="GetValue"/>, but a list or a map that holds a null, which its items' type
    /// has no place for, as one of the nullable type (<c>int?[]</c> for <c>int[]</c>).
    /// </summary>
    internal virtual object? GetAnyValue(int index) => GetValue(index);

    /// <summary>Whether a list or a map at a row holds a null, at any depth, that <see cref="TargetType"/> has no place for.</summary>
    internal virtual bool HoldsUnreadableNull(int index) => false;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    protected static byte* GetBufferPointer(ReadOnlyMemory<byte> memory, ref MemoryHandle handle)
    {
        handle.Dispose();
        if (memory.IsEmpty) return null;
        if (MemoryMarshal.TryGetArray(memory, out _))
        {
            handle = memory.Pin();
            return (byte*)handle.Pointer;
        }
        if (MemoryMarshal.TryGetMemoryManager<byte, MemoryManager<byte>>(memory, out var manager) &&
            !ReferenceEquals(manager.GetType(), NativeMemoryManagerType))
        {
            handle = memory.Pin();
            return (byte*)handle.Pointer;
        }
        return (byte*)Unsafe.AsPointer(ref MemoryMarshal.GetReference(memory.Span));
    }

    protected void BindNullBitmap(IArrowArray array)
    {
        _activeArray = array;
        _offset = array.Offset;
        _alwaysNull = false;
        if (array.NullCount > 0 && array.Data.Buffers.Length > 0 && !array.Data.Buffers[0].IsEmpty)
        {
            _nullBitmapPtr = GetBufferPointer(array.Data.Buffers[0].Memory, ref _nullBitmapHandle);
        }
        else
        {
            _nullBitmapHandle.Dispose();
            _nullBitmapPtr = null;
        }
    }

    protected TVal* BindPrimitiveBuffer<TVal>(IArrowArray array, int bufferIndex = 1) where TVal : unmanaged
    {
        byte* ptr = BindRawBuffer(array, bufferIndex);
        return ptr != null ? (TVal*)ptr + array.Offset : null;
    }

    /// <summary>
    /// Binds the null bitmap and returns the start of the value buffer WITHOUT applying the array offset.
    /// Used for bit-packed buffers (Boolean), where the offset is in bits and must be applied per index.
    /// </summary>
    protected byte* BindRawBuffer(IArrowArray array, int bufferIndex = 1)
    {
        BindNullBitmap(array);
        if (array.Length == 0 || array.Data.Buffers.Length <= bufferIndex || array.Data.Buffers[bufferIndex].IsEmpty)
        {
            _valueBufferHandle.Dispose();
            return null;
        }
        return GetBufferPointer(array.Data.Buffers[bufferIndex].Memory, ref _valueBufferHandle);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool IsNullFast(int index)
    {
        if (_nullBitmapPtr == null) return _alwaysNull;
        int bitIndex = index + _offset;
        return (_nullBitmapPtr[bitIndex >> 3] & (1 << (bitIndex & 7))) == 0;
    }

    /// <summary>
    /// Whether values read through this accessor point into the batch (<see cref="Kaminari.Sazanami.Variants.Variant"/>,
    /// <see cref="Kaminari.Sazanami.Geo.Wkb"/>): the batch must then live while its rows are read.
    /// </summary>
    public virtual bool Borrows => false;

    /// <summary>
    /// Keeps the values read that point into the batch readable after it is freed (each column's copied once); without
    /// this, disposing the accessor leaves reading them to throw.
    /// </summary>
    public virtual void KeepValues()
    {
    }

    public virtual void Dispose()
    {
        _nullBitmapHandle.Dispose();
        _valueBufferHandle.Dispose();
        _nullBitmapPtr = null;
        _activeArray = null;
    }
}

public abstract class TypedColumnAccessor<T> : ColumnAccessor, ITypedAccessor<T>
{
    public abstract T GetTypedValue(int index);

    public override object GetValue(int index)
    {
        if (IsNull(index)) return DBNull.Value;
        return GetTypedValue(index)!;
    }

    /// <summary>Reads the values from <paramref name="start"/> on, a null as the default: a list's items.</summary>
    internal virtual void ReadRange(int start, Span<T> values)
    {
        bool fastNulls = UsesFastNullBitmap;
        for (int i = 0; i < values.Length; i++)
            values[i] = (fastNulls ? IsNullFast(start + i) : IsNull(start + i)) ? default! : GetTypedValue(start + i);
    }
}

/// <summary>A member and the column it is read from, by name.</summary>
internal sealed record ReadMember(string Name, string Column);

/// <summary>
/// The accessor of <paramref name="source"/>'s column as <typeparamref name="T"/>, where that is not the one type the source
/// itself is of: through <see cref="ITypedAccessor{T}"/> if the source has it, else by a cast of the boxed value.
/// </summary>
internal sealed class ConvertingAccessor<T>(ColumnAccessor source) : TypedColumnAccessor<T>
{
    private readonly ITypedAccessor<T>? _typed = source as ITypedAccessor<T>;

    /// <summary><paramref name="source"/> as an accessor of <typeparamref name="T"/>: itself when it is one.</summary>
    public static ColumnAccessor Of(ColumnAccessor source) => source as TypedColumnAccessor<T> ?? new ConvertingAccessor<T>(source);

    public override Type TargetType => source.TargetType;

    public override bool Borrows => source.Borrows;

    public override void SetBatch(IArrowArray array) => source.SetBatch(array);

    public override bool IsNull(int index) => source.IsNull(index);

    public override T GetTypedValue(int index) => _typed is { } typed ? typed.GetTypedValue(index) : (T)(typeof(T) == typeof(object) ? source.GetAnyValue(index) : source.GetValue(index))!;

    internal override void ReadRange(int start, Span<T> values)
    {
        for (int i = 0; i < values.Length; i++) values[i] = source.IsNull(start + i) ? default! : GetTypedValue(start + i);
    }

    public override void KeepValues() => source.KeepValues();

    public override void Dispose()
    {
        source.Dispose();
        base.Dispose();
    }
}

public static class ColumnAccessorFactory
{
    /// <summary>
    /// The accessor of <paramref name="field"/>'s values as <paramref name="targetType"/>. With
    /// <paramref name="foldNulls"/>, a nested object whose mapped fields are all null is read as null (as a query's outer
    /// join leaves a missing side); without it, as an object of nulls (data holds such rows).
    /// </summary>
    public static ColumnAccessor Create(Field field, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type targetType, bool foldNulls = false)
    {
        ColumnAccessor accessor = Open(field, targetType, foldNulls);
        accessor.Column = field.Name;
        return accessor;
    }

    private static ColumnAccessor Open(Field field, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type targetType, bool foldNulls)
    {
        if (targetType.IsGenericType)
        {
            var genericDef = targetType.GetGenericTypeDefinition();
            bool isOption = genericDef == typeof(FSharpOption<>);
            bool isValueOption = genericDef == typeof(FSharpValueOption<>);

            if (isOption || isValueOption)
            {
                Type innerType = targetType.GetGenericArguments()[0];
                var innerAccessor = Create(field, innerType, foldNulls);

                Type accessorClass = isOption ? typeof(FSharpOptionAccessor<>) : typeof(FSharpValueOptionAccessor<>);
                Type concreteAccessorType = accessorClass.MakeGenericType(innerType);

                return New(concreteAccessorType, innerAccessor, targetType);
            }
        }

        Type effectiveType = Nullable.GetUnderlyingType(targetType) ?? targetType;

        if (effectiveType.IsEnum)
        {
            Type enumAccessorType = typeof(EnumAccessor<>).MakeGenericType(effectiveType);
            return New(enumAccessorType, field);
        }

        if (MapAccessorTypes.TryGetKeyValue(effectiveType, out Type? keyType, out Type? valueType)
            && MapAccessorTypes.Entries(field.DataType) is not null)
        {
            return New(typeof(MapAccessor<,>).MakeGenericType(keyType, valueType), effectiveType, field.DataType, foldNulls, null, null);
        }

        if (field.DataType is Decimal128Type { Scale: 0 } && (effectiveType == typeof(Int128) || effectiveType == typeof(UInt128)))
        {
            return effectiveType == typeof(Int128)
                ? new WideIntegerAccessor<Int128>(WideIntegers.KindOf(field) == WideIntegers.Unsigned)
                : new WideIntegerAccessor<UInt128>(WideIntegers.KindOf(field) == WideIntegers.Unsigned);
        }

        if (field.DataType is Decimal128Type { Scale: 0 } && effectiveType == typeof(BigInteger))
            return new BigIntegerAccessor(WideIntegers.KindOf(field) == WideIntegers.Unsigned);

        // Values of their own: a Variant (also as JSON text) and a geometry.
        if (effectiveType == typeof(Kaminari.Sazanami.Variants.Variant)) return new VariantAccessor(field);
        if (effectiveType == typeof(Kaminari.Sazanami.Geo.Wkb)) return new WkbAccessor(field);
        if (effectiveType == typeof(string) && field.DataType is StructType
            && field.Metadata?.GetValueOrDefault("ARROW:extension:name") == "arrow.parquet.variant")
            return new VariantJsonAccessor(field);

        if (field.DataType is NullType)
        {
            Type nullAccessorType = typeof(NullAccessor<>).MakeGenericType(effectiveType);
            return New(nullAccessorType);
        }

        return field.DataType switch
        {
            ListType or LargeListType or FixedSizeListType => CreateListAccessor(field.DataType, effectiveType, foldNulls),
            StructType => CreateStructAccessor(field.DataType, effectiveType, foldNulls),
            DictionaryType => new DictionaryAccessor(),

            // 1. Primitives
            BooleanType => new BooleanAccessor(),
            Int8Type => new NumericAccessor<sbyte>(),
            Int16Type => new NumericAccessor<short>(),
            Int32Type => new NumericAccessor<int>(),
            UInt8Type => new NumericAccessor<byte>(),
            UInt16Type => new NumericAccessor<ushort>(),
            UInt32Type => new NumericAccessor<uint>(),
            UInt64Type => new NumericAccessor<ulong>(),

            // 2. Int64 & Magic Types
            Int64Type => effectiveType switch
            {
                { } t when t == typeof(DateTime) => new Int64ToDateTimeAccessor(),
                { } t when t == typeof(TimeSpan) => new Int64ToTimeSpanAccessor(),
                { } t when t == typeof(TimeOnly) => new Int64ToTimeOnlyAccessor(),
                _ => new NumericAccessor<long>()
            },

            HalfFloatType => new NumericAccessor<Half>(),
            FloatType => new NumericAccessor<float>(),
            DoubleType => new NumericAccessor<double>(),

            // 3. String & Binary
            StringViewType or StringType or LargeStringType => new StringViewAccessor(),
            BinaryViewType or BinaryType or LargeBinaryType => effectiveType switch
            {
                { } t when t == typeof(Guid) => new BinaryToGuidAccessor(),
                _ => new BinaryAccessor()
            },

            // 4. Time
            TimestampType => new TimestampAccessor(effectiveType),
            Time32Type => new Time32Accessor(),
            Time64Type => new Time64Accessor(),
            DurationType => new DurationAccessor(),

            Date32Type => new Date32ToDateOnlyAccessor(effectiveType),
            Date64Type => new Date64Accessor(),

            // 5. Decimal
            Decimal32Type or Decimal64Type or Decimal128Type or Decimal256Type => new DecimalAccessor(),
            FixedSizeBinaryType => effectiveType switch
            {
                { } t when t == typeof(Guid) => new FixedSizeBinaryToGuidAccessor(),
                _ => new FixedSizeBinaryAccessor()
            },

            // 6. Fallback
            _ => New(typeof(JsonFallbackAccessor<>).MakeGenericType(effectiveType))
        };
    }

    /// <summary>An accessor of a type made here, whose own refusals (of a nested key, of a member) come as they are thrown.</summary>
    private static ColumnAccessor New([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type accessor, params object?[] arguments) =>
        (ColumnAccessor)Activator.CreateInstance(accessor, BindingFlags.Public | BindingFlags.Instance | BindingFlags.DoNotWrapExceptions, null, arguments, null)!;

    private static ColumnAccessor CreateListAccessor(IArrowType arrowType, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type targetType, bool foldNulls)
    {
        Type elementType;
        if (targetType.IsArray)
        {
            elementType = targetType.GetElementType()!;
        }
        else if (targetType.IsGenericType && targetType.GetGenericArguments().Length == 1)
        {
            elementType = targetType.GetGenericArguments()[0];
        }
        else
        {
            IArrowType inner = arrowType switch
            {
                ListType lt => lt.ValueDataType,
                LargeListType llt => llt.ValueDataType,
                FixedSizeListType fslt => fslt.ValueDataType,
                _ => throw new InvalidOperationException($"Unsupported list arrow type: {arrowType}")
            };
            elementType = ArrowTypeResolver.GetNetTypeFromArrowType(inner);
        }

        Type accessorClass = typeof(ListAccessor<>).MakeGenericType(elementType);
        return New(accessorClass, targetType, arrowType, foldNulls, null);
    }

    /// <summary>The collections a struct can be read as, its fields the items (an array too).</summary>
    internal static bool IsListOfFields(Type definition) =>
        definition == typeof(List<>) || definition == typeof(IList<>) || definition == typeof(ICollection<>) || definition == typeof(IReadOnlyList<>)
        || definition == typeof(IReadOnlyCollection<>) || definition == typeof(IEnumerable<>) || definition == typeof(FSharpList<>) || definition == typeof(IOrderedEnumerable<>);

    private static ColumnAccessor CreateStructAccessor(IArrowType arrowType, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type targetType, bool foldNulls)
    {
        if (targetType != typeof(byte[]))
        {
            if (targetType.IsArray)
            {
                Type elementType = targetType.GetElementType()!;
                Type accessorClass = typeof(StructToListAccessor<>).MakeGenericType(elementType);
                return New(accessorClass, targetType, arrowType, foldNulls, null);
            }
            if (targetType.IsGenericType)
            {
                if (IsListOfFields(targetType.GetGenericTypeDefinition()))
                {
                    Type elementType = targetType.GetGenericArguments()[0];
                    Type accessorClass = typeof(StructToListAccessor<>).MakeGenericType(elementType);
                    return New(accessorClass, targetType, arrowType, foldNulls, null);
                }
            }
        }

        return New(typeof(StructAccessor<>).MakeGenericType(targetType), targetType, arrowType, foldNulls);
    }
}

// ==================================================================================
// Concrete Accessors
// ==================================================================================
