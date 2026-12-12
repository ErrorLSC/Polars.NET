using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.C;
using Kaminari.Sazanami.Arrow.Interop;
using Polars.NET.Core.Helpers;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Native;
using Polars.NET.Core.Exceptions;
using Kaminari.Sazanami.Marshalling;
using Kaminari.Sazanami.Text;

namespace Polars.NET.Core.Wrappers;

public readonly partial struct PolarsWrapper
{
    // --- chunks ---
    public static SeriesHandle SeriesRechunk(SeriesHandle handle)
        => NativeBindings.pl_series_rechunk(handle);
    public static void SeriesShrinkToFit(SeriesHandle s)
    {
        NativeBindings.pl_series_shrink_to_fit(s);
        ErrorHelper.CheckVoid();
    }
    public static nuint SeriesChunkCounts(SeriesHandle handle)
    {
        bool success = NativeBindings.pl_series_chunk_count(handle,out uint count);

        ErrorHelper.CheckBool(success);

        return count;
    }
    public static nuint[] SeriesChunkLengths(SeriesHandle handle)
    {
        NativeBindings.pl_series_chunk_count(handle,out uint count);

        if (count == 0)
        {
            return [];
        }

        nuint[] lengths = new nuint[count];

        bool success = NativeBindings.pl_series_chunk_lengths(handle, ref lengths[0]);

        ErrorHelper.CheckBool(success);

        return lengths;
    }
    public static long SeriesEstimatedSize(SeriesHandle series)
    {
        bool success = NativeBindings.pl_series_estimated_size(series,out nuint size);

        ErrorHelper.CheckBool(success);

        return (long)size;
    }
    public static bool SeriesHasNulls(SeriesHandle series)
    {
        int status = NativeBindings.pl_series_has_nulls(series,out bool result);
        ErrorHelper.CheckStatus(status);
        return result;
    }
    public static SeriesHandle SeriesIsFirstDistinct(SeriesHandle series) => ErrorHelper.Check(NativeBindings.pl_series_is_first_distinct(series));
    public static SeriesHandle SeriesIsLastDistinct(SeriesHandle series) => ErrorHelper.Check(NativeBindings.pl_series_is_last_distinct(series));
    public static SeriesHandle SeriesIsUnique(SeriesHandle series) => ErrorHelper.Check(NativeBindings.pl_series_is_unique(series));
    public static SeriesHandle SeriesIsDuplicated(SeriesHandle series) => ErrorHelper.Check(NativeBindings.pl_series_is_duplicated(series));
    public static SeriesHandle SeriesIsIn(SeriesHandle series, SeriesHandle other, bool nullsLast)
        => ErrorHelper.Check(NativeBindings.pl_series_is_in(series,other, nullsLast));
    public static SeriesHandle SeriesImplode(SeriesHandle series) => ErrorHelper.Check(NativeBindings.pl_series_implode(series));
    public static SeriesHandle SeriesUniqueCounts(SeriesHandle series) => ErrorHelper.Check(NativeBindings.pl_series_unique_counts(series));
    // --- Constructors ---
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, ReadOnlySpan<sbyte> data, ReadOnlySpan<byte> validity = default)
    {
        ref sbyte dataRef = ref MemoryMarshal.GetReference(data);

        ref byte validRef = ref Unsafe.NullRef<byte>();

        if (!validity.IsEmpty)
        {
            validRef = ref MemoryMarshal.GetReference(validity);
        }

        return ErrorHelper.Check(NativeBindings.pl_series_new_i8(
            name,
            ref dataRef,
            ref validRef,
            (UIntPtr)data.Length));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, sbyte[] data, byte[]? validity = null)
    {
        return SeriesNew(
            name,
            new ReadOnlySpan<sbyte>(data),
            validity == null ? default : new ReadOnlySpan<byte>(validity));
    }
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, ReadOnlySpan<byte> data, ReadOnlySpan<byte> validity = default)
    {
        ref byte dataRef = ref MemoryMarshal.GetReference(data);

        ref byte validRef = ref Unsafe.NullRef<byte>();

        if (!validity.IsEmpty)
        {
            validRef = ref MemoryMarshal.GetReference(validity);
        }

        return ErrorHelper.Check(NativeBindings.pl_series_new_u8(
            name,
            ref dataRef,
            ref validRef,
            (UIntPtr)data.Length));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, byte[] data, byte[]? validity = null)
    {
        return SeriesNew(
            name,
            new ReadOnlySpan<byte>(data),
            validity == null ? default : new ReadOnlySpan<byte>(validity));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, ReadOnlySpan<short> data, ReadOnlySpan<byte> validity = default)
    {
        ref short dataRef = ref MemoryMarshal.GetReference(data);

        ref byte validRef = ref Unsafe.NullRef<byte>();

        if (!validity.IsEmpty)
        {
            validRef = ref MemoryMarshal.GetReference(validity);
        }

        return ErrorHelper.Check(NativeBindings.pl_series_new_i16(
            name,
            ref dataRef,
            ref validRef,
            (UIntPtr)data.Length));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, short[] data, byte[]? validity = null)
    {
        return SeriesNew(
            name,
            new ReadOnlySpan<short>(data),
            validity == null ? default : new ReadOnlySpan<byte>(validity));
    }
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, ReadOnlySpan<ushort> data, ReadOnlySpan<byte> validity = default)
    {
        ref ushort dataRef = ref MemoryMarshal.GetReference(data);

        ref byte validRef = ref Unsafe.NullRef<byte>();

        if (!validity.IsEmpty)
        {
            validRef = ref MemoryMarshal.GetReference(validity);
        }

        return ErrorHelper.Check(NativeBindings.pl_series_new_u16(
            name,
            ref dataRef,
            ref validRef,
            (UIntPtr)data.Length));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, ushort[] data, byte[]? validity = null)
    {
        return SeriesNew(
            name,
            new ReadOnlySpan<ushort>(data),
            validity == null ? default : new ReadOnlySpan<byte>(validity));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, ReadOnlySpan<int> data, ReadOnlySpan<byte> validity = default)
    {
        ref int dataRef = ref MemoryMarshal.GetReference(data);

        ref byte validRef = ref Unsafe.NullRef<byte>();

        if (!validity.IsEmpty)
        {
            validRef = ref MemoryMarshal.GetReference(validity);
        }

        return ErrorHelper.Check(NativeBindings.pl_series_new_i32(
            name,
            ref dataRef,
            ref validRef,
            (UIntPtr)data.Length));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, int[] data, byte[]? validity = null)
    {
        return SeriesNew(
            name,
            new ReadOnlySpan<int>(data),
            validity == null ? default : new ReadOnlySpan<byte>(validity));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, ReadOnlySpan<uint> data, ReadOnlySpan<byte> validity = default)
    {
        ref uint dataRef = ref MemoryMarshal.GetReference(data);

        ref byte validRef = ref Unsafe.NullRef<byte>();

        if (!validity.IsEmpty)
        {
            validRef = ref MemoryMarshal.GetReference(validity);
        }

        return ErrorHelper.Check(NativeBindings.pl_series_new_u32(
            name,
            ref dataRef,
            ref validRef,
            (UIntPtr)data.Length));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, uint[] data, byte[]? validity = null)
    {
        return SeriesNew(
            name,
            new ReadOnlySpan<uint>(data),
            validity == null ? default : new ReadOnlySpan<byte>(validity));
    }
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, ReadOnlySpan<long> data, ReadOnlySpan<byte> validity = default)
    {
        ref long dataRef = ref MemoryMarshal.GetReference(data);

        ref byte validRef = ref Unsafe.NullRef<byte>();

        if (!validity.IsEmpty)
        {
            validRef = ref MemoryMarshal.GetReference(validity);
        }

        return ErrorHelper.Check(NativeBindings.pl_series_new_i64(
            name,
            ref dataRef,
            ref validRef,
            (UIntPtr)data.Length));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, long[] data, byte[]? validity = null)
    {
        return SeriesNew(
            name,
            new ReadOnlySpan<long>(data),
            validity == null ? default : new ReadOnlySpan<byte>(validity));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, ReadOnlySpan<ulong> data, ReadOnlySpan<byte> validity = default)
    {
        ref ulong dataRef = ref MemoryMarshal.GetReference(data);

        ref byte validRef = ref Unsafe.NullRef<byte>();

        if (!validity.IsEmpty)
        {
            validRef = ref MemoryMarshal.GetReference(validity);
        }

        return ErrorHelper.Check(NativeBindings.pl_series_new_u64(
            name,
            ref dataRef,
            ref validRef,
            (UIntPtr)data.Length));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, ulong[] data, byte[]? validity = null)
    {
        return SeriesNew(
            name,
            new ReadOnlySpan<ulong>(data),
            validity == null ? default : new ReadOnlySpan<byte>(validity));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, ReadOnlySpan<Int128> data, ReadOnlySpan<byte> validity = default)
    {
        ref Int128 dataRef = ref MemoryMarshal.GetReference(data);

        ref byte validRef = ref Unsafe.NullRef<byte>();

        if (!validity.IsEmpty)
        {
            validRef = ref MemoryMarshal.GetReference(validity);
        }

        return ErrorHelper.Check(NativeBindings.pl_series_new_i128(
            name,
            ref dataRef,
            ref validRef,
            (UIntPtr)data.Length));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, Int128[] data, byte[]? validity = null)
    {
        return SeriesNew(
            name,
            new ReadOnlySpan<Int128>(data),
            validity == null ? default : new ReadOnlySpan<byte>(validity));
    }
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, ReadOnlySpan<UInt128> data, ReadOnlySpan<byte> validity = default)
    {
        ref UInt128 dataRef = ref MemoryMarshal.GetReference(data);

        ref byte validRef = ref Unsafe.NullRef<byte>();

        if (!validity.IsEmpty)
        {
            validRef = ref MemoryMarshal.GetReference(validity);
        }

        return ErrorHelper.Check(NativeBindings.pl_series_new_u128(
            name,
            ref dataRef,
            ref validRef,
            (UIntPtr)data.Length));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, UInt128[] data, byte[]? validity = null)
    {
        return SeriesNew(
            name,
            new ReadOnlySpan<UInt128>(data),
            validity == null ? default : new ReadOnlySpan<byte>(validity));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, ReadOnlySpan<Half> data, ReadOnlySpan<byte> validity = default)
    {
        ref Half dataRef = ref MemoryMarshal.GetReference(data);

        ref byte validRef = ref Unsafe.NullRef<byte>();

        if (!validity.IsEmpty)
        {
            validRef = ref MemoryMarshal.GetReference(validity);
        }

        return ErrorHelper.Check(NativeBindings.pl_series_new_f16(
            name,
            ref dataRef,
            ref validRef,
            (UIntPtr)data.Length));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, Half[] data, byte[]? validity = null)
    {
        return SeriesNew(
            name,
            new ReadOnlySpan<Half>(data),
            validity == null ? default : new ReadOnlySpan<byte>(validity));
    }
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, ReadOnlySpan<float> data, ReadOnlySpan<byte> validity = default)
    {
        ref float dataRef = ref MemoryMarshal.GetReference(data);

        ref byte validRef = ref Unsafe.NullRef<byte>();

        if (!validity.IsEmpty)
        {
            validRef = ref MemoryMarshal.GetReference(validity);
        }

        return ErrorHelper.Check(NativeBindings.pl_series_new_f32(
            name,
            ref dataRef,
            ref validRef,
            (UIntPtr)data.Length));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, float[] data, byte[]? validity = null)
    {
        return SeriesNew(
            name,
            new ReadOnlySpan<float>(data),
            validity == null ? default : new ReadOnlySpan<byte>(validity));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, ReadOnlySpan<double> data, ReadOnlySpan<byte> validity = default)
    {
        ref double dataRef = ref MemoryMarshal.GetReference(data);

        ref byte validRef = ref Unsafe.NullRef<byte>();

        if (!validity.IsEmpty)
        {
            validRef = ref MemoryMarshal.GetReference(validity);
        }

        return ErrorHelper.Check(NativeBindings.pl_series_new_f64(
            name,
            ref dataRef,
            ref validRef,
            (UIntPtr)data.Length));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(string name, double[] data, byte[]? validity = null)
    {
        return SeriesNew(
            name,
            new ReadOnlySpan<double>(data),
            validity == null ? default : new ReadOnlySpan<byte>(validity));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(
        string name,
        ReadOnlySpan<byte> valuesBitmask,
        ReadOnlySpan<byte> validityBitmask,
        UIntPtr length)
    {
        ref byte valuesRef = ref valuesBitmask.IsEmpty
            ? ref Unsafe.NullRef<byte>()
            : ref MemoryMarshal.GetReference(valuesBitmask);

        ref byte validRef = ref Unsafe.NullRef<byte>();
        if (!validityBitmask.IsEmpty)
        {
            validRef = ref MemoryMarshal.GetReference(validityBitmask);
        }

        return ErrorHelper.Check(NativeBindings.pl_series_new_bool(
            name,
            ref valuesRef,
            ref validRef,
            length));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNew(
        string name,
        byte[] valuesBitmask,
        byte[]? validityBitmask,
        UIntPtr length)
    {
        return SeriesNew(
            name,
            new ReadOnlySpan<byte>(valuesBitmask),
            validityBitmask == null ? default : new ReadOnlySpan<byte>(validityBitmask),
            length);
    }

    /// <summary>
    /// Create String Series using Arrow StringView (German Strings Layout).
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    public static SeriesHandle SeriesNewStringSimd(string name, ReadOnlySpan<string?> data)
    {
        // Blank data edge case
        if (data.IsEmpty)
        {
            return ErrorHelper.Check(
                NativeBindings.pl_series_new_str_simd(
                    name,
                    ref Unsafe.NullRef<byte>(),            // Null Pointer
                    0,
                    ref Unsafe.NullRef<ArrowStringView>(), // Null Pointer
                    ref Unsafe.NullRef<byte>(),            // Null Pointer
                    0
                )
            );
        }

        // SIMD Packer (StringView Edition)
        var (views, dataBuffer, validity) = StringPacker.PackStringView(data);

        // Prepare Ref

        // DataBuffer might be null (All inlined)
        ref byte pData = ref dataBuffer == null || dataBuffer.Length == 0
            ? ref Unsafe.NullRef<byte>()
            : ref MemoryMarshal.GetArrayDataReference(dataBuffer);

        // Views array
        ref ArrowStringView pViews = ref views == null || views.Length == 0
            ? ref Unsafe.NullRef<ArrowStringView>()
            : ref MemoryMarshal.GetArrayDataReference(views);

        // Validity bitmap
        ref byte pValid = ref validity == null || validity.Length == 0
            ? ref Unsafe.NullRef<byte>()
            : ref MemoryMarshal.GetArrayDataReference(validity);

        // Send to Rust
        return ErrorHelper.Check(
            NativeBindings.pl_series_new_str_simd(
                name,
                ref pData,
                (nuint)(dataBuffer?.Length ?? 0),
                ref pViews,
                ref pValid,
                (nuint)data.Length
            )
        );
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNewStringSimd(string name, string?[] data)
        => SeriesNewStringSimd(name, new ReadOnlySpan<string?>(data));

    public static SeriesHandle SeriesNewGuidFixedBinary(string name, ReadOnlySpan<byte> values, ReadOnlySpan<byte> validity, nuint len)
    {
        ref byte valuesRef = ref (values.IsEmpty ? ref Unsafe.NullRef<byte>() : ref MemoryMarshal.GetReference(values));
        ref byte validityRef = ref (validity.IsEmpty ? ref Unsafe.NullRef<byte>() : ref MemoryMarshal.GetReference(validity));

        return NativeBindings.pl_series_new_guid_fixed_binary(name, ref valuesRef, ref validityRef, len);
    }
    /// <summary>
    /// Create DateTime Series from pre-calculated Microseconds.
    /// </summary>
    /// <param name="name">Series Name</param>
    /// <param name="values">Physical values (Microseconds from 1970-01-01)</param>
    /// <param name="validity">Null bitmap (can be null)</param>
    /// <param name="timeZone">"Asia/Shanghai", "UTC" or null (Naive)</param>
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    public static SeriesHandle SeriesNewDatetime(
        string name,
        ReadOnlySpan<long> values,
        ReadOnlySpan<byte> validity = default,
        string? timeZone = null)
    {
        // Get Values Ref
        ref long pValsRef = ref values.IsEmpty
            ? ref Unsafe.NullRef<long>()
            : ref MemoryMarshal.GetReference(values);

        // Get Validity Ref
        ref byte pValidRef = ref Unsafe.NullRef<byte>();
        if (!validity.IsEmpty)
        {
            pValidRef = ref MemoryMarshal.GetReference(validity);
        }

        return ErrorHelper.Check(
            NativeBindings.pl_series_new_datetime(
                name,
                ref pValsRef,
                ref pValidRef,
                (UIntPtr)values.Length,
                PlTimeUnit.Microseconds,
                timeZone
            )
        );
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNewDatetime(
        string name,
        long[] values,
        byte[]? validity,
        string? timeZone = null)
    {
        return SeriesNewDatetime(
            name,
            new ReadOnlySpan<long>(values),
            validity == null ? default : new ReadOnlySpan<byte>(validity),
            timeZone
        );
    }
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    public static SeriesHandle SeriesNewDate(string name, ReadOnlySpan<int> values, ReadOnlySpan<byte> validity = default)
    {
        ref int pValsRef = ref values.IsEmpty
            ? ref Unsafe.NullRef<int>()
            : ref MemoryMarshal.GetReference(values);

        ref byte pValidRef = ref Unsafe.NullRef<byte>();
        if (!validity.IsEmpty)
        {
            pValidRef = ref MemoryMarshal.GetReference(validity);
        }

        return ErrorHelper.Check(
            NativeBindings.pl_series_new_date(name, ref pValsRef, ref pValidRef, (UIntPtr)values.Length)
        );
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNewDate(string name, int[] values, byte[]? validity = null)
    {
        return SeriesNewDate(
            name,
            new ReadOnlySpan<int>(values),
            validity == null ? default : new ReadOnlySpan<byte>(validity)
        );
    }
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    public static SeriesHandle SeriesNewTime(string name, ReadOnlySpan<long> values, ReadOnlySpan<byte> validity = default)
    {
        // 1. Get Values Ref
        ref long pValsRef = ref values.IsEmpty
            ? ref Unsafe.NullRef<long>()
            : ref MemoryMarshal.GetReference(values);

        // 2. Get Validity Ref
        ref byte pValidRef = ref Unsafe.NullRef<byte>();
        if (!validity.IsEmpty)
        {
            pValidRef = ref MemoryMarshal.GetReference(validity);
        }

        return ErrorHelper.Check(
            NativeBindings.pl_series_new_time(name, ref pValsRef, ref pValidRef, (UIntPtr)values.Length)
        );
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNewTime(string name, long[] values, byte[]? validity = null)
    {
        return SeriesNewTime(
            name,
            new ReadOnlySpan<long>(values),
            validity == null ? default : new ReadOnlySpan<byte>(validity)
        );
    }
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    public static SeriesHandle SeriesNewDuration(string name, ReadOnlySpan<long> values, ReadOnlySpan<byte> validity = default)
    {
        ref long pValsRef = ref values.IsEmpty
            ? ref Unsafe.NullRef<long>()
            : ref MemoryMarshal.GetReference(values);

        ref byte pValidRef = ref Unsafe.NullRef<byte>();
        if (!validity.IsEmpty)
        {
            pValidRef = ref MemoryMarshal.GetReference(validity);
        }

        return ErrorHelper.Check(
            NativeBindings.pl_series_new_duration(
                name,
                ref pValsRef,
                ref pValidRef,
                (UIntPtr)values.Length,
                PlTimeUnit.Microseconds
            )
        );
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNewDuration(string name, long[] values, byte[]? validity = null)
    {
        return SeriesNewDuration(
            name,
            new ReadOnlySpan<long>(values),
            validity == null ? default : new ReadOnlySpan<byte>(validity)
        );
    }
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    public static SeriesHandle SeriesNewDecimal(string name, ReadOnlySpan<Int128> values, ReadOnlySpan<byte> validity, int scale)
    {
        ref Int128 pValsRef = ref values.IsEmpty
            ? ref Unsafe.NullRef<Int128>()
            : ref MemoryMarshal.GetReference(values);

        ref byte pValidRef = ref Unsafe.NullRef<byte>();
        if (!validity.IsEmpty)
        {
            pValidRef = ref MemoryMarshal.GetReference(validity);
        }

        return ErrorHelper.Check(
            NativeBindings.pl_series_new_decimal(
                name,
                ref pValsRef,
                ref pValidRef,
                (UIntPtr)values.Length,
                UIntPtr.Zero, // Precision=0 (Auto)
                (UIntPtr)scale
            )
        );
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNewDecimal(string name, Int128[] values, byte[]? validity, int scale)
    {
        return SeriesNewDecimal(
            name,
            new ReadOnlySpan<Int128>(values),
            validity == null ? default : new ReadOnlySpan<byte>(validity),
            scale
        );
    }
    // =================================================================
    // FixedSizeList (2D Array) Wrapper
    // =================================================================
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    public static SeriesHandle SeriesNewFixedArray<T>(string name, ReadOnlySpan<T> flatData, int width, ReadOnlySpan<byte> validity = default)
        where T : unmanaged
    {
        int flatLen = flatData.Length;
        int height = flatLen / width;

        UIntPtr uFlatLen = (UIntPtr)flatLen;
        UIntPtr uHeight = (UIntPtr)height;
        UIntPtr uWidth = (UIntPtr)width;

        // get data ref
        ref T pDataRef = ref flatData.IsEmpty ? ref Unsafe.NullRef<T>() : ref MemoryMarshal.GetReference(flatData);

        // get Validity ref
        ref byte pValidRef = ref validity.IsEmpty ? ref Unsafe.NullRef<byte>() : ref MemoryMarshal.GetReference(validity);
        if (typeof(T) == typeof(sbyte))
        {
            return ErrorHelper.Check(NativeBindings.pl_series_new_array_i8(
                name, ref Unsafe.As<T, sbyte>(ref pDataRef), uFlatLen, ref pValidRef, uHeight, uWidth));
        }
        else if (typeof(T) == typeof(byte))
        {
            return ErrorHelper.Check(NativeBindings.pl_series_new_array_u8(
                name, ref Unsafe.As<T, byte>(ref pDataRef), uFlatLen, ref pValidRef, uHeight, uWidth));
        }
        else if (typeof(T) == typeof(short))
        {
            return ErrorHelper.Check(NativeBindings.pl_series_new_array_i16(
                name, ref Unsafe.As<T, short>(ref pDataRef), uFlatLen, ref pValidRef, uHeight, uWidth));
        }
        else if (typeof(T) == typeof(ushort))
        {
            return ErrorHelper.Check(NativeBindings.pl_series_new_array_u16(
                name, ref Unsafe.As<T, ushort>(ref pDataRef), uFlatLen, ref pValidRef, uHeight, uWidth));
        }
        else if(typeof(T) == typeof(int))
        {
            return ErrorHelper.Check(NativeBindings.pl_series_new_array_i32(
                name, ref Unsafe.As<T, int>(ref pDataRef), uFlatLen, ref pValidRef, uHeight, uWidth));
        }
        else if(typeof(T) == typeof(uint))
        {
            return ErrorHelper.Check(NativeBindings.pl_series_new_array_u32(
                name, ref Unsafe.As<T, uint>(ref pDataRef), uFlatLen, ref pValidRef, uHeight, uWidth));
        }
        else if (typeof(T) == typeof(long))
        {
            return ErrorHelper.Check(NativeBindings.pl_series_new_array_i64(
                name, ref Unsafe.As<T, long>(ref pDataRef), uFlatLen, ref pValidRef, uHeight, uWidth));
        }
        else if (typeof(T) == typeof(ulong))
        {
            return ErrorHelper.Check(NativeBindings.pl_series_new_array_u64(
                name, ref Unsafe.As<T, ulong>(ref pDataRef), uFlatLen, ref pValidRef, uHeight, uWidth));
        }
        else if (typeof(T) == typeof(Int128))
        {
            return ErrorHelper.Check(NativeBindings.pl_series_new_array_i128(
                name, ref Unsafe.As<T, Int128>(ref pDataRef), uFlatLen, ref pValidRef, uHeight, uWidth));
        }
        else if (typeof(T) == typeof(UInt128))
        {
            return ErrorHelper.Check(NativeBindings.pl_series_new_array_u128(
                name, ref Unsafe.As<T, UInt128>(ref pDataRef), uFlatLen, ref pValidRef, uHeight, uWidth));
        }
        else if (typeof(T) == typeof(Half))
        {
            return ErrorHelper.Check(NativeBindings.pl_series_new_array_f16(
                name, ref Unsafe.As<T, Half>(ref pDataRef), uFlatLen, ref pValidRef, uHeight, uWidth));
        }
        else if (typeof(T) == typeof(float))
        {
            return ErrorHelper.Check(NativeBindings.pl_series_new_array_f32(
                name, ref Unsafe.As<T, float>(ref pDataRef), uFlatLen, ref pValidRef, uHeight, uWidth));
        }
        else if (typeof(T) == typeof(double))
        {
            return ErrorHelper.Check(NativeBindings.pl_series_new_array_f64(
                name, ref Unsafe.As<T, double>(ref pDataRef), uFlatLen, ref pValidRef, uHeight, uWidth));
        }
        else if (typeof(T) == typeof(decimal))
        {
            unsafe
            {
                fixed (T* ptr = &pDataRef)
                {
                    decimal* pDec = (decimal*)ptr;
                    var (int128Values, scale) = DecimalPacker.Pack(pDec, flatLen);

                    ref Int128 pValsRef = ref MemoryMarshal.GetArrayDataReference(int128Values);

                    return ErrorHelper.Check(NativeBindings.pl_series_new_array_decimal(
                        name, ref pValsRef, uFlatLen, ref pValidRef, uHeight, uWidth, (UIntPtr)scale));
                }
            }
        }
        else
        {
            throw new NotSupportedException($"Type '{typeof(T).Name}' is not supported for FixedSizeList Series.");
        }
    }

    /// <summary>
    /// Create Fixed Size Series (Zero-Copy from C# 2D Array).
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNewFixedArray<T>(string name, T[,] data)
        where T : unmanaged
    {
        int width = data.GetLength(1);

        if (data.Length == 0)
        {
            return SeriesNewFixedArray(name, ReadOnlySpan<T>.Empty, width);
        }

        ref T firstElement = ref Unsafe.As<byte, T>(ref MemoryMarshal.GetArrayDataReference(data));

        ReadOnlySpan<T> flatSpan = MemoryMarshal.CreateReadOnlySpan(ref firstElement, data.Length);

        return SeriesNewFixedArray(name, flatSpan, width);
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    public static SeriesHandle SeriesNewStruct(string name, ReadOnlySpan<SeriesHandle> handles)
    {
        int len = handles.Length;
        if (len == 0)
        {
            return ErrorHelper.Check(
                NativeBindings.pl_series_new_struct(name, ref Unsafe.NullRef<IntPtr>(), 0)
            );
        }

        Span<IntPtr> pointers = len <= 128 ? stackalloc IntPtr[len] : new IntPtr[len];
        Span<bool> locks = len <= 128 ? stackalloc bool[len] : new bool[len];

        using var handlesLock = new SafeHandleSpanLock<SeriesHandle>(handles, pointers, locks);

        return ErrorHelper.Check(
            NativeBindings.pl_series_new_struct(
                name,
                ref MemoryMarshal.GetReference(pointers),
                (nuint)len
            )
        );
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SeriesHandle SeriesNewStruct(string name, SeriesHandle[] handles)
        => SeriesNewStruct(name, new ReadOnlySpan<SeriesHandle>(handles));
    public static SeriesHandle CloneSeries(SeriesHandle handle)
        => ErrorHelper.Check(NativeBindings.pl_series_clone(handle));
    // --- Properties ---
    public static string GetSeriesDtypeString(SeriesHandle h)
    {
        var ptr = NativeBindings.pl_series_dtype_str(h);
        return ErrorHelper.CheckString(ptr);
    }
    /// <summary>
    /// Get DataType Handle from Series
    /// </summary>
    public static DataTypeHandle GetSeriesDataType(SeriesHandle handle)
        => ErrorHelper.Check(NativeBindings.pl_series_get_dtype(handle));
    public static long SeriesLen(SeriesHandle handle)
    {
        bool success = NativeBindings.pl_series_len(handle,out uint count);

        ErrorHelper.CheckBool(success);

        return count;
    }
    public static long SeriesApproxNUnique(SeriesHandle series)
    {
        bool success = NativeBindings.pl_series_approx_n_unique(series, out uint count);

        ErrorHelper.CheckBool(success);

        return count;
    }

    public static string SeriesName(SeriesHandle h)
    {
        var ptr = NativeBindings.pl_series_name(h);
        return ErrorHelper.CheckString(ptr) ;
    }

    public static void SeriesRename(SeriesHandle h, string name)
    {

        bool success = NativeBindings.pl_series_rename(h, name);

        ErrorHelper.CheckBool(success);
    }

    public static void SeriesAppend(SeriesHandle h, SeriesHandle other)
    {
        bool success = NativeBindings.pl_series_append(h, other);

        ErrorHelper.CheckBool(success);
    }
    public static void SeriesExtend(SeriesHandle h, SeriesHandle other)
    {
        bool success = NativeBindings.pl_series_extend(h, other);

        ErrorHelper.CheckBool(success);
    }

    // --- DataFrame Conversion ---
    public static DataFrameHandle SeriesToFrame(SeriesHandle h)
        => ErrorHelper.Check(NativeBindings.pl_series_to_frame(h));

    public static sbyte SeriesGetInt8Fast(SeriesHandle s, long idx)
    {
        int code = NativeBindings.pl_series_get_i8_fast(s, (nuint)idx, out sbyte val);

        ErrorHelper.CheckStatus(code);

        return val;
    }
    public static short SeriesGetInt16Fast(SeriesHandle s, long idx)
    {
        int code = NativeBindings.pl_series_get_i16_fast(s, (nuint)idx, out short val);

        ErrorHelper.CheckStatus(code);

        return val;
    }
    public static long SeriesGetInt64Fast(SeriesHandle s, long idx)
    {
        int code = NativeBindings.pl_series_get_i64_fast(s, (nuint)idx, out long val);

        ErrorHelper.CheckStatus(code);

        return val;
    }
    public static int SeriesGetInt32Fast(SeriesHandle s, long idx)
    {
        int code = NativeBindings.pl_series_get_i32_fast(s, (nuint)idx, out int val);

        ErrorHelper.CheckStatus(code);

        return val;
    }
    public static byte SeriesGetUInt8Fast(SeriesHandle s, long idx)
    {
        int code = NativeBindings.pl_series_get_u8_fast(s, (nuint)idx, out byte val);

        ErrorHelper.CheckStatus(code);

        return val;
    }
    public static ushort SeriesGetUInt16Fast(SeriesHandle s, long idx)
    {
        int code = NativeBindings.pl_series_get_u16_fast(s, (nuint)idx, out ushort val);

        ErrorHelper.CheckStatus(code);

        return val;
    }
    public static uint SeriesGetUInt32Fast(SeriesHandle s, long idx)
    {
        int code = NativeBindings.pl_series_get_u32_fast(s, (nuint)idx, out uint val);

        ErrorHelper.CheckStatus(code);

        return val;
    }
    public static ulong SeriesGetUInt64Fast(SeriesHandle s, long idx)
    {
        int code = NativeBindings.pl_series_get_u64_fast(s, (nuint)idx, out ulong val);

        ErrorHelper.CheckStatus(code);

        return val;
    }
    public static Int128 SeriesGetInt128Fast(SeriesHandle s, long idx)
    {
        int status = NativeBindings.pl_series_get_i128_fast(s, (nuint)idx, out Int128 val);

        ErrorHelper.CheckStatus(status);

        return val;
    }
    public static UInt128 SeriesGetUInt128Fast(SeriesHandle s, long idx)
    {
        int status = NativeBindings.pl_series_get_u128_fast(s, (nuint)idx, out UInt128 val);

        ErrorHelper.CheckStatus(status);

        return val;
    }
    public static double SeriesGetDoubleFast(SeriesHandle s, long idx)
    {
        int status = NativeBindings.pl_series_get_f64_fast(s, (nuint)idx, out double val);

        ErrorHelper.CheckStatus(status);

        return val;
    }
    public static float SeriesGetSingleFast(SeriesHandle s, long idx)
    {
        int status = NativeBindings.pl_series_get_f32_fast(s, (nuint)idx, out float val);

        ErrorHelper.CheckStatus(status);

        return val;
    }
    public static Half SeriesGetHalfFast(SeriesHandle s, long idx)
    {
        int status = NativeBindings.pl_series_get_f16_fast(s, (nuint)idx, out Half val);

        ErrorHelper.CheckStatus(status);

        return val;
    }
    public static bool SeriesGetBoolFast(SeriesHandle s, long idx)
    {
        int status = NativeBindings.pl_series_get_bool_fast(
            s,
            (nuint)idx,
            out bool val
        );

        ErrorHelper.CheckStatus(status);

        return val;
    }
    public static unsafe string? SeriesGetStringFast(SeriesHandle handle, long idx)
    {
        int status = NativeBindings.pl_series_get_str_fast(
            handle,
            (nuint)idx,
            out nint ptr,
            out nuint len
        );

        ErrorHelper.CheckStatus(status);

        if (ptr == nint.Zero)
        {
            return null;
        }

        if (len == 0)
        {
            return string.Empty;
        }

        // Zero-copy view directly pointing to Arrow buffer
        ReadOnlySpan<byte> span = new((byte*)ptr, (int)len);
        return Encoding.UTF8.GetString(span);
    }
    public static Guid SeriesGetGuidFast(SeriesHandle handle, long idx)
    {
        int status = NativeBindings.pl_series_get_guid_fast(
            handle,
            (nuint)idx,
            out Guid guid
        );

        ErrorHelper.CheckStatus(status);
        return guid;
    }

    public static unsafe string? SeriesGetCatOrEnumFast(SeriesHandle handle, long idx, PlCategoricalPhysical catSize)
    {
        int status = NativeBindings.pl_series_get_cat_or_enum_str_fast(
            handle,
            (nuint)idx,
            catSize,
            out nint ptr,
            out nuint len
        );

        ErrorHelper.CheckStatus(status);

        if (ptr == nint.Zero)
        {
            return null;
        }

        if (len == 0)
        {
            return string.Empty;
        }

        ReadOnlySpan<byte> span = new((byte*)ptr, (int)len);
        return Encoding.UTF8.GetString(span);
    }
    // Maximum scale supported natively by System.Decimal
    private const int MaxDotNetDecimalScale = 28;

    // Max absolute value that can fit into a 96-bit System.Decimal mantissa (2^96 - 1)
    private static readonly UInt128 MaxDecimalBits = unchecked(((UInt128)1 << 96) - 1);
    /// <summary>
    /// Reads a decimal physical value directly and reconstructs it into a .NET decimal.
    /// Bypasses string conversion and arithmetic division for maximum throughput.
    /// </summary>
    public static decimal SeriesGetDecimalFast(SeriesHandle s, long idx, int scale, int precision)
    {
        int status = NativeBindings.pl_series_get_decimal_fast(
            s,
            (nuint)idx,
            out Int128 val
        );

        ErrorHelper.CheckStatus(status);

        // 1. Check if scale exceeds .NET decimal limits (0..28)
        if (scale is < 0 or > MaxDotNetDecimalScale)
        {
            // Polars Decimal scale is beyond .NET decimal capability
            throw new OverflowException($"Decimal scale {scale} exceeds the maximum supported .NET decimal scale (28).");
        }

        bool isNegative = val < 0;
        UInt128 uval = isNegative ? unchecked((UInt128)(-val)) : unchecked((UInt128)val);

        // 2. Precision & 96-bit mantissa range check
        if (uval > MaxDecimalBits)
        {
            throw new OverflowException($"Decimal value with precision {precision} exceeds the 96-bit capacity of .NET decimal.");
        }

        // 3. Direct zero-division bit decomposition into low, mid, and high 32-bit words
        int low = (int)(uval & 0xFFFF_FFFF);
        int mid = (int)((uval >> 32) & 0xFFFF_FFFF);
        int high = (int)((uval >> 64) & 0xFFFF_FFFF);

        return new decimal(low, mid, high, isNegative, (byte)scale);
    }
    // Date: Days since 1970-01-01
    public static DateOnly SeriesGetDateFast(SeriesHandle s, long idx)
    {
        int status = NativeBindings.pl_series_get_date_fast(
            s,
            (nuint)idx,
            out int days
        );

        ErrorHelper.CheckStatus(status);

        return DateOnly.FromDayNumber(days + IsoTemporal.UnixEpochDayNumber);
    }

    // Time: Nanoseconds since midnight
    public static TimeOnly SeriesGetTimeFast(SeriesHandle s, long idx)
    {
        int status = NativeBindings.pl_series_get_time_fast(
            s,
            (nuint)idx,
            out long ns
        );
        ErrorHelper.CheckStatus(status);

        // .NET Ticks = 100ns
        return new TimeOnly(ns /100);
    }

    // Datetime: Microseconds since 1970-01-01
    public static DateTime SeriesGetDatetimeFast(SeriesHandle s, long idx,PlTimeUnit timeUnit,string? timeZone)
    {
        int status = NativeBindings.pl_series_get_datetime_fast(
            s,
            (nuint)idx,
            out long val
        );

        ErrorHelper.CheckStatus(status);

        long ticks = timeUnit switch
        {
            PlTimeUnit.Nanoseconds => val / 100,             // Nanoseconds (ns)
            PlTimeUnit.Microseconds => val * 10,              // Microseconds (us)
            PlTimeUnit.Milliseconds => val * 10000,           // Milliseconds (ms)
            _ => throw new PolarsException("Unknown TimeUnit returned from Polars.")
        };

        DateTime dt = DateTime.UnixEpoch.AddTicks(ticks);

        // ====================================================================
        // Wall Clock Modification
        // ====================================================================
        if (string.IsNullOrEmpty(timeZone))
        {
            dt = DateTime.SpecifyKind(dt, DateTimeKind.Unspecified);
        }
        else
        {
            dt = DateTime.SpecifyKind(dt, DateTimeKind.Utc);
        }

        return dt;
    }
    public static DateTimeOffset SeriesGetDatetimeOffsetFast(
        SeriesHandle s,
        long idx,
        PlTimeUnit timeUnit,
        TimeZoneInfo? timeZoneInfo)
    {
        int status = NativeBindings.pl_series_get_datetime_fast(
            s,
            (nuint)idx,
            out long val
        );

        ErrorHelper.CheckStatus(status);

        long ticks = timeUnit switch
        {
            PlTimeUnit.Nanoseconds => val / 100,           // 100ns per tick
            PlTimeUnit.Microseconds => val * 10,
            PlTimeUnit.Milliseconds => val * 10000,
            _ => throw new PolarsException("Unknown TimeUnit returned from Polars.")
        };

        DateTimeOffset dtoUtc = DateTimeOffset.UnixEpoch.AddTicks(ticks);

        if (timeZoneInfo is null)
        {
            return dtoUtc;
        }

        TimeSpan offset = timeZoneInfo.GetUtcOffset(dtoUtc);
        return dtoUtc.ToOffset(offset);
    }

    // Duration
    public static TimeSpan SeriesGetDurationFast(SeriesHandle s, long idx,PlTimeUnit timeUnit)
    {
        int status = NativeBindings.pl_series_get_duration_fast(s, (nuint)idx, out long val);

        ErrorHelper.CheckStatus(status);

        return timeUnit switch
        {
            PlTimeUnit.Nanoseconds => TimeSpan.FromTicks(val / 100),       // Nanoseconds
            PlTimeUnit.Microseconds => TimeSpan.FromTicks(val * 10),        // Microseconds
            PlTimeUnit.Milliseconds => TimeSpan.FromMilliseconds(val),      // Milliseconds
            _ => throw new PolarsException("Unknown TimeUnit")
        };
    }
    // --- Arrow Integration ---

    public static unsafe IArrowArray SeriesToArrow(SeriesHandle h)
    {
        using var contextHandle = NativeBindings.pl_series_to_arrow(h);

        var cArray = new CArrowArray();
        var cSchema = new CArrowSchema();

        bool arraySuccess = NativeBindings.pl_arrow_array_export(contextHandle, out cArray);
        ErrorHelper.CheckBool(arraySuccess);

        bool schemaSuccess = NativeBindings.pl_arrow_schema_export(contextHandle, out cSchema);
        ErrorHelper.CheckBool(schemaSuccess);

        Field importedField;
        try
        {
            importedField = Polars.NET.Core.Arrow.WideIntegerFormats.ImportField(&cSchema);
        }
        catch
        {
            ArrowCImport.Release((CArrowArray*)&cArray);
            throw;
        }
        finally
        {
            ArrowCImport.Release(&cSchema); // ours: the engine exported it for this call
        }
        return ArrowCImport.ImportArray(&cArray, importedField.DataType);
    }
    /// <summary>
    /// Imports an Arrow Array via C Data Interface.
    /// </summary>
    public static unsafe SeriesHandle SeriesFromArrow(string name, CArrowArray* cArray, CArrowSchema* cSchema)
        => ErrorHelper.Check(NativeBindings.pl_arrow_to_series(name, cArray, cSchema));
    public static SeriesHandle SeriesCast(SeriesHandle series, DataTypeHandle dtype, bool strict, bool wrapNumerical)
        => ErrorHelper.Check(NativeBindings.pl_series_cast(series, dtype, strict, wrapNumerical));
    public static SeriesHandle SeriesIsNull(SeriesHandle s) => ErrorHelper.Check(NativeBindings.pl_series_is_null(s));
    public static SeriesHandle SeriesIsNotNull(SeriesHandle s) => ErrorHelper.Check(NativeBindings.pl_series_is_not_null(s));
    public static SeriesHandle SeriesDropNulls(SeriesHandle s) => ErrorHelper.Check(NativeBindings.pl_series_drop_nulls(s));
    public static bool SeriesIsNullAtFast(SeriesHandle s, long idx)
    {
        int status = NativeBindings.pl_series_is_null_at_fast(s, (nuint)idx, out bool isNull);

        ErrorHelper.CheckStatus(status);

        return isNull;
    }
    public static SeriesHandle SeriesIsNan(SeriesHandle s) => ErrorHelper.Check(NativeBindings.pl_series_is_nan(s));
    public static SeriesHandle SeriesIsNotNan(SeriesHandle s) => ErrorHelper.Check(NativeBindings.pl_series_is_not_nan(s));
    public static SeriesHandle SeriesIsFinite(SeriesHandle s) => ErrorHelper.Check(NativeBindings.pl_series_is_finite(s));
    public static SeriesHandle SeriesIsInfinite(SeriesHandle s) => ErrorHelper.Check(NativeBindings.pl_series_is_infinite(s));
    public static long SeriesNullCount(SeriesHandle s)
    {
        bool success = NativeBindings.pl_series_null_count(s, out uint count);

        ErrorHelper.CheckBool(success);

        return count;
    }
    public static SeriesHandle SeriesUnique(SeriesHandle handle) => ErrorHelper.Check(NativeBindings.pl_series_unique(handle));
    public static SeriesHandle SeriesUniqueStable(SeriesHandle handle) => ErrorHelper.Check(NativeBindings.pl_series_unique_stable(handle));
    public static long SeriesNUnique(SeriesHandle handle)
    {
        bool success = NativeBindings.pl_series_n_unique(handle,out uint count);

        ErrorHelper.CheckBool(success);

        return count;
    }
    public static SeriesHandle SeriesReshape(SeriesHandle series, ReadOnlySpan<long> dimensions)
        => ErrorHelper.Check(NativeBindings.pl_series_reshape(series, dimensions, (nuint)dimensions.Length));

    // Ops
    public static SeriesHandle SeriesAdd(SeriesHandle s1, SeriesHandle s2) => ErrorHelper.Check(NativeBindings.pl_series_add(s1, s2));
    public static SeriesHandle SeriesSub(SeriesHandle s1, SeriesHandle s2) => ErrorHelper.Check(NativeBindings.pl_series_sub(s1, s2));
    public static SeriesHandle SeriesMul(SeriesHandle s1, SeriesHandle s2) => ErrorHelper.Check(NativeBindings.pl_series_mul(s1, s2));
    public static SeriesHandle SeriesDiv(SeriesHandle s1, SeriesHandle s2) => ErrorHelper.Check(NativeBindings.pl_series_div(s1, s2));
    public static SeriesHandle SeriesRem(SeriesHandle s1, SeriesHandle s2) => ErrorHelper.Check(NativeBindings.pl_series_rem(s1, s2));

    public static SeriesHandle SeriesEq(SeriesHandle s1, SeriesHandle s2) => ErrorHelper.Check(NativeBindings.pl_series_eq(s1, s2));
    public static SeriesHandle SeriesEqMissing(SeriesHandle s1, SeriesHandle s2) => ErrorHelper.Check(NativeBindings.pl_series_eq_missing(s1, s2));
    public static SeriesHandle SeriesNeq(SeriesHandle s1, SeriesHandle s2) => ErrorHelper.Check(NativeBindings.pl_series_neq(s1, s2));
    public static SeriesHandle SeriesNeqMissing(SeriesHandle s1, SeriesHandle s2) => ErrorHelper.Check(NativeBindings.pl_series_neq_missing(s1, s2));
    public static SeriesHandle SeriesGt(SeriesHandle s1, SeriesHandle s2) => ErrorHelper.Check(NativeBindings.pl_series_gt(s1, s2));
    public static SeriesHandle SeriesLt(SeriesHandle s1, SeriesHandle s2) => ErrorHelper.Check(NativeBindings.pl_series_lt(s1, s2));
    public static SeriesHandle SeriesGtEq(SeriesHandle s1, SeriesHandle s2) => ErrorHelper.Check(NativeBindings.pl_series_gt_eq(s1, s2));
    public static SeriesHandle SeriesLtEq(SeriesHandle s1, SeriesHandle s2) => ErrorHelper.Check(NativeBindings.pl_series_lt_eq(s1, s2));

    // Aggs
    public static SeriesHandle SeriesSum(SeriesHandle s) => ErrorHelper.Check(NativeBindings.pl_series_sum(s));
    public static SeriesHandle SeriesMean(SeriesHandle s) => ErrorHelper.Check(NativeBindings.pl_series_mean(s));
    public static SeriesHandle SeriesMin(SeriesHandle s) => ErrorHelper.Check(NativeBindings.pl_series_min(s));
    public static SeriesHandle SeriesMax(SeriesHandle s) => ErrorHelper.Check(NativeBindings.pl_series_max(s));
    public static SeriesHandle SeriesMode(SeriesHandle s,bool maintainOrder) => ErrorHelper.Check(NativeBindings.pl_series_mode(s,maintainOrder));
    public static SeriesHandle SeriesNot(SeriesHandle s) => ErrorHelper.Check(NativeBindings.pl_series_not(s));

    // Slice
    public static SeriesHandle SeriesSlice(SeriesHandle handle, long offset, ulong length)
        => ErrorHelper.Check(NativeBindings.pl_series_slice(handle, offset, (UIntPtr)length));
    public static SeriesHandle SeriesTake(SeriesHandle series, SeriesHandle indices)
        => ErrorHelper.Check(NativeBindings.pl_series_take(series,indices));
    // Sort
    public static SeriesHandle SeriesSort(
        SeriesHandle series,
        bool descending = false,
        bool nullsLast = false,
        bool multithreaded = true,
        bool maintainOrder = false
    )
    {
        return ErrorHelper.Check(NativeBindings.pl_series_sort(
            series,
            descending,
            nullsLast,
            multithreaded,
            maintainOrder
        ));
    }
    public static SeriesHandle SeriesFilter(
        SeriesHandle series,
        SeriesHandle predicate
    )
    {
        return ErrorHelper.Check(NativeBindings.pl_series_filter(
            series,
            predicate
        ));
    }
    public static DataFrameHandle SeriesStructUnnest(SeriesHandle series)
        => ErrorHelper.Check(NativeBindings.pl_series_struct_unnest(series));
    public static DataFrameHandle SeriesValueCounts(
        SeriesHandle series,
        bool sort,
        bool parallel,
        string? name,
        bool normalize)
    {
        string realName = name ?? (normalize ? "proportion" : "count");
        return ErrorHelper.Check(NativeBindings.pl_series_value_counts(
            series,
            sort,
            parallel,
            realName,
            normalize
        ));
    }
    public static string SeriesToString(SeriesHandle handle)
    {
        int status = NativeBindings.pl_series_to_string(handle, out IntPtr ptr, out nuint len);
        ErrorHelper.CheckStatus(status);
        return ErrorHelper.CheckUtf8String(ptr, len);
    }
    public static bool SeriesIsSorted(SeriesHandle handle,bool descending,bool nullsLast)
    {
        int code = NativeBindings.pl_series_is_sorted(handle,descending,nullsLast,out bool state);
        ErrorHelper.CheckStatus(code);
        return state;
    }
    public static SeriesHandle SeriesSetWithMask(SeriesHandle series,SeriesHandle mask, SeriesHandle value)
        => ErrorHelper.Check(NativeBindings.pl_series_set_with_mask(series,mask,value));
    public static SeriesHandle SeriesSetWithIndex(SeriesHandle series,SeriesHandle index, SeriesHandle value)
        => ErrorHelper.Check(NativeBindings.pl_series_scatter_indices(series,index,value));
    public static SeriesHandle SeriesZipWith(SeriesHandle series,SeriesHandle mask, SeriesHandle other)
        => ErrorHelper.Check(NativeBindings.pl_series_zip_with(series,mask,other));
    public static SeriesHandle SeriesSetSortedFlag(SeriesHandle handle,bool descending)
        => ErrorHelper.Check(NativeBindings.pl_series_set_sorted_flag(handle,descending));
    public static PlSortStateFlags SeriesGetSortedFlags(SeriesHandle handle)
    {
        int status = NativeBindings.pl_series_get_sorted_flags(handle, out PlSortStateFlags flags);
        ErrorHelper.CheckStatus(status);
        return flags;
    }
    public static DataFrameHandle SeriesToDummies(SeriesHandle series,string? separator,bool dropFirst,bool dropNulls)
        => ErrorHelper.Check(NativeBindings.pl_series_to_dummies(series,separator,dropFirst,dropNulls));
    public static SeriesHandle SeriesNewFromIndex(SeriesHandle series,long index,long length)
        => ErrorHelper.Check(NativeBindings.pl_series_new_from_index(series,(nuint)index,(nuint)length));
    public static bool SeriesEquals(SeriesHandle left,SeriesHandle right)
    {
        int status = NativeBindings.pl_series_equals(left,right,out bool result);
        ErrorHelper.CheckStatus(status);
        return result;
    }
    public static ulong SeriesHash(SeriesHandle series)
    {
        int status = NativeBindings.pl_series_hash(series,out ulong hash);
        ErrorHelper.CheckStatus(status);
        return hash;
    }
    public static SeriesHandle SeriesToPhysical(SeriesHandle s)
        => ErrorHelper.Check(NativeBindings.pl_series_to_physical(s));
    public static SeriesHandle SeriesNewEmpty(string name,DataTypeHandle dtype)
        => ErrorHelper.Check(NativeBindings.pl_series_new_empty(name,dtype));
    public static SeriesHandle SeriesNewNull(string name,long length)
        => ErrorHelper.Check(NativeBindings.pl_series_new_null(name,(nuint)length));
    public static SeriesHandle SeriesClear(SeriesHandle series)
        => ErrorHelper.Check(NativeBindings.pl_series_clear(series));
}
