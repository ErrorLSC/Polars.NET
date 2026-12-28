using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Arrow.Compute;

/// <summary>Record batches cut without copying.</summary>
public static class ArrowBatches
{
    /// <summary>
    /// The first <paramref name="rows"/> rows of <paramref name="batch"/>, over its memory (no copy): the cut takes the
    /// batch's buffers over (disposing it releases them all), so the batch itself is no longer disposed. A batch of no
    /// more rows comes back as it is.
    /// </summary>
    public static RecordBatch Head(RecordBatch batch, int rows)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(rows);
        return rows >= batch.Length ? batch : new RecordBatch(batch.Schema, [.. batch.Arrays.Select(a => ArrowArrayFactory.Slice(a, 0, rows))], rows);
    }

    /// <summary>The rows of <paramref name="batch"/> behind its first <paramref name="rows"/>, over its memory, which the cut takes over as <see cref="Head"/> does.</summary>
    internal static RecordBatch Behind(RecordBatch batch, int rows)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(rows);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(rows, batch.Length);
        int left = batch.Length - rows;
        return rows == 0 ? batch : new RecordBatch(batch.Schema, [.. batch.Arrays.Select(a => ArrowArrayFactory.Slice(a, rows, left))], left);
    }

    /// <summary>
    /// The <paramref name="length"/> rows of <paramref name="columns"/> from <paramref name="start"/> as a batch of its own over their
    /// memory (no copy): each buffer counts a reference more, so the batch is disposed on its own, before or after the arrays it was
    /// cut from. It keeps their buffers whole, however few its rows; and it keeps them alive only where they can be
    /// (<see cref="HoldsItsMemory"/>). Without columns it has its length alone.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">A column has no such rows.</exception>
    public static RecordBatch SliceShared(Schema schema, ReadOnlySpan<IArrowArray> columns, int start, int length)
    {
        var slices = new IArrowArray[columns.Length];
        try
        {
            for (int c = 0; c < slices.Length; c++) slices[c] = SliceShared(columns[c], start, length);
            return new(schema, slices, length);
        }
        catch
        {
            foreach (IArrowArray? slice in slices) slice?.Dispose();
            throw;
        }
    }

    /// <summary>The same of one array. How many of the rows are null is counted here, once, where the array did not say.</summary>
    /// <exception cref="ArgumentOutOfRangeException">The array has no such rows.</exception>
    public static IArrowArray SliceShared(IArrowArray array, int start, int length)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(start);
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(length, array.Length - start);
        ArrayData slice = array.Data.SliceShared(start, length);
        try
        {
            // A part of an array with nulls does not know how many it has: whoever asks first would count them, each reader of a copy again.
            if (slice.NullCount < 0 && slice.Buffers is [{ IsEmpty: false } validity, ..])
            {
                slice = new(slice.DataType, length, length - BitUtility.CountBits(validity.Span, slice.Offset, length), slice.Offset, slice.Buffers, slice.Children, slice.Dictionary);
            }
            return ArrowArrayFactory.BuildArray(slice);
        }
        catch
        {
            slice.Dispose();
            throw;
        }
    }

    /// <summary>
    /// The <paramref name="length"/> rows from <paramref name="start"/> of a string or binary array with 32-bit offsets as an array
    /// of views of its own (<paramref name="type"/>: the view type), over the same bytes: the views are made here (16 bytes a row,
    /// values of up to 12 bytes inline), and so is the validity where a row is null (an array has one offset for all its buffers);
    /// the value bytes are the array's data buffer, which counts a reference more and is kept whole, as a slice keeps it
    /// (<see cref="SliceShared(IArrowArray, int, int)"/>; alive only where it can be: <see cref="HoldsItsMemory"/>). No value is copied.
    /// </summary>
    /// <exception cref="ArgumentException">The array is of another layout, <paramref name="type"/> not a view type, or its buffers hold fewer values than it says.</exception>
    /// <exception cref="ArgumentOutOfRangeException">The array has no such rows.</exception>
    /// <exception cref="InvalidDataException">A value's offsets lie outside the data buffer.</exception>
    public static unsafe IArrowArray ViewsShared(IArrowArray array, IArrowType type, int start, int length)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(start);
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(length, array.Length - start);
        ArrayData data = array.Data;
        if (data.DataType is not (StringType or BinaryType)) throw new ArgumentException($"A {data.DataType.Name} array has no 32-bit offsets to make views of.", nameof(array));
        if (type is not (StringViewType or BinaryViewType)) throw new ArgumentException($"{type.Name} is not a type of views.", nameof(type));
        if (length == 0) return ArrowArrayFactory.BuildArray(new ArrayData(type, 0, 0, 0, [ArrowBuffer.Empty, ArrowBuffer.Empty]));
        long first = (long)data.Offset + start;
        if (data.Buffers.Length < 3 || data.Buffers[1].Length < (first + length + 1) * sizeof(int))
            throw new ArgumentException($"A {data.DataType.Name} array of {data.Length} rows from {data.Offset} holds fewer values.", nameof(array));
        ArrowBuffer bytes = data.Buffers[2];
        int words = Masks.Words(length), nulls = 0;
        // Every byte of both is written: the views one by one, the validity by whole words with the bits past the last row clear.
        byte* views = NativeMemoryPool.Alloc(16L * length), validity = null;
        try
        {
            ReadOnlySpan<ulong> valid = default;
            if (ValueTypes.HasNulls(data))
            {
                validity = NativeMemoryPool.Alloc(8L * words);
                Span<ulong> bits = new(validity, words);
                Masks.Load(data.Buffers[0].Span, first, length, bits);
                nulls = length - Masks.Count(bits);
                if (nulls > 0) valid = bits;
                else
                {
                    NativeMemoryPool.Free(validity);
                    validity = null;
                }
            }
            fixed (byte* offsets = data.Buffers[1].Span, values = bytes.Span)
            {
                NativeBinaryViewBuilder.Views((int*)offsets + first, values, bytes.Length, valid, length, (Int128*)views);
            }
            ArrowBuffer held = bytes.IsEmpty ? ArrowBuffer.Empty : bytes.Retain();
            try
            {
                ArrowBuffer ofValidity = validity == null ? ArrowBuffer.Empty : NativeBatchExport.NewBuffer(PooledArrowAllocator.Adopt(validity, 8 * words));
                validity = null;
                ArrowBuffer ofViews = NativeBatchExport.NewBuffer(PooledArrowAllocator.Adopt(views, checked(16 * length)));
                views = null;
                ArrayData made = new(type, length, nulls, 0, bytes.IsEmpty ? [ofValidity, ofViews] : [ofValidity, ofViews, held]);
                held = ArrowBuffer.Empty;
                try
                {
                    return ArrowArrayFactory.BuildArray(made);
                }
                catch
                {
                    made.Dispose();
                    throw;
                }
            }
            finally
            {
                held.Dispose();
            }
        }
        finally
        {
            if (views != null) NativeMemoryPool.Free(views);
            if (validity != null) NativeMemoryPool.Free(validity);
        }
    }

    /// <summary>
    /// Whether a shared slice of <paramref name="data"/> (<see cref="SliceShared(IArrowArray, int, int)"/>, <c>ArrayData.SliceShared</c>)
    /// keeps its memory alive once the array itself is disposed: every buffer, also of its children and its dictionary, is empty,
    /// counts its references, or lies in a managed array. A buffer made of bare memory (the public <c>ArrowBuffer(ReadOnlyMemory)</c>
    /// constructor over native memory, or a memory manager's) is only an alias: its slice dangles when the owner frees it, so
    /// whoever hands slices on past the array's life copies such an array instead.
    /// </summary>
    public static bool HoldsItsMemory(ArrayData data)
    {
        foreach (ArrowBuffer buffer in data.Buffers ?? [])
        {
            if (!Held(buffer)) return false;
        }
        foreach (ArrayData? child in data.Children ?? [])
        {
            if (child is not null && !HoldsItsMemory(child)) return false;
        }
        return data.Dictionary is null || HoldsItsMemory(data.Dictionary);

        static bool Held(ArrowBuffer buffer)
        {
            if (buffer.IsEmpty) return true;
            // A buffer with an owner keeps its memory behind a handle that counts references, and this field empty.
            if (BareMemory(ref buffer).IsEmpty) return true;
            return MemoryMarshal.TryGetArray(buffer.Memory, out _);
        }
    }

    // The memory a buffer was made of where it has no owner (Apache.Arrow's private field; a test fails when it is no longer there).
    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_memory")]
    private static extern ref ReadOnlyMemory<byte> BareMemory(ref ArrowBuffer buffer);
}
