using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;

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
