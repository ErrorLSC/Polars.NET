using System.Numerics.Tensors;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.TensorInterop;

public static partial class ArrowTensorInterop
{
    public static ReadOnlySpan<T> AsReadOnlySpan<T>(this IArrowArray array) where T : unmanaged
        => ExtractFlatPhysicalSpan<T>(array, out _);

    public static ReadOnlyTensorSpan<T> AsTensorSpan<T>(this IArrowArray array) where T : unmanaged
    {
        ReadOnlySpan<T> flatSpan = ExtractFlatPhysicalSpan<T>(array, out int rows);

        if (rows == 0) return new ReadOnlyTensorSpan<T>(flatSpan, [0, 0]);

        int cols = flatSpan.Length / rows;
        if (flatSpan.Length % rows != 0)
            throw new InvalidOperationException("Jagged arrays cannot be implicitly converted to a 2D Tensor. Please provide a specific shape.");

        return new ReadOnlyTensorSpan<T>(flatSpan, [rows, cols]);
    }

    public static ReadOnlyTensorSpan<T> AsTransposedTensorSpan<T>(this IArrowArray array) where T : unmanaged
    {
        ReadOnlySpan<T> flatSpan = ExtractFlatPhysicalSpan<T>(array, out int rows);

        if (rows == 0) return new ReadOnlyTensorSpan<T>(flatSpan, [0, 0], [1, 1]);

        int cols = flatSpan.Length / rows;
        if (flatSpan.Length % rows != 0)
            throw new InvalidOperationException("Jagged arrays cannot be implicitly converted to a 2D Tensor. Please provide a specific shape.");
        return new ReadOnlyTensorSpan<T>(flatSpan, [cols, rows], [1, cols]);
    }

    public static ReadOnlyTensorSpan<T> AsTensorSpan<T>(this IArrowArray array, ReadOnlySpan<nint> shape) where T : unmanaged
    {
        ReadOnlySpan<T> flatSpan = array.AsReadOnlySpan<T>();

        nint requiredElements = 1;
        foreach (nint dim in shape) requiredElements *= dim;

        if (requiredElements != flatSpan.Length)
            throw new ArgumentException($"Shape mismatch! Memory has {flatSpan.Length} elements, shape requires {requiredElements}.");

        return new ReadOnlyTensorSpan<T>(flatSpan, shape);
    }
    public static Tensor<T> AsTensor<T>(this IArrowArray array) where T : unmanaged
    {
        var tensorSpan = array.AsTensorSpan<T>();

        int totalElements = (int)tensorSpan.FlattenedLength;
        T[] uninitArray = GC.AllocateUninitializedArray<T>(totalElements);

        var heapTensor = Tensor.Create(uninitArray, tensorSpan.Lengths);

        tensorSpan.CopyTo(heapTensor.AsTensorSpan());

        return heapTensor;
    }
    public static Tensor<T> AsTensor<T>(this IArrowArray array, ReadOnlySpan<nint> shape) where T : unmanaged
    {
        var tensorSpan = array.AsTensorSpan<T>(shape);

        int totalElements = (int)tensorSpan.FlattenedLength;
        T[] uninitArray = GC.AllocateUninitializedArray<T>(totalElements);

        var heapTensor = Tensor.Create(uninitArray, shape);

        tensorSpan.CopyTo(heapTensor.AsTensorSpan());

        return heapTensor;
    }
    public static unsafe (nint Pointer, long[] Shape) GetNativePointers<T>(this IArrowArray array) where T : unmanaged
    {
        ReadOnlySpan<T> flatSpan = array.AsReadOnlySpan<T>();

        ref T refData = ref MemoryMarshal.GetReference(flatSpan);
        nint ptr = (nint)Unsafe.AsPointer(ref refData);

        var metadataSpan = array.AsTensorSpan<T>();
        long[] shape = new long[metadataSpan.Rank];
        for (int i = 0; i < metadataSpan.Rank; i++)
        {
            shape[i] = metadataSpan.Lengths[i];
        }

        return (ptr, shape);
    }
    public static unsafe (nint Pointer, long[] Shape) GetNativePointers<T>(this IArrowArray array, ReadOnlySpan<nint> shape) where T : unmanaged
    {
        ReadOnlySpan<T> flatSpan = array.AsReadOnlySpan<T>();
        ref T refData = ref MemoryMarshal.GetReference(flatSpan);
        nint ptr = (nint)Unsafe.AsPointer(ref refData);

        long totalElements = 1;
        long[] returnShape = new long[shape.Length];
        for (int i = 0; i < shape.Length; i++)
        {
            totalElements *= shape[i];
            returnShape[i] = shape[i];
        }

        if (totalElements != flatSpan.Length)
        {
            throw new ArgumentException(
                $"Shape mismatch! The requested shape requires {totalElements} elements, " +
                $"but the underlying Series physical memory only has {flatSpan.Length} elements. " +
                "You cannot reshape into a size that does not match the exact memory footprint."
            );
        }

        return (ptr, returnShape);
    }
    private static void EnsureTypeMatch<T>(IArrowType arrowType) where T : unmanaged
    {
        Type expectedNetType = ArrowTypeResolver.GetNetTypeFromArrowType(arrowType);

        if (typeof(T) != expectedNetType)
        {
            throw new InvalidOperationException(
                $"Type mismatch! The underlying Arrow type is '{arrowType.Name}', which maps to .NET type '{expectedNetType.Name}'. " +
                $"Cannot safely cast it to requested Tensor type '{typeof(T).Name}'.");
        }
    }

    private static ReadOnlySpan<T> ExtractFlatPhysicalSpan<T>(IArrowArray array, out int topLevelRows) where T : unmanaged
    {
        topLevelRows = array.Length;

        // The slots read, from the start of the current level (its own Data.Offset not counted: each level adds it once).
        IArrowArray current = array;
        int start = 0;
        int length = array.Length;

        while (true)
        {
            if (current is MapArray)
                throw new NotSupportedException(
                    "A map column has no tensor form: its values are key / value entries. Take the values as a list first "
                    + "(MapOps.Values()), or turn the keys you need into columns (MapOps.Get(key)).");
            if (current is FixedSizeListArray fixedList)
            {
                RefuseNulls(current.Data, start, length, "some of its lists are null");
                int listSize = ((FixedSizeListType)fixedList.Data.DataType).ListSize;

                // Values is the whole child, not the slice's part of it.
                start = (fixedList.Data.Offset + start) * listSize;
                length *= listSize;
                current = fixedList.Values;
            }
            else if (current is ListArray list)
            {
                RefuseNulls(current.Data, start, length, "some of its lists are null");
                // ValueOffsets starts at the slice's first list; its entries are positions in the whole child.
                if (length > 0)
                {
                    int first = list.ValueOffsets[start];
                    length = list.ValueOffsets[start + length] - first;
                    start = first;
                }
                else start = 0;
                current = list.Values;
            }
            else
            {
                break;
            }
        }

        EnsureTypeMatch<T>(current.Data.DataType);

        RefuseNulls(current.Data, start, length, "it holds null values");

        if (current.Data.Buffers.Length < 2)
            throw new InvalidOperationException("Invalid Arrow memory layout for primitive type.");

        return MemoryMarshal.Cast<byte, T>(current.Data.Buffers[1].Span).Slice(current.Data.Offset + start, length);

        // Only the slots read count: a slice's neighbours may hold nulls.
        static void RefuseNulls(ArrayData data, int start, int length, string what)
        {
            if (length == 0 || data.NullCount == 0 || data.Buffers.Length == 0 || data.Buffers[0].IsEmpty) return;
            if (Bits.Count(data.Buffers[0].Span, data.Offset + start, length) == length) return;
            throw new InvalidOperationException(
                $"Cannot extract Tensor memory: {what}. Fill them (FillNull) or drop them (DropNulls) first.");
        }
    }
}
