using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Kaminari.Sazanami.Kernels;

/// <summary>Small vector kernels over spans, written with the portable vector APIs (the same code on x64 and arm64).</summary>
internal static class VectorKernels
{
    /// <summary>Adds <paramref name="value"/> to every value (wrapping), with vector adds.</summary>
    public static void AddInPlace(Span<int> values, int value)
    {
        int i = 0;
        if (Vector.IsHardwareAccelerated && values.Length >= Vector<int>.Count)
        {
            var add = new Vector<int>(value);
            Span<Vector<int>> vectors = MemoryMarshal.Cast<int, Vector<int>>(values);
            for (int v = 0; v < vectors.Length; v++) vectors[v] += add;
            i = vectors.Length * Vector<int>.Count;
        }
        for (; i < values.Length; i++) values[i] = unchecked(values[i] + value);
    }

    /// <summary>The largest value read as unsigned (a negative index counts as huge), with vector compares.</summary>
    public static uint MaxUnsigned(ReadOnlySpan<int> values)
    {
        ReadOnlySpan<uint> u = MemoryMarshal.Cast<int, uint>(values);
        int i = 0;
        uint max = 0;
        if (Vector.IsHardwareAccelerated && u.Length >= Vector<uint>.Count)
        {
            var acc = Vector<uint>.Zero;
            for (; i + Vector<uint>.Count <= u.Length; i += Vector<uint>.Count) acc = Vector.Max(acc, new Vector<uint>(u[i..]));
            for (int k = 0; k < Vector<uint>.Count; k++) max = Math.Max(max, acc[k]);
        }
        for (; i < u.Length; i++) max = Math.Max(max, u[i]);
        return max;
    }

    /// <summary>
    /// Where zero byte number <paramref name="n"/> (from 0) lies, or -1 when there are no more than <paramref name="n"/>;
    /// <paramref name="zeros"/>: the zero bytes before it (<paramref name="n"/>), or all of them. 64 bytes at a time
    /// (vector compares into a word); Dremel repetition levels count records so (a record starts at level 0).
    /// </summary>
    public static int IndexOfNthZero(ReadOnlySpan<byte> bytes, int n, out int zeros)
    {
        ref byte p = ref MemoryMarshal.GetReference(bytes);
        int i = 0, count = 0;
        for (; i + 64 <= bytes.Length; i += 64)
        {
            ulong word = ~MaskExpand.Word(ref Unsafe.Add(ref p, i));
            int here = BitOperations.PopCount(word);
            if (here > n - count)
            {
                for (int k = count; k < n; k++) word &= word - 1;
                zeros = n;
                return i + BitOperations.TrailingZeroCount(word);
            }
            count += here;
        }
        for (; i < bytes.Length; i++)
        {
            if (bytes[i] != 0) continue;
            if (count == n)
            {
                zeros = n;
                return i;
            }
            count++;
        }
        zeros = count;
        return -1;
    }
}
