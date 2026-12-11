using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Interop;

namespace Kaminari.Sazanami.Arrow.Compute;

/// <summary>
/// Keeps the rows of an Arrow array (flat, or structs, lists, maps and fixed-size lists of them) that a row mask selects (<see cref="Masks"/> layout), in a new array over
/// native memory of its own (freed when it is disposed, as the arrays of <see cref="NativeBatchExport"/>). The input
/// is left as it is; it must stay alive while it is filtered.
/// </summary>
/// <remarks>
/// Values are gathered word by word (whole words of selected rows copied at once, set bits otherwise); no shuffle
/// tables, which the .NET 8 runtime does not accelerate. Long values of views and the dictionaries of dictionary
/// arrays are shared with the input instead of copied when the input's memory is a native batch's
/// (<see cref="NativeBatchExport.TryShare"/>): the result then keeps that memory until it is disposed. Views are
/// shared only when enough rows are kept (<see cref="ShareViewDataFrom"/>): a few rows would hold a whole batch's bytes.
/// Output buffers are not zeroed first: every kernel writes each of their bytes (bitmaps whole words, the bits past the
/// last row clear; one value, offset or byte per row or byte kept), as many as the mask selects. Zeroing them was 41 %
/// of the samples of an ORC read keeping a deletion vector's rows.
/// </remarks>
internal static unsafe class ArrowFilter
{
    /// <summary>The share of a view array's rows from which its data buffers are shared rather than the kept values copied.</summary>
    internal const double ShareViewDataFrom = 0.125;

    /// <summary>
    /// The rows of <paramref name="array"/> whose bits are set in <paramref name="selected"/> (bits past its length
    /// are ignored). <paramref name="shareViewData"/> forces sharing (true) or copying (false) of long view values;
    /// null decides by the rows kept.
    /// </summary>
    /// <exception cref="NotSupportedException">A type without a native layout here (list views, unions, run-end encoded).</exception>
    public static IArrowArray Filter(IArrowArray array, ReadOnlySpan<ulong> selected, bool? shareViewData = null)
    {
        ArgumentNullException.ThrowIfNull(array);
        ArrayData data = array.Data;
        int length = data.Length;
        if (selected.Length < Masks.Words(length)) throw new ArgumentException($"The mask holds fewer than {length} bits.", nameof(selected));
        int count = Count(selected, length);
        if (data.DataType is NullType) return new NullArray(count);
        var export = new NativeBatchExport();
        try
        {
            return export.ImportArray(Build(export, data, selected, count, shareViewData), data.DataType);
        }
        catch
        {
            export.FreeAll();
            throw;
        }
    }

    private static int Count(ReadOnlySpan<ulong> selected, int length)
    {
        int words = Masks.Words(length);
        if (words == 0) return 0;
        return Masks.Count(selected[..(words - 1)]) + BitOperations.PopCount(selected[words - 1] & Masks.LastWord(length));
    }

    /// <summary>Word <paramref name="w"/> of the mask, without the bits past the last row.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong Word(ReadOnlySpan<ulong> selected, int w, int length) =>
        (w << 6) + 64 <= length ? selected[w] : selected[w] & Masks.LastWord(length);

    private static NativeCArray* Build(NativeBatchExport export, ArrayData data, ReadOnlySpan<ulong> selected, int count, bool? shareViewData)
    {
        int length = data.Length;
        nint validity = 0;
        long nulls = 0;
        // A null array (no buffers at all: nested ones reach here) has no validity to gather.
        if (data.NullCount != 0 && data.Buffers.Length > 0 && !data.Buffers[0].IsEmpty)
        {
            var bits = (ulong*)export.AllocateUninitialized(Masks.Words(count) * 8L);
            int set = GatherBits(data.Buffers[0].Span, data.Offset, selected, length, bits);
            nulls = count - set;
            if (nulls > 0) validity = (nint)bits;
        }

        switch (data.DataType)
        {
            case DictionaryType d:
            {
                if (d.IndexType is not IntegerType index) throw new NotSupportedException($"Dictionary indices of type {d.IndexType.Name}.");
                nint indices = GatherFixed(export, data.Buffers[1].Span, data.Offset, index.BitWidth / 8, selected, length, count);
                NativeCArray* dictionary = Dictionary(export, data.Dictionary!);
                return export.NewArray(count, nulls, [validity, indices], [], dictionary);
            }
            case BooleanType:
            {
                var bits = (ulong*)export.AllocateUninitialized(Masks.Words(count) * 8L);
                GatherBits(data.Buffers[1].Span, data.Offset, selected, length, bits);
                return export.NewArray(count, nulls, [validity, (nint)bits], []);
            }
            case FixedSizeBinaryType f:
            {
                int width = f.ByteWidth;
                byte* values = (byte*)export.AllocateUninitialized((long)count * width);
                ReadOnlySpan<byte> source = data.Buffers[1].Span.Slice(data.Offset * width, length * width);
                long at = 0;
                var runs = new Runs(selected, length);
                while (runs.Next(out int start, out int n))
                {
                    source.Slice(start * width, n * width).CopyTo(new Span<byte>(values + at, n * width));
                    at += (long)n * width;
                }
                return export.NewArray(count, nulls, [validity, (nint)values], []);
            }
            case FixedWidthType f:
                return export.NewArray(count, nulls, [validity, GatherFixed(export, data.Buffers[1].Span, data.Offset, f.BitWidth / 8, selected, length, count)], []);
            case StringType or BinaryType:
                return Offsets<int>(export, data, selected, count, validity, nulls);
            case LargeStringType or LargeBinaryType:
                return Offsets<long>(export, data, selected, count, validity, nulls);
            case StringViewType or BinaryViewType:
                return Views(export, data, selected, count, validity, nulls, shareViewData ?? count >= length * ShareViewDataFrom);
            case NullType:
                return export.NewArray(count, count, [], []);
            case StructType s:
            {
                var children = new nint[s.Fields.Count];
                for (int c = 0; c < children.Length; c++)
                    children[c] = (nint)Build(export, data.Children[c].Slice(data.Offset, length), selected, count, shareViewData);
                return export.NewArray(count, nulls, [validity], children);
            }
            case ListType or MapType:
                return Lists<int>(export, data, selected, count, validity, nulls, shareViewData);
            case LargeListType:
                return Lists<long>(export, data, selected, count, validity, nulls, shareViewData);
            case FixedSizeListType f:
            {
                // Each row kept keeps its ListSize elements.
                int size = f.ListSize;
                var elements = new ulong[Masks.Words(length * size) + 1];
                var runs = new Runs(selected, length);
                while (runs.Next(out int start, out int n)) Masks.SetRange(elements, start * size, n * size);
                NativeCArray* child = Build(export, data.Children[0].Slice(data.Offset * size, length * size), elements, count * size, shareViewData);
                return export.NewArray(count, nulls, [validity], [(nint)child]);
            }
            default:
                throw new NotSupportedException($"Filtering {data.DataType.Name} arrays is not supported.");
        }
    }

    /// <summary>Lists, maps and large lists: the elements of the rows kept, offsets rebuilt from 0.</summary>
    private static NativeCArray* Lists<TOffset>(NativeBatchExport export, ArrayData data, ReadOnlySpan<ulong> selected, int count, nint validity, long nulls, bool? shareViewData)
        where TOffset : unmanaged, IBinaryInteger<TOffset>
    {
        int length = data.Length;
        ReadOnlySpan<TOffset> offsets = data.Buffers[1].Span.CastTo<TOffset>().Slice(data.Offset, length + 1);
        int first = int.CreateChecked(offsets[0]), span = int.CreateChecked(offsets[length]) - first;
        var elements = new ulong[Masks.Words(span) + 1];
        var targetOffsets = (TOffset*)export.AllocateUninitialized((count + 1L) * sizeof(TOffset));
        int o = 0, at = 0;
        targetOffsets[o++] = TOffset.Zero;
        var runs = new Runs(selected, length);
        while (runs.Next(out int start, out int n))
        {
            int begin = int.CreateTruncating(offsets[start]);
            Masks.SetRange(elements, begin - first, int.CreateTruncating(offsets[start + n]) - begin);
            for (int i = 0; i < n; i++)
            {
                at += int.CreateTruncating(offsets[start + i + 1] - offsets[start + i]);
                targetOffsets[o++] = TOffset.CreateTruncating(at);
            }
        }
        NativeCArray* child = Build(export, data.Children[0].Slice(first, span), elements, at, shareViewData);
        return export.NewArray(count, nulls, [validity, (nint)targetOffsets], [(nint)child]);
    }

    /// <summary>A dictionary for a filtered or taken array: the input's, shared, or else copied whole.</summary>
    internal static NativeCArray* Dictionary(NativeBatchExport export, ArrayData dictionary)
    {
        if (dictionary.Dictionary is null && dictionary.Children is null or { Length: 0 })
        {
            var pointers = new nint[dictionary.Buffers.Length];
            bool shared = true;
            for (int b = 0; b < pointers.Length && shared; b++)
                shared = dictionary.Buffers[b].IsEmpty || export.TryShare(dictionary.Buffers[b], out pointers[b]);
            if (shared)
            {
                NativeCArray* array = export.NewArray(dictionary.Length, dictionary.NullCount, pointers, []);
                array->Offset = dictionary.Offset;
                return array;
            }
        }
        ulong[] all = new ulong[Masks.Words(dictionary.Length)];
        Masks.Fill(all, dictionary.Length, true);
        return Build(export, dictionary, all, dictionary.Length, shareViewData: true);
    }

    /// <summary>Gathers the selected bits of a bitmap (from <paramref name="firstBit"/>) into <paramref name="target"/>; returns how many are set.</summary>
    private static int GatherBits(ReadOnlySpan<byte> bitmap, long firstBit, ReadOnlySpan<ulong> selected, int length, ulong* target)
    {
        ulong pending = 0;
        int filled = 0, set = 0, words = Masks.Words(length);
        for (int w = 0; w < words; w++)
        {
            ulong mask = Word(selected, w, length);
            if (mask == 0) continue;
            ulong source = Bits.Word(bitmap, firstBit + 64L * w), bits;
            int n;
            if (mask == ulong.MaxValue) (bits, n) = (source, 64);
            else
            {
                (bits, n) = (0, 0);
                for (; mask != 0; mask &= mask - 1, n++) bits |= (source >> BitOperations.TrailingZeroCount(mask) & 1) << n;
            }
            set += BitOperations.PopCount(bits);
            pending |= bits << filled;
            int total = filled + n;
            if (total >= 64)
            {
                *target++ = pending;
                pending = filled == 0 ? 0 : bits >> (64 - filled);
                total -= 64;
            }
            filled = total;
        }
        if (filled > 0) *target = pending;
        return set;
    }

    private static nint GatherFixed(NativeBatchExport export, ReadOnlySpan<byte> buffer, int offset, int width, ReadOnlySpan<ulong> selected, int length, int count)
    {
        void* values = export.AllocateUninitialized((long)count * width);
        switch (width)
        {
            case 1: Gather(buffer.CastTo<byte>().Slice(offset, length), selected, (byte*)values); break;
            case 2: Gather(buffer.CastTo<ushort>().Slice(offset, length), selected, (ushort*)values); break;
            case 4: Gather(buffer.CastTo<uint>().Slice(offset, length), selected, (uint*)values); break;
            case 8: Gather(buffer.CastTo<ulong>().Slice(offset, length), selected, (ulong*)values); break;
            case 16: Gather(buffer.CastTo<Int128>().Slice(offset, length), selected, (Int128*)values); break;
            case 32: Gather(buffer.CastTo<Int256Bits>().Slice(offset, length), selected, (Int256Bits*)values); break;
            default: throw new NotSupportedException($"Values {width} bytes wide.");
        }
        return (nint)values;
    }

    /// <summary>Copies the selected values to <paramref name="target"/>, in order.</summary>
    private static void Gather<T>(ReadOnlySpan<T> source, ReadOnlySpan<ulong> selected, T* target) where T : unmanaged
    {
        int length = source.Length, words = Masks.Words(length);
        ref T from = ref MemoryMarshal.GetReference(source);
        for (int w = 0; w < words; w++)
        {
            ulong mask = Word(selected, w, length);
            if (mask == 0) continue;
            int first = w << 6;
            if (mask == ulong.MaxValue)
            {
                MemoryMarshal.CreateReadOnlySpan(ref Unsafe.Add(ref from, first), 64).CopyTo(new Span<T>(target, 64));
                target += 64;
                continue;
            }
            for (; mask != 0; mask &= mask - 1) *target++ = Unsafe.Add(ref from, first + BitOperations.TrailingZeroCount(mask));
        }
    }

    private static NativeCArray* Offsets<TOffset>(NativeBatchExport export, ArrayData data, ReadOnlySpan<ulong> selected, int count, nint validity, long nulls)
        where TOffset : unmanaged, IBinaryInteger<TOffset>
    {
        int length = data.Length;
        ReadOnlySpan<TOffset> offsets = data.Buffers[1].Span.CastTo<TOffset>().Slice(data.Offset, length + 1);
        ReadOnlySpan<byte> bytes = data.Buffers[2].Span;
        long total = 0;
        var runs = new Runs(selected, length);
        while (runs.Next(out int start, out int n)) total += long.CreateTruncating(offsets[start + n] - offsets[start]);
        var targetOffsets = (TOffset*)export.AllocateUninitialized((count + 1L) * sizeof(TOffset));
        byte* targetBytes = (byte*)export.AllocateUninitialized(total);
        long at = 0;
        int o = 0;
        targetOffsets[o++] = TOffset.Zero;
        runs = new Runs(selected, length);
        while (runs.Next(out int start, out int n))
        {
            long begin = long.CreateTruncating(offsets[start]);
            int size = int.CreateChecked(long.CreateTruncating(offsets[start + n]) - begin);
            bytes.Slice(checked((int)begin), size).CopyTo(new Span<byte>(targetBytes + at, size));
            // The run's end offsets moved by where its bytes land (wrapping as the offsets' type does), a vector at a time.
            ReadOnlySpan<TOffset> ends = offsets.Slice(start + 1, n);
            var moved = new Span<TOffset>(targetOffsets + o, n);
            TOffset shift = TOffset.CreateTruncating(at - begin);
            int i = 0;
            if (Vector.IsHardwareAccelerated && n >= Vector<TOffset>.Count)
            {
                var by = new Vector<TOffset>(shift);
                for (; i <= n - Vector<TOffset>.Count; i += Vector<TOffset>.Count) (new Vector<TOffset>(ends[i..]) + by).CopyTo(moved[i..]);
            }
            for (; i < n; i++) moved[i] = ends[i] + shift;
            o += n;
            at += size;
        }
        return export.NewArray(count, nulls, [validity, (nint)targetOffsets, (nint)targetBytes], []);
    }

    private static NativeCArray* Views(NativeBatchExport export, ArrayData data, ReadOnlySpan<ulong> selected, int count, nint validity, long nulls, bool share)
    {
        var views = (Int128*)GatherFixed(export, data.Buffers[1].Span, data.Offset, 16, selected, data.Length, count);
        return ViewData(export, data, views, count, validity, nulls, share);
    }

    /// <summary>
    /// A view array of <paramref name="count"/> views gathered from <paramref name="data"/> (into memory of
    /// <paramref name="export"/>): its long values in the input's data buffers, shared when <paramref name="share"/>
    /// and they are native (only the buffers the views name, renumbered), or else copied into buffers of their own
    /// (the views rewritten, null views cleared).
    /// </summary>
    internal static NativeCArray* ViewData(NativeBatchExport export, ArrayData data, Int128* views, int count, nint validity, long nulls, bool share)
    {
        int buffers = data.Buffers.Length - 2;
        if (buffers == 0) return export.NewArray(count, nulls, [validity, (nint)views], []);
        if (share && ShareNamed(export, data, views, count, validity, nulls, buffers) is var shared && shared != null) return shared;

        // Copy the long values kept into buffers of their own (a new one before an offset would pass 2 GB).
        var source = new ReadOnlyMemory<byte>[buffers];
        for (int b = 0; b < buffers; b++) source[b] = data.Buffers[2 + b].Memory;
        var valid = (ulong*)validity;
        if (valid != null)
        {
            // Nulls point nowhere: a foreign null view may name a buffer the result does not have.
            for (int i = 0; i < count; i++)
            {
                if ((valid[i >> 6] >> (i & 63) & 1) == 0) views[i] = default;
            }
        }
        List<long> sizes = [];
        long current = 0;
        for (int i = 0; i < count; i++)
        {
            int size = LongLength(views, valid, i);
            if (size == 0) continue;
            if (sizes.Count == 0 || current + size > int.MaxValue)
            {
                if (sizes.Count > 0) sizes[^1] = current;
                sizes.Add(0);
                current = 0;
            }
            current += size;
        }
        if (sizes.Count == 0) return export.NewArray(count, nulls, [validity, (nint)views], []);
        sizes[^1] = current;
        var targets = new nint[2 + sizes.Count];
        (targets[0], targets[1]) = (validity, (nint)views);
        for (int b = 0; b < sizes.Count; b++) targets[2 + b] = (nint)export.AllocateUninitialized(sizes[b]);
        int buffer = 0, offset = 0;
        for (int i = 0; i < count; i++)
        {
            int size = LongLength(views, valid, i);
            if (size == 0) continue;
            if (offset + (long)size > sizes[buffer]) (buffer, offset) = (buffer + 1, 0);
            var view = new Span<byte>(views + i, 16);
            BinaryKernels.Long(view, source).CopyTo(new Span<byte>((byte*)targets[2 + buffer] + offset, size));
            MemoryMarshal.Write(view[8..], buffer);
            MemoryMarshal.Write(view[12..], offset);
            offset += size;
        }
        return export.NewArray(count, nulls, targets, []);
    }

    /// <summary>The length of a valid view's long value (0 for nulls and inline values).</summary>
    private static int LongLength(Int128* views, ulong* valid, int i)
    {
        if (valid != null && (valid[i >> 6] >> (i & 63) & 1) == 0) return 0;
        int size = *(int*)(views + i);
        return size > BytesTests.MaxInline ? size : 0;
    }

    /// <summary>
    /// The view array over the input's data buffers its views name, shared, renumbered in their order (a few rows of
    /// a batch keep only the buffers they need: fewer buffer objects, less memory held); null when one of them is not
    /// native (then the long values are copied). Null views are cleared when buffers are left out (they may name one).
    /// </summary>
    private static NativeCArray* ShareNamed(NativeBatchExport export, ArrayData data, Int128* views, int count, nint validity, long nulls, int buffers)
    {
        var valid = (ulong*)validity;
        NativeArray<int>? large = null;
        Span<int> renumbered = buffers <= 512 ? stackalloc int[buffers] : (large = new NativeArray<int>(buffers)).AsSpan(0, buffers);
        try
        {
            // The buffers named (-1: none), then their new numbers.
            renumbered.Fill(-1);
            for (int i = 0; i < count; i++)
            {
                if (LongLength(views, valid, i) == 0) continue;
                int buffer = *((int*)(views + i) + 2);
                if ((uint)buffer >= (uint)buffers) throw new InvalidDataException($"A view points into data buffer {buffer} of {buffers}.");
                renumbered[buffer] = 0;
            }
            int named = 0;
            for (int b = 0; b < buffers; b++)
            {
                if (renumbered[b] >= 0) renumbered[b] = named++;
            }
            Span<nint> pointers = named <= 254 ? stackalloc nint[2 + named] : new nint[2 + named];
            (pointers[0], pointers[1]) = (validity, (nint)views);
            for (int b = 0; b < buffers; b++)
            {
                if (renumbered[b] >= 0 && !export.TryShare(data.Buffers[2 + b], out pointers[2 + renumbered[b]])) return null;
            }
            if (named < buffers)
            {
                for (int i = 0; i < count; i++)
                {
                    if (valid != null && (valid[i >> 6] >> (i & 63) & 1) == 0) views[i] = default;
                    else if (LongLength(views, valid, i) > 0)
                    {
                        int* buffer = (int*)(views + i) + 2;
                        *buffer = renumbered[*buffer];
                    }
                }
            }
            return export.NewArray(count, nulls, pointers, []);
        }
        finally
        {
            large?.Dispose();
        }
    }

    /// <summary>The runs of set bits of a row mask, in order.</summary>
    private ref struct Runs(ReadOnlySpan<ulong> mask, int length)
    {
        private readonly ReadOnlySpan<ulong> _mask = mask;
        private int _at;

        public bool Next(out int start, out int count)
        {
            start = Find(true, _at);
            if (start >= length)
            {
                count = 0;
                return false;
            }
            int end = Find(false, start);
            count = end - start;
            _at = end;
            return true;
        }

        private readonly int Find(bool set, int from)
        {
            int words = Masks.Words(length), w = from >> 6;
            if (w >= words) return length;
            ulong word = (set ? _mask[w] : ~_mask[w]) & (ulong.MaxValue << (from & 63));
            while (word == 0)
            {
                if (++w >= words) return length;
                word = set ? _mask[w] : ~_mask[w];
            }
            return Math.Min(length, (w << 6) + BitOperations.TrailingZeroCount(word));
        }
    }
}
