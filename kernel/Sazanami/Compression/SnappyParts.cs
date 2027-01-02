using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Sazanami.Compression;

/// <summary>
/// Decompression of one large Snappy block by several threads. The format does not provide for it, but every compressor known writes each 64 KB of its input by
/// themselves: an element starts at each such boundary of the output, and no copy reaches back over one. Where those lie in the compressed bytes only the chain of
/// elements tells, and to follow it takes nearly as long as to decompress: so each thread follows it from a place of its own, guessed. A chain begun in
/// the middle of an element falls in step with the true one within some tens of bytes (57 at most, measured), and where it does is looked for at each seam.
/// Nothing is taken on trust: every part starts where the chain from the beginning passes, and is decoded with the checks of a whole block,
/// by which a copy from before the part is refused. Whatever is not as said (damaged data too) is left to <see cref="SnappyBlock.Decompress"/>.
/// Measured on a page of 10.4 MB of text, 5.2 MB compressed (Native AOT, 8 cores): 4.8 ms by one thread, 2.5 in 4 parts, 1.9 in 8, 1.4 in 16. All threads
/// together work nearly twice as long: for threads that have nothing else to do.
/// </summary>
internal static unsafe class SnappyParts
{
    /// <summary>What compressors write by itself, in bytes of the output.</summary>
    private const int Fragment = 1 << 16;

    /// <summary>The compressed bytes of a part at least: less is done before another thread has come to it.</summary>
    internal const int LeastPart = 1 << 17;

    /// <summary>
    /// The compressed bytes of a block at least. The pages of a large table's row groups are smaller, and each has its thread: those that are free for a moment there
    /// are wanted for the next one (pages of 0.5 MB taken apart too: TPC-DS Q07 3 % slower).
    /// </summary>
    private const int LeastBlock = 1 << 20;

    /// <summary>The fewest parts that are worth following the chain twice.</summary>
    private const int FewestParts = 3;

    private const int MostParts = 16;

    /// <summary>The elements from a part's start on whose places are kept, to find where the true chain is in step with the part's.</summary>
    private const int Kept = 256;

    /// <summary>
    /// Decompresses <paramref name="source"/> into <paramref name="destination"/> on the threads of <paramref name="budget"/> that are free, this one among them. False, the destination then of
    /// no meaning, where that is not worth it or the data does not come apart.
    /// </summary>
    public static bool TryDecompress(ReadOnlySpan<byte> source, Span<byte> destination, WorkBudget budget)
    {
        // (What hardly got shorter is long literals: copied as fast by one thread, and a guess amid one is long out of step.)
        if (source.Length < LeastBlock || source.Length > destination.Length / 10 * 9) return false;
        int parts = Math.Min(Math.Min(MostParts, budget.Free + 1), source.Length / LeastPart);
        return parts >= FewestParts && TryDecompress(source, destination, parts, budget);
    }

    /// <summary>The same in as many parts as said.</summary>
    internal static bool TryDecompress(ReadOnlySpan<byte> source, Span<byte> destination, int parts, WorkBudget? budget)
    {
        int head = 0;
        while (head < source.Length && source[head] >= 0x80) head++;
        head++;
        if (source.Length - head < parts || SnappyBlock.UncompressedLength(source) != destination.Length) return false;
        using NativeArray<Place> places = new(parts * Kept), ends = new(parts);
        using NativeArray<int> counts = new(parts);
        fixed (byte* src = source)
        fixed (byte* dst = destination)
        {
            // (Pointers of this frame, which outlasts the work on them: every item is waited for.)
            nint from = (nint)src, to = (nint)dst, kept = (nint)places.Pointer, end = (nint)ends.Pointer, count = (nint)counts.Pointer;
            int length = source.Length, whole = destination.Length;
            SideBySide(i => ((int*)count)[i] = Follow((byte*)from, Start(i), Start(i + 1), length, (Place*)kept + i * Kept, out ((Place*)end)[i]));

            // Along the seams: where the true chain enters each part, and from there its first boundary of the output.
            Span<Place> starts = stackalloc Place[parts + 1];
            Place at = new(head, 0);
            for (int i = 0; i < parts; i++)
            {
                starts[i] = at;
                if (i > 0 && !TryBoundary(src, length, ref starts[i])) return false;
                if (!TryMeet(src, length, ref at, new((Place*)kept + i * Kept, ((int*)count)[i]), out long before)) return false;
                at = new(((Place*)end)[i].In, before + ((Place*)end)[i].Out);
            }
            if (at.In != length || at.Out != whole) return false;
            starts[parts] = at;
            for (int i = 0; i < parts; i++)
            {
                if (starts[i + 1].In < starts[i].In || starts[i + 1].Out > whole) return false;
            }
            starts.CopyTo(places.AsSpan(0, parts + 1));
            int refused = 0;
            SideBySide(i =>
            {
                Place first = ((Place*)kept)[i], next = ((Place*)kept)[i + 1];
                if (!SnappyBlock.TryDecodeElements(new((byte*)from + first.In, (int)(next.In - first.In)), new((byte*)to + first.Out, (int)(next.Out - first.Out)))) Volatile.Write(ref refused, 1);
            });
            return refused == 0;

            int Start(int part) => head + (int)((long)(length - head) * part / parts);
        }

        void SideBySide(Action<int> body)
        {
            WorkGroup group = new(budget);
            var work = new Work[parts];
            for (int i = 0; i < parts; i++)
            {
                int part = i;
                work[i] = group.Fork(() => body(part));
            }
            foreach (Work w in work) group.Drain(w);
            foreach (Work w in work) w.ThrowIfFailed();
        }
    }

    /// <summary>A place in the chain of elements: the byte an element starts at, and the bytes of the output before it.</summary>
    private readonly record struct Place(long In, long Out);

    // Follows the chain from `start` to the first element at or past `end`, and keeps the first places on it.
    [SkipLocalsInit]
    private static int Follow(byte* source, int start, int end, int length, Place* kept, out Place last)
    {
        // For each tag the element's bytes | what it makes << 16; 0: a literal with its length behind the tag. (Written whole.)
        uint* table = stackalloc uint[256];
        for (uint tag = 0; tag < 256; tag++)
        {
            uint made = (tag >> 2) + 1;
            table[tag] = (tag & 3) switch
            {
                0 => made > 60 ? 0 : made + 1 | made << 16,
                1 => 2 | (tag >> 2 & 7) + 4 << 16,
                2 => 3 | made << 16,
                _ => 5 | made << 16,
            };
        }
        long at = start, output = 0;
        int count = 0;
        for (; count < Kept && at < end; count++)
        {
            kept[count] = new(at, output);
            Step(ref at, ref output);
        }
        while (at < end) Step(ref at, ref output);
        last = new(at, output);
        return count;

        void Step(ref long at, ref long output)
        {
            uint element = table[source[at]];
            if (element != 0)
            {
                at += (ushort)element;
                output += element >> 16;
            }
            else Next(source, length, ref at, ref output);
        }
    }

    // One element, of any kind; past the end where the data ends within it.
    private static void Next(byte* source, int length, ref long at, ref long output)
    {
        uint tag = source[at], made = (tag >> 2) + 1;
        switch (tag & 3)
        {
            case 0 when made > 60:
                int bytes = (int)made - 60;
                long literal = 1;
                for (int k = 0; k < bytes && at + 1 + k < length; k++) literal += (long)source[at + 1 + k] << 8 * k;
                at += 1 + bytes + literal;
                output += literal;
                break;
            case 0:
                at += 1 + made;
                output += made;
                break;
            case 1:
                at += 2;
                output += (tag >> 2 & 7) + 4;
                break;
            case var kind:
                at += kind == 2 ? 3 : 5;
                output += made;
                break;
        }
    }

    // From a place on the true chain to the first boundary of the output at or behind it, which an element must start at.
    private static bool TryBoundary(byte* source, int length, ref Place place)
    {
        var (at, output) = place;
        long boundary = (output + Fragment - 1) / Fragment * Fragment;
        while (output < boundary && at < length) Next(source, length, ref at, ref output);
        place = new(at, output);
        return output == boundary || at == length;
    }

    // From a place on the true chain to one a part's chain passed too: both go on alike from there. `before`: the output before what the part counted.
    private static bool TryMeet(byte* source, int length, ref Place place, ReadOnlySpan<Place> kept, out long before)
    {
        var (at, output) = place;
        before = 0;
        foreach (Place known in kept)
        {
            while (at < known.In && at < length) Next(source, length, ref at, ref output);
            if (at != known.In) continue;
            before = output - known.Out;
            return true;
        }
        return false;
    }
}
