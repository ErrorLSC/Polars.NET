using System.Buffers;
using System.Runtime.CompilerServices;
using System.Text;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Text;

/// <summary>The Levenshtein distance of two texts: how many characters (code points) are put in, left out or changed, at the least, to make one of the other.</summary>
internal static unsafe class EditDistance
{
    /// <summary>The numbers taken from the stack.</summary>
    private const int OnStack = 256;

    public static int Of(ReadOnlySpan<byte> first, ReadOnlySpan<byte> second)
    {
        if (Ascii.IsValid(first) && Ascii.IsValid(second)) return OfCharacters(first, second);
        return OfCodePoints(first, second);
    }

    [SkipLocalsInit] // the characters are written before they are read
    private static int OfCodePoints(ReadOnlySpan<byte> first, ReadOnlySpan<byte> second)
    {
        int most = checked(first.Length + second.Length); // no more characters than bytes
        int* memory = null;
        // 1 KB: names and words fit.
        Span<int> room = most <= OnStack ? stackalloc int[OnStack] : new(memory = (int*)NativeMemoryPool.Alloc(4L * most), most);
        try
        {
            int x = Read(first, room), y = Read(second, room[x..]);
            return OfCharacters<int>(room[..x], room.Slice(x, y));
        }
        finally
        {
            if (memory != null) NativeMemoryPool.Free(memory);
        }
    }

    /// <summary>Reads the characters (code points) of <paramref name="text"/> into <paramref name="to"/>, which has room for one a byte: how many there are.</summary>
    internal static int Read(ReadOnlySpan<byte> text, Span<int> to)
    {
        int count = 0;
        while (Rune.DecodeFromUtf8(text, out Rune character, out int bytes) is var status && bytes > 0)
        {
            // (A byte that is no character's is one of its own.)
            to[count++] = status == OperationStatus.Done ? character.Value : -1 - text[0];
            text = text[(status == OperationStatus.Done ? bytes : 1)..];
        }
        return count;
    }

    private static int OfCharacters<T>(ReadOnlySpan<T> first, ReadOnlySpan<T> second) where T : unmanaged, IEquatable<T>
    {
        // What both start and end with costs nothing.
        int same = first.CommonPrefixLength(second);
        first = first[same..];
        second = second[same..];
        while (!first.IsEmpty && !second.IsEmpty && first[^1].Equals(second[^1]))
        {
            first = first[..^1];
            second = second[..^1];
        }
        if (first.Length > second.Length)
        {
            ReadOnlySpan<T> longer = first;
            first = second;
            second = longer;
        }
        if (first.IsEmpty) return second.Length;
        return typeof(T) == typeof(byte) && first.Length <= 64 ? ByBits(Bytes(first), Bytes(second)) : ByRows(first, second);

        static ReadOnlySpan<byte> Bytes(ReadOnlySpan<T> text) => System.Runtime.InteropServices.MemoryMarshal.AsBytes(text);
    }

    /// <summary>A column of the table of distances at a time, its steps up and down as bits (Myers 1999, as Hyyrö has it), of ASCII texts, the first of 1 to 64 characters.</summary>
    private static int ByBits(ReadOnlySpan<byte> first, ReadOnlySpan<byte> second)
    {
        ulong* places = stackalloc ulong[128]; // zeroed: where each character stands in the first text, built by OR
        for (int i = 0; i < first.Length; i++) places[first[i]] |= 1UL << i;
        ulong up = ulong.MaxValue, down = 0, last = 1UL << (first.Length - 1);
        int distance = first.Length;
        foreach (byte character in second)
        {
            ulong equal = places[character], vertical = equal | down, horizontal = (equal & up) + up ^ up | equal;
            ulong rises = down | ~(horizontal | up), falls = up & horizontal;
            if ((rises & last) != 0) distance++;
            if ((falls & last) != 0) distance--;
            rises = rises << 1 | 1;
            up = falls << 1 | ~(vertical | rises);
            down = rises & vertical;
        }
        return distance;
    }

    /// <summary>A row of the table of distances at a time.</summary>
    [SkipLocalsInit] // the row is written before it is read
    private static int ByRows<T>(ReadOnlySpan<T> first, ReadOnlySpan<T> second) where T : unmanaged, IEquatable<T>
    {
        int* memory = null;
        // 1 KB, written below.
        Span<int> row = first.Length < OnStack ? stackalloc int[OnStack] : new(memory = (int*)NativeMemoryPool.Alloc(4L * (first.Length + 1)), first.Length + 1);
        try
        {
            for (int i = 0; i <= first.Length; i++) row[i] = i;
            for (int j = 0; j < second.Length; j++)
            {
                T character = second[j];
                int before = j, left = row[0] = j + 1;
                for (int i = 0; i < first.Length; i++)
                {
                    int above = row[i + 1];
                    left = first[i].Equals(character) ? before : 1 + Math.Min(before, Math.Min(above, left));
                    row[i + 1] = left;
                    before = above;
                }
            }
            return row[first.Length];
        }
        finally
        {
            if (memory != null) NativeMemoryPool.Free(memory);
        }
    }
}
