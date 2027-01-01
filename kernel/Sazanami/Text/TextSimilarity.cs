using System.Numerics;
using System.Runtime.CompilerServices;
using System.Text;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Text;

/// <summary>A way to tell how far two texts are from each other, or how alike they are. All count characters (code points).</summary>
internal enum TextMeasure : byte
{
    /// <summary>The Levenshtein distance (<see cref="Text.EditDistance"/>).</summary>
    EditDistance,

    /// <summary>The Damerau-Levenshtein distance: two characters that change places are one edit too, also with others put between them later.</summary>
    Damerau,

    /// <summary>The Hamming distance: the places that hold other characters, of two texts of one length above 0.</summary>
    Mismatches,

    /// <summary>The characters both have among those either has, each counted once, of two texts that are not empty.</summary>
    Jaccard,

    /// <summary>The Jaro similarity: 0 to 1, and 0 where either is empty.</summary>
    Jaro,

    /// <summary>The Jaro-Winkler similarity: above 0.7 more of it for each of up to four characters that both start with.</summary>
    JaroWinkler,
}

/// <summary>Measures of two texts in UTF-8. Time grows with the product of the lengths for the two distances of edits, with their sum for the others; memory with the sum for all.</summary>
internal static unsafe class TextSimilarity
{
    /// <summary>The numbers taken from the stack.</summary>
    private const int OnStack = 1024;

    /// <summary>The characters of ASCII.</summary>
    private const int AsciiKinds = 128;

    /// <summary>False where the two have no such measure: of other lengths or empty for <see cref="TextMeasure.Mismatches"/>, one empty for <see cref="TextMeasure.Jaccard"/>.</summary>
    [SkipLocalsInit] // 4 KB, each part written before it is read
    public static bool TryOf(TextMeasure measure, ReadOnlySpan<byte> first, ReadOnlySpan<byte> second, out double value)
    {
        if (measure == TextMeasure.EditDistance)
        {
            value = EditDistance.Of(first, second);
            return true;
        }
        // The characters as numbers from 0 on, one for each kind, and behind them room for what is worked out: no more characters than bytes.
        int most = checked(first.Length + second.Length);
        long size = 6L * most + AsciiKinds + 6;
        if (size > int.MaxValue) throw new NotSupportedException($"Two texts of {first.Length} and {second.Length} bytes are too long to be compared character by character.");
        int* memory = null;
        Span<int> room = size <= OnStack ? stackalloc int[OnStack] : new(memory = (int*)NativeMemoryPool.Alloc(4 * size), (int)size);
        try
        {
            int x, y, kinds;
            if (Ascii.IsValid(first) && Ascii.IsValid(second))
            {
                for (int i = 0; i < first.Length; i++) room[i] = first[i];
                for (int i = 0; i < second.Length; i++) room[first.Length + i] = second[i];
                (x, y, kinds) = (first.Length, second.Length, AsciiKinds);
            }
            else
            {
                Span<int> characters = room[most..];
                x = EditDistance.Read(first, characters);
                y = EditDistance.Read(second, characters[x..]);
                kinds = Number(characters[..(x + y)], room, room[(2 * most)..]);
            }
            return TryOf(measure, room[..x], room.Slice(x, y), kinds, room[(x + y)..], out value);
        }
        finally
        {
            if (memory != null) NativeMemoryPool.Free(memory);
        }
    }

    /// <summary>Gives each of <paramref name="characters"/> the number of its kind, in the order they come first, into <paramref name="numbers"/>: how many kinds there are.</summary>
    private static int Number(ReadOnlySpan<int> characters, Span<int> numbers, Span<int> room)
    {
        if (characters.IsEmpty) return 0;
        // Where each kind is first, from 1: a table of twice as many places at the least (0: free), searched from a hash on.
        int bits = BitOperations.Log2((uint)characters.Length) + 2 - (BitOperations.IsPow2(characters.Length) ? 1 : 0);
        Span<int> table = room[..(1 << bits)];
        table.Clear();
        int kinds = 0;
        for (int i = 0; i < characters.Length; i++)
        {
            int at = (int)((uint)characters[i] * 2654435769u >> 32 - bits);
            while (table[at] != 0 && characters[table[at] - 1] != characters[i]) at = at + 1 & table.Length - 1;
            if (table[at] == 0)
            {
                table[at] = i + 1;
                numbers[i] = kinds++;
            }
            else numbers[i] = numbers[table[at] - 1];
        }
        return kinds;
    }

    private static bool TryOf(TextMeasure measure, ReadOnlySpan<int> x, ReadOnlySpan<int> y, int kinds, Span<int> room, out double value)
    {
        value = 0;
        switch (measure)
        {
            case TextMeasure.Mismatches when x.Length != y.Length || x.IsEmpty:
            case TextMeasure.Jaccard when x.IsEmpty || y.IsEmpty:
                return false;
            case TextMeasure.Mismatches:
                for (int i = 0; i < x.Length; i++) value += x[i] == y[i] ? 0 : 1;
                return true;
            case TextMeasure.Jaccard:
                value = Jaccard(x, y, room[..kinds]);
                return true;
            case TextMeasure.Damerau:
                value = Damerau(x, y, kinds, room);
                return true;
            default:
                value = Jaro(x, y, kinds, room);
                if (measure == TextMeasure.JaroWinkler && value > 0.7) value += Math.Min(4, x.CommonPrefixLength(y)) * 0.1 * (1.0 - value);
                return true;
        }
    }

    private static double Jaccard(ReadOnlySpan<int> x, ReadOnlySpan<int> y, Span<int> who)
    {
        who.Clear();
        foreach (int kind in x) who[kind] |= 1;
        foreach (int kind in y) who[kind] |= 2;
        int both = who.Count(3), none = who.Count(0);
        return (double)both / (who.Length - none);
    }

    /// <summary>A character of one has its like in the other no farther away than half of the longer one's length, each the first that is left; those that have one in another order count half.</summary>
    private static double Jaro(ReadOnlySpan<int> x, ReadOnlySpan<int> y, int kinds, Span<int> room)
    {
        if (x.IsEmpty || y.IsEmpty) return 0;
        int reach = Math.Max(Math.Max(x.Length, y.Length) / 2 - 1, 0);
        // Of each kind the places in the second text, in their order: the first that is left, and behind each the next. (What lies too far behind one character does so for those after it.)
        Span<int> left = room[..kinds], next = room.Slice(kinds, y.Length), isTaken = room.Slice(kinds + y.Length, y.Length), taken = room.Slice(kinds + 2 * y.Length, x.Length);
        left.Fill(-1);
        isTaken.Clear();
        for (int j = y.Length - 1; j >= 0; j--) (next[j], left[y[j]]) = (left[y[j]], j);
        int common = 0;
        for (int i = 0; i < x.Length; i++)
        {
            int at = left[x[i]];
            while (at >= 0 && at < i - reach) at = next[at];
            if (at >= 0 && at <= i + reach)
            {
                isTaken[at] = 1;
                taken[common++] = x[i];
                at = next[at];
            }
            left[x[i]] = at;
        }
        if (common == 0) return 0;
        int moved = 0, seen = 0;
        for (int j = 0; seen < common; j++)
        {
            if (isTaken[j] != 0 && taken[seen++] != y[j]) moved++;
        }
        double same = common;
        return (same / x.Length + same / y.Length + (same - moved / 2) / same) / 3.0;
    }

    /// <summary>A row of the table of distances at a time, with what an exchange asks of rows before kept beside it (Zhao and Sahni 2019).</summary>
    private static int Damerau(ReadOnlySpan<int> x, ReadOnlySpan<int> y, int kinds, Span<int> room)
    {
        // What both start and end with costs nothing.
        int same = x.CommonPrefixLength(y);
        x = x[same..];
        y = y[same..];
        while (!x.IsEmpty && !y.IsEmpty && x[^1] == y[^1])
        {
            x = x[..^1];
            y = y[..^1];
        }
        if (x.Length < y.Length)
        {
            ReadOnlySpan<int> longer = y;
            y = x;
            x = longer;
        }
        if (y.IsEmpty) return x.Length;

        // Each row has a place before its first, which stands for what is out of reach.
        int size = y.Length + 2, never = x.Length + 1;
        Span<int> lastRow = room[..kinds], before = room.Slice(kinds, size), row = room.Slice(kinds + size, size), crossed = room.Slice(kinds + 2 * size, size);
        lastRow.Fill(-1);
        before.Fill(never);
        crossed.Fill(never);
        row[0] = never;
        for (int j = 0; j <= y.Length; j++) row[j + 1] = j;
        for (int i = 1; i <= x.Length; i++)
        {
            Span<int> older = before;
            before = row;
            row = older; // the row before the last, overwritten from its start on
            int character = x[i - 1], lastColumn = -1, corner = row[1], kept = never;
            row[1] = i;
            for (int j = 1; j <= y.Length; j++)
            {
                int other = y[j - 1], distance = Math.Min(before[j] + (character == other ? 0 : 1), 1 + Math.Min(row[j], before[j + 1]));
                if (character == other)
                {
                    lastColumn = j;
                    crossed[j + 1] = before[j - 1];
                    kept = corner;
                }
                else if (j - lastColumn == 1) distance = Math.Min(distance, crossed[j + 1] + i - lastRow[other]);
                else if (i - lastRow[other] == 1) distance = Math.Min(distance, kept + j - lastColumn);
                corner = row[j + 1];
                row[j + 1] = distance;
            }
            lastRow[character] = i;
        }
        return row[y.Length + 1];
    }
}
