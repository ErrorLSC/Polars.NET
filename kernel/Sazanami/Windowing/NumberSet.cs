using System.Numerics;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Windowing;

/// <summary>
/// Some of the numbers from 0 up to a count, as bits, and above each word of them a bit that says whether it has any, and so on: the next number of the set is found in as many steps as there are levels,
/// however far it is.
/// </summary>
internal unsafe struct NumberSet() : IDisposable
{
    private const int MostLevels = 6; // 64^6 numbers and more

    private readonly NativeArray<ulong> _words = new();
    private fixed int _levels[MostLevels]; // where each begins among the words: that of the numbers first, a single word last
    private int _count;

    /// <summary>Takes the numbers below <paramref name="count"/> from now on. The set is empty before.</summary>
    public void Begin(int count)
    {
        int words = 0;
        _count = 0;
        for (int of = Math.Max(1, count); _count == 0 || of > 1; of = (of + 63) >> 6)
        {
            _levels[_count++] = words;
            words += (of + 63) >> 6;
        }
        if (words <= _words.Capacity) return;
        _words.Reserve(words);
        _words.Clear(); // (an empty set has no bit: what is there from before is zero)
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(int number)
    {
        ref ulong word = ref _words.At(number >> 6);
        if (word == 0) Mark(number >> 6);
        word |= 1UL << number;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Remove(int number)
    {
        ref ulong word = ref _words.At(number >> 6);
        word &= ~(1UL << number);
        if (word == 0) Unmark(number >> 6);
    }

    private void Mark(int at)
    {
        for (int level = 1; level < _count; level++, at >>= 6)
        {
            ref ulong word = ref _words.At(_levels[level] + (at >> 6));
            bool had = word != 0;
            word |= 1UL << at;
            if (had) return;
        }
    }

    private void Unmark(int at)
    {
        for (int level = 1; level < _count; level++, at >>= 6)
        {
            ref ulong word = ref _words.At(_levels[level] + (at >> 6));
            word &= ~(1UL << at);
            if (word != 0) return;
        }
    }

    /// <summary>The least number of the set above <paramref name="number"/>, -1 or one of those it may have; -1: there is none.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public readonly int Next(int number)
    {
        if (number >= 0 && (_words.At(number >> 6) & ~1UL << number) is not 0 and var rest) return (number & ~63) + BitOperations.TrailingZeroCount(rest);
        return NextWord(number);
    }

    private readonly int NextWord(int number)
    {
        // (-1: the first of all. Its words' number is -1 on every level.)
        for (int level = 1, at = number >> 6; level < _count; level++, at >>= 6)
        {
            if (at < 0) break;
            ulong rest = _words.At(_levels[level] + (at >> 6)) & ~1UL << at;
            if (rest != 0) return Down(level, (at & ~63) + BitOperations.TrailingZeroCount(rest), last: false);
        }
        if (number >= 0) return -1;
        ulong top = _words.At(_levels[_count - 1]);
        return top == 0 ? -1 : Down(_count - 1, BitOperations.TrailingZeroCount(top), last: false);
    }

    /// <summary>The greatest number of the set; -1: it has none.</summary>
    public readonly int Last()
    {
        ulong top = _words.At(_levels[_count - 1]);
        return top == 0 ? -1 : Down(_count - 1, 63 - BitOperations.LeadingZeroCount(top), last: true);
    }

    /// <summary>The greatest number of the set below <paramref name="number"/>; -1: there is none.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public readonly int Previous(int number)
    {
        ulong rest = _words.At(number >> 6) & ~(ulong.MaxValue << number);
        return rest != 0 ? (number | 63) - BitOperations.LeadingZeroCount(rest) : PreviousWord(number);
    }

    private readonly int PreviousWord(int number)
    {
        for (int level = 1, at = number >> 6; level < _count; level++, at >>= 6)
        {
            ulong rest = _words.At(_levels[level] + (at >> 6)) & ~(ulong.MaxValue << at);
            if (rest != 0) return Down(level, (at | 63) - BitOperations.LeadingZeroCount(rest), last: true);
        }
        return -1;
    }

    // The first or the last number beneath a bit of a level.
    private readonly int Down(int level, int at, bool last)
    {
        while (level-- > 0)
        {
            ulong word = _words.At(_levels[level] + at);
            at = (at << 6) + (last ? 63 - BitOperations.LeadingZeroCount(word) : BitOperations.TrailingZeroCount(word));
        }
        return at;
    }

    public readonly void Dispose() => _words.Dispose();
}
