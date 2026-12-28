using System.IO.Hashing;
using System.Numerics;
using System.Runtime.InteropServices;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Statistics;

/// <summary>
/// What a sample of a column's rows says of all of them, for choices that change no result: the share of nulls, about how many
/// distinct values there are, the most frequent ones, and bounds that cut the values into parts of equal size. Numbers and dates are taken
/// as doubles (dates as days since 1970-01-01, decimals by value), strings as they are; other types are not looked at.
/// </summary>
/// <remarks>
/// The rows are spread evenly over the column, one at an irregular place of each stretch, so that rows that come in order or in a cycle are
/// met as others are. Distinct values are estimated from how many were seen once (Haas and Stokes' Duj1, PostgreSQL's estimator).
/// </remarks>
/// <param name="NullFraction">The share of the rows that are null.</param>
/// <param name="Distinct">The distinct values, about; exact when every row was looked at.</param>
/// <param name="Numbers">Of numbers: the bounds, from the least seen to the greatest, one more than the parts; of the finite ones; empty for strings, and without values.</param>
/// <param name="Frequent">Values seen more than once, the most frequent first, each a double or a string, with its share of all rows.</param>
/// <param name="IsWhole">Whether every row was looked at.</param>
internal sealed record ColumnSample(double NullFraction, double Distinct, double[] Numbers, (object Value, double Share)[] Frequent, bool IsWhole)
{
    /// <summary>The rows looked at, at most.</summary>
    public const int MostRows = 16384;

    private const int Parts = 32, MostFrequent = 32, Often = 10;

    /// <summary>Whether columns of <paramref name="type"/> are looked at.</summary>
    public static bool Reads(IArrowType type) => type is IntegerType or FloatType or DoubleType or Decimal128Type or Date32Type or StringType or StringViewType;

    /// <summary>
    /// The sample of a column that lies in <paramref name="pieces"/>, one behind another: all of it, or a part of a column of
    /// <paramref name="rows"/> rows.
    /// </summary>
    public static ColumnSample Of(IReadOnlyList<IArrowArray> pieces, long rows) => Of(pieces, rows, out _);

    /// <summary>
    /// The sample of a column of <paramref name="rows"/> rows out of <paramref name="pieces"/> taken from places apart, or of the <paramref name="whole"/> of it; null where
    /// they do not stand for the rows between them, their values coming in stretches (<see cref="Of(IReadOnlyList{IArrowArray}, long, out bool)"/>).
    /// </summary>
    public static ColumnSample? OfPieces(IReadOnlyList<IArrowArray> pieces, long rows, bool whole)
    {
        if (!whole && LieApart(pieces)) return null;
        ColumnSample sample = Of(pieces, rows, out bool clustered);
        return !whole && clustered ? null : sample;
    }

    /// <summary>
    /// Whether numbers of pieces of a column, each from a least to a greatest one, come in stretches: drawn alike each piece spans about what all of them do.
    /// </summary>
    public static bool LieApart(ReadOnlySpan<(double Least, double Greatest)> pieces)
    {
        if (pieces.Length < 2) return false;
        double least = double.PositiveInfinity, greatest = double.NegativeInfinity, spans = 0;
        foreach (var (low, high) in pieces) (least, greatest, spans) = (Math.Min(least, low), Math.Max(greatest, high), spans + (high - low));
        return greatest > least && spans < (greatest - least) * pieces.Length / 2;
    }

    // The same by a few numbers of each piece, before all are looked at: a column in stretches is told at a small part of the cost.
    private static bool LieApart(IReadOnlyList<IArrowArray> pieces)
    {
        const int Few = 64;
        Span<int> places = stackalloc int[Few];
        List<(double, double)> spans = [];
        foreach (IArrowArray piece in pieces)
        {
            int count = Math.Min(Few, piece.Length);
            for (int i = 0; i < count; i++) places[i] = (int)((2L * i + 1) * piece.Length / (2 * count));
            if (Look(piece, places[..count], 0, null) is { Least: var least, Greatest: var greatest } && least <= greatest) spans.Add((least, greatest));
        }
        return LieApart(CollectionsMarshal.AsSpan(spans));
    }

    /// <summary>The same, and whether the pieces, taken from places apart, have hardly any values in common.</summary>
    /// <param name="pieces">The pieces.</param>
    /// <param name="rows">The rows of the whole column.</param>
    /// <param name="clustered">
    /// Whether the values come in stretches, as dates and numbers given out in turn do: rows between the pieces then have others, and the sample does not
    /// stand for them. So it is, too, where fewer than two pieces have values, and there is nothing to tell it by.
    /// </param>
    public static ColumnSample Of(IReadOnlyList<IArrowArray> pieces, long rows, out bool clustered)
    {
        long there = pieces.Sum(static p => (long)p.Length);
        int looked = (int)Math.Min(there, MostRows);
        using NativeArray<int> places = new(looked);
        using Seen seen = new(looked, pieces.Count);
        var spans = new Range[pieces.Count];
        long before = 0;
        for (int p = 0, next = 0; p < spans.Length; before += pieces[p++].Length)
        {
            // One of each stretch of there / looked rows: those of this piece.
            int count = 0;
            for (; next < looked; next++)
            {
                long start = there * next / looked, end = there * (next + 1) / looked, row = start + (long)((ulong)next * 0x9E37_79B9_7F4A_7C15UL >> 32) % (end - start) - before;
                if (row >= pieces[p].Length) break;
                places[count++] = (int)row;
            }
            spans[p] = Look(pieces[p], places.AsSpan(0, count), p, seen);
        }
        int values = spans.Sum(static s => s.Values), nulls = looked - values;
        double nullShare = looked == 0 ? 0 : (double)nulls / looked, all = rows * (1 - nullShare), distinct = seen.Count;
        if (values > 0 && looked < rows)
        {
            // Those seen often are there and no more of them; the formula is for the others, which it takes to be about as frequent.
            int often = 0, rest = values, once = 0;
            foreach (Entry entry in seen.Entries)
            {
                if (entry.Count == 1) once++;
                if (entry.Count <= Often) continue;
                often++;
                rest -= entry.Count;
            }
            distinct = Math.Min(all, often + (rest == 0 ? 0 : rest * (distinct - often) / (rest - once + once * values / all)));
        }
        List<(int Count, int Entry)> most = [];
        for (int e = 0; e < seen.Count; e++)
        {
            if (seen.Entries[e].Count is var count && (count > 1 || looked == rows)) most.Add((count, e));
        }
        bool texts = pieces.Any(static p => p is StringArray or StringViewArray);
        (object, double)[] frequent = [.. most.OrderByDescending(static m => m.Count).Take(MostFrequent).Select(m => (Value(seen.Entries[m.Entry]), (double)m.Count / looked))];
        clustered = IsClustered(spans, seen);
        return new(nullShare, distinct, texts ? [] : Bounds(seen, values), frequent, looked == rows);

        object Value(Entry entry) => texts ? Encoding.UTF8.GetString(ArrowBytes.Of(pieces[entry.Piece], entry.Row)) : BitConverter.UInt64BitsToDouble(entry.Key);
    }

    private static bool IsClustered(Range[] spans, Seen seen)
    {
        int[] pieces = [.. Enumerable.Range(0, spans.Length).Where(p => spans[p].Values > 0)];
        if (pieces.Length < 2) return true;
        if (pieces.All(p => spans[p].Least <= spans[p].Greatest))
        {
            return LieApart([.. pieces.Select(p => (spans[p].Least, spans[p].Greatest))]);
        }
        // Texts: frequent ones are met again.
        ulong anywhere = 0;
        foreach (Entry entry in seen.Entries)
        {
            anywhere |= entry.Again;
            if ((entry.Again & seen.Bit(pieces[0])) != 0 && BitOperations.PopCount(entry.Again) > 1) return false;
        }
        return anywhere != 0;
    }

    /// <summary>What was met in a piece: how many values, and of the finite numbers among them the least and the greatest (the wrong way round where there is none).</summary>
    private readonly record struct Range(int Values, double Least = double.PositiveInfinity, double Greatest = double.NegativeInfinity);

    // The values of a piece at some places; of numbers their span alone without `seen`.
    private static Range Look(IArrowArray piece, ReadOnlySpan<int> places, int number, Seen? seen)
    {
        return piece switch
        {
            Int8Array a => Numbers(a, a.Values, places, number, seen),
            Int16Array a => Numbers(a, a.Values, places, number, seen),
            Int32Array a => Numbers(a, a.Values, places, number, seen),
            Int64Array a => Numbers(a, a.Values, places, number, seen),
            UInt8Array a => Numbers(a, a.Values, places, number, seen),
            UInt16Array a => Numbers(a, a.Values, places, number, seen),
            UInt32Array a => Numbers(a, a.Values, places, number, seen),
            UInt64Array a => Numbers(a, a.Values, places, number, seen),
            Date32Array a => Numbers(a, a.Values, places, number, seen),
            FloatArray a => Numbers(a, a.Values, places, number, seen),
            DoubleArray a => Numbers(a, a.Values, places, number, seen),
            _ when piece.Data.DataType is Decimal128Type d => Numbers(piece, MemoryMarshal.Cast<byte, Int128>(piece.Data.Buffers[1].Span)[piece.Data.Offset..], places, number, seen, Math.Pow(10, d.Scale)),
            StringArray or StringViewArray when seen is not null => Texts(piece, places, number, seen),
            _ => default,
        };

        static Range Numbers<T>(IArrowArray piece, ReadOnlySpan<T> values, ReadOnlySpan<int> places, int number, Seen? seen, double unit = 1) where T : unmanaged, INumberBase<T>
        {
            int met = 0;
            double least = double.PositiveInfinity, greatest = double.NegativeInfinity;
            foreach (int row in places)
            {
                if (piece.IsNull(row)) continue;
                met++;
                double value = double.CreateTruncating(values[row]) / unit;
                if (double.IsFinite(value)) (least, greatest) = (Math.Min(least, value), Math.Max(greatest, value));
                // (Zeros of either sign are one value, and so is every NaN.)
                seen?.Add(BitConverter.DoubleToUInt64Bits(value == 0 ? 0 : double.IsNaN(value) ? double.NaN : value), number, row);
            }
            return new(met, least, greatest);
        }

        static Range Texts(IArrowArray piece, ReadOnlySpan<int> places, int number, Seen seen)
        {
            int met = 0;
            foreach (int row in places)
            {
                if (piece.IsNull(row)) continue;
                met++;
                seen.Add(XxHash3.HashToUInt64(ArrowBytes.Of(piece, row)), number, row);
            }
            return new(met);
        }
    }

    private static double[] Bounds(Seen seen, int values)
    {
        using NativeArray<double> numbers = new(seen.Count);
        using NativeArray<int> counts = new(seen.Count);
        int finite = 0;
        foreach (Entry entry in seen.Entries)
        {
            double number = BitConverter.UInt64BitsToDouble(entry.Key);
            if (!double.IsFinite(number)) continue;
            (numbers[finite], counts[finite]) = (number, entry.Count);
            finite++;
        }
        if (finite == 0) return [];
        Span<double> sorted = numbers.AsSpan(0, finite);
        sorted.Sort(counts.AsSpan(0, finite));
        double[] bounds = new double[Parts + 1];
        bounds[0] = sorted[0];
        long met = 0;
        int next = 1;
        for (int i = 0; i < finite; i++)
        {
            met += counts[i];
            while (next < Parts && met * Parts >= (long)values * next) bounds[next++] = sorted[i];
        }
        while (next <= Parts) bounds[next++] = sorted[^1];
        return bounds;
    }

    /// <summary>A value met.</summary>
    /// <param name="Key">A number's bits, or a text's hash (of 64 bits: two texts of one hash would be counted as one).</param>
    /// <param name="Again">The pieces it was met in more than once, a bit each, or of more than 64 one for several beside each other.</param>
    /// <param name="Count">How often it was met.</param>
    /// <param name="Piece">The piece it was met in first.</param>
    /// <param name="Row">Its row there.</param>
    /// <param name="Last">The piece it was met in last.</param>
    private readonly record struct Entry(ulong Key, ulong Again, int Count, int Piece, int Row, int Last);

    /// <summary>The values met, in the order they were met first.</summary>
    private sealed class Seen(int most, int pieces) : IDisposable
    {
        private readonly int _shift = 64 - Math.Max(1, BitOperations.Log2(BitOperations.RoundUpToPowerOf2((uint)Math.Max(1, most) * 2)));
        private readonly NativeArray<Entry> _entries = new(most);
        private readonly NativeArray<int> _slots = Empty(most); // of a value the number of its entry, counted from 1; 0: free

        public int Count { get; private set; }

        public ReadOnlySpan<Entry> Entries => _entries.AsSpan(0, Count);

        private static NativeArray<int> Empty(int most)
        {
            NativeArray<int> slots = new((int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(1, most) * 2));
            slots.Clear();
            return slots;
        }

        public ulong Bit(int piece) => 1UL << (pieces <= 64 ? piece : (int)(64L * piece / pieces));

        public void Add(ulong key, int piece, int row)
        {
            Span<int> slots = _slots.Span;
            for (int slot = (int)(key * 0x9E37_79B9_7F4A_7C15UL >> _shift); ; slot = slot + 1 & (1 << 64 - _shift) - 1)
            {
                if (slots[slot] == 0)
                {
                    _entries[Count++] = new(key, 0, 1, piece, row, piece);
                    slots[slot] = Count;
                    return;
                }
                ref Entry entry = ref _entries[slots[slot] - 1];
                if (entry.Key != key) continue;
                entry = entry with { Count = entry.Count + 1, Last = piece, Again = entry.Last == piece ? entry.Again | Bit(piece) : entry.Again };
                return;
            }
        }

        public void Dispose()
        {
            _entries.Dispose();
            _slots.Dispose();
        }
    }
}
