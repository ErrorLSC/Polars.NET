using System.Runtime.InteropServices;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;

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
    public static ColumnSample Of(IReadOnlyList<IArrowArray> pieces, long rows)
    {
        long there = pieces.Sum(static p => (long)p.Length);
        int looked = (int)Math.Min(there, MostRows);
        Dictionary<object, int> counts = [];
        long before = 0;
        int piece = 0, nulls = 0;
        for (int i = 0; i < looked; i++)
        {
            // One of each stretch of there / looked rows.
            long start = there * i / looked, end = there * (i + 1) / looked, row = start + (long)((ulong)i * 0x9E37_79B9_7F4A_7C15UL >> 32) % (end - start);
            while (row - before >= pieces[piece].Length) before += pieces[piece++].Length;
            if (Value(pieces[piece], (int)(row - before)) is { } value) CollectionsMarshal.GetValueRefOrAddDefault(counts, value, out _)++;
            else nulls++;
        }
        int values = looked - nulls;
        double nullShare = looked == 0 ? 0 : (double)nulls / looked, all = rows * (1 - nullShare), distinct = counts.Count;
        if (values > 0 && looked < rows)
        {
            // Those seen often are there and no more of them; the formula is for the others, which it takes to be about as frequent.
            int often = counts.Values.Count(static c => c > Often), rest = values - counts.Values.Where(static c => c > Often).Sum(), once = counts.Values.Count(static c => c == 1);
            distinct = Math.Min(all, often + (rest == 0 ? 0 : rest * (distinct - often) / (rest - once + once * values / all)));
        }
        (object, double)[] frequent = [.. counts.Where(c => c.Value > 1 || looked == rows).OrderByDescending(static c => c.Value).Take(MostFrequent).Select(c => (c.Key, (double)c.Value / looked))];
        return new(nullShare, distinct, Bounds(counts, values), frequent, looked == rows);
    }

    private static double[] Bounds(Dictionary<object, int> counts, int values)
    {
        if (values == 0 || counts.Keys.First() is not double) return [];
        (double Value, int Count)[] sorted = [.. counts.Select(static c => ((double)c.Key, c.Value)).Where(static c => double.IsFinite(c.Item1)).OrderBy(static c => c.Item1)];
        if (sorted.Length == 0) return [];
        double[] bounds = new double[Parts + 1];
        bounds[0] = sorted[0].Value;
        long seen = 0;
        int next = 1;
        foreach (var (value, count) in sorted)
        {
            seen += count;
            while (next < Parts && seen * Parts >= (long)values * next) bounds[next++] = value;
        }
        while (next <= Parts) bounds[next++] = sorted[^1].Value;
        return bounds;
    }

    // A row's value as a double or a string; null for a null, and for a type that is not looked at.
    private static object? Value(IArrowArray array, int row)
    {
        if (array.IsNull(row)) return null;
        return array switch
        {
            Int8Array a => (double)a.Values[row],
            Int16Array a => (double)a.Values[row],
            Int32Array a => (double)a.Values[row],
            Int64Array a => (double)a.Values[row],
            UInt8Array a => (double)a.Values[row],
            UInt16Array a => (double)a.Values[row],
            UInt32Array a => (double)a.Values[row],
            UInt64Array a => (double)a.Values[row],
            Date32Array a => (double)a.Values[row],
            FloatArray a => (double)a.Values[row],
            DoubleArray a => a.Values[row],
            _ when array.Data.DataType is Decimal128Type d => (double)MemoryMarshal.Cast<byte, Int128>(array.Data.Buffers[1].Span)[array.Data.Offset + row] / Math.Pow(10, d.Scale),
            StringArray or StringViewArray => Encoding.UTF8.GetString(ArrowBytes.Of(array, row)),
            _ => null,
        };
    }
}
