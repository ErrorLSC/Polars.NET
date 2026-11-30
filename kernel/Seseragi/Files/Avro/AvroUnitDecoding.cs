using System.Runtime.InteropServices;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Avro;

/// <summary>A unit's records decoded: batches of the columns decoded, each with its rows' numbers in the file when asked.</summary>
internal static class AvroUnitDecoding
{
    /// <summary>
    /// The records of <paramref name="unit"/> that <paramref name="keep"/> selects (by number in the file; every one when
    /// null) decoded into batches of at most <paramref name="batchSize"/> rows; the others passed over without decoding
    /// (a block holding none of them is not even decompressed). With <paramref name="numbered"/>, each batch comes with
    /// its rows' numbers in the file.
    /// </summary>
    /// <exception cref="AvroFormatException">A record is damaged, or a block has bytes left after its records.</exception>
    public static List<(RecordBatch Batch, IArrowArray? Numbers)> Decode(AvroUnit unit, AvroBlockDecoder decoder, RowRanges? keep, bool numbered, int batchSize)
    {
        List<(RecordBatch Batch, IArrowArray? Numbers)> output = [];
        List<(long Start, int Count)> runs = [];
        try
        {
            int k = 0; // the first range of keep that may hold the rows ahead
            long row = unit.FirstRow;
            foreach (AvroBlock block in unit.Blocks)
            {
                long start = row, end = row + block.Records;
                row = end;
                if (block.Records == 0) continue;
                if (keep is not null)
                {
                    while (k < keep.Count && End(keep, k) <= start) k++;
                    if (k == keep.Count || keep[k].Start >= end) continue; // no row of the block is kept
                }
                var r = new AvroSpanReader(decoder.Decompress(unit.Span.Slice(block.Offset, block.Length)));
                long at = start;
                while (at < end)
                {
                    long kept;
                    if (keep is null) kept = end - at;
                    else
                    {
                        while (k < keep.Count && End(keep, k) <= at) k++;
                        long next = k < keep.Count ? Math.Min(keep[k].Start, end) : end;
                        if (next > at)
                        {
                            for (long n = next - at; n > 0; n--) decoder.Skip(ref r);
                            at = next;
                            continue;
                        }
                        kept = Math.Min(End(keep, k), end) - at;
                    }
                    while (kept > 0)
                    {
                        int n = (int)Math.Min(kept, batchSize - decoder.Length);
                        decoder.Decode(ref r, n);
                        if (numbered) Run(runs, at, n);
                        at += n;
                        kept -= n;
                        if (decoder.Length == batchSize) Flush();
                    }
                }
                if (!r.IsAtEnd) throw new AvroFormatException($"An Avro block has {r.Remaining} bytes left after its last record.");
            }
            if (decoder.Length > 0) Flush();
            return output;
        }
        catch
        {
            foreach (var (batch, numbers) in output)
            {
                batch.Dispose();
                numbers?.Dispose();
            }
            throw;
        }

        void Flush()
        {
            int length = (int)decoder.Length;
            RecordBatch batch = decoder.Export();
            IArrowArray? numbers = numbered ? RowNumbers.Runs(CollectionsMarshal.AsSpan(runs), 0, length) : null;
            runs.Clear();
            output.Add((batch, numbers));
        }
    }

    /// <summary>
    /// A decoded batch as a file reader delivers it: the rows <paramref name="filter"/> keeps (all without one), of its
    /// selected columns, after the rows' numbers when there are numbers; null when the filter keeps none. Both inputs are
    /// consumed.
    /// </summary>
    public static RecordBatch? Deliver(RecordBatch batch, IArrowArray? numbers, RowFilter? filter, Schema schema)
    {
        RecordBatch? kept;
        ulong[]? mask = null;
        try
        {
            kept = filter is null ? batch : filter.Apply(batch, out mask);
        }
        catch
        {
            numbers?.Dispose();
            throw;
        }
        if (kept is null)
        {
            numbers?.Dispose();
            return null;
        }
        if (numbers is null) return kept;
        if (mask is not null)
        {
            IArrowArray all = numbers;
            numbers = ArrowFilter.Filter(all, mask);
            all.Dispose();
        }
        return new RecordBatch(schema, [numbers, .. kept.Arrays], kept.Length);
    }

    private static long End(RowRanges ranges, int index) => ranges[index].Start + ranges[index].Count;

    /// <summary>Adds rows <paramref name="at"/> .. +<paramref name="count"/> to the runs (extending the last when they follow it).</summary>
    private static void Run(List<(long Start, int Count)> runs, long at, int count)
    {
        if (runs.Count > 0 && runs[^1].Start + runs[^1].Count == at) runs[^1] = (runs[^1].Start, runs[^1].Count + count);
        else runs.Add((at, count));
    }
}
