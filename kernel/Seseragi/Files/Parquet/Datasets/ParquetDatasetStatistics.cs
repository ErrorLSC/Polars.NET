using System.Buffers.Binary;
using System.Collections.Concurrent;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Statistics;
using Kaminari.Seseragi.Files.Parquet.Pruning;
using Kaminari.Seseragi.Files.Pruning;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Seseragi.Files.Parquet;

/// <summary>
/// What the footers of a dataset's files say of it, for a query optimizer: how many rows there are, and of columns of numbers and dates the
/// least and the greatest value and the share of nulls. The footers are read when the first question comes, and kept in what
/// was learned from them. Of a column asked about for a filter a few row groups of local files are read too, for a sample.
/// </summary>
/// <remarks>
/// Of more than <see cref="MostFooters"/> files as many are looked at, spread evenly over the list: the rows are then estimated by the
/// files' sizes, and nothing is said of values, which another file may go beyond.
/// </remarks>
internal sealed class ParquetDatasetStatistics(ParquetDataset dataset) : ISourceStatistics, IColumnStatisticsSource
{
    /// <summary>The most footers read for it: a planner waits for them.</summary>
    internal const int MostFooters = 64;

    private readonly Lazy<Footers> _footers = new(() => Read(dataset));
    private readonly ConcurrentDictionary<string, Bounds?> _bounds = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, FSharpOption<ColumnStatistics>?> _statistics = new(StringComparer.Ordinal);

    private sealed record Footers(ParquetMetadata[] Files, long Rows, bool All);

    /// <summary>The least and the greatest value of a column (null: not known), and its nulls (null: not known).</summary>
    private sealed record Bounds(LiteralValue? Min, LiteralValue? Max, double? NullFraction);

    public FSharpOption<long>? EstimatedRows => FSharpOption<long>.Some(_footers.Value.Rows);

    /// <summary>
    /// How many rows a read without a filter gives: by the footers, where all of them are at hand (none is read for it); null: they are not,
    /// or files leave rows out by their keys.
    /// </summary>
    public long? ExactRows
    {
        get
        {
            IReadOnlyList<ParquetDatasetFile> files = dataset.Files;
            if (files.Count > MostFooters || files.Any(static f => f.Exclude is not null)) return null;
            if (!_footers.IsValueCreated && Enumerable.Range(0, files.Count).Any(i => dataset.Footer(i) is null)) return null;
            return files.Zip(_footers.Value.Files, static (file, footer) => file.Rows?.RowCount ?? ParquetDatasetReader.RowCount(footer)).Sum();
        }
    }

    public FSharpOption<ColumnStatistics>? TryGetColumnStatistics(string column) => _statistics.GetOrAdd(column, StatisticsOf);

    private FSharpOption<ColumnStatistics>? StatisticsOf(string column)
    {
        Bounds? bounds = BoundsOf(column);
        if (Sampled(column) is not { } sample) return bounds is null ? null : OfFooters(bounds);
        return FSharpOption<ColumnStatistics>.Some(SampledStatistics.Of(sample, bounds is { Min: { } min, Max: { } max }
            ? FSharpValueOption<ValueTuple<LiteralValue, LiteralValue>>.Some((min, max)) : FSharpValueOption<ValueTuple<LiteralValue, LiteralValue>>.None, bounds?.NullFraction));
    }

    /// <summary>The most row groups a sample is taken from: spread over the files, for rows often come in an order.</summary>
    private const int MostSampled = 4;

    // A sample of the column out of a few row groups; null where it would cost requests, for types it does not look at, and where those
    // row groups do not stand for the others.
    private ColumnSample? Sampled(string column)
    {
        if (DatasetLimits.Remote(dataset.Store) || dataset.Schema.GetFieldByName(column) is not { } field || !ColumnSample.Reads(field.DataType) || _footers.Value is not { All: true } footers) return null;
        (int File, int Group)[] groups = [.. footers.Files.SelectMany(static (f, i) => Enumerable.Range(0, f.RowGroups.Count).Select(g => (i, g)))];
        List<RecordBatch> batches = [];
        try
        {
            int read = Math.Min(groups.Length, MostSampled);
            for (int s = 0; s < read; s++)
            {
                var (f, g) = groups[(int)((2L * s + 1) * groups.Length / (2 * read))];
                using ParquetFile file = DualMode.Sync(ParquetDataset.OpenFileAsync(dataset.Store, dataset.Files[f], footers.Files[f], dataset.Options.Decryption, useAsync: false, default));
                if (file.Schema.GetFieldByName(column) is not { } own || !ColumnSample.Reads(own.DataType)) return null; // nulls alone, or values of another kind
                using ParquetReader reader = file.OpenReader(new ParquetReadOptions { Columns = [column], RowGroups = [g], MaxDegreeOfParallelism = 1 });
                batches.AddRange(reader.ReadBatches());
            }
            if (batches.Count == 0 || read < groups.Length && IsClustered([.. batches.Select(static b => b.Column(0))])) return null;
            return ColumnSample.Of([.. batches.Select(static b => b.Column(0))], Math.Max(footers.Rows, batches.Sum(static b => (long)b.Length)));
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    // Whether the values come in stretches, as dates and numbers given out in turn do: the pieces then have hardly any in common, and the ones
    // between them have others.
    private static bool IsClustered(IArrowArray[] pieces)
    {
        ColumnSample[] each = [.. pieces.Select(static p => ColumnSample.Of([p], p.Length)).Where(static s => s.NullFraction < 1)];
        if (each.Length < 2) return true; // nothing to tell it by
        if (each.All(static s => s.Numbers.Length > 0))
        {
            // Drawn alike each spans about what all of them do.
            double all = each.Max(static s => s.Numbers[^1]) - each.Min(static s => s.Numbers[0]);
            return all > 0 && each.Sum(static s => s.Numbers[^1] - s.Numbers[0]) < all * each.Length / 2;
        }
        // Texts: frequent ones are met again.
        return each.Any(static s => s.Frequent.Length > 0) && !each[0].Frequent.Any(f => each.Skip(1).Any(s => s.Frequent.Any(g => g.Value.Equals(f.Value))));
    }

    private static FSharpOption<ColumnStatistics> OfFooters(Bounds bounds) => FSharpOption<ColumnStatistics>.Some(new ColumnStatistics(
            bounds.NullFraction is { } nulls ? FSharpOption<double>.Some(nulls) : null, null,
            bounds.Min is { } min ? FSharpOption<LiteralValue>.Some(min) : null, bounds.Max is { } max ? FSharpOption<LiteralValue>.Some(max) : null,
            ListModule.Empty<Tuple<LiteralValue, double>>(), null, StatisticsOrigin.Exact));

    public FSharpOption<Tuple<LiteralValue, LiteralValue>>? TryGetColumnRange(string column) =>
        BoundsOf(column) is { Min: { } min, Max: { } max } ? FSharpOption<Tuple<LiteralValue, LiteralValue>>.Some(Tuple.Create(min, max)) : null;

    private static Footers Read(ParquetDataset dataset)
    {
        int count = dataset.Files.Count;
        bool all = count <= MostFooters;
        int[] looked = all ? [.. Enumerable.Range(0, count)] : [.. Enumerable.Range(0, MostFooters).Select(i => (int)((long)i * count / MostFooters))];
        var footers = new ParquetMetadata?[count];
        foreach (int i in looked) footers[i] = dataset.Footer(i);
        DualMode.Sync(ParquetDataset.ReadFootersAsync(dataset.Store, [.. dataset.Files], footers, dataset.Footers, dataset.Interner, dataset.Options.Decryption, useAsync: false, default, looked,
            dataset.Options.FooterCache));
        ParquetMetadata[] read = [.. looked.Select(i => footers[i]!)];
        long rows = read.Sum(static f => f.RowCount);
        if (all) return new(read, rows, true);
        long whole = dataset.Files.Sum(static f => f.Size ?? 0), part = looked.Sum(i => dataset.Files[i].Size ?? 0);
        double share = part > 0 && dataset.Files.All(static f => f.Size is not null) ? (double)whole / part : (double)count / looked.Length;
        return new(read, (long)(rows * share), false);
    }

    private Bounds? BoundsOf(string column) => _bounds.GetOrAdd(column, Fold);

    // The bounds of a column over every row group; null where the files do not tell.
    private Bounds? Fold(string column)
    {
        if (!_footers.Value.All || dataset.Schema.GetFieldByName(column) is not { } field) return null;
        bool floating = field.DataType is FloatType or DoubleType;
        if (!floating && field.DataType is not (IntegerType or Date32Type)) return null;
        Int128? low = null, high = null;
        double? least = null, greatest = null;
        long nulls = 0, rows = 0;
        bool known = true, counted = true;
        foreach (ParquetMetadata footer in _footers.Value.Files)
        {
            // The leaf of that name; a file without it has nulls alone.
            ParquetSchemaElement? leaf = footer.Schema.FirstOrDefault(e => e.Name == column);
            foreach (ParquetRowGroup group in footer.RowGroups)
            {
                rows += group.RowCount;
                if (group.Columns.FirstOrDefault(c => c.Path.Count == 1 && c.Path[0] == column) is not { } chunk)
                {
                    nulls += group.RowCount;
                    continue;
                }
                if (chunk.Statistics?.NullCount is { } some) nulls += some;
                else counted = false;
                if (group.RowCount == 0 || chunk.Statistics?.NullCount == group.RowCount) continue;
                if (leaf is null || chunk.Statistics is not { Min: { } min, Max: { } max } || BoundOrder.Of(leaf) is not { } order || !order.Usable(min) || !order.Usable(max))
                {
                    known = false;
                    continue;
                }
                if (floating && order.Stored is StoredBounds.Float or StoredBounds.Double)
                {
                    double a = Real(order, min), b = Real(order, max);
                    (least, greatest) = (Math.Min(least ?? a, a), Math.Max(greatest ?? b, b));
                }
                else if (!floating && order.Stored is StoredBounds.Int32 or StoredBounds.Int64)
                {
                    Int128 a = Whole(order, min), b = Whole(order, max);
                    (low, high) = (Int128.Min(low ?? a, a), Int128.Max(high ?? b, b));
                }
                else known = false; // of another type in this file
            }
        }
        double? share = counted && rows > 0 ? (double)nulls / rows : null;
        if (!known || rows == 0) return share is null ? null : new(null, null, share);
        return low is { } l && high is { } h ? new(Literal(l), Literal(h), share)
            : least is { } x && greatest is { } y ? new(LiteralValue.NewFloat64(x), LiteralValue.NewFloat64(y), share)
            : new(null, null, share);

        static double Real(BoundOrder order, byte[] bound) => order.Stored == StoredBounds.Float ? BinaryPrimitives.ReadSingleLittleEndian(bound) : BinaryPrimitives.ReadDoubleLittleEndian(bound);

        static Int128 Whole(BoundOrder order, byte[] bound) => (order.Stored, order.Unsigned) switch
        {
            (StoredBounds.Int32, false) => BinaryPrimitives.ReadInt32LittleEndian(bound),
            (StoredBounds.Int32, true) => BinaryPrimitives.ReadUInt32LittleEndian(bound),
            (_, false) => BinaryPrimitives.ReadInt64LittleEndian(bound),
            _ => BinaryPrimitives.ReadUInt64LittleEndian(bound),
        };

        static LiteralValue Literal(Int128 value) => value > long.MaxValue ? LiteralValue.NewUInt64((ulong)value) : LiteralValue.NewInt64((long)value);
    }
}
