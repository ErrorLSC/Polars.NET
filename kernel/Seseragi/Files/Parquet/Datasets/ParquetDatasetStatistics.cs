using System.Buffers.Binary;
using System.Collections.Concurrent;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files.Parquet.Pruning;
using Kaminari.Seseragi.Files.Pruning;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Seseragi.Files.Parquet;

/// <summary>
/// What the footers of a dataset's files say of it, for a query optimizer: how many rows there are, and of columns of numbers and dates the
/// least and the greatest value and the share of nulls. The footers are read when the first question comes, and kept in what
/// was learned from them; no row is.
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

    private sealed record Footers(ParquetMetadata[] Files, long Rows, bool All);

    /// <summary>The least and the greatest value of a column (null: not known), and its nulls (null: not known).</summary>
    private sealed record Bounds(LiteralValue? Min, LiteralValue? Max, double? NullFraction);

    public FSharpOption<long>? EstimatedRows => FSharpOption<long>.Some(_footers.Value.Rows);

    public FSharpOption<ColumnStatistics>? TryGetColumnStatistics(string column) => BoundsOf(column) is not { } bounds ? null
        : FSharpOption<ColumnStatistics>.Some(new ColumnStatistics(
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
