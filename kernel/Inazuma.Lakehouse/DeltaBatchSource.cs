using Kaminari.Inazuma.Files;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Scan;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Lakehouse;

/// <summary>
/// A Delta table at one version as a table of the engine: a run reads of the files those alone that the log does not rule out by the filter, and of them what it needs as of any
/// Parquet files. How many rows there are, and the bounds of whole numbers and dates, the log tells.
/// </summary>
/// <param name="name">The table's name.</param>
/// <param name="scan">The Delta table.</param>
/// <param name="columns">Its columns that are the table's, under its names.</param>
internal sealed class DeltaBatchSource(string name, DeltaScan scan, IReadOnlyList<TableColumn> columns)
    : DatasetBatchSource(name, scan.Dataset.Schema, columns, scan.Dataset.Options), ISourceStatistics, IColumnStatisticsSource
{
    private readonly ParquetDatasetStatistics _footers = new(scan.Dataset);

    public override string Kind => "Delta";

    /// <summary>The version it reads.</summary>
    public Snapshot Snapshot => scan.Snapshot;

    public FSharpOption<long>? EstimatedRows => scan.Statistics.Rows is { } rows ? FSharpOption<long>.Some(rows) : _footers.EstimatedRows;

    public override long? ExactRows => scan.Statistics.Rows;

    // (Few files are asked themselves too: a sample of their rows tells more than bounds do.)
    public FSharpOption<ColumnStatistics>? TryGetColumnStatistics(string column)
    {
        string own = ColumnOf(column);
        if (scan.IsAsInFiles && scan.Snapshot.Files.Count is > 0 and <= ParquetDatasetStatistics.MostFooters && scan.Dataset.PartitionSchema?.GetFieldIndex(own) is not >= 0
            && _footers.TryGetColumnStatistics(own) is { } sampled) return sampled;
        return scan.Statistics.Of(own) is { } logged
            ? FSharpOption<ColumnStatistics>.Some(new ColumnStatistics(logged.NullFraction is { } nulls ? FSharpOption<double>.Some(nulls) : null, null, Bound(logged.Least), Bound(logged.Greatest),
                ListModule.Empty<Tuple<LiteralValue, double>>(), null, StatisticsOrigin.Exact))
            : null;

        static FSharpOption<LiteralValue>? Bound(long? value) => value is { } bound ? FSharpOption<LiteralValue>.Some(LiteralValue.NewInt64(bound)) : null;
    }

    public FSharpOption<Tuple<LiteralValue, LiteralValue>>? TryGetColumnRange(string column) => scan.Statistics.Of(ColumnOf(column)) is { Least: { } least, Greatest: { } greatest }
        ? FSharpOption<Tuple<LiteralValue, LiteralValue>>.Some(Tuple.Create(LiteralValue.NewInt64(least), LiteralValue.NewInt64(greatest)))
        : null;

    protected override (Int128 Least, Int128 Greatest)? RangeOf(string name) => scan.Statistics.Of(ColumnOf(name)) is { Least: { } least, Greatest: { } greatest } ? (least, greatest) : null;

    // (How many rows a deletion vector leaves of a file only reading it tells.)
    public override long Skips(long rows, bool fromEnd) => scan.HasDeletedRows ? 0 : rows;

    public override bool ReadsFields => true;

    public override bool ReadsFromEnd => true;

    protected override IDatasetBatchReader OpenReader(DatasetRead asked)
    {
        SourceRead read = asked.Read;
        return scan.Matching(asked.Filter).OpenReader(new ParquetReadOptions
        {
            Columns = asked.Columns,
            ColumnPaths = asked.Paths,
            Filter = asked.Filter,
            FilterRows = asked.Filter is not null || asked.Tests.Count > 0,
            RowTests = asked.Tests,
            MaxDegreeOfParallelism = read.Threads,
            MaxRows = read.MostRows,
            SkipRows = read.SkipRows,
            FromEnd = read.FromEnd,
            KeepDictionaries = read.Dictionaries is { } kept ? [.. read.Columns.Where((_, c) => kept[c]).Select(c => ColumnOf(Schema.Fields[c].Name))] : null,
            MayEnd = read.MayEnd,
            // Spark writes a TIMESTAMP as INT96: an instant.
            Int96Timezone = "UTC",
        });
    }
}
