using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Files;

/// <summary>
/// The files of a <see cref="ParquetDataset"/> as a table: a run reads the columns it needs, and of the rows those that pass the filters the
/// reader applies itself, decoding the other columns for them alone. Row groups and pages that hold none are not read.
/// </summary>
/// <param name="name">The table's name.</param>
/// <param name="dataset">The files; the caller's.</param>
/// <param name="declaredOrder">What is made of the order the files declare of their rows: trusted, as readers of such declarations do, unless said otherwise.</param>
/// <param name="columns">The columns of them that are the table's, under its names; null for all as they are.</param>
/// <param name="numbers">The name of a column more, of the rows' numbers across the files; null: none.</param>
internal sealed class ParquetBatchSource(string name, ParquetDataset dataset, DeclaredOrder declaredOrder = DeclaredOrder.Trust, IReadOnlyList<TableColumn>? columns = null, string? numbers = null)
    : DatasetBatchSource(name, With(dataset.Schema, numbers), With(columns, numbers), dataset.Options), ISourceStatistics, IColumnStatisticsSource, ISourceOrdering, INumberedRows
{
    public override string Kind => "Parquet";

    private readonly ParquetDatasetStatistics _statistics = new(dataset);

    private static Schema With(Schema schema, string? numbers) => numbers is null ? schema : new([.. schema.FieldsList, new Field(numbers, Int64Type.Default, nullable: false)], schema.Metadata);

    private static IReadOnlyList<TableColumn>? With(IReadOnlyList<TableColumn>? columns, string? numbers) => numbers is null ? columns : columns is null ? null : [.. columns, new(numbers, numbers)];

    // (Rows left out by a file's own list or by their keys would have to be counted in, and a dictionary made one for all files is made of what is read.)
    public long Pieces => numbers is null && !dataset.Options.UnifyDictionaries && dataset.Files.All(static f => f is { Rows: null, Exclude: null }) ? _statistics.RowGroups ?? 0 : 0;

    public IBatchSource Numbered(string name) => new ParquetBatchSource(Name, dataset, DeclaredOrder.Ignore, columns, name);

    public IBatchSource Picked(RowRanges rows) => new ParquetBatchSource(Name, dataset.Picked(rows, _statistics.AllFooters ?? throw new InvalidOperationException("The files' footers are not at hand.")), DeclaredOrder.Ignore, columns);

    /// <summary>The table of the Parquet files at a path, a directory or a glob.</summary>
    public static ParquetBatchSource Open(string pathOrGlob, ParquetDatasetOptions? options = null, DeclaredOrder declaredOrder = DeclaredOrder.Trust) =>
        new(Path.GetFileNameWithoutExtension(pathOrGlob), ParquetDataset.Open(pathOrGlob, options), declaredOrder);

    public FSharpOption<long>? EstimatedRows => _statistics.EstimatedRows;

    public FSharpOption<ColumnStatistics>? TryGetColumnStatistics(string column) => _statistics.TryGetColumnStatistics(ColumnOf(column));

    public FSharpOption<Tuple<LiteralValue, LiteralValue>>? TryGetColumnRange(string column) => _statistics.TryGetColumnRange(ColumnOf(column));

    /// <summary>
    /// The order the rows come in, where every file declares one that its footer proves of the whole file and a read can check, and the files follow
    /// each other in it (<see cref="ParquetDataset.CheckedOrder"/>): the keys that are columns of the table. The declaration is trusted, or a read the plan leans on it
    /// for checks them (<see cref="DeclaredOrder.Check"/>), or it is ignored and no order said.
    /// A key the footers count no null of is in order with the nulls at either end, and said to be. A key whose values the table gives in a coarser unit is the
    /// last one: rows equal in it are in no order of the next.
    /// </summary>
    public FSharpList<Kaminari.Samidare.IR.ColumnOrder> RowOrder => field ??= ListModule.OfSeq((declaredOrder == DeclaredOrder.Ignore ? [] : dataset.CheckedOrder)
        .TakeWhile((key, i) => NameOf(key.Path[0]) is not null && (i == 0 || NameOf(dataset.CheckedOrder[i - 1].Path[0]) is { } before && !Merges(before)))
        .Select(key => new Kaminari.Samidare.IR.ColumnOrder(NameOf(key.Path[0])!, key.Descending, dataset.HoldsNoNull(key) ? FSharpValueOption<bool>.None : FSharpValueOption<bool>.Some(!key.NullsFirst))));

    // (Which rows a file leaves out by their keys only reading them tells.)
    public override long Skips(long rows, bool fromEnd) => dataset.Files.Any(static f => f.Exclude is not null) ? 0 : rows;

    public override bool ReadsFields => true;

    /// <summary>
    /// Every file's reader gives its own so, however the file stores them. (Not where a value may be another than a file's own, or is compared
    /// with others as the reader goes: a partition's, a default's, a row's left out by its key, those of an order that is checked.)
    /// </summary>
    protected override bool ReadsNarrow(string name) =>
        !_mixes.Value && !(dataset.Partitions?.IndexOf(name) >= 0)
        && !(ChecksOrder && dataset.CheckedOrder.Any(key => key.Path[0] == name));

    // Whether files leave rows out by keys, or have values of their own for columns they lack.
    private readonly Lazy<bool> _mixes = new(() => dataset.Options.Defaults is not null || dataset.Files.Any(static f => f.Exclude is not null || f.Defaults is not null));

    public override bool ReadsFromEnd => true;

    public override long? ExactRows => _statistics.ExactRows;

    public override bool ChecksOrder => declaredOrder == DeclaredOrder.Check && !RowOrder.IsEmpty;

    protected override (Int128 Least, Int128 Greatest)? RangeOf(string name)
    {
        return TryGetColumnRange(name)?.Value is var (least, greatest) && Whole(least) is { } low && Whole(greatest) is { } high ? (low, high) : null;

        static Int128? Whole(LiteralValue value) => value switch { LiteralValue.Int64 v => v.Item, LiteralValue.UInt64 v => v.Item, _ => null };
    }

    protected override IDatasetBatchReader OpenReader(DatasetRead asked)
    {
        SourceRead read = asked.Read;
        bool checks = read.InOrder && declaredOrder == DeclaredOrder.Check;
        return dataset.OpenReader(new ParquetReadOptions
        {
            Columns = numbers is null ? asked.Columns : [.. asked.Columns.Where(c => c != numbers)],
            RowIndexColumn = numbers is not null && asked.Columns.Contains(numbers) ? numbers : null,
            ColumnPaths = asked.Paths,
            Filter = asked.Filter,
            NarrowDecimals = asked.NarrowDecimals,
            FilterRows = asked.Filter is not null || asked.Tests.Count > 0,
            RowTests = asked.Tests,
            MaxDegreeOfParallelism = read.Threads,
            // (Where the order is checked the row groups are read whole: a row behind the first ones may belong before them.)
            MaxRows = checks ? null : read.MostRows,
            SkipRows = read.SkipRows,
            FromEnd = read.FromEnd,
            KeepDictionaries = read.Dictionaries is { } kept ? [.. read.Columns.Where((_, c) => kept[c]).Select(c => ColumnOf(Schema.Fields[c].Name))] : null,
            MayEnd = read.MayEnd,
            // A row group's rows are checked whole before the first of them is given; the footers' statistics order the row groups, and the files.
            // Only the keys said: what the file declares behind them no plan leans on. (Asked where it is checked alone: the order of many files costs their footers.)
            VerifySortingColumns = checks,
            SortingKeysVerified = checks ? RowOrder.Length : null,
            SortingBreakAdvice = $"a sort was left out of the query for it, a join merges its sides by it, or groups are made as its rows come. Open the table '{Name}' with DeclaredOrder.Ignore to have the query run without it.",
        });
    }
}
