using System.Collections.Concurrent;
using Apache.Arrow;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Statistics;
using Kaminari.Seseragi.Files.IO;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Seseragi.Files;

/// <summary>
/// What the files of a dataset say of it, for a query optimizer and for reads that pass over rows: about how many rows there are, how many to
/// the row where the files tell it at little cost, and what is known of a column. Nothing is read before the first question, and what was learned is kept.
/// </summary>
/// <remarks>
/// Of more than <see cref="MostFiles"/> files as many are looked at, spread evenly over the list, and of a remote store's no more than <see cref="MostRemoteFiles"/>, for a planner
/// waits for them: the rows are then estimated by the files' sizes, and nothing is said of values, which another file may go beyond.
/// </remarks>
internal abstract class DatasetStatistics
{
    /// <summary>The most files looked at, and of a store whose requests wait on the network.</summary>
    internal const int MostFiles = 64, MostRemoteFiles = 4;

    private readonly IFileStore _store;
    private readonly IReadOnlyList<DatasetFile> _files;
    private readonly int _most;
    private readonly Lazy<Looked?> _looked;
    private readonly Lazy<long?> _exact;
    private readonly ConcurrentDictionary<string, FSharpOption<ColumnStatistics>?> _columns = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, ColumnBounds?> _bounds = new(StringComparer.Ordinal);

    /// <param name="store">The store of the files.</param>
    /// <param name="files">The files.</param>
    /// <param name="most">The most files looked at, where fewer do.</param>
    protected DatasetStatistics(IFileStore store, IReadOnlyList<DatasetFile> files, int most = MostFiles)
    {
        _store = store;
        _files = files;
        _most = Math.Min(most, Remote ? MostRemoteFiles : MostFiles);
        _looked = new(Look);
        _exact = new(Count);
    }

    /// <summary>What a file was found to hold.</summary>
    /// <param name="Rows">Its rows; about, unless <paramref name="Exact"/>.</param>
    /// <param name="Exact">Whether they are counted to the row.</param>
    /// <param name="Bytes">Its size.</param>
    protected readonly record struct FileRows(double Rows, bool Exact, long Bytes);

    private sealed record Looked(FileRows[] Files, double Rows, bool All);

    /// <summary>The least and the greatest value of a column (null: not known), and the share of its nulls (null: not known).</summary>
    protected sealed record ColumnBounds(LiteralValue? Least, LiteralValue? Greatest, double? Nulls);

    /// <summary>Whether the files' requests wait on the network.</summary>
    protected bool Remote => DatasetLimits.Remote(_store);

    /// <summary>About how many rows a read without a filter gives; null where the files do not tell (one that is damaged says so when it is read).</summary>
    public long? EstimatedRows => _exact is { IsValueCreated: true, Value: { } exact } ? exact : _looked.Value is { } looked ? (long)Math.Min(looked.Rows, long.MaxValue / 2) : null;

    /// <summary>How many rows a read without a filter gives, to the row; null where only reading them, or requests to a store, would tell.</summary>
    public long? ExactRows => _exact.Value;

    /// <summary>
    /// Whether a reader passes over the first rows of a read at less cost than reading them, by the files' own counts: not where each count is a request, nor where rows are left out by their keys.
    /// </summary>
    public bool Skips => !Remote && CountsRows && _files.All(static f => f.Exclude is null);

    /// <summary>Whether the files of the format say how many rows they hold.</summary>
    protected virtual bool CountsRows => true;

    /// <summary>What the file at <paramref name="index"/> holds; with <paramref name="exactly"/> to the row (asked only where the files say it, <see cref="CountsRows"/>).</summary>
    protected abstract FileRows Rows(int index, bool exactly);

    /// <summary>The bounds of a column over every row, where the files say them.</summary>
    protected virtual ColumnBounds? BoundsOf(string column) => null;

    /// <summary>Pieces of a column out of a few places apart in the files, all of it or a part, for a sample; null where the files have none to give at little cost.</summary>
    protected virtual (List<RecordBatch> Pieces, bool Whole)? PiecesOf(string column) => null;

    /// <summary>Whether every file was looked at.</summary>
    protected bool All => _looked.Value is { All: true };

    /// <summary>The least and the greatest value of a column.</summary>
    public (LiteralValue Least, LiteralValue Greatest)? RangeOf(string column) => Bounds(column) is { Least: { } least, Greatest: { } greatest } ? (least, greatest) : null;

    /// <summary>What is known of a column, of its bounds and of a sample; null: nothing.</summary>
    public FSharpOption<ColumnStatistics>? OfColumn(string column) => _columns.GetOrAdd(column, name =>
    {
        ColumnBounds? bounds = Bounds(name);
        if (Sampled(name) is { } sample)
        {
            return FSharpOption<ColumnStatistics>.Some(SampledStatistics.Of(sample, RangeOf(name) is { } range
                ? FSharpValueOption<ValueTuple<LiteralValue, LiteralValue>>.Some(range) : FSharpValueOption<ValueTuple<LiteralValue, LiteralValue>>.None, bounds?.Nulls));
        }
        return bounds is null ? null : FSharpOption<ColumnStatistics>.Some(new ColumnStatistics(
            bounds.Nulls is { } nulls ? FSharpOption<double>.Some(nulls) : null, null,
            bounds.Least is { } least ? FSharpOption<LiteralValue>.Some(least) : null, bounds.Greatest is { } greatest ? FSharpOption<LiteralValue>.Some(greatest) : null,
            ListModule.Empty<Tuple<LiteralValue, double>>(), null, StatisticsOrigin.Exact));
    });

    private ColumnBounds? Bounds(string column) => _bounds.GetOrAdd(column, name => All ? BoundsOf(name) : null);

    private ColumnSample? Sampled(string column)
    {
        if (Remote || !All || Told(() => PiecesOf(column)) is not var (pieces, whole)) return null;
        try
        {
            if (pieces.Count == 0 || !pieces.All(static b => ColumnSample.Reads(b.Column(0).Data.DataType))) return null; // nothing, or a file that has it in another type
            return ColumnSample.OfPieces([.. pieces.Select(static b => b.Column(0))], Math.Max(EstimatedRows ?? 0, pieces.Sum(static b => (long)b.Length)), whole);
        }
        finally
        {
            foreach (RecordBatch piece in pieces) piece.Dispose();
        }
    }

    // The files looked at, side by side where nothing waits on the network.
    private Looked? Look()
    {
        int count = _files.Count;
        bool all = count <= _most;
        int[] places = all ? [.. Enumerable.Range(0, count)] : [.. Enumerable.Range(0, _most).Select(i => (int)((long)i * count / _most))];
        return Told(() =>
        {
            FileRows[] files = Each(places, exactly: false);
            double rows = files.Sum(static f => f.Rows);
            if (all) return new Looked(files, rows, true);
            long part = files.Sum(static f => f.Bytes);
            double share = part > 0 && _files.All(static f => f.Size is not null) ? (double)_files.Sum(static f => f.Size!.Value) / part : (double)count / places.Length;
            return new Looked(files, rows * share, false);
        });
    }

    private long? Count()
    {
        if (!Skips || _files.Count > MostFiles) return null;
        FileRows[]? files = _looked is { IsValueCreated: true, Value: { All: true } looked } && looked.Files.All(static f => f.Exact) ? looked.Files : Told(() => Each([.. Enumerable.Range(0, _files.Count)], exactly: true));
        return files is null ? null : (long)files.Sum(static f => (decimal)f.Rows);
    }

    private FileRows[] Each(int[] places, bool exactly)
    {
        var files = new FileRows[places.Length];
        if (Remote || places.Length == 1)
        {
            for (int i = 0; i < places.Length; i++) files[i] = Rows(places[i], exactly);
        }
        else
        {
            DualMode.Sync(WorkGroup.ForAsync(places.Length, Math.Min(places.Length, Environment.ProcessorCount), (i, _) =>
            {
                files[i] = Rows(places[i], exactly);
                return default;
            }, async: false, default));
        }
        return files;
    }

    // What files say of themselves is asked for a plan: one that is missing or damaged fails the read of it, which names it, not the planning.
    private static T? Told<T>(Func<T?> ask)
    {
        try
        {
            return ask();
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException or InvalidDataException or FormatException or NotSupportedException)
        {
            return default;
        }
    }
}
