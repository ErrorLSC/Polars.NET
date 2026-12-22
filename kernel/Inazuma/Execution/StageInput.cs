using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;

namespace Kaminari.Inazuma.Execution;

/// <summary>Rows that several threads read at once: whoever is the last to let go of them frees them.</summary>
internal sealed class SharedRows(IRowBlocks blocks, int count, IDisposable? owner = null)
{
    private int _holders = 1; // whoever made it

    public IRowBlocks Blocks => blocks;

    public int Count => count;

    public void Hold() => Interlocked.Increment(ref _holders);

    public void Release()
    {
        if (Interlocked.Decrement(ref _holders) > 0) return;
        blocks.Dispose();
        owner?.Dispose();
    }
}

/// <summary>A run of rows one thread works through, entering at a pipeline. It is held for that thread, which releases <see cref="Rows"/>.</summary>
/// <param name="Rows">The rows it is of.</param>
/// <param name="Start">Its first row.</param>
/// <param name="Length">Its rows.</param>
/// <param name="Pipeline">The pipeline they enter at.</param>
/// <param name="Number">The number of its first row among all that enter there.</param>
internal readonly record struct Morsel(SharedRows Rows, int Start, int Length, int Pipeline, long Number);

/// <summary>
/// The rows a stage reads, cut into runs: for each pipeline where rows enter, in turn, the batches of its source or what a
/// stage before gathered. A source is opened when its first rows are asked for. One thread's at a time.
/// </summary>
/// <param name="stage">The stage.</param>
/// <param name="gathered">What the stages before gathered, by number (null: no longer there, or not yet).</param>
internal sealed class StageInput(Stage stage, SharedRows?[] gathered) : IDisposable
{
    private int _at = -1; // the pipeline whose rows are read
    private IBatchStream? _source;
    private SharedRows? _rows;
    private int _next;
    private long _number;

    /// <summary>The next rows, at most <paramref name="most"/>; null when there are none left.</summary>
    /// <param name="most">The most rows to give.</param>
    /// <param name="workers">Those who need no more of some pipelines' rows, which are then left out; null: all are needed.</param>
    /// <param name="async">Whether to await the source.</param>
    /// <param name="cancellationToken">Ends the wait for it.</param>
    public async ValueTask<Morsel?> NextAsync(int most, Workers? workers, bool async, CancellationToken cancellationToken)
    {
        while (true)
        {
            if (_at >= 0 && workers?.IsFinished(_at) != true)
            {
                if (_rows is not null && _next < _rows.Count) break;
                CloseRows();
                if (_source is not null && await _source.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
                {
                    _rows = Open(stage.Pipelines[_at], batch);
                    continue;
                }
            }
            Close();
            if (!Enter(workers)) return null;
        }
        Morsel morsel = new(_rows, _next, Math.Min(most, _rows.Count - _next), _at, _number);
        _next += morsel.Length;
        _number += morsel.Length;
        _rows.Hold();
        return morsel;
    }

    // On to the next pipeline where rows enter that are needed; false when there is none.
    private bool Enter(Workers? workers)
    {
        do
        {
            if (++_at >= stage.Pipelines.Length)
            {
                _at = stage.Pipelines.Length - 1; // and stays there, closed
                return false;
            }
        }
        while (!stage.Pipelines[_at].Enters || workers?.IsFinished(_at) == true || MeetsNone(_at));
        Pipeline pipeline = stage.Pipelines[_at];
        _number = 0;
        if (pipeline.Reads >= 0)
        {
            _rows = gathered[pipeline.Reads]!;
            _rows.Hold();
        }
        else
        {
            _source = pipeline.Source?.Open([.. Read(pipeline).Select(static c => c.Ordinal)]);
        }
        return true;
    }

    // Whether a join on the way has no rows on its build side, and needs some: then no row gets through.
    private bool MeetsNone(int entry) => stage.Route(entry).SelectMany(p => stage.Pipelines[p].Needs).Any(s => ((JoinRows)gathered[s]!.Blocks).Table!.Rows == 0);

    // The columns a source gives: the numbers of its rows are none of them.
    private static IEnumerable<SourceColumn> Read(Pipeline pipeline) => pipeline.Columns.Where(static c => c.Ordinal != SourceColumn.RowNumber);

    /// <exception cref="InvalidDataException">The batch's columns are not those the source declared.</exception>
    private static SharedRows Open(Pipeline pipeline, RecordBatch batch)
    {
        ArrowBlocks blocks = new();
        try
        {
            SourceColumn[] columns = [.. Read(pipeline)];
            if (batch.ColumnCount != columns.Length) throw new InvalidDataException($"The source '{pipeline.Source!.Name}' gave {batch.ColumnCount} columns where {columns.Length} were asked for.");
            var arrays = new IArrowArray[columns.Length];
            for (int c = 0; c < arrays.Length; c++)
            {
                arrays[c] = batch.Column(c);
                IArrowType type = ValueTypes.ValueType(arrays[c].Data.DataType);
                if (type is not NullType && !ValueTypes.Same(type, columns[c].Type) && !(ValueTypes.IsBytes(type) && ValueTypes.IsBytes(columns[c].Type)))
                    throw new InvalidDataException($"The source '{pipeline.Source!.Name}' gave column '{columns[c].Name}' as {type.Name}, not {columns[c].Type.Name}.");
                // Digits the type promises not to have would go unchecked.
                if (type is Decimal128Type given && columns[c].Type is Decimal128Type declared && given.Precision > declared.Precision)
                    throw new InvalidDataException($"The source '{pipeline.Source!.Name}' gave column '{columns[c].Name}' as Decimal({given.Precision}, {given.Scale}), not Decimal({declared.Precision}, {declared.Scale}).");
            }
            blocks.Open(arrays, views: true);
            return new(blocks, batch.Length, batch);
        }
        catch
        {
            blocks.Dispose();
            batch.Dispose();
            throw;
        }
    }

    private void CloseRows()
    {
        _rows?.Release();
        (_rows, _next) = (null, 0);
    }

    private void Close()
    {
        CloseRows();
        _source?.Dispose();
        _source = null;
    }

    /// <summary>Lets go of the source, and of the rows but for the runs still held.</summary>
    public void Dispose() => Close();
}
