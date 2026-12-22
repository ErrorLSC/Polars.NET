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

/// <summary>A run of rows one thread works through. It is held for that thread, which releases <see cref="Rows"/>.</summary>
internal readonly record struct Morsel(SharedRows Rows, int Start, int Length);

/// <summary>The rows a stage reads, cut into runs: the batches of its source, or what the stage before gathered. One thread's at a time.</summary>
internal sealed class StageInput(Pipeline pipeline, IRowBlocks? gathered) : IDisposable
{
    private IBatchStream? _source;
    private SharedRows? _rows = gathered is null ? null : new(gathered, gathered.Rows);
    private int _next;

    /// <summary>The next rows, at most <paramref name="most"/>; null when there are none left.</summary>
    public async ValueTask<Morsel?> NextAsync(int most, bool async, CancellationToken cancellationToken)
    {
        while (_rows is null || _next >= _rows.Count)
        {
            CloseRows();
            if (pipeline.Source is null) return null;
            _source ??= pipeline.Source.Open([.. pipeline.Columns.Select(static c => c.Ordinal)]);
            if (await _source.ReadAsync(async, cancellationToken).ConfigureAwait(false) is not { } batch) return null;
            _rows = Open(batch);
        }
        Morsel morsel = new(_rows, _next, Math.Min(most, _rows.Count - _next));
        _next += morsel.Length;
        _rows.Hold();
        return morsel;
    }

    /// <exception cref="InvalidDataException">The batch's columns are not those the source declared.</exception>
    private SharedRows Open(RecordBatch batch)
    {
        ArrowBlocks blocks = new();
        try
        {
            SourceColumn[] columns = pipeline.Columns;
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

    /// <summary>Lets go of the source, and of the rows but for the runs still held.</summary>
    public void Dispose()
    {
        CloseRows();
        _source?.Dispose();
        _source = null;
    }
}
