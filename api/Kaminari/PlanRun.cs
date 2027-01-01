using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Data.Mapping;

namespace Kaminari;

/// <summary>A plan given to the engine, and what it gives read back as rows or as one value.</summary>
internal static class PlanRun
{
    /// <summary>The plan bound for the engine, a collection in memory among its sources as a table of its rows; it leans on the order the sources of <paramref name="inOrder"/> say. Nothing is read here.</summary>
    /// <exception cref="QueryRefusedException">The engine does not run a part of it.</exception>
    public static CompiledQuery Bind(LogicalPlan plan, IEnumerable<SourceBinding> sources, EngineOptions? options, int[] inOrder)
    {
        try
        {
            return Create(plan, sources, options, inOrder);
        }
        catch (UnsupportedPlanException refused)
        {
            throw Refusals.Engine(refused.Parts);
        }
    }

    /// <summary>The same, of a plan that leans on the order the sources of <paramref name="inOrder"/> say.</summary>
    /// <exception cref="UnsupportedPlanException">The engine does not run a part of it.</exception>
    public static CompiledQuery Create(LogicalPlan plan, IEnumerable<SourceBinding> sources, EngineOptions? options, int[]? inOrder = null) =>
        CompiledQuery.Create(plan, [.. sources.Select(static source => source is SourceBinding.InMemory rows ? SourceBinding.NewTable(RowsSource.Of(rows.rows, rows.elementType)) : source)], options, inOrder);

    /// <summary>The plan as the engine runs it, as text. Nothing is read.</summary>
    /// <param name="rows">What gives the rows.</param>
    /// <param name="above">What the plan is of, in a line above it; null: nothing is said.</param>
    /// <exception cref="QueryRefusedException">The engine does not run a part of it.</exception>
    public static string Explain(PlannedRows rows, string? above = null) =>
        Bind(rows.Plan, rows.Sources, (rows.Options ?? EngineOptions.Default) with { Explains = true }, rows.InOrder).Explain(above);

    /// <summary>The rows of a run, read as they are asked for; given up before the end, the run ends there.</summary>
    public static IEnumerable<T> Rows<T>(CompiledQuery query, RowReading reading) => Rows<T>(query.Execute, reading);

    /// <summary>The rows of batches, opened as the first is asked for.</summary>
    public static IEnumerable<T> Rows<T>(Func<IBatchStream> open, RowReading reading)
    {
        using RowReader<T> rows = new(open(), reading);
        while (DualMode.Sync(rows.MoveToRowsAsync(async: false, CancellationToken.None)))
        {
            while (rows.TryNext(out T? row)) yield return row;
        }
    }

    /// <summary>The same, awaited where the engine waits for a source.</summary>
    public static async IAsyncEnumerable<T> RowsAsync<T>(CompiledQuery query, RowReading reading, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        using RowReader<T> rows = new(query.Execute(), reading);
        while (await rows.MoveToRowsAsync(async: true, cancellationToken).ConfigureAwait(false))
        {
            while (rows.TryNext(out T? row)) yield return row;
        }
    }

    /// <summary>The rows of a run in a list, <paramref name="most"/> of them at most: no more is read than they need.</summary>
    public static ValueTask<List<T>> ListAsync<T>(CompiledQuery query, RowReading reading, int most, bool async, CancellationToken cancellationToken) =>
        ListAsync<T>(query.Execute(), reading, most, async, cancellationToken);

    /// <summary>The same of batches, which are disposed; <paramref name="capacity"/> is how many rows are expected.</summary>
    public static async ValueTask<List<T>> ListAsync<T>(IBatchStream batches, RowReading reading, int most, bool async, CancellationToken cancellationToken, int capacity = 0)
    {
        using RowReader<T> rows = new(batches, reading);
        List<T> list = new(capacity);
        while (list.Count < most && await rows.AppendAsync(list, most - list.Count, async, cancellationToken).ConfigureAwait(false)) { }
        return list;
    }

    /// <summary>Whether a run gives a row: no more is read than up to the first.</summary>
    public static async ValueTask<bool> HasRowsAsync(CompiledQuery query, bool async, CancellationToken cancellationToken)
    {
        using IBatchStream stream = query.Execute();
        while (await stream.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
        {
            using (batch)
            {
                if (batch.Length > 0) return true;
            }
        }
        return false;
    }

    /// <summary>The value of the one column of the one row a run gives, and whether there is one: no row has none, nor has a null.</summary>
    public static async ValueTask<(bool Has, T Value)> ValueAsync<T>(CompiledQuery query, bool async, CancellationToken cancellationToken)
    {
        using IBatchStream stream = query.Execute();
        while (await stream.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
        {
            if (batch.Length == 0)
            {
                batch.Dispose();
                continue;
            }
            if (batch.Column(0).IsNull(0))
            {
                batch.Dispose();
                break;
            }
            using ArrowBatchCursor<T> row = RowReader<T>.Open(batch, NullFolding.Nested);
            return (true, row.ReadRow(0));
        }
        return (false, default!);
    }

    /// <summary>Whether two runs give equal rows (by their own <c>Equals</c>), as many and in the same order: read side by side, up to the first that differ.</summary>
    public static async ValueTask<bool> SameRowsAsync<T>(CompiledQuery left, CompiledQuery right, RowReading reading, bool async, CancellationToken cancellationToken)
    {
        using RowReader<T> ofLeft = new(left.Execute(), reading), ofRight = new(right.Execute(), reading);
        while (true)
        {
            bool more = await ofLeft.ReadAsync(async, cancellationToken).ConfigureAwait(false);
            if (more != await ofRight.ReadAsync(async, cancellationToken).ConfigureAwait(false)) return false;
            if (!more) return true;
            if (!EqualityComparer<T>.Default.Equals(ofLeft.Current, ofRight.Current)) return false;
        }
    }
}

/// <summary>How the rows of a run are read.</summary>
/// <param name="Folding">Which objects of nulls alone are missing ones.</param>
/// <param name="Missing">What tells of a null no member can hold where it was read; null: the failure is as the mapper says it.</param>
internal readonly record struct RowReading(NullFolding Folding, MissingMemberRead? Missing = null)
{
    /// <summary>Of rows some of which may stand for a missing element, or none.</summary>
    public static RowReading Of(bool rowsMayBeMissing, MissingMemberRead? missing = null) => new(rowsMayBeMissing ? NullFolding.All : NullFolding.Nested, missing);
}

/// <summary>The rows of a run one after another; the run, <paramref name="stream"/>, ends where this is disposed.</summary>
internal sealed class RowReader<T>(IBatchStream stream, RowReading reading) : IDisposable
{
    private ArrowBatchCursor<T>? _rows;
    private int _next;
    private long _before; // the rows of the batches before

    /// <summary>The row read last.</summary>
    public T Current { get; private set; } = default!;

    /// <summary>Reads the next row; false at the end. Without <paramref name="async"/> the task is done when it returns.</summary>
    public ValueTask<bool> ReadAsync(bool async, CancellationToken cancellationToken)
    {
        if (_rows is not { } rows || _next == rows.Length) return ReadFurtherAsync(async, cancellationToken);
        Current = Row(rows);
        return new(true);
    }

    /// <summary>Adds the rows left of the batch at hand, or those of the next one, to <paramref name="list"/>, <paramref name="most"/> of them at most; false at the end.</summary>
    public async ValueTask<bool> AppendAsync(List<T> list, int most, bool async, CancellationToken cancellationToken)
    {
        if (!await MoveToRowsAsync(async, cancellationToken).ConfigureAwait(false)) return false;
        ArrowBatchCursor<T> rows = _rows!;
        int end = _next + Math.Min(rows.Length - _next, most);
        if (rows.Values is { IsEmpty: false } values)
        {
            CollectionsMarshal.SetCount(list, list.Count + end - _next);
            values[_next..end].CopyTo(CollectionsMarshal.AsSpan(list)[^(end - _next)..]);
            _next = end;
            return true;
        }
        list.EnsureCapacity(list.Count + end - _next);
        try
        {
            while (_next < end) list.Add(rows.ReadRow(_next++));
        }
        catch (InvalidOperationException e) when (Failure(e, _before, reading) is { } failure)
        {
            throw failure;
        }
        return true;
    }

    private async ValueTask<bool> ReadFurtherAsync(bool async, CancellationToken cancellationToken)
    {
        if (!await MoveToRowsAsync(async, cancellationToken).ConfigureAwait(false)) return false;
        Current = Row(_rows!);
        return true;
    }

    /// <summary>The next row of the batch at hand; false behind its last.</summary>
    public bool TryNext([MaybeNullWhen(false)] out T row)
    {
        if (_rows is not { } rows || _next == rows.Length)
        {
            row = default;
            return false;
        }
        row = Row(rows);
        return true;
    }

    /// <summary>To a batch with rows not read yet, the one at hand or a later one; false where there is none.</summary>
    public async ValueTask<bool> MoveToRowsAsync(bool async, CancellationToken cancellationToken)
    {
        while (_rows is not { } rows || _next == rows.Length)
        {
            _before += _next;
            _rows?.Dispose();
            (_rows, _next) = (null, 0);
            if (await stream.ReadAsync(async, cancellationToken).ConfigureAwait(false) is not { } batch) return false;
            _rows = Open(batch, reading.Folding);
        }
        return true;
    }

    private T Row(ArrowBatchCursor<T> rows)
    {
        try
        {
            return rows.ReadRow(_next++);
        }
        catch (InvalidOperationException e) when (Failure(e, _before, reading) is { } failure)
        {
            throw failure;
        }
    }

    // What to tell of a null that no member can hold; null: another failure.
    private static InvalidOperationException? Failure(Exception e, long before, RowReading reading) =>
        RowNull.At(e, before) is not { } failure ? null : reading.Missing is { } find && MissingElementErrors.Explained(failure, find) is { } explained ? explained : failure;

    /// <summary>Fails as reading the rows would where one of the columns <paramref name="needed"/> has a null: each row with one is read, for it may be a missing object that <typeparamref name="T"/> has as null.</summary>
    /// <exception cref="InvalidOperationException">A member that holds no null would get one.</exception>
    public static void EnsureReads(HeldRows rows, IReadOnlyList<int> needed, RowReading reading)
    {
        for (int b = 0; b < rows.Batches; b++)
        {
            RecordBatch batch = rows[b];
            IArrowArray[] withNulls = [.. needed.Select(batch.Column).Where(static c => c.NullCount > 0)];
            if (withNulls.Length == 0) continue;
            using ArrowBatchCursor<T> read = Open(batch, reading.Folding, owned: false);
            try
            {
                for (int row = 0; row < batch.Length; row++)
                {
                    if (HasNull(withNulls, row)) read.ReadRow(row);
                }
            }
            catch (InvalidOperationException e) when (Failure(e, rows.Before(b), reading) is { } failure)
            {
                throw failure;
            }
        }

        static bool HasNull(IArrowArray[] columns, int row)
        {
            foreach (IArrowArray column in columns)
            {
                if (column.IsNull(row)) return true;
            }
            return false;
        }
    }

    /// <summary>The rows of <paramref name="batch"/>, which is theirs from here on, also where this fails, but where it is not <paramref name="owned"/>.</summary>
    [UnconditionalSuppressMessage("Trimming", "IL2091", Justification = "LINQ asks for queries over types it annotates in no way. The members of a query's elements are named by the lambda that makes them, and kept by generated code (QueryRowGenerator); those of rows by Query's Scan methods.")]
    public static ArrowBatchCursor<T> Open(RecordBatch batch, NullFolding folding, bool owned = true)
    {
        try
        {
            return ArrowRowMapper<T>.CreateCursor(batch, owned, folding);
        }
        catch
        {
            if (owned) batch.Dispose();
            throw;
        }
    }

    public void Dispose()
    {
        try
        {
            _rows?.Dispose();
        }
        finally
        {
            _rows = null;
            stream.Dispose();
        }
    }
}
