using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Data.Mapping;

namespace Kaminari.Linq;

/// <summary>A plan given to the engine, and what it gives read back as rows or as one value.</summary>
internal static class PlanRun
{
    /// <summary>The plan bound for the engine, a collection in memory among its sources as a table of its rows. Nothing is read here.</summary>
    /// <exception cref="QueryRefusedException">The engine does not run a part of it.</exception>
    public static CompiledQuery Bind(LogicalPlan plan, IEnumerable<SourceBinding> sources, EngineOptions? options)
    {
        SourceBinding[] tables = [.. sources.Select(static source => source is SourceBinding.InMemory rows ? SourceBinding.NewTable(RowsSource.Of(rows.rows, rows.elementType)) : source)];
        try
        {
            return CompiledQuery.Create(plan, tables, options);
        }
        catch (UnsupportedPlanException refused)
        {
            throw Refusals.Engine(refused.Parts);
        }
    }

    /// <summary>How rows are read some of which may stand for a missing element, or none.</summary>
    public static NullFolding Folding(bool rowsMayBeMissing) => rowsMayBeMissing ? NullFolding.All : NullFolding.Nested;

    /// <summary>The rows of a run, read as they are asked for; given up before the end, the run ends there.</summary>
    public static IEnumerable<T> Rows<T>(CompiledQuery query, NullFolding folding)
    {
        using IBatchStream stream = query.Execute();
        while (stream.ReadNextRecordBatch() is { } batch)
        {
            using ArrowBatchCursor<T> rows = Cursor<T>(batch, folding);
            for (int row = 0; row < rows.Length; row++) yield return rows.ReadRow(row);
        }
    }

    /// <summary>Whether a run gives a row: no more is read than up to the first.</summary>
    public static bool HasRows(CompiledQuery query)
    {
        using IBatchStream stream = query.Execute();
        while (stream.ReadNextRecordBatch() is { } batch)
        {
            using (batch)
            {
                if (batch.Length > 0) return true;
            }
        }
        return false;
    }

    /// <summary>The value of the one column of the one row a run gives; false where it is null, or there is no row.</summary>
    public static bool TryValue<T>(CompiledQuery query, out T value)
    {
        value = default!;
        using IBatchStream stream = query.Execute();
        while (stream.ReadNextRecordBatch() is { } batch)
        {
            if (batch.Length == 0 || batch.Column(0).IsNull(0))
            {
                bool isNull = batch.Length > 0;
                batch.Dispose();
                if (isNull) return false;
                continue;
            }
            using ArrowBatchCursor<T> row = Cursor<T>(batch, NullFolding.Nested);
            value = row.ReadRow(0);
            return true;
        }
        return false;
    }

    // (The batch is the cursor's from here on, also where there is none.)
    private static ArrowBatchCursor<T> Cursor<T>(RecordBatch batch, NullFolding folding)
    {
        try
        {
            return ArrowRowMapper<T>.CreateCursor(batch, ownsBatch: true, folding);
        }
        catch
        {
            batch.Dispose();
            throw;
        }
    }
}
