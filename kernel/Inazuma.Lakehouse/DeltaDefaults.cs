using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Seseragi.Lakehouse.Delta;
using Microsoft.FSharp.Collections;
using StructType = Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType;

namespace Kaminari.Inazuma.Lakehouse;

/// <summary>Defaults that are declared for columns of a table, which every later write that leaves the column out has to be able to use.</summary>
internal static class DeltaDefaults
{
    /// <summary>Works a default out once, in its column's type: one that the column cannot hold is refused here, not at the first write.</summary>
    /// <param name="schema">The table's columns.</param>
    /// <param name="column">The column.</param>
    /// <param name="text">The default, as the log is to keep it.</param>
    /// <param name="compile">Makes a query of a plan.</param>
    /// <exception cref="DeltaException">It is none for the column.</exception>
    public static void EnsureFits(StructType schema, string column, string text, Func<PlannedTable, CompiledQuery> compile)
    {
        ScalarExpr value = TableExpressions.StorableDefault(schema, column, text, DateTimeOffset.UtcNow);
        Schema one = new([new Field("row", StringViewType.Default, false)], null);
        using IArrowArray row = ConstantArrays.String("", 1, view: true);
        MemoryBatchSource rows = new("default", one, [new RecordBatch(one, [row], 1)]);
        LogicalPlan plan = LogicalPlan.NewProject(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), rows.Schema), ListModule.OfSeq([Tuple.Create("value", value)]));
        try
        {
            using IBatchStream run = compile(SqlFrontend.Table("default", plan, [SourceBinding.NewTable(rows)])).Execute();
            while (run.ReadNextRecordBatch() is { } batch) batch.Dispose();
        }
        catch (Exception e) when (e is ArithmeticException or InvalidCastException or FormatException)
        {
            throw TableExpressions.DefaultRefused(column, text, $"its value cannot be stored in the column: {e.Message}", e);
        }
    }
}
