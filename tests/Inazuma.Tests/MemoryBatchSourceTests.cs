using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;

namespace Inazuma.Tests;

public class MemoryBatchSourceTests
{
    [Fact]
    public void TheOptimizerLearnsRowsAndKeyRanges()
    {
        Random random = new(11);
        Row[] rows = [.. Enumerable.Range(0, 3000).Select(_ => Tables.Random(random, 0.2))];
        List<RecordBatch> batches = Tables.Batches(random, rows);
        try
        {
            MemoryBatchSource source = new("rows", batches[0].Schema, batches);
            Assert.Equal(3000, source.EstimatedRows.ToNullable());
            Assert.Equal((rows.Min(r => (long?)r.I), rows.Max(r => (long?)r.I)), Range(nameof(Row.I)));
            Assert.Equal((rows.Min(r => r.L), rows.Max(r => r.L)), Range(nameof(Row.L)));
            Assert.Equal((rows.Min(r => (long?)r.U), rows.Max(r => (long?)r.U)), Range(nameof(Row.U)));
            Assert.Equal((rows.Min(r => Days(r.Day)), rows.Max(r => Days(r.Day))), Range(nameof(Row.Day)));
            // Only whole numbers and dates, and only columns there are.
            Assert.All([nameof(Row.D), nameof(Row.T), nameof(Row.M), "none"], name => Assert.Null(source.TryGetColumnRange(name)));

            (long?, long?) Range(string column)
            {
                var (low, high) = source.TryGetColumnRange(column)!.Value;
                return (((LiteralValue.Int64)low).Item, ((LiteralValue.Int64)high).Item);
            }
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }

        static long? Days(DateOnly? day) => day is { } d ? d.DayNumber - new DateOnly(1970, 1, 1).DayNumber : null;
    }
}
