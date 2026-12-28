using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Execution;
using Kaminari.Inazuma.Files;
using Kaminari.Samidare;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Ordering;
using SortKey = Kaminari.Sazanami.Ordering.SortKey;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Files.Parquet;

namespace Inazuma.Tests;

/// <summary>The first rows by a column of files: the readers are told how far behind a row is out of the question (<see cref="FirstRowsTest"/>), and the query's rows are those of the same query without.</summary>
public sealed class FirstRowsFilesTests : IDisposable
{
    private const int Count = 24_000;

    private readonly string _directory = Directory.CreateTempSubdirectory("inazuma-first-rows").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    private static (List<string> Rows, long Read) Run(string sql, IBatchSource source, int threads, bool told)
    {
        Counted counted = new(source);
        SqlCatalog catalog = new();
        catalog.Register("t", counted);
        var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, new MemoryBatchSourceTests.Backend(), sql);
        using IBatchStream stream = CompiledQuery.Create(plan, sources, new EngineOptions(BlockRows: 256, MorselRows: 1024, Threads: threads, KeyTestRows: told ? 0 : long.MaxValue), inOrder).Execute();
        return ([.. Tables.Rows(stream).Select(static r => string.Join("|", r.Select(static v => Convert.ToString(v, CultureInfo.InvariantCulture))))], Interlocked.Read(ref counted.Rows));
    }

    [Theory]
    [InlineData("parquet")]
    [InlineData("orc")]
    [InlineData("ipc")]
    public void TheFirstRows_AreTheSame_AndFewAreRead(string format)
    {
        Random random = new(9);
        List<RecordBatch> batches = [];
        // L is each row's number, S its order in the file turned round.
        foreach (Row[] some in Enumerable.Range(0, Count).Select(i => Tables.Random(random, 0.1) with { L = i, U = (uint)random.Next(1 << 20), S = (short)(-i / 10), At = i % 11 == 0 ? null : DateTime.UnixEpoch.AddDays(random.Next(300)) }).ToArray().Chunk(1000))
        {
            using ArrowRowBuilder<Row> builder = new();
            builder.AppendRange(some);
            batches.Add(builder.ExportBatch());
        }
        string path = Path.Combine(_directory, "t." + format);
        try
        {
            Schema schema = batches[0].Schema;
            switch (format)
            {
                case "parquet": ParquetWriter.Write(path, schema, batches, new ParquetWriteOptions { RowGroupRows = 1000 }); break;
                case "ipc": IpcWriter.Write(path, schema, batches); break;
                default:
                    // (Not the types ORC has none of.)
                    int[] at = [.. Enumerable.Range(0, schema.FieldsList.Count).Where(c => schema.FieldsList[c].DataType is not (UInt32Type or HalfFloatType))];
                    using (OrcWriter orc = OrcWriter.Create(File.Create(path), new Schema([.. at.Select(schema.GetFieldByIndex)], null), new() { StripeBytes = 64 << 10 }))
                    {
                        foreach (RecordBatch batch in batches) orc.Write(new RecordBatch(new Schema([.. at.Select(schema.GetFieldByIndex)], null), at.Select(batch.Column), batch.Length));
                        orc.Complete();
                    }
                    break;
            }
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
        IBatchSource files = format switch { "parquet" => ParquetBatchSource.Open(path), "ipc" => ReaderBatchSource.Of("t", IpcDataset.Open(path)), _ => ReaderBatchSource.Of("t", OrcDataset.Open(path)) };
        List<string> queries =
        [
            "SELECT * FROM t WHERE V <> 'ab' ORDER BY L LIMIT 10", "SELECT L FROM t WHERE V LIKE '%e%' ORDER BY L LIMIT 10 OFFSET 7", "SELECT V, L FROM t ORDER BY S, V LIMIT 25", "SELECT V, T FROM t WHERE V = T ORDER BY L DESC LIMIT 5",
            "SELECT L, V FROM t WHERE I = 3 AND V <> 'a' ORDER BY L LIMIT 3", "SELECT L FROM t WHERE V = 'none of them' ORDER BY L LIMIT 3", "SELECT L, L + 1 AS m FROM (SELECT L, V FROM t WHERE L > 40) q WHERE V <> 'a' ORDER BY m LIMIT 4",
            "SELECT V, count(*) AS n FROM t GROUP BY V ORDER BY n DESC, V LIMIT 2",
        ];
        foreach (string key in (string[])["I", "D", "F", "Day", "At", "B", "M", "T"])
        {
            foreach (string order in (string[])["", " DESC", " NULLS FIRST", " DESC NULLS LAST"]) queries.Add($"SELECT {key}, L FROM t WHERE V <> 'b' ORDER BY {key}{order}, L LIMIT 12");
        }
        long most = long.MaxValue;
        foreach (string sql in queries)
        {
            foreach (int threads in (int[])[1, 4])
            {
                var (without, all) = Run(sql, files, threads, told: false);
                var (with, read) = Run(sql, files, threads, told: true);
                Assert.True(without.SequenceEqual(with), $"{format}, {threads} threads, {sql}:\n{string.Join("\n", without)}\nbut told:\n{string.Join("\n", with)}");
                Assert.True(read <= all);
                if (sql == queries[0] && threads == 1) most = read;
            }
        }
        // (A few pieces are read before there is a bound.)
        Assert.InRange(most, 10, Count / 2);
    }

    [Fact]
    public void ATest_StopsWhereNearlyEveryRowPasses()
    {
        using FirstImages first = new(2);
        FirstRowsTest test = new(first, "k", Int64Type.Default, new SortKey(false, true), judgedAfter: 100);
        bool Passes(long value, int rows)
        {
            Int64Array.Builder values = new();
            for (int i = 0; i < rows; i++) values.Append(value);
            using Int64Array array = values.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance);
            ulong[] keep = new ulong[Masks.Words(rows)];
            Masks.Fill(keep, rows, true);
            test.Keep([array], rows, keep);
            return Masks.Count(keep) == rows ? true : Masks.Count(keep) == 0 ? false : throw new InvalidOperationException("Rows alike are told apart.");
        }
        Assert.True(Passes(5, 1000)); // nothing is known yet, and nothing counted
        const ulong zero = 1UL << 63;
        first.Add([zero + 3, zero + 4]);
        Assert.False(Passes(5, 1000));
        Assert.True(Passes(4, 100) && Passes(3, 100) && Passes(4, 100));
        Assert.False(Passes(5, 100)); // it counts anew
        Assert.True(test.Asks);
        for (int i = 0; i < 4; i++) Assert.True(Passes(3, 100));
        Assert.False(test.Asks);
        Assert.True(Passes(5, 100));
    }
}
