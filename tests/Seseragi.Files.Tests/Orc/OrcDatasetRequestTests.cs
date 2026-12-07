using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Orc;
using RemoteStore = Seseragi.Files.Tests.Parquet.ParquetDatasetRequestTests.RemoteStore;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// The requests ORC reads send to a source that is not local: a read longer than <see cref="CoalescedReads.PartBytes"/>
/// cut into parts read side by side when read asynchronously (whole when blocking); over a dataset each request (a stripe's footer, its index pieces, its data or a
/// part of it) holding a place of the dataset's gate while it runs, so that no more run at once than asked, and none
/// waits for a place while it holds one.
/// </summary>
public sealed class OrcDatasetRequestTests
{
    // One stripe of ids and random doubles, uncompressed: about 10 MB of doubles in one stream, read in two parts.
    private const int Rows = 1_300_000;

    private static readonly Lazy<byte[]>[] Files = [.. Enumerable.Range(0, 3).Select(static f => new Lazy<byte[]>(() => File(f * (long)Rows)))];

    private static byte[] File(long first)
    {
        var random = new Random((int)first + 1);
        var schema = new Schema([new Field("id", Int64Type.Default, false), new Field("x", DoubleType.Default, false)], null);
        using var batch = new RecordBatch(schema,
        [
            new Int64Array.Builder().AppendRange(Enumerable.Range(0, Rows).Select(i => first + i)).Build(PooledArrowAllocator.Instance),
            new DoubleArray.Builder().AppendRange(Enumerable.Range(0, Rows).Select(_ => random.NextDouble())).Build(PooledArrowAllocator.Instance),
        ], Rows);
        return OrcWriterTests.Write($"requests_{first}", new OrcWriteOptions { Compression = OrcCompression.None }, batch).Bytes;
    }

    /// <summary>The ids and doubles of file <paramref name="f"/> (rows <paramref name="from"/> to <paramref name="to"/>), as written.</summary>
    private static (List<long> Ids, List<double> Xs) Expected(int f, long from = 0, long to = Rows)
    {
        var random = new Random(f * Rows + 1);
        double[] xs = [.. Enumerable.Range(0, Rows).Select(_ => random.NextDouble())];
        return ([.. Enumerable.Range((int)from, (int)(to - from)).Select(i => (long)f * Rows + i)], [.. xs[(int)from..(int)to]]);
    }

    private static (List<long> Ids, List<double> Xs) Read(IEnumerable<RecordBatch> batches)
    {
        (List<long> ids, List<double> xs) = ([], []);
        foreach (RecordBatch batch in batches)
        {
            using (batch)
            {
                ids.AddRange(((Int64Array)batch.Column("id")).Values.ToArray());
                xs.AddRange(((DoubleArray)batch.Column("x")).Values.ToArray());
            }
        }
        return (ids, xs);
    }

    private static async Task<(List<long> Ids, List<double> Xs)> ReadAsync(IAsyncEnumerable<RecordBatch> batches)
    {
        List<RecordBatch> all = [];
        await foreach (RecordBatch batch in batches) all.Add(batch);
        return Read(all);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_large_stripe_from_a_remote_source_is_read_in_parts(bool useAsync)
    {
        var source = new CoalescedReadsTests.Remote(Files[0].Value);
        using OrcFile file = OrcFile.Open(source);
        using OrcReader reader = file.OpenReader();
        var (ids, xs) = useAsync ? await ReadAsync(reader.ReadBatchesAsync()) : Read(reader.ReadBatches());
        var (expectedIds, expectedXs) = Expected(0);
        Assert.Equal(expectedIds, ids);
        Assert.Equal(expectedXs, xs);
        // Asynchronously in parts read side by side; blocking whole, on this thread.
        Assert.Equal(useAsync ? 2 : 0, source.Requests.Count(static r => r.Length > CoalescedReads.PartBytes / 2 && r.Length <= CoalescedReads.PartBytes));
        Assert.Equal(useAsync ? 0 : 1, source.Requests.Count(static r => r.Length > CoalescedReads.PartBytes));
    }

    [Theory]
    [InlineData(1, 1, false)]
    [InlineData(1, 8, true)]
    [InlineData(3, 1, true)]
    [InlineData(3, 8, false)]
    public async Task Requests_stay_within_the_bound(int requests, int threads, bool filter)
    {
        var inner = new MemoryFileStore();
        for (int f = 0; f < Files.Length; f++) inner.Add($"d/f{f}.orc", Files[f].Value);
        var store = new RemoteStore(inner) { Delay = 2 };
        using var dataset = await OrcDataset.OpenAsync("d/", new OrcDatasetOptions { Store = store, MaxRequestsInFlight = requests });
        // Filtered: rows 500,000 to 520,000 of every file, so that the stripes read side by side each read their row
        // index first (beside the others' requests), then the groups left in pieces.
        static ScalarExpr Range(long from) => ScalarExpr.NewBinary(BinaryOp.And,
            ScalarExpr.NewBinary(BinaryOp.GtEq, ScalarExpr.NewColumn("id"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(from))),
            ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("id"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(from + 20_000))));
        ScalarExpr? range = filter
            ? ScalarExpr.NewBinary(BinaryOp.Or, Range(500_000), ScalarExpr.NewBinary(BinaryOp.Or, Range(Rows + 500_000), Range(2L * Rows + 500_000)))
            : null;
        using OrcDatasetReader reader = dataset.OpenReader(new OrcReadOptions { Filter = range, FilterRows = filter, MaxDegreeOfParallelism = threads });
        var (ids, xs) = await ReadAsync(reader.ReadBatchesAsync());
        List<long> expectedIds = [];
        List<double> expectedXs = [];
        for (int f = 0; f < Files.Length; f++)
        {
            var (i, x) = filter ? Expected(f, 500_000, 520_000) : Expected(f);
            expectedIds.AddRange(i);
            expectedXs.AddRange(x);
        }
        Assert.Equal(expectedIds, ids);
        Assert.Equal(expectedXs, xs);
        Assert.InRange(store.PeakRequests, 1, requests);
        Assert.InRange(reader.PeakRequests, 1, requests);
    }
}
