using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Orc;
using static Seseragi.Files.Tests.TestBatches;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// The bytes a dataset's window counts for a stripe it reads ahead (<see cref="OrcReader.UnitBytes"/>): a stripe read in
/// slices counts whole; one decoded whole counts its index, footer and the share of its data the columns decoded take,
/// by the bytes of their data streams in the file's statistics (<c>bytesOnDisk</c>, which ORC Java and our writer store
/// and add up to the stripes' data); whole when the writer stored none (ORC C++, pyarrow).
/// </summary>
public sealed class OrcUnitBytesTests
{
    private static string Data(string folder, string name) => Path.Combine(AppContext.BaseDirectory, "TestData", "orc", folder, name);

    /// <summary>An id and a long random text: 8 stripes of 2500 rows, groups of 500, zstd.</summary>
    private static readonly Lazy<byte[]> Table = new(() =>
    {
        const int rows = 20_000;
        var random = new Random(5);
        using RecordBatch data = Batch(
            ("id", Fixed(Int64Type.Default, [.. Enumerable.Range(0, rows).Select(static i => (long?)i)]), false),
            ("text", Strings([.. Enumerable.Range(0, rows).Select(_ => string.Concat(Enumerable.Range(0, 120).Select(_ => (char)('a' + random.Next(26)))))]), false));
        byte[] bytes = OrcWriterTests.Write("unit_bytes", new OrcWriteOptions { Compression = OrcCompression.Zstd, RowIndexStride = 500, StripeBytes = 2500 * 90 },
            data).Bytes;
        using OrcFile file = OrcFile.Open(bytes);
        Assert.True(file.StripeCount >= 6, $"{file.StripeCount} stripes");
        return bytes;
    });

    [Theory]
    [InlineData("ours")]
    [InlineData("java")]
    public void The_columns_bytes_on_disk_add_up_to_the_stripes_data(string writer)
    {
        using OrcFile file = writer == "ours" ? OrcFile.Open(Table.Value) : OrcFile.Open(File.ReadAllBytes(Data("java", "java_seek_zstd_64.orc")));
        ulong data = 0;
        for (int i = 0; i < file.StripeCount; i++) data += file.Footer.Stripes[i].DataLength;
        Assert.Equal(data, file.FileStatistics.Aggregate(0UL, static (sum, s) => sum + (s.BytesOnDisk ?? 0)));
    }

    [Fact]
    public void A_stripe_decoded_whole_counts_the_share_of_the_columns_decoded()
    {
        using OrcFile file = OrcFile.Open(Table.Value);
        OrcColumnStatistics[] statistics = file.FileStatistics;
        ulong all = statistics.Aggregate(0UL, static (sum, s) => sum + (s.BytesOnDisk ?? 0));
        double share = (double)((statistics[0].BytesOnDisk ?? 0) + statistics[1].BytesOnDisk!.Value) / all; // the root and id
        Assert.InRange(share, 1e-5, 0.2);

        using OrcReader ids = file.OpenReader(new OrcReadOptions { Columns = ["id"], SliceRows = 0 });
        using OrcReader slicing = file.OpenReader(new OrcReadOptions { Columns = ["id"], SliceRows = 1000 });
        using OrcReader everything = file.OpenReader(new OrcReadOptions { SliceRows = 0 });
        int sliced = 0;
        for (int i = 0; i < file.StripeCount; i++)
        {
            bool slices = (file.StripeRows(i) + 499) / 500 >= 4; // groups for 2 slices of 2 groups
            OrcStripeInfo info = file.Footer.Stripes[i];
            long whole = file.StripeBytes(i);
            long expected = (long)(info.IndexLength + info.FooterLength) + (long)Math.Ceiling(info.DataLength * share);
            Assert.Equal(expected, ids.UnitBytes(i, slices: true)); // a stripe of one slice: decoded whole
            Assert.Equal(expected, slicing.UnitBytes(i, slices: false)); // on one thread: whole too
            Assert.True(expected < whole / 4, $"stripe {i}: {expected} of {whole}");
            Assert.Equal(slices ? whole : expected, slicing.UnitBytes(i, slices: true)); // in slices of 2 groups: the stripe counts whole
            Assert.Equal(whole, everything.UnitBytes(i, slices: false)); // every column decoded
            if (slices) sliced++;
        }
        Assert.True(sliced >= 4, $"{sliced} stripes in slices");
    }

    [Fact]
    public void A_stripe_of_a_writer_that_stored_no_bytes_on_disk_counts_whole()
    {
        using OrcFile file = OrcFile.Open(File.ReadAllBytes(Data("pyarrow", "ints_v0.12.orc")));
        Assert.All(file.FileStatistics, static s => Assert.Null(s.BytesOnDisk));
        string first = file.Schema.FieldsList[0].Name;
        using OrcReader reader = file.OpenReader(new OrcReadOptions { Columns = [first], SliceRows = 0 });
        for (int i = 0; i < file.StripeCount; i++) Assert.Equal(file.StripeBytes(i), reader.UnitBytes(i, slices: false));
    }

    [Fact]
    public void A_dataset_reads_stripes_ahead_by_the_bytes_they_count()
    {
        var store = new MemoryFileStore();
        store.Add("d/a.orc", Table.Value);
        using OrcDataset dataset = OrcDataset.Open([new OrcDatasetFile("d/a.orc")], new OrcDatasetOptions { Store = store });
        using OrcFile file = OrcFile.Open(Table.Value);
        using OrcReader ids = file.OpenReader(new OrcReadOptions { Columns = ["id"], SliceRows = 0 });
        long most = Enumerable.Range(0, file.StripeCount).Max(i => ids.UnitBytes(i, slices: false));
        long least = Enumerable.Range(0, file.StripeCount).Min(file.StripeBytes);

        // Decoded whole: the stripes ahead count their share.
        using OrcDatasetReader whole = dataset.OpenReader(new OrcReadOptions { Columns = ["id"], MaxDegreeOfParallelism = 4, SliceRows = 0 });
        Assert.Equal(20_000, Count(whole));
        Assert.True(whole.PeakInFlight.Bytes <= 4 * most && 4 * most < least, $"{whole.PeakInFlight} ahead, stripes of {most} counted, {least} whole");

        // In slices: a stripe in slices counts whole.
        using OrcDatasetReader sliced = dataset.OpenReader(new OrcReadOptions { Columns = ["id"], MaxDegreeOfParallelism = 4, SliceRows = 1000 });
        Assert.Equal(20_000, Count(sliced));
        Assert.True(sliced.Sliced.Stripes >= 4, $"{sliced.Sliced} sliced");
        Assert.True(sliced.PeakInFlight.Bytes >= least, $"{sliced.PeakInFlight} ahead, stripes of {least} whole");

        static long Count(OrcDatasetReader reader)
        {
            long rows = 0;
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                rows += batch.Length;
                batch.Dispose();
            }
            return rows;
        }
    }
}
