using System.Text;
using Apache.Arrow;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Iceberg;
using Polars.NET.Core.Wrappers;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;
using Polars.NET.Core.Storage;

namespace Polars.CSharp.Tests;

/// <summary>
/// Sort orders of Iceberg tables at a path through the public API: the engine's sort keys order rows as Iceberg's
/// transforms do (checked against the partition keys the writer computes), data files written into a sorted table are
/// sorted and say so (writes, row-level changes, compaction, which rewrites the files of another order), unsorted tables
/// and orders the writer does not apply keep the rows' order, and the API's refusals. (Against Spark: the integration tests.)
/// </summary>
public class IcebergSortOrderTests
{
    private sealed record Row(long id, int? x, string s, string part);

    private sealed record Uuid(string u);

    private sealed record Inner(int? y, string z);

    private sealed record Nested(long id, Inner st);

    private sealed record OnlyZ(string z);

    private sealed record Partial(long id, OnlyZ st);

    private sealed record Money(long id, decimal? amount);

    private sealed record Typed(int? i, long? l, double? dec, string s, byte[] b, DateOnly? d, DateTimeOffset? ts, DateTime? naive);

    private static TableMetadata Metadata(string table) => MetadataFiles.Load(new LocalFileSystem(table)).Metadata;

    /// <summary>The live data files of the current snapshot, in the order they were named (a write's files in the order written).</summary>
    private static List<ContentFile> DataFiles(string table)
    {
        var fs = new LocalFileSystem(table);
        TableMetadata m = Metadata(table);
        if (m.CurrentSnapshot is null) return [];
        string root = m.Location.TrimEnd('/') + "/";
        return [.. ManifestReader.ReadList(fs, m.CurrentSnapshot.ManifestList![root.Length..])
            .SelectMany(f => ManifestReader.ReadEntries(fs, f with { Path = f.Path[root.Length..] }))
            .Where(static e => e.Status != EntryStatus.Deleted && e.Content == FileContent.Data).OrderBy(static f => f.FilePath, StringComparer.Ordinal)];
    }

    /// <summary>A file's (x, s) rows in the file's order.</summary>
    private static (int? X, string S)[] FileRows(ContentFile file)
    {
        using DataFrame read = DataFrame.ReadParquet(file.FilePath);
        int?[] x = read["x"].ToArray<int?>();
        string[] s = read["s"].ToArray<string>();
        return [.. x.Zip(s)];
    }

    /// <summary>The order x DESC NULLS LAST, truncate(1, s) ASC NULLS FIRST, as a comparison of rows.</summary>
    private static int ByXDescThenFirstLetter((int? X, string S) a, (int? X, string S) b)
    {
        int x = (a.X, b.X) switch
        {
            (null, null) => 0,
            (null, _) => 1,
            (_, null) => -1,
            var (p, q) => q!.Value.CompareTo(p!.Value),
        };
        if (x != 0) return x;
        return (a.S, b.S) switch
        {
            (null, null) => 0,
            (null, _) => -1,
            (_, null) => 1,
            var (p, q) => string.CompareOrdinal(p![..Math.Min(1, p.Length)], q![..Math.Min(1, q.Length)]),
        };
    }

    private static readonly IcebergSortField[] XDescThenFirstLetter = [IcebergSortField.Desc("x"), IcebergSortField.Asc("s", IcebergTransform.Truncate, 1)];

    private static Row[] Shuffled(int count, int seed)
    {
        var random = new Random(seed);
        return [.. Enumerable.Range(0, count).Select(i => new Row(i, i % 11 == 0 ? null : random.Next(-500, 500), i % 13 == 0 ? null : $"{(char)('a' + random.Next(26))}{i}",
            i % 2 == 0 ? "e" : "o"))];
    }

    /// <summary>The order bucket(4, x) DESC NULLS LAST, s ASC NULLS FIRST, as a comparison of rows (buckets by the spec's hash of x).</summary>
    private static int ByBucketDescThenS((int? X, string S) a, (int? X, string S) b)
    {
        int bucket = (Bucket(a.X), Bucket(b.X)) switch
        {
            (null, null) => 0,
            (null, _) => 1,
            (_, null) => -1,
            var (p, q) => q!.Value.CompareTo(p!.Value),
        };
        if (bucket != 0) return bucket;
        return (a.S, b.S) switch
        {
            (null, null) => 0,
            (null, _) => -1,
            (_, null) => 1,
            var (p, q) => string.CompareOrdinal(p, q),
        };
    }

    private static int? Bucket(int? x) => x is int v ? IcebergBuckets.Of(IcebergBuckets.Hash(v), 4) : null;

    /// <summary>Every file sorted by the order, its sort order id the table's; a partition's files of one write in disjoint ranges.</summary>
    private static void AssertSorted(string table, int orderId, Comparison<(int? X, string S)> order, bool disjoint = true)
    {
        List<ContentFile> files = DataFiles(table);
        Assert.NotEmpty(files);
        foreach (ContentFile file in files)
        {
            (int? X, string S)[] rows = FileRows(file);
            Assert.Equal(orderId, file.SortOrderId);
            for (int i = 1; i < rows.Length; i++) Assert.True(order(rows[i - 1], rows[i]) <= 0, $"{Path.GetFileName(file.FilePath)} row {i}: {rows[i - 1]} before {rows[i]}");
        }
        if (!disjoint) return;
        foreach (IGrouping<string, ContentFile> partition in files.GroupBy(static f => PartitionTuples.TupleKey(f.Partition)))
        {
            ContentFile[] inOrder = [.. partition];
            for (int i = 1; i < inOrder.Length; i++)
                Assert.True(order(FileRows(inOrder[i - 1])[^1], FileRows(inOrder[i])[0]) <= 0, $"{Path.GetFileName(inOrder[i].FilePath)} starts before its predecessor ends");
        }
    }

    // ------------------------------------------------------------------ the engine's sort keys

    public static TheoryData<string, string> Transforms => new()
    {
        { "i", "identity" }, { "i", "truncate[10]" }, { "i", "truncate[3]" }, { "l", "identity" }, { "l", "truncate[100]" },
        { "dec", "identity" }, { "dec", "truncate[50]" }, { "s", "identity" }, { "s", "truncate[2]" }, { "b", "identity" }, { "b", "truncate[2]" },
        { "d", "identity" }, { "d", "year" }, { "d", "month" }, { "d", "day" },
        { "ts", "identity" }, { "ts", "year" }, { "ts", "month" }, { "ts", "day" }, { "ts", "hour" },
        { "naive", "year" }, { "naive", "month" }, { "naive", "day" }, { "naive", "hour" },
        { "i", "bucket[7]" }, { "l", "bucket[7]" }, { "dec", "bucket[5]" }, { "s", "bucket[16]" }, { "b", "bucket[3]" }, { "d", "bucket[8]" },
        { "ts", "bucket[8]" }, { "naive", "bucket[8]" },
    };

    [Theory]
    [MemberData(nameof(Transforms))]
    public void Sort_keys_order_rows_as_the_transforms_values_do(string column, string transform)
    {
        var random = new Random(column.GetHashCode(StringComparison.Ordinal) ^ transform.Length);
        string[] letters = ["a", "Z", "~", "é", "中", "😀", "\u007f", "ÿ"];
        DateTime epoch = DateTime.UnixEpoch;
        Typed[] rows = [.. Enumerable.Range(0, 300).Select(i => i % 17 == 16
            ? new Typed(null, null, null, null, null, null, null, null)
            : new Typed(random.Next(-1000, 1000), random.NextInt64(-1_000_000_000_000, 1_000_000_000_000), Math.Round(random.NextDouble() * 20000 - 10000, 2),
                string.Concat(Enumerable.Range(0, random.Next(0, 5)).Select(_ => letters[random.Next(letters.Length)])),
                // Few byte values, so that values share prefixes (a truncation's width then shows).
                [.. Enumerable.Range(0, random.Next(0, 4)).Select(_ => (byte)(random.Next(3) * 127))],
                DateOnly.FromDateTime(epoch.AddDays(random.Next(-3000, 3000))),
                new DateTimeOffset(Instant(random, epoch, i), TimeSpan.Zero),
                Instant(random, epoch, i + 1)))];
        using DataFrame raw = DataFrame.From(rows);
        using DataFrame typed = raw.WithColumns(Col("dec").Cast(DataType.Decimal(12, 2)));
        using SchemaHandle handle = PolarsWrapper.GetLazySchema(typed.Lazy().CloneHandle());
        (IcebergSchema schema, _) = NewTables.AssignIds(IcebergWriteColumns.Columns(handle));
        IcebergField source = schema.Fields.Single(f => f.Name == column);
        var field = new SortField([source.Id], MetadataParser.ParseTransform(transform), false, true);
        Dictionary<string, IcebergType> given = schema.Fields.ToDictionary(static f => f.Name, static f => f.Type);

        // The engine's dense ranks of the keys.
        using LazyFrame aligned = new(IcebergWriteColumns.Aligned(typed.Lazy().CloneHandle(), schema, "t", out _));
        using DataFrame keyed = aligned.Select(new Expr(IcebergSortKeys.Key(field, schema, given)).Rank(RankMethod.Dense).Cast(DataType.Int64).Alias("k")).Collect();
        long?[] engine = keyed["k"].ToArray<long?>();

        // The dense ranks of the transform's values, as the writer's partition keys compute them, compared as Iceberg orders them.
        using DataFrame alignedRows = aligned.Collect();
        RecordBatch batch = alignedRows.ToArrow();
        var keys = new PartitionKeys(new PartitionSpec(0, [new PartitionField([source.Id], 1000, "p", field.Transform)]), schema);
        IArrowArray[] computed = keys.Compute(batch);
        object[] values = [.. Enumerable.Range(0, batch.Length).Select(r => keys.Values(computed, r)[0])];
        foreach (IArrowArray k in computed) k.Dispose();
        object[] distinct = [.. values.OfType<object>().Order(Comparer<object>.Create(Compare)).Distinct(EqualityComparer<object>.Create((a, b) => Compare(a!, b!) == 0, static _ => 0))];
        long?[] expected = [.. values.Select(v => v is null ? (long?)null : System.Array.FindIndex(distinct, d => Compare(d, v) == 0) + 1)];
        Assert.Equal(expected, engine);
    }

    /// <summary>
    /// An instant to the microsecond: over ten years around the epoch, or (every other row) within two days of it, so that
    /// hours and days hold several rows, before the epoch too (where flooring and truncating toward zero differ).
    /// </summary>
    private static DateTime Instant(Random random, DateTime epoch, int i) => i < Edges.Length
        ? epoch.AddTicks(Edges[i])
        : epoch.AddTicks((i % 2 == 0 ? random.NextInt64(-50_000_000_000_000_0, 50_000_000_000_000_0) : random.NextInt64(-1_728_000_000_000, 1_728_000_000_000)) / 10 * 10);

    /// <summary>Instants (ticks from the epoch) at the edges of the hours and days around it: a microsecond before and at each.</summary>
    private static readonly long[] Edges = [-10, 0, 10, -36_000_000_000 - 10, -36_000_000_000, 36_000_000_000 - 10, -864_000_000_000 - 10, -864_000_000_000, 864_000_000_000 - 10];

    [Fact]
    public void Uuids_given_as_text_sort_as_their_bytes_whatever_the_case()
    {
        var random = new Random(9);
        string[] texts = [.. Enumerable.Range(0, 200).Select(i =>
        {
            string text = new Guid([.. Enumerable.Range(0, 16).Select(_ => (byte)random.Next(256))]).ToString();
            return i % 2 == 0 ? text.ToUpperInvariant() : text;
        })];
        IcebergSchema schema = new(0, new IcebergStruct([new(1, "u", false, IcebergPrimitive.Uuid)]), []);
        var field = new SortField([1], MetadataParser.ParseTransform("identity"), false, true);
        using DataFrame rows = DataFrame.From<Uuid>([.. texts.Select(static t => new Uuid(t))]);
        using DataFrame keyed = rows.Select(new Expr(IcebergSortKeys.Key(field, schema, new Dictionary<string, IcebergType> { ["u"] = IcebergPrimitive.String }))
            .Rank(RankMethod.Dense).Cast(DataType.Int64).Alias("k"));
        // The bytes a uuid's text stands for: its hex digits, two to a byte, in order.
        static byte[] Bytes(string text) => Convert.FromHexString(text.Replace("-", "", StringComparison.Ordinal));
        string[] byBytes = [.. texts.OrderBy(Bytes, Comparer<byte[]>.Create(static (a, b) => a.AsSpan().SequenceCompareTo(b)))];
        Assert.Equal(texts.Select(t => (long?)System.Array.IndexOf(byBytes, t) + 1), keyed["k"].ToArray<long?>());

        // Their bucket is their bytes' (the spec's uuid hash), not their text's: Spark hashes the text (a difference).
        var bucket = new SortField([1], MetadataParser.ParseTransform("bucket[8]"), false, true);
        using DataFrame buckets = rows.Select(new Expr(IcebergSortKeys.Key(bucket, schema, new Dictionary<string, IcebergType> { ["u"] = IcebergPrimitive.String })).Alias("k"));
        Assert.Equal(texts.Select(t => (int?)IcebergBuckets.Of(IcebergBuckets.Hash(Bytes(t)), 8)), buckets["k"].ToArray<int?>());
        Assert.NotEqual(texts.Select(t => (int?)IcebergBuckets.Of(IcebergBuckets.Hash(Encoding.UTF8.GetBytes(t.ToLowerInvariant())), 8)), buckets["k"].ToArray<int?>());
        // Text that is not a uuid: refused, the kernel's exception relayed through the engine.
        using DataFrame bad = DataFrame.From<Uuid>([new("f79c3e09-677c-4bbd-a479-3f349cb785e")]);
        Assert.Contains("is not a uuid", Assert.Throws<IcebergException>(() => bad.Select(new Expr(IcebergSortKeys.Key(bucket, schema,
            new Dictionary<string, IcebergType> { ["u"] = IcebergPrimitive.String })).Alias("k"))).Message);
    }

    /// <summary>Iceberg's order of transformed values: numbers by value, strings by their UTF-8 bytes, binaries by unsigned bytes.</summary>
    private static int Compare(object a, object b) => (a, b) switch
    {
        (int x, int y) => x.CompareTo(y),
        (long x, long y) => x.CompareTo(y),
        (IcebergDecimal x, IcebergDecimal y) => x.Unscaled.CompareTo(y.Unscaled),
        (string x, string y) => Encoding.UTF8.GetBytes(x).AsSpan().SequenceCompareTo(Encoding.UTF8.GetBytes(y)),
        (byte[] x, byte[] y) => x.AsSpan().SequenceCompareTo(y),
        _ => throw new InvalidOperationException($"{a.GetType().Name} vs {b.GetType().Name}"),
    };

    // ------------------------------------------------------------------ writes into sorted tables

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Rows_written_into_a_sorted_table_are_sorted_by_its_order_and_files_say_so(bool async)
    {
        using var dir = new TempDirectory("iceberg-sort-");
        string table = Path.Combine(dir.Path, "t");
        var properties = new Dictionary<string, string> { ["write.target-file-size-bytes"] = "3000" };
        if (async) await Iceberg.CreateTableAsync(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("part")], XDescThenFirstLetter, properties);
        else Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("part")], XDescThenFirstLetter, properties);
        IcebergTableDetail detail = Iceberg.Detail(table);
        Assert.Equal(["x DESC NULLS LAST", "truncate(1, s) ASC NULLS FIRST"], detail.SortOrder.Select(static f => f.ToString()));
        Assert.Equal(1, Metadata(table).DefaultSortOrderId);

        using (DataFrame rows = DataFrame.From(Shuffled(2000, 1))) rows.WriteIceberg(table);
        Assert.True(DataFiles(table).Count > 4, "small files: several per partition");
        AssertSorted(table, 1, ByXDescThenFirstLetter);
        // A lazy sink sorts too; the rows are all there.
        using (LazyFrame more = DataFrame.From(Shuffled(500, 2)).Lazy()) more.SinkIceberg(table, IcebergSaveMode.Overwrite);
        AssertSorted(table, 1, ByXDescThenFirstLetter);
        using DataFrame read = DataFrame.ReadIceberg(table);
        Assert.Equal(500, read.Height);
    }

    [Fact]
    public void Rows_of_an_unsorted_table_keep_their_order_and_files_are_unsorted()
    {
        using var dir = new TempDirectory("iceberg-sort-");
        string table = Path.Combine(dir.Path, "t");
        Row[] rows = Shuffled(300, 3);
        using (DataFrame df = DataFrame.From(rows)) df.WriteIceberg(table);
        ContentFile file = Assert.Single(DataFiles(table));
        Assert.Equal(0, file.SortOrderId);
        Assert.Equal(rows.Select(static r => (r.x, r.s)), FileRows(file));
    }

    [Fact]
    public void Row_level_changes_write_sorted_files()
    {
        using var dir = new TempDirectory("iceberg-sort-");
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("part")], XDescThenFirstLetter);
        using (DataFrame rows = DataFrame.From(Shuffled(400, 4))) rows.WriteIceberg(table);
        // Copy-on-write: the files left with rows written again, sorted.
        Iceberg.Delete(table, Col("id") % 3 == 0);
        AssertSorted(table, 1, ByXDescThenFirstLetter);
        using (DataFrame changed = DataFrame.From(Shuffled(400, 5).Where(static r => r.id % 5 == 0).Select(static r => r with { x = -r.x }).ToArray()))
            changed.MergeIceberg(table, ["id"]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
        AssertSorted(table, 1, ByXDescThenFirstLetter);
        // Merge-on-read: the rows an update writes are sorted too (the files they leave are untouched).
        Iceberg.SetTableProperties(table, new Dictionary<string, string> { ["write.update.mode"] = "merge-on-read" });
        Iceberg.Update(table, Col("id") < 100, new Dictionary<string, Expr> { ["x"] = Col("x") + 1000 });
        AssertSorted(table, 1, ByXDescThenFirstLetter, disjoint: false);
        Assert.Contains(DataFiles(table), static f => FileRows(f).Any(static r => r.X >= 500));
    }

    [Fact]
    public void Bucket_orders_sort_rows_by_bucket_number_and_take_the_files_written_before_them()
    {
        using var dir = new TempDirectory("iceberg-sort-");
        IcebergSortField[] order = [IcebergSortField.Desc("x", IcebergTransform.Bucket, 4), IcebergSortField.Asc("s")];

        // Rows written before the order: unsorted (id 0); compaction rewrites them sorted, with the order's id.
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, PolarsSchema.From<Row>());
        using (DataFrame df = DataFrame.From(Shuffled(400, 7))) df.WriteIceberg(table);
        Assert.Equal(0, Assert.Single(DataFiles(table)).SortOrderId);
        Iceberg.SetSortOrder(table, order);
        Assert.Equal(["bucket(4, x) DESC NULLS LAST", "s ASC NULLS FIRST"], Iceberg.Detail(table).SortOrder.Select(static f => f.ToString()));
        Iceberg.RewriteDataFiles(table);
        AssertSorted(table, 1, ByBucketDescThenS);
        Assert.Equal(400, FileRows(Assert.Single(DataFiles(table))).Length);
        // New rows: sorted as they are written.
        using (DataFrame df = DataFrame.From(Shuffled(300, 8))) df.WriteIceberg(table);
        Assert.Equal(2, DataFiles(table).Count);
        AssertSorted(table, 1, ByBucketDescThenS, disjoint: false);

        // Partitioned by the same bucket: a partition is one bucket of the order, its rows sorted by s.
        string partitioned = Path.Combine(dir.Path, "p");
        Iceberg.CreateTable(partitioned, PolarsSchema.From<Row>(), partitionBy: [IcebergPartitionField.Bucket("x", 4)], sortOrder: order);
        using (DataFrame df = DataFrame.From(Shuffled(400, 9))) df.WriteIceberg(partitioned);
        AssertSorted(partitioned, 1, ByBucketDescThenS);
        Assert.Equal(5, DataFiles(partitioned).Count); // four buckets and the nulls
        foreach (ContentFile file in DataFiles(partitioned))
            Assert.All(FileRows(file), r => Assert.Equal(file.Partition[0], (object)Bucket(r.X)));
    }

    private sealed record Leaves(long id, double y, long t);

    [Fact]
    public void Bucket_orders_hash_struct_fields_in_the_tables_types_whatever_types_the_rows_give()
    {
        using var dir = new TempDirectory("iceberg-sort-");
        var random = new Random(12);
        Leaves[] leaves = [.. Enumerable.Range(0, 400).Select(i => new Leaves(i, Math.Round(random.NextDouble() * 20000 - 10000, 1), random.NextInt64(-2_000_000_000_000, 2_000_000_000_000)))];
        using DataFrame raw = DataFrame.From(leaves);
        // The table: st struct<t timestamptz, y decimal(10, 2)>, sorted by the buckets of y, then of t (descending), then id.
        string table = Path.Combine(dir.Path, "t");
        using (DataFrame typed = raw.Select(Col("id"), Struct(Col("t").Cast(DataType.Datetime(TimeUnit.Milliseconds, "UTC")).Cast(DataType.Datetime(TimeUnit.Microseconds, "UTC")).Alias("t"),
                   Col("y").Cast(DataType.Decimal(10, 2)).Alias("y")).Alias("st")))
            Iceberg.CreateTable(table, typed.Schema, sortOrder: [IcebergSortField.Asc("st.y", IcebergTransform.Bucket, 8), IcebergSortField.Desc("st.t", IcebergTransform.Bucket, 8),
                IcebergSortField.Asc("id")]);
        // The rows: the struct's fields in another order, t in milliseconds (the writer converts them as it writes; a decimal of
        // another scale it refuses).
        using (DataFrame given = raw.Select(Col("id"), Struct(Col("y").Cast(DataType.Decimal(10, 2)).Alias("y"), Col("t").Cast(DataType.Datetime(TimeUnit.Milliseconds, "UTC")).Alias("t")).Alias("st")))
            given.WriteIceberg(table);

        ContentFile file = Assert.Single(DataFiles(table));
        Assert.Equal(1, file.SortOrderId);
        using DataFrame read = DataFrame.ReadParquet(file.FilePath);
        decimal?[] y = read["st"].Struct.Field("y").ToArray<decimal?>();
        DateTimeOffset?[] t = read["st"].Struct.Field("t").ToArray<DateTimeOffset?>();
        long[] id = read["id"].ToArray<long>();
        // The keys of the values as written: y's unscaled value at scale 2, t's microseconds.
        (int Y, int T, long Id)[] keys = [.. Enumerable.Range(0, id.Length).Select(i => (
            IcebergBuckets.Of(IcebergBuckets.HashDecimal((Int128)(y[i]!.Value * 100)), 8),
            -IcebergBuckets.Of(IcebergBuckets.Hash((t[i]!.Value.UtcTicks - DateTime.UnixEpoch.Ticks) / 10), 8), id[i]))];
        for (int i = 1; i < keys.Length; i++) Assert.True(keys[i - 1].CompareTo(keys[i]) <= 0, $"row {i}: {keys[i - 1]} then {keys[i]}");
    }

    [Fact]
    public async Task Removing_the_order_leaves_rows_as_they_come_and_an_order_the_writer_does_not_apply_too()
    {
        using var dir = new TempDirectory("iceberg-sort-");
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, PolarsSchema.From<Row>(), sortOrder: [IcebergSortField.Asc("x")]);
        Iceberg.RemoveSortOrder(table);
        Assert.Empty(Iceberg.Detail(table).SortOrder);
        // Order 0 was added (a table made with an order lists only its own), and is the default.
        Assert.Equal((0, 2), (Metadata(table).DefaultSortOrderId, Metadata(table).SortOrders.Count));
        Row[] rows = Shuffled(200, 6);
        using (DataFrame df = DataFrame.From(rows)) df.WriteIceberg(table);
        Assert.Equal(rows.Select(static r => (r.x, r.s)), FileRows(Assert.Single(DataFiles(table))));

        // An order of a transform this library does not know (another writer's): written unsorted (id 0), and compaction
        // does not take the files for unsorted ones.
        string bucketed = Path.Combine(dir.Path, "b");
        Iceberg.CreateTable(bucketed, PolarsSchema.From<Row>());
        var fs = new LocalFileSystem(bucketed);
        using (PathTable t = PathTables.Load(fs, bucketed)!)
        using (var target = new PathTarget(fs, t, bucketed))
            Assert.True(await target.TryCommitAsync(new TableChange([new TableUpdate.AddSortOrder(new SortOrder(1, [new SortField([1], MetadataParser.ParseTransform("zorder"), false, true)])),
                new TableUpdate.SetDefaultSortOrder(TableUpdate.LastAdded)], []), async: true));
        Assert.Equal(IcebergTransform.Unknown, Assert.Single(Iceberg.Detail(bucketed).SortOrder).Transform);
        using (DataFrame df = DataFrame.From(rows)) df.WriteIceberg(bucketed);
        ContentFile file = Assert.Single(DataFiles(bucketed));
        Assert.Equal(0, file.SortOrderId);
        Assert.Equal(rows.Select(static r => (r.x, r.s)), FileRows(file));
        int snapshots = Metadata(bucketed).Snapshots.Count;
        Iceberg.RewriteDataFiles(bucketed);
        Assert.Equal(snapshots, Metadata(bucketed).Snapshots.Count);
    }

    [Fact]
    public void A_sort_field_the_rows_lack_is_null_and_wide_decimals_truncate()
    {
        using var dir = new TempDirectory("iceberg-sort-");
        // A struct's field the rows' struct lacks: written null, the write not refused because the table is sorted by it.
        string nested = Path.Combine(dir.Path, "n");
        Iceberg.CreateTable(nested, PolarsSchema.From<Nested>(), sortOrder: [IcebergSortField.Desc("st.y"), IcebergSortField.Asc("id")]);
        using (DataFrame rows = DataFrame.From<Partial>([new(3, new("c")), new(1, new("a")), new(2, new("b"))])) rows.WriteIceberg(nested);
        string first = Assert.Single(DataFiles(nested)).FilePath;
        using (DataFrame read = DataFrame.ReadParquet(first)) Assert.Equal([1L, 2, 3], read["id"].ToArray<long>());
        // y descending, nulls last.
        using (DataFrame rows = DataFrame.From<Nested>([new(6, new(null, "f")), new(5, new(1, "e")), new(4, new(2, "d"))])) rows.WriteIceberg(nested);
        ContentFile second = Assert.Single(DataFiles(nested), f => f.FilePath != first);
        using (DataFrame read = DataFrame.ReadParquet(second.FilePath)) Assert.Equal([4L, 5, 6], read["id"].ToArray<long>());

        // A decimal of 38 digits, 18 of them after the point: truncated by its unscaled value without overflow.
        string money = Path.Combine(dir.Path, "m");
        decimal[] amounts = [9999.123456789012345678m, -9999.123456789012345678m, 0.000000000000000001m, -0.000000000000000001m, 1234.5m, 1234.4m, 1234.6m];
        using (DataFrame rows = DataFrame.From<Money>([.. amounts.Select(static (a, i) => new Money(i, a))]))
        using (DataFrame wide = rows.WithColumns(Col("amount").Cast(DataType.Decimal(38, 18))))
        {
            Iceberg.CreateTable(money, wide.Schema, sortOrder: [IcebergSortField.Asc("amount", IcebergTransform.Truncate, 10), IcebergSortField.Asc("id")]);
            wide.WriteIceberg(money);
        }
        // truncate(10) of the unscaled values (10^-17 apart): -9999.12…, -0.000…01, 0.000…01, then 1234.4, 1234.5, 1234.6, 9999.12….
        using (DataFrame read = DataFrame.ReadParquet(Assert.Single(DataFiles(money)).FilePath))
            Assert.Equal([1L, 3, 2, 5, 4, 6, 0], read["id"].ToArray<long>());
    }

    // ------------------------------------------------------------------ compaction

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Compaction_sorts_the_files_written_before_the_order_and_then_has_nothing_to_do(bool async)
    {
        using var dir = new TempDirectory("iceberg-sort-");
        string table = Path.Combine(dir.Path, "t");
        for (int i = 0; i < 6; i++)
        {
            using DataFrame rows = DataFrame.From(Shuffled(100, 10 + i).Select(r => r with { id = r.id + i * 100 }).ToArray());
            rows.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("part")]);
        }
        Assert.All(DataFiles(table), static f => Assert.Equal(0, f.SortOrderId));
        if (async) await Iceberg.SetSortOrderAsync(table, XDescThenFirstLetter);
        else Iceberg.SetSortOrder(table, XDescThenFirstLetter);
        if (async) await Iceberg.RewriteDataFilesAsync(table);
        else Iceberg.RewriteDataFiles(table);
        Assert.Equal(2, DataFiles(table).Count);
        AssertSorted(table, 1, ByXDescThenFirstLetter);
        using (DataFrame read = DataFrame.ReadIceberg(table)) Assert.Equal(600, read.Height);

        // In order and small: nothing to do.
        int snapshots = Metadata(table).Snapshots.Count;
        Iceberg.RewriteDataFiles(table);
        Assert.Equal(snapshots, Metadata(table).Snapshots.Count);

        // Another order: the files of the old one are rewritten, though one per partition and small.
        Iceberg.SetSortOrder(table, [IcebergSortField.Asc("x", nullsFirst: false)]);
        Iceberg.RewriteDataFiles(table);
        static int Ascending((int? X, string S) a, (int? X, string S) b) => (a.X, b.X) switch
        {
            (null, null) => 0,
            (null, _) => 1,
            (_, null) => -1,
            var (p, q) => p!.Value.CompareTo(q!.Value),
        };
        AssertSorted(table, 2, Ascending);
    }

    [Fact]
    public void Compaction_splits_a_sorted_group_into_files_of_disjoint_ranges()
    {
        using var dir = new TempDirectory("iceberg-sort-");
        string table = Path.Combine(dir.Path, "t");
        for (int i = 0; i < 5; i++)
        {
            using DataFrame rows = DataFrame.From(Shuffled(1000, 20 + i).Select(r => r with { id = r.id + i * 1000 }).ToArray());
            rows.WriteIceberg(table);
        }
        // Each write's file holds the whole range of x: a filter on x reads them all.
        Assert.Equal(5, FilesRead(table, Col("x") > 400));
        // Sorted and compacted at a small target, the files hold disjoint ranges, and the filter reads only those that hold such rows.
        Iceberg.AlterTable(table, [IcebergChange.SetSortOrder([IcebergSortField.Desc("x")]),
            IcebergChange.SetTableProperties(new Dictionary<string, string> { ["write.target-file-size-bytes"] = "8000" })]);
        Iceberg.RewriteDataFiles(table);
        Assert.True(DataFiles(table).Count > 2);
        AssertSorted(table, 1, static (a, b) => ByXDescThenFirstLetter((a.X, null), (b.X, null)));
        int holding = DataFiles(table).Count(static f => FileRows(f).Any(static r => r.X > 400));
        Assert.Equal(holding, FilesRead(table, Col("x") > 400));
        Assert.True(holding < DataFiles(table).Count / 2, $"{holding} of {DataFiles(table).Count} files hold x > 400");
    }

    /// <summary>The data files a read of the table filtered by <paramref name="predicate"/> reads.</summary>
    private static int FilesRead(string table, Expr predicate)
    {
        int files = -1;
        string metadata = Path.GetRelativePath(table, Iceberg.Detail(table).MetadataLocation!);
        using var lf = new LazyFrame(IcebergKernelScan.Scan(new LocalFileSystem(table), metadata, null, null, null, null, static p => p, CloudArgs.Local, table,
            r => { if (r.Filter is not null) files = r.DataFiles; }));
        using LazyFrame filtered = lf.Filter(predicate);
        using DataFrame read = filtered.Collect();
        return files;
    }

    // ------------------------------------------------------------------ the API

    [Fact]
    public void Orders_change_in_one_commit_with_other_changes_and_are_refused_with_the_reason()
    {
        using var dir = new TempDirectory("iceberg-sort-");
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, PolarsSchema.From<Row>());
        int versions = Directory.GetFiles(Path.Combine(table, "metadata"), "*.metadata.json").Length;
        Iceberg.AlterTable(table, [IcebergChange.AddColumn("ts", DataType.Datetime(TimeUnit.Microseconds, "UTC")),
            IcebergChange.SetSortOrder([IcebergSortField.Asc("ts", IcebergTransform.Day), IcebergSortField.Desc("id")])]);
        Assert.Equal(versions + 1, Directory.GetFiles(Path.Combine(table, "metadata"), "*.metadata.json").Length);
        Assert.Equal(["days(ts) ASC NULLS FIRST", "id DESC NULLS LAST"], Iceberg.Detail(table).SortOrder.Select(static f => f.ToString()));
        // The same order again: nothing committed.
        Iceberg.SetSortOrder(table, [IcebergSortField.Asc("ts", IcebergTransform.Day), IcebergSortField.Desc("id")]);
        Assert.Equal(versions + 1, Directory.GetFiles(Path.Combine(table, "metadata"), "*.metadata.json").Length);
        Assert.Equal("WRITE ORDERED BY truncate(4, s) DESC NULLS FIRST, hours(ts) ASC NULLS LAST",
            IcebergChange.SetSortOrder([IcebergSortField.Desc("s", IcebergTransform.Truncate, 4, nullsFirst: true), IcebergSortField.Asc("ts", IcebergTransform.Hour, nullsFirst: false)]).ToString());
        Assert.Equal("WRITE UNORDERED", IcebergChange.RemoveSortOrder().ToString());

        Assert.Contains("is sorted by in the table's sort order", Assert.Throws<IcebergException>(() => Iceberg.DropColumns(table, ["id"])).Message);
        Assert.Contains("the sort column 'nope' is not a column of the table",
            Assert.Throws<IcebergException>(() => Iceberg.SetSortOrder(table, [IcebergSortField.Asc("nope")])).Message);
        Assert.Contains("the transform hour does not apply to the column 'id'",
            Assert.Throws<IcebergException>(() => Iceberg.SetSortOrder(table, [IcebergSortField.Asc("id", IcebergTransform.Hour)])).Message);
        Assert.Contains("was not created: the sort column 'nope'", Assert.Throws<IcebergException>(() =>
            Iceberg.CreateTable(Path.Combine(dir.Path, "u"), PolarsSchema.From<Row>(), sortOrder: [IcebergSortField.Asc("nope")])).Message);
        Assert.False(Directory.Exists(Path.Combine(dir.Path, "u", "metadata")));

        Assert.Equal("bucket(4, id) ASC NULLS FIRST", IcebergSortField.Asc("id", IcebergTransform.Bucket, 4).ToString());
        Assert.Contains("needs its number of buckets", Assert.Throws<ArgumentException>(() => IcebergSortField.Asc("id", IcebergTransform.Bucket)).Message);
        Assert.Throws<ArgumentOutOfRangeException>(() => IcebergSortField.Desc("id", IcebergTransform.Bucket, 0));
        Assert.Contains("needs its width", Assert.Throws<ArgumentException>(() => IcebergSortField.Asc("s", IcebergTransform.Truncate)).Message);
        Assert.Contains("Only bucket and truncate take a parameter", Assert.Throws<ArgumentException>(() => IcebergSortField.Desc("ts", IcebergTransform.Day, 2)).Message);
        Assert.Throws<ArgumentOutOfRangeException>(() => IcebergSortField.Asc("s", IcebergTransform.Truncate, 0));
        Assert.Contains("not a sort transform", Assert.Throws<ArgumentException>(() => IcebergSortField.Asc("id", IcebergTransform.Void)).Message);
        Assert.Contains("use RemoveSortOrder", Assert.Throws<ArgumentException>(() => IcebergChange.SetSortOrder([])).Message);
    }
}
