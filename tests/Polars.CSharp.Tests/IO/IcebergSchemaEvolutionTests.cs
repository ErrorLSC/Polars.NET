using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Iceberg;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// Schema, partition spec and property changes of Iceberg tables at a path through the public API: changes in one
/// commit, the table read and changed afterwards by its new schema, writes and merges that evolve the schema in the
/// commit of their rows, refusals, cancellation, and a change another writer's commit beat made again on the table as it
/// is then. (Against Spark: the integration tests.)
/// </summary>
public class IcebergSchemaEvolutionTests
{
    private sealed record Row(long id, string part, int n);

    private sealed record Wider(long id, string part, long n, string extra);

    private static TableMetadata Metadata(string table) => MetadataFiles.Load(new LocalFileSystem(table)).Metadata;

    private static int Versions(string table) => Directory.GetFiles(Path.Combine(table, "metadata"), "*.metadata.json").Length;

    private static string Table(TempDirectory dir, Dictionary<string, string> properties = null)
    {
        string table = Path.Combine(dir.Path, "t");
        using DataFrame rows = DataFrame.From<Row>([new(1, "a", 10), new(2, "b", 20)]);
        rows.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("part")], properties: properties);
        return table;
    }

    private static string[] Rows(string table)
    {
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        string lines = System.Text.Encoding.UTF8.GetString(sorted.WriteJsonMemory(JsonFormat.JsonLines));
        return lines.Split('\n', StringSplitOptions.RemoveEmptyEntries);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Changes_commit_as_one_and_the_table_is_read_and_changed_by_its_new_schema(bool async)
    {
        using var dir = new TempDirectory("iceberg-evolution-");
        string table = Table(dir, new() { ["write.delete.mode"] = "merge-on-read" });
        int files = Versions(table);
        IcebergChange[] changes =
        [
            IcebergChange.RenameColumn("n", "amount"), IcebergChange.ChangeColumnType("amount", DataType.Int64), IcebergChange.AddColumn("note", DataType.String, after: "id"),
            IcebergChange.AddPartitionField(IcebergPartitionField.Bucket("id", 4)), IcebergChange.SetTableProperties(new Dictionary<string, string> { ["k"] = "v" }),
        ];
        if (async) await Iceberg.AlterTableAsync(table, changes);
        else Iceberg.AlterTable(table, changes);

        Assert.Equal(files + 1, Versions(table));
        TableMetadata m = Metadata(table);
        Assert.Equal(["id", "note", "part", "amount"], m.CurrentSchema.Fields.Select(static f => f.Name));
        Assert.Equal(["part", "id_bucket_4"], m.Spec(m.DefaultSpecId).Fields.Select(static f => f.Name));
        Assert.Equal("v", m.Properties["k"]);
        Assert.Equal(["{\"id\":1,\"note\":null,\"part\":\"a\",\"amount\":10}", "{\"id\":2,\"note\":null,\"part\":\"b\",\"amount\":20}"], Rows(table));

        // Changed afterwards by the new names (the rows read by the current schema, not the snapshot's older one).
        Iceberg.Update(table, Col("id") == 1, new Dictionary<string, Expr> { ["note"] = Lit("x"), ["amount"] = Col("amount") * 2 });
        Iceberg.Delete(table, Col("amount") == 20);
        using (DataFrame more = DataFrame.FromColumns(new { id = new long[] { 1, 3 }, note = new[] { "m", "n" }, part = new[] { "a", "c" }, amount = new long[] { 7, 30 } }))
            more.MergeIceberg(table, ["id"]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
        Assert.Equal(["{\"id\":1,\"note\":\"m\",\"part\":\"a\",\"amount\":7}", "{\"id\":3,\"note\":\"n\",\"part\":\"c\",\"amount\":30}"], Rows(table));
    }

    [Fact]
    public void A_change_that_is_refused_commits_nothing()
    {
        using var dir = new TempDirectory("iceberg-evolution-");
        string table = Table(dir);
        int files = Versions(table);
        var e = Assert.Throws<IcebergException>(() => Iceberg.AlterTable(table, [IcebergChange.AddColumn("x", DataType.Int32), IcebergChange.DropColumn("part")]));
        Assert.Equal($"The table at {table} was not changed: The column 'part' is the source of the partition field 'part' (identity) of the table: drop the "
                     + "partition field first (DropPartitionField(\"part\")), then the column.", e.Message);
        Assert.Contains("differs from 'N' only by case", Assert.Throws<IcebergException>(() => Iceberg.AddColumns(table, [new("N", DataType.Int32)])).Message);
        Assert.Throws<ArgumentException>(() => IcebergChange.ChangeColumnType("n", DataType.List(DataType.Int64)));
        Assert.Equal(files, Versions(table));
        // Nothing to change: nothing committed.
        Iceberg.DropColumns(table, ["nope"], ifExists: true);
        Iceberg.MoveColumn(table, "id");
        Assert.Equal(files, Versions(table));
    }

    [Theory]
    [InlineData(IcebergSaveMode.Append)]
    [InlineData(IcebergSaveMode.Overwrite)]
    [InlineData(IcebergSaveMode.OverwritePartitions)]
    public void A_write_of_another_shape_evolves_the_schema_in_the_commit_of_its_rows(IcebergSaveMode mode)
    {
        using var dir = new TempDirectory("iceberg-evolution-");
        string table = Table(dir);
        using DataFrame wider = DataFrame.From<Wider>([new(3, "a", 5_000_000_000, "e")]);
        Assert.Contains("extra", Assert.ThrowsAny<Exception>(() => wider.WriteIceberg(table, mode)).Message);
        int files = Versions(table);

        wider.WriteIceberg(table, mode, canEvolve: true);

        // One commit: the schema (n widened, extra added) and the snapshot, written by it.
        Assert.Equal(files + 1, Versions(table));
        TableMetadata m = Metadata(table);
        Assert.Equal(["id", "part", "n", "extra"], m.CurrentSchema.Fields.Select(static f => f.Name));
        Assert.Equal(IcebergPrimitive.Long, m.CurrentSchema.Fields[2].Type);
        Assert.Equal(m.CurrentSchemaId, m.CurrentSnapshot!.SchemaId);
        string[] expected = mode switch
        {
            IcebergSaveMode.Append => ["{\"id\":1,\"part\":\"a\",\"n\":10,\"extra\":null}", "{\"id\":2,\"part\":\"b\",\"n\":20,\"extra\":null}", "{\"id\":3,\"part\":\"a\",\"n\":5000000000,\"extra\":\"e\"}"],
            IcebergSaveMode.Overwrite => ["{\"id\":3,\"part\":\"a\",\"n\":5000000000,\"extra\":\"e\"}"],
            _ => ["{\"id\":2,\"part\":\"b\",\"n\":20,\"extra\":null}", "{\"id\":3,\"part\":\"a\",\"n\":5000000000,\"extra\":\"e\"}"],
        };
        Assert.Equal(expected, Rows(table));
        // Rows of the table's shape (or narrower) evolve nothing.
        using (DataFrame same = DataFrame.From<Row>([new(4, "c", 1)])) same.WriteIceberg(table, canEvolve: true);
        Assert.Equal(m.CurrentSchemaId, Metadata(table).CurrentSchemaId);
    }

    [Fact]
    public void An_overwrite_by_a_predicate_and_a_write_of_no_rows_evolve_the_schema_too()
    {
        using var dir = new TempDirectory("iceberg-evolution-");
        string table = Table(dir);
        using (DataFrame wider = DataFrame.From<Wider>([new(1, "a", 11, "x")]))
            wider.WriteIceberg(table, IcebergSaveMode.Overwrite, overwriteWhere: Col("id") == 1, canEvolve: true);
        Assert.Equal(["{\"id\":1,\"part\":\"a\",\"n\":11,\"extra\":\"x\"}", "{\"id\":2,\"part\":\"b\",\"n\":20,\"extra\":null}"], Rows(table));

        // No rows: the schema alone is committed (no snapshot).
        long snapshots = Metadata(table).Snapshots.Count;
        using (DataFrame none = DataFrame.FromColumns(new { id = (long[])[], part = (string[])[], more = (double[])[] }))
            none.WriteIceberg(table, canEvolve: true);
        TableMetadata m = Metadata(table);
        Assert.Equal("more", m.CurrentSchema.Fields[^1].Name);
        Assert.Equal(snapshots, m.Snapshots.Count);
    }

    [Fact]
    public void A_merge_of_whole_rows_evolves_the_schema_when_asked()
    {
        using var dir = new TempDirectory("iceberg-evolution-");
        string table = Table(dir);
        using DataFrame source = DataFrame.From<Wider>([new(2, "b", 21, "u"), new(3, "c", 30, "i")]);
        // Not asked: the source's extra column is passed over (as Spark's merge without schema evolution).
        source.MergeIceberg(table, ["id"]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
        Assert.Equal(["id", "part", "n"], Metadata(table).CurrentSchema.Fields.Select(static f => f.Name));

        // Asked, but every clause names its columns: nothing to add.
        source.MergeIceberg(table, ["id"], canEvolve: true).WhenMatchedUpdate(set: s => s.Set("n", m => m.Source("n"))).Execute();
        Assert.Equal(["id", "part", "n"], Metadata(table).CurrentSchema.Fields.Select(static f => f.Name));

        int files = Versions(table);
        source.MergeIceberg(table, ["id"], canEvolve: true).WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
        Assert.Equal(files + 1, Versions(table));
        Assert.Equal(["{\"id\":1,\"part\":\"a\",\"n\":10,\"extra\":null}", "{\"id\":2,\"part\":\"b\",\"n\":21,\"extra\":\"u\"}", "{\"id\":3,\"part\":\"c\",\"n\":30,\"extra\":\"i\"}"],
            Rows(table));
    }

    [Fact]
    public async Task A_cancelled_change_commits_nothing()
    {
        using var dir = new TempDirectory("iceberg-evolution-");
        string table = Table(dir);
        int files = Versions(table);
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Iceberg.AddColumnsAsync(table, [new("x", DataType.Int32)], cancellationToken: cancelled.Token));
        Assert.Equal(files, Versions(table));
    }

    /// <summary>A path table as a target whose first commit another writer beats with <paramref name="meanwhile"/>.</summary>
    private sealed class Racing(IcebergTableFiles t, PathTable table, Action meanwhile) : ICommitTarget
    {
        private readonly PathTarget _inner = new(t.Store, table, t.Root);
        private bool _raced;

        public string Name => _inner.Name;

        public TableMetadata Metadata => _inner.Metadata;

        public ValueTask<bool> TryCommitAsync(TableChange change, bool async)
        {
            if (!_raced)
            {
                _raced = true;
                meanwhile();
            }
            return _inner.TryCommitAsync(change, async);
        }

        public ValueTask RefreshAsync(bool async, CancellationToken cancellationToken) => _inner.RefreshAsync(async, cancellationToken);

        public void Dispose() => _inner.Dispose();
    }

    private static async Task RacedAsync(string table, Action meanwhile, params IcebergChange[] changes)
    {
        using IcebergTableFiles t = Kaminari.Sazanami.Concurrency.DualMode.Sync(IcebergKernelWrite.OpenAsync(table, null, async: false, default));
        using PathTable loaded = PathTables.Load(t.Store, t.Root)!;
        using var target = new Racing(t, loaded, meanwhile);
        await IcebergAlter.AlterAsync(target, [.. changes.Select(static c => c.Alteration)], null, async: true, default);
    }

    [Fact]
    public async Task A_change_another_writer_beat_is_made_again_on_the_table_as_it_is_then()
    {
        using var dir = new TempDirectory("iceberg-evolution-");
        string table = Table(dir);
        await RacedAsync(table, () => Iceberg.AddColumns(table, [new("x", DataType.Int32)]), IcebergChange.AddColumn("y", DataType.Int32));
        TableMetadata m = Metadata(table);
        Assert.Equal(["id", "part", "n", "x", "y"], m.CurrentSchema.Fields.Select(static f => f.Name));
        Assert.Equal([1, 2, 3, 4, 5], m.CurrentSchema.Fields.Select(static f => f.Id));

        // Made again, the change is checked again: the column another writer added meanwhile is there.
        var e = await Assert.ThrowsAsync<IcebergException>(() => RacedAsync(table, () => Iceberg.AddColumns(table, [new("z", DataType.Int32)]),
            IcebergChange.AddColumn("z", DataType.Int64)));
        Assert.Contains("has a column 'z' already", e.Message);
    }

    private sealed record Keyed(long id, int k, float f);

    private sealed record IdN(long id, int n);

    /// <summary>
    /// The rows of <paramref name="ids"/> with their partition sources: k 1 or 12, f 0.1 or 2.5, d = k as decimal(10, 2);
    /// <paramref name="widened"/> of the type after its promotion (k long, f double, d decimal(12, 2)).
    /// </summary>
    private static DataFrame KeyedRows(string widened, params long[] ids)
    {
        using DataFrame rows = DataFrame.From<Keyed>([.. ids.Select(static id => new Keyed(id, id % 4 < 2 ? 1 : 12, id % 4 < 2 ? 0.1f : 2.5f))]);
        return rows.WithColumns(
            widened == "k" ? Col("k").Cast(DataType.Int64) : Col("k"),
            widened == "f" ? Col("f").Cast(DataType.Float64) : Col("f"),
            Col("k").Cast(DataType.Decimal(widened == "d" ? 12 : 10, 2)).Alias("d"));
    }

    private static long[] Ids(string table)
    {
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        return sorted.Column("id").ToArray<long>();
    }

    /// <summary>
    /// A partition source widened (int to long, float to double, a decimal's precision): the old files' partition values
    /// are of the old type in their manifests, the new files' of the new one, and both are one partition, as Java reads
    /// them (by the spec over the current schema): deletes of old rows apply, a partition overwrite replaces old and new
    /// files, and manifest and data file rewrites carry the old entries.
    /// </summary>
    [Theory]
    [InlineData("k", "identity", "2", "merge-on-read")]
    [InlineData("k", "identity", "3", "merge-on-read")]
    [InlineData("k", "identity", "2", "copy-on-write")]
    [InlineData("k", "truncate", "2", "merge-on-read")]
    [InlineData("k", "truncate", "3", "copy-on-write")]
    [InlineData("f", "identity", "2", "merge-on-read")]
    [InlineData("f", "identity", "3", "merge-on-read")]
    [InlineData("f", "identity", "2", "copy-on-write")]
    [InlineData("d", "identity", "2", "merge-on-read")]
    [InlineData("d", "identity", "3", "copy-on-write")]
    public void A_widened_partition_source_keeps_old_and_new_files_in_one_partition(string column, string transform, string formatVersion, string mode)
    {
        using var dir = new TempDirectory("iceberg-evolution-");
        string table = Path.Combine(dir.Path, "t");
        IcebergPartitionField by = transform == "truncate" ? IcebergPartitionField.Truncate(column, 10) : IcebergPartitionField.Identity(column);
        using (DataFrame rows = KeyedRows("", 1, 2, 4, 5))
            rows.WriteIceberg(table, partitionBy: [by], properties: new Dictionary<string, string>
            {
                ["format-version"] = formatVersion, ["write.delete.mode"] = mode, ["write.update.mode"] = mode, ["write.merge.mode"] = mode,
            });
        DataType wider = column switch { "k" => DataType.Int64, "f" => DataType.Float64, _ => DataType.Decimal(12, 2) };
        long before = Metadata(table).CurrentSnapshotId!.Value;
        Iceberg.AlterTable(table, [IcebergChange.ChangeColumnType(column, wider)]);

        Iceberg.Delete(table, Col("id") == 1); // a row of an old file (partition a: k 1; b: k 12)
        Assert.Equal([2L, 4, 5], Ids(table));
        using (DataFrame rows = KeyedRows(column, 8, 10)) rows.WriteIceberg(table); // new files: 8 in a, 10 in b
        Assert.Equal([2L, 4, 5, 8, 10], Ids(table));
        using (DataFrame rows = KeyedRows(column, 12)) rows.WriteIceberg(table, IcebergSaveMode.OverwritePartitions); // 12 replaces a's 4, 5 and 8
        Assert.Equal([2L, 10, 12], Ids(table));
        Iceberg.RewriteManifests(table);
        Assert.Equal([2L, 10, 12], Ids(table));
        Iceberg.Delete(table, Col("id") == 2);
        Iceberg.RewriteDataFiles(table);
        Assert.Equal([10L, 12], Ids(table));

        // Filtered by the widened column (the partition values prune by its new type), then the snapshot before the
        // widening by its own schema, whole and filtered (the values of its manifests read widened).
        Assert.Equal([12L], Ids(table, InA(column, widened: true)));
        Assert.Equal([1L, 2, 4, 5], Ids(table, null, before));
        Assert.Equal([1L, 4, 5], Ids(table, InA(column, widened: false), before));
        Iceberg.Delete(table, InA(column, widened: true));
        Assert.Equal([10L], Ids(table));
    }

    /// <summary>The rows of partition a (k 1, f 0.1, d 1.00) by the column's type before or after its widening.</summary>
    private static Expr InA(string column, bool widened) => column switch
    {
        "k" => widened ? Col("k") == Lit(1L) : Col("k") == Lit(1),
        "f" => widened ? Col("f") == Lit((double)0.1f) : Col("f") == Lit(0.1f),
        _ => Col("d") == Lit(1).Cast(DataType.Decimal(widened ? 12 : 10, 2)),
    };

    private static long[] Ids(string table, Expr where, long? snapshotId = null)
    {
        using LazyFrame scan = LazyFrame.ScanIceberg(table, snapshotId: snapshotId);
        using LazyFrame filtered = scan.Filter(where ?? Lit(true));
        using DataFrame read = filtered.Collect();
        using DataFrame sorted = read.Sort(Col("id"));
        return sorted.Column("id").ToArray<long>();
    }

    /// <summary>
    /// A column only an older spec partitions by is dropped (as Java lets it be): the old spec's files are read, deleted
    /// from, and their manifests written again by the type the column had (the last schema that has it).
    /// </summary>
    [Theory]
    [InlineData("2", "merge-on-read")]
    [InlineData("3", "merge-on-read")]
    [InlineData("2", "copy-on-write")]
    public void A_column_an_older_spec_partitions_by_is_dropped_and_its_files_stay_usable(string formatVersion, string mode)
    {
        using var dir = new TempDirectory("iceberg-evolution-");
        string table = Table(dir, new() { ["format-version"] = formatVersion, ["write.delete.mode"] = mode, ["write.update.mode"] = mode });
        Iceberg.AlterTable(table, [IcebergChange.DropPartitionField("part"), IcebergChange.DropColumn("part")]);
        Assert.Equal(["{\"id\":1,\"n\":10}", "{\"id\":2,\"n\":20}"], Rows(table));

        Iceberg.Delete(table, Col("id") == 1); // a row of a file of the old spec
        using (DataFrame more = DataFrame.From<IdN>([new(3, 30)])) more.WriteIceberg(table);
        Iceberg.RewriteManifests(table);
        Assert.Equal(["{\"id\":2,\"n\":20}", "{\"id\":3,\"n\":30}"], Rows(table));
        Iceberg.RewriteDataFiles(table);
        Iceberg.Update(table, Col("id") == 2, new Dictionary<string, Expr> { ["n"] = Lit(21) });
        Assert.Equal(["{\"id\":2,\"n\":21}", "{\"id\":3,\"n\":30}"], Rows(table));
    }

    /// <summary>
    /// A partition source widened and then dropped: its old spec's values are of the type it had last (long), both in
    /// the manifests written before the drop and in those written again after it.
    /// </summary>
    [Fact]
    public void A_partition_source_widened_then_dropped_keeps_its_last_type()
    {
        using var dir = new TempDirectory("iceberg-evolution-");
        string table = Path.Combine(dir.Path, "t");
        using (DataFrame rows = KeyedRows("", 1, 2))
            rows.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("k")], properties: new Dictionary<string, string> { ["write.delete.mode"] = "copy-on-write" });
        Iceberg.AlterTable(table, [IcebergChange.ChangeColumnType("k", DataType.Int64)]);
        using (DataFrame rows = KeyedRows("k", 4, 6)) rows.WriteIceberg(table);
        Iceberg.AlterTable(table, [IcebergChange.DropPartitionField("k"), IcebergChange.DropColumn("k")]);

        Iceberg.Delete(table, Col("id") == 1 | Col("id") == 6); // an int file and a long one
        Assert.Equal([2L, 4], Ids(table));
        Iceberg.RewriteManifests(table);
        Iceberg.Delete(table, Col("id") == 4);
        Assert.Equal([2L], Ids(table));
    }
}
