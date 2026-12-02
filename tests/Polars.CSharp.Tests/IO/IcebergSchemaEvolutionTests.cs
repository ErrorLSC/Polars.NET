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
        using IcebergTableFiles t = IcebergKernelWrite.Open(table, null);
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
}
