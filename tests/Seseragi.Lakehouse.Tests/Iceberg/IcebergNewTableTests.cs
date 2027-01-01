using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// New tables: field ids assigned as Iceberg's Java library assigns them (every Spark-created schema of the corpus
/// renumbered from nothing is itself), partition specs checked as it checks them, and the first metadata file and hint
/// written at a path once.
/// </summary>
public sealed class IcebergNewTableTests
{
    /// <summary>The first schema of every Spark-written table of the corpus (as CREATE TABLE made it).</summary>
    public static TheoryData<string> CreatedSchemas() =>
        [.. IcebergCorpus.TableNames.Where(t => !IcebergCorpus.IsPyiceberg(t))];

    [Theory]
    [MemberData(nameof(CreatedSchemas))]
    public void Fresh_ids_are_the_ones_Spark_gave_the_table_it_created(string table)
    {
        TableMetadata m = MetadataFiles.Load(IcebergCorpus.Storage(table), IcebergCorpus.MetadataFile(table)).Metadata;
        IcebergSchema created = m.Schemas.OrderBy(s => s.SchemaId).First();

        (IcebergSchema fresh, int last) = NewTables.AssignIds(Unnumbered(created.Struct));

        Assert.Equal(Render(created.Struct), Render(fresh.Struct));
        Assert.Equal(Ids(created.Struct).Max(), last);
    }

    [Fact]
    public void Ids_go_to_every_field_of_a_struct_before_the_fields_inside_them()
    {
        IcebergStruct draft = new([
            new(0, "st", false, new IcebergStruct([new(0, "a", false, IcebergPrimitive.Int), new(0, "b", false, IcebergPrimitive.String)])),
            new(0, "l", false, new IcebergList(0, false, IcebergPrimitive.Int)),
            new(0, "m", false, new IcebergMap(0, IcebergPrimitive.String, 0, false, new IcebergList(0, false, IcebergPrimitive.Long))),
            new(0, "x", false, IcebergPrimitive.Long)]);

        (IcebergSchema schema, int last) = NewTables.AssignIds(draft);

        // As Spark numbered the probe's st, l, m (12, 13, 14), then st.a, st.b, the element, the key, the value.
        Assert.Equal("1:st{5:a,6:b} 2:l[7] 3:m<8,9[10]> 4:x", Render(schema.Struct));
        Assert.Equal(10, last);
    }

    private static readonly IcebergSchema Table = new(0, new IcebergStruct([
        new(1, "id", false, IcebergPrimitive.Long), new(2, "s", false, IcebergPrimitive.String), new(3, "ts", false, IcebergPrimitive.TimestampTz),
        new(4, "dt", false, IcebergPrimitive.Date), new(5, "f", false, IcebergPrimitive.Double), new(6, "b", false, IcebergPrimitive.Boolean),
        new(7, "st", false, new IcebergStruct([new(9, "x", false, IcebergPrimitive.Int)])), new(8, "l", false, new IcebergList(10, false, IcebergPrimitive.Int)),
        new(11, "a.b", false, IcebergPrimitive.Int)]), []);

    [Fact]
    public void A_spec_takes_its_sources_by_dotted_path_and_numbers_its_fields_from_1000()
    {
        PartitionSpec spec = NewTables.Spec(Table, [
            new("id", "bucket[16]", "id_bucket"), new("ts", "day", "ts_day"), new("st.x", "truncate[10]", "st.x_trunc"), new("s", "identity", "s"),
            new("a.b", "identity", "a.b"), new("b", "void", "b_null")]);

        Assert.Equal([(1, 1000, "id_bucket", "bucket[16]"), (3, 1001, "ts_day", "day"), (9, 1002, "st.x_trunc", "truncate[10]"),
            (2, 1003, "s", "identity"), (11, 1004, "a.b", "identity"), (6, 1005, "b_null", "void")],
            spec.Fields.Select(f => (f.SourceIds.Single(), f.FieldId, f.Name, f.Transform.Text)));
        Assert.Equal((TransformKind.Bucket, 16), (spec.Fields[0].Transform.Kind, spec.Fields[0].Transform.Parameter));
    }

    [Theory]
    [InlineData("nope", "identity", "n", "is not a column of the table")]
    [InlineData("l", "identity", "l", "does not apply to the column 'l'")] // a list
    [InlineData("s", "day", "s_day", "does not apply to the column 's' of type string")]
    [InlineData("dt", "hour", "dt_hour", "does not apply")]
    [InlineData("f", "bucket[4]", "f_bucket", "does not apply")]
    [InlineData("b", "truncate[2]", "b_trunc", "does not apply")]
    [InlineData("id", "zorder", "z", "is not a partition transform")]
    [InlineData("id", "bucket[0]", "z", "is not a partition transform")]
    [InlineData("id", "bucket[4]", "s", "is named as a column of the table")]
    [InlineData("id", "identity", "s", "is named as a column of the table")]
    [InlineData("id", "identity", " ", "has no name")]
    public void A_partition_field_that_is_not_valid_is_refused(string column, string transform, string name, string message)
    {
        var e = Assert.Throws<IcebergException>(() => NewTables.Spec(Table, [new(column, transform, name)]));

        Assert.Contains(message, e.Message);
    }

    [Fact]
    public void A_name_or_a_transform_twice_is_refused()
    {
        Assert.Contains("has a partition field 'p' already",
            Assert.Throws<IcebergException>(() => NewTables.Spec(Table, [new("id", "bucket[4]", "p"), new("s", "bucket[4]", "p")])).Message);
        Assert.Contains("partitioned by bucket[4] of 'id' already (the partition field 'p')",
            Assert.Throws<IcebergException>(() => NewTables.Spec(Table, [new("id", "bucket[4]", "p"), new("id", "bucket[4]", "q")])).Message);
        Assert.Contains("partitioned by day in the same change",
            Assert.Throws<IcebergException>(() => NewTables.Spec(Table, [new("ts", "day", "ts_d"), new("ts", "hour", "ts_h")])).Message);
        // Other parameters, and void fields, are fields of their own.
        Assert.Equal(3, NewTables.Spec(Table, [new("id", "bucket[4]", "p"), new("id", "bucket[8]", "q"), new("id", "void", "r")]).Fields.Count);
    }

    [Fact]
    public void A_table_is_created_once_at_a_path()
    {
        using var dir = new TempDirectory("iceberg-create-");
        var fs = new LocalFileSystem(dir.Path);
        NewTableMetadata table = new("u", dir.Path, Table, 11, new PartitionSpec(0, []), new SortOrder(0, []), new Dictionary<string, string>(), 1);

        PathTables.Create(fs, table, "t");

        Assert.Equal("1", File.ReadAllText(Path.Combine(dir.Path, "metadata", "version-hint.text")));
        var (metadata, path) = MetadataFiles.Load(fs);
        Assert.Equal(("metadata/v1.metadata.json", 2, "u"), (path, metadata.FormatVersion, metadata.TableUuid));
        Assert.Contains("exists at t already", Assert.Throws<IcebergException>(() => PathTables.Create(fs, table, "t")).Message);
        // A table whose hint is gone, or named by a catalog, is a table still.
        File.Delete(Path.Combine(dir.Path, "metadata", "version-hint.text"));
        Assert.Throws<IcebergException>(() => PathTables.Create(fs, table, "t"));
        File.Move(Path.Combine(dir.Path, "metadata", "v1.metadata.json"), Path.Combine(dir.Path, "metadata", "00000-abc.metadata.json"));
        Assert.Throws<IcebergException>(() => PathTables.Create(fs, table, "t"));
    }

    [Fact]
    public async Task A_staged_table_is_made_by_its_first_commit_and_not_over_one_another_writer_made()
    {
        using var dir = new TempDirectory("iceberg-stage-");
        var fs = new LocalFileSystem(dir.Path);
        NewTableMetadata table = new("u", dir.Path, Table, 11, new PartitionSpec(0, []), new SortOrder(0, []), new Dictionary<string, string>(), 1);

        using PathTable staged = await PathTables.StageAsync(fs, table, "t", async: true, default);
        using PathTable racing = await PathTables.StageAsync(fs, table, "t", async: false, default);
        Assert.Equal((0, "u"), (staged.Version, staged.Metadata.TableUuid));
        Assert.False(Directory.Exists(Path.Combine(dir.Path, "metadata"))); // nothing written

        using var target = new PathTarget(fs, staged, dir.Path);
        Assert.True(target.Staged);
        await target.CommitCreateAsync(async: true);
        Assert.False(target.Staged);
        Assert.Equal("1", File.ReadAllText(Path.Combine(dir.Path, "metadata", "version-hint.text")));
        var (metadata, path) = MetadataFiles.Load(fs);
        Assert.Equal(("metadata/v1.metadata.json", "u", 0), (path, metadata.TableUuid, metadata.Snapshots.Count));
        await Assert.ThrowsAsync<InvalidOperationException>(() => target.CommitCreateAsync(async: false).AsTask());

        // Staged before the table was made, by another write: refused, the table made stays.
        using var late = new PathTarget(fs, racing, dir.Path);
        Assert.Contains("was created at", (await Assert.ThrowsAsync<IcebergException>(() => late.CommitCreateAsync(async: false).AsTask())).Message);
        Assert.Contains("exists at t already", (await Assert.ThrowsAsync<IcebergException>(() => PathTables.StageAsync(fs, table, "t", false, default).AsTask())).Message);
        Assert.Equal(["v1.metadata.json", "version-hint.text"], Directory.EnumerateFiles(Path.Combine(dir.Path, "metadata")).Select(Path.GetFileName).Order());
    }

    private static IcebergStruct Unnumbered(IcebergStruct s) => new([.. s.Fields.Select(f => f with { Id = 0, Type = Unnumbered(f.Type) })]);

    private static IcebergType Unnumbered(IcebergType t) => t switch
    {
        IcebergStruct s => Unnumbered(s),
        IcebergList l => new IcebergList(0, l.ElementRequired, Unnumbered(l.Element)),
        IcebergMap m => new IcebergMap(0, Unnumbered(m.Key), 0, m.ValueRequired, Unnumbered(m.Value)),
        _ => t,
    };

    private static IEnumerable<int> Ids(IcebergType t) => t switch
    {
        IcebergStruct s => s.Fields.SelectMany(f => (IEnumerable<int>)[f.Id, .. Ids(f.Type)]),
        IcebergList l => [l.ElementId, .. Ids(l.Element)],
        IcebergMap m => [m.KeyId, m.ValueId, .. Ids(m.Key), .. Ids(m.Value)],
        _ => [],
    };

    /// <summary>A struct's shape with its ids: <c>1:a{2:b} 3:l[4] 5:m&lt;6,7&gt;</c>.</summary>
    private static string Render(IcebergStruct s) => string.Join(" ", s.Fields.Select(f => $"{f.Id}:{f.Name}{Inner(f.Type)}"));

    private static string Inner(IcebergType t) => t switch
    {
        IcebergStruct s => "{" + string.Join(",", s.Fields.Select(f => $"{f.Id}:{f.Name}{Inner(f.Type)}")) + "}",
        IcebergList l => $"[{l.ElementId}{Inner(l.Element)}]",
        IcebergMap m => $"<{m.KeyId}{Inner(m.Key)},{m.ValueId}{Inner(m.Value)}>",
        _ => "",
    };
}
