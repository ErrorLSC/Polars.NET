using Seseragi.Lakehouse.Tests.Iceberg;

namespace Polars.CSharp.Tests;

/// <summary>
/// <see cref="Iceberg.Detail"/> on the corpus Spark wrote: each partition transform with the names Iceberg gives
/// (Spark's DDL in gen_read_corpus.py; Java 1.12's PartitionSpec.Builder names: the dotted source, then _bucket,
/// _trunc, _year, _month, _day, _hour), evolved specs, branches and tags; and the partition field factories.
/// </summary>
public class IcebergDetailTests
{
    private static IcebergTableDetail Detail(string name) => Iceberg.Detail(Path.Combine(IcebergCorpus.Root, "warehouse", "db", name));

    private static string[] Spec(IcebergTableDetail detail) => [.. detail.PartitionBy.Select(f => $"{f}={f.Name}")];

    [Theory]
    [InlineData("part_identity_v2", "identity(s)=s", "identity(dt)=dt")]
    [InlineData("part_bucket_v2", "bucket[4](id)=id_bucket", "bucket[3](l)=l_bucket", "bucket[5](s)=s_bucket", "bucket[2](dec)=dec_bucket",
        "bucket[3](dt)=dt_bucket", "bucket[2](ts)=ts_bucket", "bucket[2](bin)=bin_bucket")]
    [InlineData("part_truncate_v1", "truncate[10](id)=id_trunc", "truncate[1000](l)=l_trunc", "truncate[6](s)=s_trunc",
        "truncate[50](dec)=dec_trunc", "truncate[2](bin)=bin_trunc")]
    [InlineData("part_time_v2", "year(dt)=dt_year", "month(ts)=ts_month", "day(tsntz)=tsntz_day")]
    [InlineData("part_hours_v1", "hour(ts)=ts_hour")]
    // identity(cat) dropped: v2 removes the field. A field added by ALTER TABLE ADD PARTITION FIELD is named by Iceberg's
    // spec update (bucket: id_bucket_4), not by the builder CREATE TABLE uses (id_bucket).
    [InlineData("evolve_v2", "bucket[4](id)=id_bucket_4")]
    [InlineData("types_v2")]
    public void Partition_specs_are_the_ones_spark_made(string table, params string[] spec) =>
        Assert.Equal(spec, Spec(Detail(table)));

    [Fact]
    public void A_v1_table_keeps_a_dropped_partition_field_as_void_on_its_renamed_source()
    {
        IcebergPartitionField[] fields = [.. Detail("evolve_v1").PartitionBy];

        Assert.Equal([IcebergTransform.Void, IcebergTransform.Bucket], fields.Select(f => f.Transform));
        Assert.Equal("category", fields[0].Column); // cat was renamed category; the field follows the column's id
        Assert.Null(fields[0].Parameter);
        Assert.Equal(("id", 4, "id_bucket_4"), (fields[1].Column, fields[1].Parameter, fields[1].Name));
    }

    [Fact]
    public void The_detail_tells_the_tables_snapshots_references_and_totals()
    {
        IcebergTableDetail travel = Detail("travel_v2");

        Assert.Equal(("iceberg", 2), (travel.Format, travel.FormatVersion));
        Assert.Equal(["b1", "main"], travel.Branches);
        Assert.Equal(["t1"], travel.Tags);
        Assert.NotNull(travel.CurrentSnapshotId);
        Assert.True(travel.SnapshotCount >= 6); // two appends, an overwrite, two appends to main, two to the branch
        // The current metadata file, as a path a reader (or a catalog registering the table) can open.
        string metadata = Path.Combine(IcebergCorpus.Root, "warehouse", "db", "travel_v2", "metadata");
        string hint = File.ReadAllText(Path.Combine(metadata, "version-hint.text")).Trim();
        Assert.Equal(Path.Combine(metadata, $"v{hint}.metadata.json"), travel.MetadataLocation);
        Assert.Equal("/tmp/iceberg-corpus/warehouse/db/travel_v2", travel.Location); // as the metadata names it
        Assert.NotNull(travel.NumFiles);
        Assert.NotNull(travel.NumRecords);
        Assert.True(travel.SizeInBytes > 0);
        Assert.Empty(travel.PartitionBy);
    }

    [Fact]
    public void A_table_that_is_not_there_is_not_found() =>
        Assert.Throws<Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException>(() =>
            Iceberg.Detail(Path.Combine(IcebergCorpus.Root, "warehouse", "db", "missing")));

    [Fact]
    public void Partition_fields_are_named_as_iceberg_names_them_unless_named()
    {
        IcebergPartitionField[] fields =
        [
            IcebergPartitionField.Identity("s"), IcebergPartitionField.Bucket("id", 16), IcebergPartitionField.Truncate("st.name", 4),
            IcebergPartitionField.Year("dt"), IcebergPartitionField.Month("dt"), IcebergPartitionField.Day("ts"),
            IcebergPartitionField.Hour("ts"), IcebergPartitionField.Bucket("id", 2, name: "by_id"),
        ];

        Assert.Equal(
            ["identity(s)=s", "bucket[16](id)=id_bucket", "truncate[4](st.name)=st.name_trunc", "year(dt)=dt_year", "month(dt)=dt_month",
             "day(ts)=ts_day", "hour(ts)=ts_hour", "bucket[2](id)=by_id"],
            fields.Select(f => $"{f}={f.Name}"));
        Assert.Throws<ArgumentOutOfRangeException>(() => IcebergPartitionField.Bucket("id", 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => IcebergPartitionField.Truncate("s", -1));
        Assert.Throws<ArgumentException>(() => IcebergPartitionField.Identity(" "));
    }

    /// <summary>A table whose spec partitions by nested columns, with a void field and one of a transform no one knows.</summary>
    internal const string NestedMetadata = """
        {"format-version": 2, "table-uuid": "0b7c6a52-1d1e-4f6f-8c1d-6f1e2d3c4b5a", "location": "/wh/nested", "last-sequence-number": 0,
         "last-updated-ms": 1795000000000, "last-column-id": 5, "current-schema-id": 0,
         "schemas": [{"type": "struct", "schema-id": 0, "fields": [
           {"id": 1, "name": "id", "required": true, "type": "long"},
           {"id": 2, "name": "st", "required": false, "type": {"type": "struct", "fields": [
             {"id": 3, "name": "name", "required": false, "type": "string"},
             {"id": 4, "name": "inner", "required": false, "type": {"type": "struct", "fields": [{"id": 5, "name": "x", "required": false, "type": "int"}]}}]}}]}],
         "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": [
           {"source-id": 3, "field-id": 1000, "name": "st.name_trunc", "transform": "truncate[4]"},
           {"source-id": 5, "field-id": 1001, "name": "st.inner.x_bucket", "transform": "bucket[8]"},
           {"source-id": 1, "field-id": 1002, "name": "id_null", "transform": "void"},
           {"source-id": 1, "field-id": 1003, "name": "z", "transform": "zorder"}]}],
         "last-partition-id": 1003, "properties": {}, "current-snapshot-id": -1, "snapshots": []}
        """;

    [Fact]
    public void Nested_sources_are_dotted_and_void_and_unknown_transforms_are_told()
    {
        using var dir = new TempDirectory("iceberg-detail-");
        string table = dir.Path;
        Directory.CreateDirectory(Path.Combine(table, "metadata"));
        File.WriteAllText(Path.Combine(table, "metadata", "v1.metadata.json"), NestedMetadata);

        IcebergPartitionField[] fields = [.. Iceberg.Detail(table).PartitionBy];

        Assert.Equal(["truncate[4](st.name)=st.name_trunc", "bucket[8](st.inner.x)=st.inner.x_bucket", "void(id)=id_null", "unknown(id)=z"],
            fields.Select(f => $"{f}={f.Name}"));
        Assert.Equal([IcebergTransform.Truncate, IcebergTransform.Bucket, IcebergTransform.Void, IcebergTransform.Unknown], fields.Select(f => f.Transform));
    }
}
