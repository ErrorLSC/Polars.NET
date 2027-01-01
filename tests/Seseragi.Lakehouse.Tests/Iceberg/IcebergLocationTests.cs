using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Where new files go, against Iceberg's Java library (1.12 <c>LocationProviders</c>, asked for these very paths): the
/// data path, the object-storage hash and the namespace and name it adds outside the table, partitioned paths or not,
/// the metadata path, and the store root that holds them all.
/// </summary>
public sealed class IcebergLocationTests
{
    private static TableMetadata Table(string location, Dictionary<string, string> properties) => new()
    {
        FormatVersion = 2, Location = location, LastUpdatedMs = 0, LastColumnId = 0, Schemas = [], CurrentSchemaId = 0, Specs = [], DefaultSpecId = 0,
        Properties = properties,
    };

    private static TableLocations Of(params (string Key, string Value)[] properties) =>
        TableLocations.Of(Table("s3://b/db/t", properties.ToDictionary(p => p.Key, p => p.Value)));

    // (properties, unpartitioned file, the file in part "a b", x.parquet), as Java names them.
    public static TheoryData<string, string, string, string, string> JavaPaths => new()
    {
        { "", "s3://b/db/t/data/00000-0-abc-00001.parquet", "s3://b/db/t/data/part=a+b/00000-0-abc-00001.parquet", "s3://b/db/t/data/x.parquet", "s3://b/db/t" },
        { "write.data.path=s3://b/elsewhere", "s3://b/elsewhere/00000-0-abc-00001.parquet", "s3://b/elsewhere/part=a+b/00000-0-abc-00001.parquet",
            "s3://b/elsewhere/x.parquet", "s3://b" },
        { "write.object-storage.enabled=true", "s3://b/db/t/data/1101/0111/0011/00110010/00000-0-abc-00001.parquet",
            "s3://b/db/t/data/1011/0100/0010/00000011/part=a+b/00000-0-abc-00001.parquet", "s3://b/db/t/data/1110/1000/1010/11100100/x.parquet", "s3://b/db/t" },
        { "write.object-storage.enabled=true,write.object-storage.partitioned-paths=false", "s3://b/db/t/data/1101/0111/0011/00110010-00000-0-abc-00001.parquet",
            "s3://b/db/t/data/1101/0111/0011/00110010-00000-0-abc-00001.parquet", "s3://b/db/t/data/1110/1000/1010/11100100-x.parquet", "s3://b/db/t" },
        // Boolean.parseBoolean: what is not "true" is false.
        { "write.object-storage.enabled=TRUE,write.object-storage.partitioned-paths=no", "s3://b/db/t/data/1101/0111/0011/00110010-00000-0-abc-00001.parquet",
            "s3://b/db/t/data/1101/0111/0011/00110010-00000-0-abc-00001.parquet", "s3://b/db/t/data/1110/1000/1010/11100100-x.parquet", "s3://b/db/t" },
        { "write.object-storage.enabled= true", "s3://b/db/t/data/00000-0-abc-00001.parquet", "s3://b/db/t/data/part=a+b/00000-0-abc-00001.parquet",
            "s3://b/db/t/data/x.parquet", "s3://b/db/t" },
        { "write.object-storage.enabled=true,write.data.path=s3://b/elsewhere", "s3://b/elsewhere/1101/0111/0011/00110010/db/t/00000-0-abc-00001.parquet",
            "s3://b/elsewhere/1011/0100/0010/00000011/db/t/part=a+b/00000-0-abc-00001.parquet", "s3://b/elsewhere/1110/1000/1010/11100100/db/t/x.parquet", "s3://b" },
        { "write.object-storage.enabled=true,write.data.path=s3://b/db/t/inside", "s3://b/db/t/inside/1101/0111/0011/00110010/00000-0-abc-00001.parquet",
            "s3://b/db/t/inside/1011/0100/0010/00000011/part=a+b/00000-0-abc-00001.parquet", "s3://b/db/t/inside/1110/1000/1010/11100100/x.parquet", "s3://b/db/t" },
        { "write.object-storage.enabled=true,write.object-storage.partitioned-paths=false,write.data.path=s3://b/elsewhere",
            "s3://b/elsewhere/1101/0111/0011/00110010/db/t/00000-0-abc-00001.parquet", "s3://b/elsewhere/1101/0111/0011/00110010/db/t/00000-0-abc-00001.parquet",
            "s3://b/elsewhere/1110/1000/1010/11100100/db/t/x.parquet", "s3://b" },
        { "write.metadata.path=s3://b/meta", "s3://b/db/t/data/00000-0-abc-00001.parquet", "s3://b/db/t/data/part=a+b/00000-0-abc-00001.parquet",
            "s3://b/db/t/data/x.parquet", "s3://b" },
    };

    [Theory]
    [MemberData(nameof(JavaPaths))]
    public void New_files_go_where_Javas_location_providers_put_them(string properties, string unpartitioned, string partitioned, string other, string root)
    {
        TableLocations l = Of([.. properties.Split(',', StringSplitOptions.RemoveEmptyEntries).Select(p => (p[..p.IndexOf('=')], p[(p.IndexOf('=') + 1)..]))]);

        Assert.Equal((unpartitioned, partitioned, other), (l.DataFile(null, "00000-0-abc-00001.parquet"), l.DataFile("part=a+b", "00000-0-abc-00001.parquet"),
            l.DataFile(null, "x.parquet")));
        Assert.Equal(root, l.Root);
        Assert.Equal(l.DataFile(null, "x.parquet")[(root.Length + 1)..], l.Relative(l.DataFile(null, "x.parquet")));
    }

    [Fact]
    public void Metadata_files_go_under_the_metadata_path_and_places_elsewhere_are_refused()
    {
        Assert.Equal("s3://b/meta/snap-1.avro", Of(("write.metadata.path", "s3://b/meta/")).MetadataFile("snap-1.avro"));
        Assert.Equal("s3://b/db/t/metadata/m.avro", Of().MetadataFile("m.avro"));
        // Files in another bucket: no root, locations named by URL (a store routes them to their buckets).
        TableLocations spanning = Of(("write.data.path", "s3://other/x"));
        Assert.True(spanning.SpansBuckets);
        Assert.Equal(("", "s3://other/x/f.parquet", "s3://b/db/t/metadata/m.avro"),
            (spanning.Root, spanning.Relative(spanning.DataFile(null, "f.parquet")), spanning.Relative(spanning.MetadataFile("m.avro"))));
        Assert.Contains("not in a bucket", Assert.Throws<IcebergException>(() => spanning.Relative("/tmp/f")).Message);
        Assert.False(Of(("write.data.path", "s3://b/elsewhere")).SpansBuckets);
        Assert.Contains("cannot be mixed", Assert.Throws<IcebergException>(() => Of(("write.data.path", "/tmp/x"))).Message);
        Assert.Contains("set write.data.path instead", Assert.Throws<IcebergException>(() => Of(("write.object-storage.path", "s3://b/x"))).Message);
        Assert.Contains("lies outside", Assert.Throws<IcebergException>(() => Of().Relative("s3://b/other/f")).Message);
        // A local table's file: form and its plain path are one place.
        TableLocations local = TableLocations.Of(Table("file:/tmp/w/db/t", new() { ["write.data.path"] = "/tmp/w/x" }));
        Assert.Equal(("file:/tmp/w", "db/t/metadata/a.avro", "x/f.parquet"), (local.Root, local.Relative(local.MetadataFile("a.avro")), local.Relative(local.DataFile(null, "f.parquet"))));
    }
}
