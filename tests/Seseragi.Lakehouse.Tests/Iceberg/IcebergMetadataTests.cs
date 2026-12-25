using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Table metadata (format versions 1 to 3) as Spark 4.1 + Iceberg 1.12 and pyiceberg 0.12 write it: every metadata
/// file of the corpus read; the current file found from a table directory (version hint, highest vN, GZIP, catalog
/// names refused); schemas, types, defaults, partition specs (v1 field ids), snapshots, refs and logs.
/// </summary>
public sealed class IcebergMetadataTests
{
    public static TheoryData<string> Tables() => [.. IcebergCorpus.TableNames];

    private static TableMetadata Load(string table) => MetadataFiles.Load(IcebergCorpus.Storage(table), IcebergCorpus.MetadataFile(table)).Metadata;

    [Theory]
    [MemberData(nameof(Tables))]
    public void EveryTableReadsAtItsCurrentMetadata(string table)
    {
        TableMetadata m = Load(table);
        Assert.Equal(IcebergCorpus.Table(table).GetProperty("format_version").GetInt32(), m.FormatVersion);
        Assert.StartsWith("file:", m.Location.Contains(':') ? m.Location : "file:" + m.Location);
        Assert.EndsWith($"/{table}", m.Location);
        Assert.NotNull(m.CurrentSnapshot);
        Assert.Equal(m.CurrentSnapshotId, m.Refs["main"].SnapshotId);
        Assert.False(m.Refs["main"].IsTag);
        Assert.Contains(m.Schemas, s => s.SchemaId == m.CurrentSchemaId);
        Assert.Contains(m.Specs, s => s.SpecId == m.DefaultSpecId);
        Assert.All(m.Snapshots, s => Assert.True(s.ManifestList is not null || s.Manifests is not null));
        if (m.FormatVersion >= 2)
        {
            Assert.NotNull(m.TableUuid);
            Assert.Equal(m.Snapshots.Max(s => s.SequenceNumber), m.LastSequenceNumber);
        }
        if (m.FormatVersion == 3) Assert.NotNull(m.NextRowId);
        Assert.Equal(m.CurrentSnapshotId, m.SnapshotLog[^1].SnapshotId);
    }

    [Theory]
    [MemberData(nameof(Tables))]
    public void EveryMetadataFileOfEveryTableReads(string table)
    {
        IFileSystem storage = IcebergCorpus.Storage(table);
        string[] files = [.. storage.List("metadata").Select(f => "metadata/" + f.Path[(f.Path.LastIndexOf('/') + 1)..])
            .Where(f => f.EndsWith(".metadata.json", StringComparison.Ordinal))];
        Assert.NotEmpty(files);
        foreach (string file in files)
        {
            TableMetadata m = MetadataFiles.Load(storage, file).Metadata;
            Assert.True(m.FormatVersion is >= 1 and <= 3, file);
            // The metadata log names the files before it.
            Assert.All(m.MetadataLog, e => Assert.Contains(e.MetadataFile[(e.MetadataFile.LastIndexOf('/') + 1)..], string.Join(' ', files)));
        }
    }

    [Fact]
    public void ATableDirectoryFindsItsCurrentFile()
    {
        // Spark's Hadoop tables: the version hint, which names the highest version.
        (TableMetadata m, string path) = MetadataFiles.Load(IcebergCorpus.Storage("travel_v2"));
        Assert.StartsWith("metadata/", path);
        Assert.NotNull(MetadataFiles.Version(path["metadata/".Length..]));
        int hinted = int.Parse(File.ReadAllText(Path.Combine(IcebergCorpus.Root, "warehouse/db/travel_v2/metadata/version-hint.text")).Trim());
        Assert.Equal($"metadata/v{hinted}.metadata.json", path);
        Assert.Equal(7, m.Snapshots.Count);

        // GZIP-compressed files, told by their content.
        (TableMetadata gz, string gzPath) = MetadataFiles.Load(IcebergCorpus.Storage("gzipmeta_v2"));
        Assert.EndsWith(".gz.metadata.json", gzPath);
        Assert.Equal("gzip", gz.Properties["write.metadata.compression-codec"]);
    }

    [Fact]
    public void WithoutAHintTheHighestVersionIsCurrent()
    {
        using TempDirectory dir = CopyOfMetadata("evolve_v2");
        string copy = dir.Path;
        File.Delete(Path.Combine(copy, "metadata", "version-hint.text"));
        (TableMetadata m, string path) = MetadataFiles.Load(new LocalFileSystem(copy));
        string[] versions = [.. Directory.GetFiles(Path.Combine(copy, "metadata"), "v*.metadata.json")];
        Assert.Equal($"metadata/v{versions.Length}.metadata.json", path);
        Assert.Equal(MetadataFiles.Load(IcebergCorpus.Storage("evolve_v2")).Metadata.CurrentSnapshotId, m.CurrentSnapshotId);

        // A hint naming no file: the listing decides.
        File.WriteAllText(Path.Combine(copy, "metadata", "version-hint.text"), "99");
        Assert.Equal(path, MetadataFiles.Load(new LocalFileSystem(copy)).Path);
    }

    [Fact]
    public void CatalogNamedFilesAreNotGuessedAt()
    {
        // pyiceberg's SQL catalog names its files NNNNN-uuid.metadata.json and writes no hint.
        var error = Assert.Throws<IcebergException>(() => MetadataFiles.Load(IcebergCorpus.Storage("py_v2")));
        Assert.Contains("named by a catalog", error.Message);
        Assert.Contains("Give the metadata file's path", error.Message);
        // Given the file, it reads.
        Assert.Equal(2, MetadataFiles.Load(IcebergCorpus.Storage("py_v2"), IcebergCorpus.MetadataFile("py_v2")).Metadata.FormatVersion);
        // No metadata at all.
        DirectoryInfo empty = Directory.CreateTempSubdirectory("iceberg-none-");
        try
        {
            Assert.Throws<IcebergTableNotFoundException>(() => MetadataFiles.Load(new LocalFileSystem(empty.FullName)));
        }
        finally
        {
            empty.Delete(recursive: true);
        }
    }

    [Fact]
    public void VersionedNames()
    {
        Assert.Equal(3, MetadataFiles.Version("v3.metadata.json"));
        Assert.Equal(12, MetadataFiles.Version("v12.gz.metadata.json"));
        Assert.Equal(7, MetadataFiles.Version("v7.metadata.json.gz"));
        Assert.Null(MetadataFiles.Version("00003-5f305fd0-9436-436b-921d-686399609919.metadata.json"));
        Assert.Null(MetadataFiles.Version("v.metadata.json"));
        Assert.Null(MetadataFiles.Version("v3.metadata.json.bak"));
        Assert.Null(MetadataFiles.Version("version-hint.text"));
    }

    // ------------------------------------------------------------------ what the metadata holds

    [Fact]
    public void TypesOfEveryKindAreRead()
    {
        IcebergSchema schema = Load("types_v2").CurrentSchema;
        string[] expected =
        [
            "1: id: optional int", "2: b: optional boolean", "3: i: optional int", "4: l: optional long", "5: f: optional float",
            "6: d: optional double", "7: dec9: optional decimal(9, 2)", "8: dec18: optional decimal(18, 4)", "9: dec38: optional decimal(38, 10)",
            "10: dt: optional date", "11: ts: optional timestamptz", "12: tsntz: optional timestamp", "13: s: optional string", "14: bin: optional binary",
        ];
        Assert.Equal(expected, schema.Fields.Take(14).Select(f => f.ToString()));
        var st = Assert.IsType<IcebergStruct>(schema.Fields[14].Type);
        Assert.Equal("y", st.Fields[1].Name);
        Assert.IsType<IcebergStruct>(st.Fields[1].Type);
        var arr = Assert.IsType<IcebergList>(schema.Fields[15].Type);
        Assert.False(arr.ElementRequired);
        Assert.Equal(IcebergPrimitive.Int, arr.Element);
        var m = Assert.IsType<IcebergMap>(schema.Fields[17].Type);
        Assert.Equal(IcebergPrimitive.String, m.Key);
        Assert.Equal(m.KeyId, schema.FindField(m.KeyId)!.Id);
        Assert.Equal("value", schema.FindField(m.ValueId)!.Name);

        IcebergSchema java = Load("jtypes_v3").CurrentSchema;
        Assert.Equal(["1: id: required int", "2: u: optional uuid", "3: fx: optional fixed[5]", "4: t: optional time"], java.Fields.Select(f => f.ToString()));
    }

    [Theory]
    [InlineData("decimal( 38 ,10 )", "Decimal", 38, 10, 0)]
    [InlineData("fixed[ 16 ]", "Fixed", 0, 0, 16)]
    [InlineData("timestamptz_ns", "TimestampTzNs", 0, 0, 0)]
    [InlineData("unknown", "Unknown", 0, 0, 0)]
    [InlineData("variant", "Variant", 0, 0, 0)]
    public void PrimitiveNamesAllowSpacesAroundParameters(string text, string kind, int precision, int scale, int length)
    {
        IcebergPrimitive p = MetadataParser.Primitive(text, "x");
        Assert.Equal((Enum.Parse<PrimitiveKind>(kind), precision, scale, length), (p.Kind, p.Precision, p.Scale, p.Length));
    }

    [Fact]
    public void GeospatialAndUnknownTypes()
    {
        Assert.Equal(new IcebergPrimitive(PrimitiveKind.Geometry, Crs: "srid:4326"), MetadataParser.Primitive("geometry(srid:4326)", "x"));
        Assert.Equal(new IcebergPrimitive(PrimitiveKind.Geography, Crs: "srid:4326", Algorithm: "spherical"), MetadataParser.Primitive("geography(srid:4326, spherical)", "x"));
        Assert.Equal(new IcebergPrimitive(PrimitiveKind.Geography), MetadataParser.Primitive("geography", "x"));
        Assert.Contains("x is 'decimal(9)', which is no Iceberg type", Assert.Throws<FormatException>(() => MetadataParser.Primitive("decimal(9)", "x")).Message);
        Assert.Throws<FormatException>(() => MetadataParser.Primitive("int128", "x"));
    }

    [Fact]
    public void TransformsAreReadAndUnknownOnesKept()
    {
        Assert.Equal(new Transform(TransformKind.Bucket, 16, "bucket[16]"), MetadataParser.ParseTransform("bucket[16]"));
        Assert.Equal(new Transform(TransformKind.Truncate, 4, "truncate[ 4 ]"), MetadataParser.ParseTransform("truncate[ 4 ]"));
        Assert.Equal(TransformKind.Unknown, MetadataParser.ParseTransform("zorder").Kind);
        Assert.Equal(TransformKind.Unknown, MetadataParser.ParseTransform("bucket[0]").Kind);
        Assert.Equal(TransformKind.Void, MetadataParser.ParseTransform("void").Kind);
    }

    [Fact]
    public void PartitionSpecsOfEveryTransform()
    {
        PartitionSpec bucket = Load("part_bucket_v2").Specs.Single();
        Assert.Equal(["bucket[4]", "bucket[3]", "bucket[5]", "bucket[2]", "bucket[3]", "bucket[2]", "bucket[2]"], bucket.Fields.Select(f => f.Transform.Text));
        Assert.Equal([1000, 1001, 1002, 1003, 1004, 1005, 1006], bucket.Fields.Select(f => f.FieldId));
        PartitionSpec time = Load("part_time_v1").Specs.Single();
        Assert.Equal([TransformKind.Year, TransformKind.Month, TransformKind.Day], time.Fields.Select(f => f.Transform.Kind));
        Assert.Equal([1000, 1001, 1002], time.Fields.Select(f => f.FieldId));
        Assert.False(time.IsUnpartitioned);
        Assert.True(Load("types_v1").Specs.Single().IsUnpartitioned);
    }

    [Fact]
    public void EvolvedSchemasAndSpecsAreAllKept()
    {
        TableMetadata v2 = Load("evolve_v2");
        Assert.True(v2.Schemas.Count >= 6);
        IcebergSchema first = v2.Schema(0), current = v2.CurrentSchema;
        Assert.Equal("cat", first.FindField(2)!.Name);
        Assert.Equal("category", current.FindField(2)!.Name);
        Assert.Equal(IcebergPrimitive.Int, first.FindField(1)!.Type);
        Assert.Equal(IcebergPrimitive.Long, current.FindField(1)!.Type);
        Assert.Equal(new IcebergPrimitive(PrimitiveKind.Decimal, 18, 2), current.FindField(4)!.Type);
        // 'gone' dropped and added again: a new id under the old name.
        int oldGone = first.Fields.Single(f => f.Name == "gone").Id, newGone = current.Fields.Single(f => f.Name == "gone").Id;
        Assert.NotEqual(oldGone, newGone);
        Assert.Null(current.FindField(oldGone));
        Assert.Equal("added", current.Fields[0].Name);
        Assert.Equal(4, v2.Specs.Count);
        Assert.Equal(["bucket[4]"], v2.Spec(v2.DefaultSpecId).Fields.Select(f => f.Transform.Text));

        // v1 keeps dropped partition fields as void.
        TableMetadata v1 = Load("evolve_v1");
        Assert.Contains(v1.Spec(v1.DefaultSpecId).Fields, f => f.Transform.Kind == TransformKind.Void);
    }

    [Fact]
    public void BranchesTagsAndTheSnapshotLog()
    {
        TableMetadata m = Load("travel_v2");
        Assert.False(m.Refs["b1"].IsTag);
        Assert.True(m.Refs["t1"].IsTag);
        Assert.Equal(m.Refs["t1"].SnapshotId, m.FindSnapshot(m.Refs["b1"].SnapshotId)!.ParentSnapshotId is long parent
            ? m.FindSnapshot(parent)!.ParentSnapshotId ?? parent : 0);
        Assert.Equal(["append", "append", "append", "delete", "overwrite", "append", "append"], m.Snapshots.Select(s => s.Operation));
        // The snapshot log follows main only: the branch's two snapshots are not on it.
        Assert.Equal(5, m.SnapshotLog.Count);
        Assert.DoesNotContain(m.SnapshotLog, e => e.SnapshotId == m.Refs["b1"].SnapshotId);
    }

    [Fact]
    public void DefaultsAreKeptAsTheirJson()
    {
        IcebergSchema schema = Load("defaults_v3").CurrentSchema;
        IcebergField n = schema.Fields.Single(f => f.Name == "n"), s = schema.Fields.Single(f => f.Name == "s");
        Assert.Equal(("42", "42"), (n.InitialDefault, n.WriteDefault));
        Assert.Equal("\"dflt\"", s.InitialDefault);
        var st = Assert.IsType<IcebergStruct>(schema.Fields.Single(f => f.Name == "st").Type);
        Assert.Equal("7", st.Fields.Single(f => f.Name == "b").InitialDefault);
        Assert.Null(st.Fields.Single(f => f.Name == "a").InitialDefault);
    }

    [Fact]
    public void FormatVersionsAboveThreeAreRefused()
    {
        string json = File.ReadAllText(Path.Combine(IcebergCorpus.Root, "warehouse/db/types_v3/metadata/v2.metadata.json"))
            .Replace("\"format-version\":3", "\"format-version\":4");
        Assert.Contains("\"format-version\":4", json);
        var error = Assert.Throws<IcebergException>(() => MetadataParser.Parse(System.Text.Encoding.UTF8.GetBytes(json)));
        Assert.Contains("format version 4; this kernel reads versions 1 to 3", error.Message);
        Assert.Contains("has no 'location'",
            Assert.Throws<IcebergException>(() => MetadataParser.Parse("""{"format-version": 2, "last-updated-ms": 1, "last-column-id": 1, "schemas": [], "current-schema-id": 0}"""u8)).Message);
    }

    /// <summary>A copy of a table's metadata directory (the data and manifests stay where the metadata points).</summary>
    private static TempDirectory CopyOfMetadata(string table)
    {
        var copy = new TempDirectory("iceberg-meta-");
        Directory.CreateDirectory(Path.Combine(copy.Path, "metadata"));
        foreach (string f in Directory.GetFiles(Path.Combine(IcebergCorpus.Root, "warehouse", "db", table, "metadata")))
            File.Copy(f, Path.Combine(copy.Path, "metadata", Path.GetFileName(f)));
        return copy;
    }
}
