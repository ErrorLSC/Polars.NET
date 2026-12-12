using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;

namespace Seseragi.Lakehouse.Tests;

public class SnapshotTests
{
    private const string DvA = "ab^-aqEH.-t@S}K{vb[*k^";
    private const string DvB = "zz^-aqEH.-t@S}K{vb[*k^";

    [Fact]
    public void CompactedCommits_ReplaceTheRunTheyCover_ButNeverTheLastCommit()
    {
        var fs = new MemoryFileSystem()
            .Commit(0, Lines.Protocol, Lines.Metadata(), Lines.Add("a"))
            .Commit(1, Lines.Add("b"))
            .Commit(2, Lines.Remove("a"), Lines.Add("c"))
            .Commit(3, Lines.Add("d"))
            .Commit(4, Lines.Add("e"))
            // Commits 1 to 3, reconciled.
            .Put("_delta_log/00000000000000000001.00000000000000000003.compacted.json",
                string.Join("\n", Lines.Add("b"), Lines.Remove("a"), Lines.Add("c"), Lines.Add("d")))
            // Shorter, so not chosen; and one reaching the latest commit, which is never used.
            .Put("_delta_log/00000000000000000001.00000000000000000002.compacted.json", string.Join("\n", Lines.Add("b"), Lines.Remove("a"), Lines.Add("c")))
            .Put("_delta_log/00000000000000000003.00000000000000000004.compacted.json", string.Join("\n", Lines.Add("d"), Lines.Add("e")));

        Snapshot latest = Snapshot.Load(fs);
        Assert.Equal(["b", "c", "d", "e"], latest.Files.Select(f => f.Path).Order());
        string[] commitsRead = [.. fs.Reads.Where(p => p.EndsWith(".json", StringComparison.Ordinal))];
        Assert.Equal(
            ["_delta_log/00000000000000000004.json", "_delta_log/00000000000000000001.00000000000000000003.compacted.json", "_delta_log/00000000000000000000.json"],
            commitsRead);

        // At version 3 the compaction would end at the version read, so the commits are read one by one.
        fs.Reads.Clear();
        Snapshot at3 = Snapshot.Load(fs, 3);
        Assert.Equal(["b", "c", "d"], at3.Files.Select(f => f.Path).Order());
        Assert.DoesNotContain(fs.Reads, p => p.Contains("00000000000000000003.compacted", StringComparison.Ordinal));
        Assert.Contains("_delta_log/00000000000000000003.json", fs.Reads);
    }

    [Fact]
    public void EmptyLog_IsNotATable()
    {
        Assert.Throws<DeltaTableNotFoundException>(() => Snapshot.Load(new MemoryFileSystem()));
        Assert.Throws<DeltaTableNotFoundException>(() => Snapshot.Load(new MemoryFileSystem().Put("_delta_log/readme.txt", "x")));
    }

    [Fact]
    public void Appends_AccumulateInLogOrder()
    {
        var fs = new MemoryFileSystem()
            .Commit(0, Lines.Protocol, Lines.Metadata(), Lines.Add("a.parquet"), Lines.Add("b.parquet"))
            .Commit(1, Lines.Add("c.parquet"));

        Snapshot snapshot = Snapshot.Load(fs);

        Assert.Equal(1, snapshot.Version);
        Assert.Equal(["a.parquet", "b.parquet", "c.parquet"], snapshot.Files.Select(f => f.Path));
        Assert.Equal(1, snapshot.Protocol.MinReaderVersion);
        Assert.Equal("t1", snapshot.Metadata.Id);
        Assert.Equal(["id", "p"], snapshot.Schema.Fields.Select(f => f.Name));
        Assert.Equal(DateTimeOffset.UnixEpoch.AddSeconds(1), snapshot.CommitFileTime);
    }

    [Fact]
    public void Remove_DropsTheFile_AndAReAddBringsItBack()
    {
        var fs = new MemoryFileSystem()
            .Commit(0, Lines.Protocol, Lines.Metadata(), Lines.Add("a.parquet"), Lines.Add("b.parquet"))
            .Commit(1, Lines.Remove("a.parquet"))
            .Commit(2, Lines.Add("a.parquet"));

        Assert.Equal(["b.parquet"], Snapshot.Load(fs, 1).Files.Select(f => f.Path));
        Assert.Equal(["b.parquet", "a.parquet"], Snapshot.Load(fs, 2).Files.Select(f => f.Path));
    }

    [Fact]
    public void DeletionVector_ReplacesTheFileUnderANewKey()
    {
        var fs = new MemoryFileSystem()
            .Commit(0, Lines.Protocol, Lines.Metadata(), Lines.Add("a.parquet"))
            .Commit(1, Lines.Remove("a.parquet"), Lines.Add("a.parquet", DvA))
            .Commit(2, Lines.Add("a.parquet", DvB), Lines.Remove("a.parquet", DvA));

        var v1 = Assert.Single(Snapshot.Load(fs, 1).Files);
        Assert.Equal($"u{DvA}@1", v1.DeletionVector!.UniqueId);

        var v2 = Assert.Single(Snapshot.Load(fs, 2).Files);
        Assert.Equal($"u{DvB}@1", v2.DeletionVector!.UniqueId);
        Assert.Equal(2, v2.DeletionVector.Cardinality);
    }

    [Fact]
    public void TimeTravel_ReadsAnOlderVersion_AndRejectsAMissingOne()
    {
        var fs = new MemoryFileSystem()
            .Commit(0, Lines.Protocol, Lines.Metadata(), Lines.Add("a.parquet"))
            .Commit(1, Lines.Add("b.parquet"));

        Assert.Equal(["a.parquet"], Snapshot.Load(fs, 0).Files.Select(f => f.Path));
        Assert.Contains("latest version is 1", Assert.Throws<DeltaException>(() => Snapshot.Load(fs, 2)).Message);
    }

    [Fact]
    public void NewestProtocolAndMetadataWin()
    {
        var fs = new MemoryFileSystem()
            .Commit(0, Lines.Protocol, Lines.Metadata())
            .Commit(1, """{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["deletionVectors"],"writerFeatures":["deletionVectors"]}}""",
                Lines.Metadata("\"p\"", "\"delta.enableDeletionVectors\":\"true\""));

        Snapshot snapshot = Snapshot.Load(fs);

        Assert.Equal(3, snapshot.Protocol.MinReaderVersion);
        Assert.Equal(["deletionVectors"], snapshot.Protocol.ReaderFeatures);
        Assert.Equal(["p"], snapshot.PartitionColumns);
        Assert.Equal("true", snapshot.Metadata.Configuration["delta.enableDeletionVectors"]);
        Assert.Empty(Snapshot.Load(fs, 0).PartitionColumns);
    }

    [Fact]
    public void Txn_And_DomainMetadata_KeepTheNewest_AndDropRemovedDomains()
    {
        var fs = new MemoryFileSystem()
            .Commit(0, Lines.Protocol, Lines.Metadata(),
                """{"txn":{"appId":"app","version":1}}""",
                """{"domainMetadata":{"domain":"d1","configuration":"old","removed":false}}""",
                """{"domainMetadata":{"domain":"d2","configuration":"x","removed":false}}""")
            .Commit(1,
                """{"txn":{"appId":"app","version":7,"lastUpdated":3}}""",
                """{"domainMetadata":{"domain":"d1","configuration":"new","removed":false}}""",
                """{"domainMetadata":{"domain":"d2","configuration":"x","removed":true}}""");

        Snapshot snapshot = Snapshot.Load(fs);

        Assert.Equal(7, snapshot.AppTransactions["app"].Version);
        Assert.Equal("new", snapshot.DomainMetadata["d1"].Configuration);
        Assert.False(snapshot.DomainMetadata.ContainsKey("d2"));
    }

    [Fact]
    public void UnknownActions_BlankLines_AndOtherLogFiles_AreIgnored()
    {
        var fs = new MemoryFileSystem()
            .Commit(0, Lines.Protocol, "", Lines.Metadata(), """{"futureAction":{"x":1}}""", Lines.Add("a.parquet"), "")
            .Put("_delta_log/00000000000000000000.crc", "{}")
            .Put("_delta_log/_last_checkpoint", "{}")
            .Put("_delta_log/.tmp/00000000000000000001.json", "garbage");

        Assert.Equal(["a.parquet"], Snapshot.Load(fs).Files.Select(f => f.Path));
    }

    [Fact]
    public void GapInTheLog_OrMissingStart_IsAnError()
    {
        var gap = new MemoryFileSystem()
            .Commit(0, Lines.Protocol, Lines.Metadata())
            .Commit(2, Lines.Add("a.parquet"));
        Assert.Contains("version 1 is missing", Assert.Throws<DeltaException>(() => Snapshot.Load(gap)).Message);

        var truncated = new MemoryFileSystem().Commit(5, Lines.Add("a.parquet"));
        Assert.Contains("checkpoint", Assert.Throws<DeltaException>(() => Snapshot.Load(truncated)).Message);
    }

    [Fact]
    public void MissingProtocolOrMetadata_IsAnError()
    {
        Assert.Throws<DeltaException>(() => Snapshot.Load(new MemoryFileSystem().Commit(0, Lines.Metadata())));
        Assert.Throws<DeltaException>(() => Snapshot.Load(new MemoryFileSystem().Commit(0, Lines.Protocol)));
    }

    [Theory]
    [InlineData("""{"protocol":{"minReaderVersion":4,"minWriterVersion":7}}""", "", "reader version 4")]
    // Variant columns are read (variantType); shredded variants are not.
    [InlineData("""{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["variantShredding-preview"],"writerFeatures":[]}}""", "", "variantShredding-preview")]
    [InlineData("""{"protocol":{"minReaderVersion":2,"minWriterVersion":5}}""", "\"delta.columnMapping.mode\":\"sideways\"", "Unknown column mapping mode")]
    [InlineData("""{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}""", "\"delta.columnMapping.mode\":\"name\"", "reader version is below 2")]
    public void UnsupportedTables_AreRefused(string protocol, string configuration, string expected)
    {
        var fs = new MemoryFileSystem().Commit(0, protocol, Lines.Metadata(configuration: configuration));

        Assert.Contains(expected, Assert.Throws<DeltaProtocolException>(() => Snapshot.Load(fs)).Message);
    }

    [Theory]
    [InlineData("""{"protocol":{"minReaderVersion":2,"minWriterVersion":5}}""", "")]
    [InlineData("""{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["columnMapping","deletionVectors","timestampNtz"],"writerFeatures":[]}}""", "\"delta.columnMapping.mode\":\"none\"")]
    public void SupportedProtocols_Load(string protocol, string configuration)
    {
        var fs = new MemoryFileSystem().Commit(0, protocol, Lines.Metadata(configuration: configuration));

        Assert.Equal(0, Snapshot.Load(fs).Version);
    }

    [Theory]
    [InlineData("id", ColumnMappingMode.Id)]
    [InlineData("name", ColumnMappingMode.Name)]
    [InlineData("none", ColumnMappingMode.None)]
    public void ColumnMapping_SampleTables_ExposePhysicalNames(string table, ColumnMappingMode mode)
    {
        var fs = new Kaminari.Seseragi.Lakehouse.Engine.LocalFileSystem(Path.Combine(AppContext.BaseDirectory, "TestData", "partition_cm", table));

        Snapshot snapshot = Snapshot.Load(fs);

        Assert.Equal(mode, snapshot.ColumnMappingMode);
        Assert.Equal(["category"], snapshot.PartitionColumns);
        StructField category = snapshot.Schema.Field("category")!;
        if (mode == ColumnMappingMode.None)
        {
            Assert.Equal("category", category.PhysicalName);
            Assert.Null(category.FieldId);
        }
        else
        {
            Assert.Equal("col-6dc68f07-711d-4f00-8bd6-1f5bc698e8ad", category.PhysicalName);
            Assert.Equal(2, category.FieldId);
        }
    }

    [Fact]
    public void ColumnMapping_PartitionValues_AreTranslatedToLogicalNames()
    {
        const string metadata = """{"metaData":{"id":"t","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{\"delta.columnMapping.id\":1,\"delta.columnMapping.physicalName\":\"col-a\"}},{\"name\":\"p\",\"type\":\"string\",\"nullable\":true,\"metadata\":{\"delta.columnMapping.id\":2,\"delta.columnMapping.physicalName\":\"col-b\"}}]}","partitionColumns":["p"],"configuration":{"delta.columnMapping.mode":"name"}}}""";
        var fs = new MemoryFileSystem().Commit(0,
            """{"protocol":{"minReaderVersion":2,"minWriterVersion":5}}""",
            metadata,
            """{"add":{"path":"col-b=x/f.parquet","partitionValues":{"col-b":"x"},"size":1,"modificationTime":1,"dataChange":true,"stats":"{\"numRecords\":2,\"minValues\":{\"col-a\":1},\"maxValues\":{\"col-a\":5},\"nullCount\":{\"col-a\":0}}"}}""");

        Snapshot snapshot = Snapshot.Load(fs);
        var file = Assert.Single(snapshot.Files);

        Assert.Equal("x", snapshot.PartitionValuesOf(file)["p"]);
        Assert.Empty(snapshot.FilesMatching(Kaminari.Seseragi.Lakehouse.Skipping.Predicate.Eq("p", "y")));
        Assert.Empty(snapshot.FilesMatching(Kaminari.Seseragi.Lakehouse.Skipping.Predicate.Gt("id", 5)));
        Assert.Single(snapshot.FilesMatching(Kaminari.Seseragi.Lakehouse.Skipping.Predicate.Eq("id", 5)));
    }

    [Fact]
    public void ColumnMapping_WithoutPhysicalNames_IsAnError()
    {
        var fs = new MemoryFileSystem().Commit(0,
            """{"protocol":{"minReaderVersion":2,"minWriterVersion":5}}""",
            Lines.Metadata(configuration: "\"delta.columnMapping.mode\":\"name\""));

        Assert.Contains("no physical name", Assert.Throws<DeltaException>(() => Snapshot.Load(fs)).Message);
    }

    [Fact]
    public void Refusals_name_the_commit_file_and_line_and_the_versions_left()
    {
        var fs = new MemoryFileSystem()
            .Put("_delta_log/00000000000000000000.json", string.Join("\n", Lines.Protocol, Lines.Metadata(), Lines.Add("a.parquet")))
            .Put("_delta_log/00000000000000000001.json", string.Join("\n", Lines.Add("b.parquet"), "{\"add\":{\"path\":"));
        Assert.StartsWith("_delta_log/00000000000000000001.json: Line 2: A log line is not valid JSON",
            Assert.Throws<DeltaException>(() => Snapshot.Load(fs)).Message);

        var cleaned = new MemoryFileSystem()
            .Put("_delta_log/00000000000000000000.json", string.Join("\n", Lines.Protocol, Lines.Metadata(), Lines.Add("a.parquet")))
            .Put("_delta_log/00000000000000000001.json", Lines.Add("b.parquet"))
            .Put("_delta_log/00000000000000000002.json", Lines.Add("c.parquet"));
        Checkpoints.Write(cleaned, Snapshot.Load(cleaned, 1));
        cleaned.Delete("_delta_log/00000000000000000000.json");
        string refusal = Assert.Throws<DeltaException>(() => Snapshot.Load(cleaned, 0)).Message;
        Assert.Contains("Version 0 cannot be read: the log starts at version 1", refusal);
        Assert.Contains("Versions from 1 on can be read.", refusal);
        Assert.Equal(2, Snapshot.Load(cleaned, 1).Files.Count);
    }
}
