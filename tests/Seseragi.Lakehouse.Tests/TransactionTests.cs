using System.Text;
using System.Text.Json;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Log;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Seseragi.Lakehouse.Tests;

public class TransactionTests
{
    private const string Schema =
        """{"type":"struct","fields":[{"name":"id","type":"long","nullable":true,"metadata":{}},{"name":"p","type":"string","nullable":true,"metadata":{}}]}""";

    private static readonly ProtocolAction s_protocol = new() { MinReaderVersion = 1, MinWriterVersion = 2 };

    private static MetadataAction Metadata(params (string Key, string Value)[] configuration) => new()
    {
        Id = "t1",
        SchemaString = Schema,
        PartitionColumns = ["p"],
        Configuration = configuration.ToDictionary(c => c.Key, c => c.Value),
        CreatedTime = 1,
    };

    private static AddAction Add(string path, string p = "x") => new()
    {
        Path = path,
        PartitionValues = new Dictionary<string, string?> { ["p"] = p },
        Size = 10,
        ModificationTime = 5,
        Stats = """{"numRecords":3}""",
    };

    [Fact]
    public void Actions_RoundTripThroughTheParser()
    {
        DeltaAction[] actions =
        [
            new ProtocolAction { MinReaderVersion = 3, MinWriterVersion = 7, ReaderFeatures = ["deletionVectors"], WriterFeatures = ["deletionVectors", "appendOnly"] },
            Metadata(("delta.appendOnly", "false")),
            new AddAction
            {
                Path = "p=a%20b/f.parquet", PartitionValues = new Dictionary<string, string?> { ["p"] = null }, Size = 7, ModificationTime = 8,
                DataChange = false, Stats = """{"numRecords":1}""", Tags = new Dictionary<string, string?> { ["k"] = "v" },
                DeletionVector = new DeletionVectorDescriptor { StorageType = "u", PathOrInlineDv = "ab^-aqEH.-t@S}K{vb[*k^", Offset = 1, SizeInBytes = 34, Cardinality = 2 },
                BaseRowId = 4, DefaultRowCommitVersion = 2,
            },
            new RemoveAction { Path = "old.parquet", DeletionTimestamp = 9, ExtendedFileMetadata = true, PartitionValues = new Dictionary<string, string?> { ["p"] = "x" }, Size = 3, Tags = new Dictionary<string, string?> { ["k"] = "v" } },
            new CdcAction { Path = "_change_data/c.parquet", PartitionValues = new Dictionary<string, string?> { ["p"] = "x" }, Size = 4 },
            new TxnAction { AppId = "app", Version = 12, LastUpdated = 13 },
            new DomainMetadataAction { Domain = "d", Configuration = "{}", Removed = false },
        ];

        byte[] written = ActionWriter.WriteCommit(actions);
        List<DeltaAction> read = ActionParser.ParseCommit(written);
        Assert.Equal(written, ActionWriter.WriteCommit(read));
        Assert.Equal(actions.Length, Encoding.UTF8.GetString(written).Split('\n').Length);

        var add = Assert.IsType<AddAction>(read[2]);
        Assert.Null(add.PartitionValues["p"]);
        Assert.Equal("p=a b/f.parquet", add.DecodedPath);
        Assert.Equal(2, add.DeletionVector!.Cardinality);
    }

    [Fact]
    public void CreateThenCommit_BuildsTheTable()
    {
        var fs = new MemoryFileSystem();
        Assert.Equal(0, Transaction.Create(fs, s_protocol, Metadata()).Add(Add("a.parquet")).Commit());

        Snapshot v0 = Snapshot.Load(fs);
        long v1 = Transaction.Start(fs, v0, "WRITE").Add(Add("b.parquet", "y")).WithParameter("mode", "Append").Commit();
        Assert.Equal(1, v1);

        Snapshot v1Snapshot = Snapshot.Load(fs);
        long v2 = Transaction.Start(fs, v1Snapshot, "DELETE")
            .Add(new RemoveAction { Path = "a.parquet", DeletionTimestamp = 1 })
            .Commit();

        Snapshot latest = Snapshot.Load(fs);
        Assert.Equal(v2, latest.Version);
        Assert.Equal(["b.parquet"], latest.Files.Select(f => f.Path));
        Assert.Equal("y", latest.Files[0].PartitionValues["p"]);

        // Every commit starts with its commitInfo, which records the operation and what it read.
        using JsonDocument info = CommitInfo(fs, 1);
        Assert.Equal("WRITE", info.RootElement.GetProperty("operation").GetString());
        Assert.Equal(0, info.RootElement.GetProperty("readVersion").GetInt64());
        Assert.True(info.RootElement.GetProperty("isBlindAppend").GetBoolean());
        Assert.Equal("Append", info.RootElement.GetProperty("operationParameters").GetProperty("mode").GetString());
        using JsonDocument deleteInfo = CommitInfo(fs, 2);
        Assert.False(deleteInfo.RootElement.GetProperty("isBlindAppend").GetBoolean());
    }

    [Fact]
    public void ConcurrentBlindAppends_AllCommit_OneVersionEach()
    {
        var fs = new MemoryFileSystem();
        Transaction.Create(fs, s_protocol, Metadata()).Commit();
        Snapshot read = Snapshot.Load(fs);

        var versions = new long[16];
        Parallel.For(0, versions.Length, i => versions[i] = Transaction.Start(fs, read, "WRITE").Add(Add($"f{i}.parquet")).Commit());

        Assert.Equal(Enumerable.Range(1, versions.Length).Select(v => (long)v), versions.Order());
        Snapshot latest = Snapshot.Load(fs);
        Assert.Equal(versions.Length, latest.Version);
        Assert.Equal(versions.Length, latest.Files.Count);
        // Every commit still says which version it read.
        using JsonDocument last = CommitInfo(fs, versions.Length);
        Assert.Equal(0, last.RootElement.GetProperty("readVersion").GetInt64());
    }

    [Fact]
    public void WithoutRetries_OnlyOneWriterOfAVersionWins()
    {
        var fs = new MemoryFileSystem();
        Transaction.Create(fs, s_protocol, Metadata()).Commit();
        Snapshot read = Snapshot.Load(fs);

        var wins = new bool[8];
        Parallel.For(0, wins.Length, i =>
        {
            try
            {
                Transaction.Start(fs, read, "WRITE").Add(Add($"f{i}.parquet")).Commit(maxRetries: 0);
                wins[i] = true;
            }
            catch (DeltaCommitConflictException e)
            {
                Assert.Equal(1, e.Version);
            }
        });
        Assert.Equal(1, wins.Count(w => w));
        Assert.Single(Snapshot.Load(fs).Files);

        // Creating a table where one exists is a conflict, never retried.
        Assert.Throws<DeltaCommitConflictException>(() => Transaction.Create(fs, s_protocol, Metadata()).Commit());
    }

    /// <summary>A table with files in partitions x and y; two transactions start from the same version.</summary>
    private static (MemoryFileSystem Fs, Snapshot Read) TwoPartitions()
    {
        var fs = new MemoryFileSystem();
        Transaction.Create(fs, s_protocol, Metadata()).Add(Add("x1.parquet", "x")).Add(Add("y1.parquet", "y")).Commit();
        return (fs, Snapshot.Load(fs));
    }

    private static Kaminari.Seseragi.Lakehouse.Skipping.Predicate InPartition(string p) =>
        Kaminari.Seseragi.Lakehouse.Skipping.Predicate.Eq("p", p);

    [Fact]
    public void ReadPartition_ConflictsOnlyWithDataAddedThere()
    {
        // The winner read the table (not a blind append) and added to y; this transaction read only x.
        var (fs, read) = TwoPartitions();
        Transaction.Start(fs, read, "MERGE").ReadPredicate(null).Add(Add("y2.parquet", "y")).Commit();
        long v = Transaction.Start(fs, read, "UPDATE").ReadPredicate(InPartition("x")).ReadFiles(read.Files.Where(f => f.Path == "x1.parquet"))
            .Add(new RemoveAction { Path = "x1.parquet" }).Add(Add("x2.parquet", "x")).Commit();
        Assert.Equal(2, v);

        // Now a winner adds to x, which this transaction read.
        (fs, read) = TwoPartitions();
        Transaction.Start(fs, read, "MERGE").ReadPredicate(null).Add(Add("x3.parquet", "x")).Commit();
        var e = Assert.Throws<DeltaCommitConflictException>(() =>
            Transaction.Start(fs, read, "UPDATE").ReadPredicate(InPartition("x")).Add(Add("x4.parquet", "x")).Commit());
        Assert.Equal(1, e.Version);
        Assert.Contains("x3.parquet", e.Reason);
    }

    [Fact]
    public void BlindAppends_ConflictOnlyUnderSerializable()
    {
        var (fs, read) = TwoPartitions();
        Transaction.Start(fs, read, "WRITE").Add(Add("x5.parquet", "x")).Commit(); // blind
        Transaction.Start(fs, read, "DELETE").ReadPredicate(InPartition("x")).Add(Add("x6.parquet", "x")).Commit();

        (fs, read) = TwoPartitions();
        Transaction.Start(fs, read, "WRITE").Add(Add("x5.parquet", "x")).Commit();
        var strict = Transaction.Start(fs, read, "DELETE").ReadPredicate(InPartition("x")).Add(Add("x6.parquet", "x"));
        strict.IsolationLevel = DeltaIsolationLevel.Serializable;
        Assert.Throws<DeltaCommitConflictException>(() => strict.Commit());
    }

    [Fact]
    public void RemovedFiles_ConflictWithReadersAndOtherRemovers()
    {
        var (fs, read) = TwoPartitions();
        AddAction x1 = read.Files.Single(f => f.Path == "x1.parquet");
        Transaction.Start(fs, read, "DELETE").ReadFiles([x1]).Add(new RemoveAction { Path = "x1.parquet" }).Commit();

        // Read the removed file: conflict, even when only reading.
        Assert.Contains("read", Assert.Throws<DeltaCommitConflictException>(() =>
            Transaction.Start(fs, read, "UPDATE").ReadFiles([x1]).Add(Add("x9.parquet", "x")).Commit()).Reason);
        // Remove it again: conflict.
        Assert.Contains("removes too", Assert.Throws<DeltaCommitConflictException>(() =>
            Transaction.Start(fs, read, "DELETE").Add(new RemoveAction { Path = "x1.parquet" }).Commit()).Reason);
        // A file nobody else touched may still be removed.
        Transaction.Start(fs, read, "DELETE").ReadFiles(read.Files.Where(f => f.Path == "y1.parquet"))
            .Add(new RemoveAction { Path = "y1.parquet" }).Commit();
    }

    [Fact]
    public void MetadataProtocolAppIdsAndDomains_Conflict()
    {
        var (fs, read) = TwoPartitions();
        Transaction.Start(fs, read, "SET TBLPROPERTIES").Add(Metadata(("k", "v"))).Commit();
        Assert.Contains("metadata", Assert.Throws<DeltaCommitConflictException>(() =>
            Transaction.Start(fs, read, "WRITE").Add(Add("z.parquet")).Commit()).Reason);

        (fs, read) = TwoPartitions();
        Transaction.Start(fs, read, "WRITE").Add(Add("z1.parquet")).Commit();
        Assert.Contains("protocol or metadata", Assert.Throws<DeltaCommitConflictException>(() =>
            Transaction.Start(fs, read, "SET TBLPROPERTIES").Add(Metadata(("k", "v"))).Commit()).Reason);

        (fs, read) = TwoPartitions();
        Transaction.Start(fs, read, "WRITE").Add(new TxnAction { AppId = "stream", Version = 5 }).Add(Add("z2.parquet")).Commit();
        Assert.Contains("stream", Assert.Throws<DeltaCommitConflictException>(() =>
            Transaction.Start(fs, read, "WRITE").Add(new TxnAction { AppId = "stream", Version = 5 }).Add(Add("z3.parquet")).Commit()).Reason);
        // Another application's progress is not a conflict.
        Transaction.Start(fs, read, "WRITE").Add(new TxnAction { AppId = "other", Version = 1 }).Add(Add("z4.parquet")).Commit();

        (fs, read) = TwoPartitions();
        Transaction.Start(fs, read, "CLUSTER").Add(new DomainMetadataAction { Domain = "d", Configuration = "{}" }).Commit();
        Assert.Throws<DeltaCommitConflictException>(() =>
            Transaction.Start(fs, read, "CLUSTER").Add(new DomainMetadataAction { Domain = "d", Configuration = "{\"x\":1}" }).Commit());
    }

    [Fact]
    public void AppendOnlyTables_RefuseRemoves()
    {
        var fs = new MemoryFileSystem();
        Transaction.Create(fs, s_protocol, Metadata(("delta.appendOnly", "true"))).Add(Add("a.parquet")).Commit();
        Snapshot read = Snapshot.Load(fs);

        Assert.Throws<DeltaProtocolException>(() =>
            Transaction.Start(fs, read, "DELETE").Add(new RemoveAction { Path = "a.parquet" }).Commit());
        // Rearranging files without changing data is allowed.
        Transaction.Start(fs, read, "OPTIMIZE").Add(new RemoveAction { Path = "a.parquet", DataChange = false })
            .Add(new AddAction { Path = "b.parquet", DataChange = false, PartitionValues = new Dictionary<string, string?> { ["p"] = "x" } }).Commit();
    }

    [Fact]
    public void InCommitTimestamps_AreWrittenFirst_AndStrictlyIncrease()
    {
        var fs = new MemoryFileSystem();
        var protocol = new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 7, WriterFeatures = ["inCommitTimestamp"] };
        var at = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        Transaction.Create(fs, protocol, Metadata(("delta.enableInCommitTimestamps", "true"))).Commit(at);

        // A clock that went backwards still gives a later timestamp.
        Snapshot v0 = Snapshot.Load(fs);
        Transaction.Start(fs, v0, "WRITE").Add(Add("a.parquet")).Commit(at.AddSeconds(-30));
        // A transaction moved past a concurrent commit takes its timestamp from that commit.
        Transaction.Start(fs, v0, "WRITE").Add(Add("b.parquet")).Commit(at.AddSeconds(-60));
        using JsonDocument third = CommitInfo(fs, 2);

        using JsonDocument first = CommitInfo(fs, 0);
        using JsonDocument second = CommitInfo(fs, 1);
        long t0 = first.RootElement.GetProperty("inCommitTimestamp").GetInt64();
        long t1 = second.RootElement.GetProperty("inCommitTimestamp").GetInt64();
        Assert.Equal(at.ToUnixTimeMilliseconds(), t0);
        Assert.Equal(t0 + 1, t1);
        Assert.Equal(t1 + 1, third.RootElement.GetProperty("inCommitTimestamp").GetInt64());

        // The reader's timeline sees them.
        var timeline = CommitTimeline.Load(fs);
        Assert.Equal(DateTimeOffset.FromUnixTimeMilliseconds(t1), timeline.TimestampOf(1));
    }

    [Theory]
    [InlineData("identityColumns", "delta.identity.start", null)]
    public void UnsupportedWriterFeatures_AreRefused(string feature, string? fieldKey, string? propertyKey)
    {
        string schema = fieldKey is null
            ? Schema
            : Schema.Replace("\"metadata\":{}", $"\"metadata\":{{\"{fieldKey}\":\"x\"}}");
        var metadata = new MetadataAction
        {
            Id = "t1", SchemaString = schema, PartitionColumns = ["p"],
            Configuration = propertyKey is null ? [] : new Dictionary<string, string> { [propertyKey] = "id > 0" },
        };
        var protocol = new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 7, WriterFeatures = [feature] };
        var fs = new MemoryFileSystem();

        Assert.Throws<DeltaProtocolException>(() => Transaction.Create(fs, protocol, metadata).Commit());
        Assert.Empty(fs.List("_delta_log"));

        // The same feature on an older writer version is implied, and refused alike when the table uses it.
        if (fieldKey is not null || propertyKey is not null)
        {
            var legacy = new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 6 };
            Assert.Throws<DeltaProtocolException>(() => Transaction.Create(fs, legacy, metadata).Commit());
        }
    }

    /// <summary>CHECK constraints and column invariants are enforced on the rows a write adds (Core binds them), so a
    /// table using them can be committed to, at writer version 7 and at the older versions that imply them.</summary>
    [Theory]
    [InlineData("invariants", "delta.invariants", null, 2)]
    [InlineData("checkConstraints", null, "delta.constraints.positive", 3)]
    public void ConstraintFeatures_AreWritable(string feature, string? fieldKey, string? propertyKey, int legacyVersion)
    {
        // The first field's metadata holds the invariant.
        const string empty = "\"metadata\":{}";
        int first = Schema.IndexOf(empty, StringComparison.Ordinal);
        string schema = fieldKey is null
            ? Schema
            : Schema[..first] + $"\"metadata\":{{\"{fieldKey}\":\"{{\\\"expression\\\": {{\\\"expression\\\": \\\"id > 0\\\"}}}}\"}}" + Schema[(first + empty.Length)..];
        var metadata = new MetadataAction
        {
            Id = "t1", SchemaString = schema, PartitionColumns = ["p"],
            Configuration = propertyKey is null ? [] : new Dictionary<string, string> { [propertyKey] = "id > 0" },
        };
        var fs = new MemoryFileSystem();
        Transaction.Create(fs, new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 7, WriterFeatures = [feature] }, metadata).Commit();
        var legacy = new MemoryFileSystem();
        Transaction.Create(legacy, new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = legacyVersion }, metadata).Commit();
        Assert.Equal([new DeltaConstraint(fieldKey is null ? "positive" : "EXPRESSION(('id > 0))", "id > 0")], Constraints.Of(Snapshot.Load(legacy).Metadata));
    }

    /// <summary>Generated columns are computed and checked on the rows a write adds (Core binds them), so a table with
    /// one can be committed to; its check is Spark's <c>Generated Column</c>.</summary>
    [Fact]
    public void GeneratedColumns_AreWritable()
    {
        const string empty = "\"metadata\":{}";
        int first = Schema.IndexOf(empty, StringComparison.Ordinal);
        var metadata = new MetadataAction
        {
            Id = "t1", PartitionColumns = ["p"],
            SchemaString = Schema[..first] + "\"metadata\":{\"delta.generationExpression\":\"id + 1\"}" + Schema[(first + empty.Length)..],
        };
        var fs = new MemoryFileSystem();
        Transaction.Create(fs, new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 4 }, metadata).Commit();
        var generated = Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType.Parse(Snapshot.Load(fs).Metadata.SchemaString).Fields[0];
        Assert.Equal([new DeltaConstraint("Generated Column", $"{generated.Name} <=> id + 1", $"`{generated.Name}` <=> (id + 1)")], Constraints.Of(Snapshot.Load(fs).Metadata));
    }

    /// <summary>Column defaults are given to the rows a write adds (Core binds them), so a table with the feature can be
    /// committed to.</summary>
    [Fact]
    public void ColumnDefaults_AreWritable()
    {
        const string empty = "\"metadata\":{}";
        int first = Schema.IndexOf(empty, StringComparison.Ordinal);
        var metadata = new MetadataAction
        {
            Id = "t1", PartitionColumns = ["p"],
            SchemaString = Schema[..first] + "\"metadata\":{\"CURRENT_DEFAULT\":\"42\"}" + Schema[(first + empty.Length)..],
        };
        var fs = new MemoryFileSystem();
        Transaction.Create(fs, new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 7, WriterFeatures = ["allowColumnDefaults"] }, metadata).Commit();
        var schema = Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType.Parse(Snapshot.Load(fs).Metadata.SchemaString);
        Assert.Equal([new DeltaColumnDefault(schema.Fields[0].Name, "42")], Constraints.ColumnDefaults(schema));
    }

    private static JsonDocument CommitInfo(MemoryFileSystem fs, long version)
    {
        string first = Encoding.UTF8.GetString(fs.ReadAll(LogFile.CommitPath(version))!).Split('\n')[0];
        using JsonDocument line = JsonDocument.Parse(first);
        return JsonDocument.Parse(line.RootElement.GetProperty("commitInfo").GetRawText());
    }
}
