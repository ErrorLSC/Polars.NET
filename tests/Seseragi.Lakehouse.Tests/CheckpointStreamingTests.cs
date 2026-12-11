using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Files.IO;

namespace Seseragi.Lakehouse.Tests;

/// <summary>Checkpoints go to the store as a stream: a failure on the way leaves no checkpoint and no hint.</summary>
public class CheckpointStreamingTests
{
    /// <summary>A store whose streamed files fail after some bytes (as a connection dropping mid-upload), counting aborts and bytes.</summary>
    private sealed class FailingStore(MemoryFileSystem inner, long failAfter) : ForwardingFileSystem(inner)
    {
        public int Aborts;
        public long Written;

        public override FileWriteStream OpenWrite(string path, bool createOnly) => new Failing(base.OpenWrite(path, createOnly), failAfter, this);

        private sealed class Failing(FileWriteStream inner, long failAfter, FailingStore owner) : FileWriteStream
        {
            private long _written;

            protected override void WriteCore(ReadOnlySpan<byte> buffer)
            {
                if (_written + buffer.Length > failAfter) throw new IOException("injected: the connection dropped");
                _written += buffer.Length;
                owner.Written += buffer.Length;
                inner.Write(buffer);
            }

            protected override bool CommitCore() => inner.Commit();

            protected override void Abort()
            {
                owner.Aborts++;
                inner.Dispose();
            }

            protected override void Release() => inner.Dispose();
        }
    }

    private static MetadataAction Metadata(params (string Key, string Value)[] configuration) => new()
    {
        Id = "t",
        SchemaString = """{"type":"struct","fields":[{"name":"id","type":"long","nullable":true,"metadata":{}}]}""",
        Configuration = configuration.ToDictionary(c => c.Key, c => c.Value),
    };

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AFailureMidCheckpoint_LeavesNoCheckpoint_NoHint_AndAbortsTheStream(bool v2)
    {
        var memory = new MemoryFileSystem();
        ProtocolAction protocol = v2
            ? new() { MinReaderVersion = 3, MinWriterVersion = 7, ReaderFeatures = ["v2Checkpoint"], WriterFeatures = ["v2Checkpoint"] }
            : new() { MinReaderVersion = 1, MinWriterVersion = 2 };
        Transaction transaction = Transaction.Create(memory, protocol, v2 ? Metadata((Checkpoints.PolicyKey, "v2")) : Metadata());
        for (int i = 0; i < 40_000; i++)
            transaction.Add(new AddAction { Path = $"part-{i:D6}.parquet", Size = i, Stats = $$$"""{"numRecords":{{{i}}},"minValues":{"id":{{{i}}}},"maxValues":{"id":{{{i}}}}}""" });
        transaction.Commit();
        Snapshot snapshot = Snapshot.Load(memory);
        string[] before = [.. memory.ListAll("").Select(e => e.Path)];

        var store = new FailingStore(memory, failAfter: 200_000); // well into the file, past the first batch
        var e = Assert.Throws<IOException>(() => Checkpoints.Write(store, snapshot));
        Assert.Contains("injected", e.Message);
        Assert.Equal(1, store.Aborts);
        Assert.Equal(before, memory.ListAll("").Select(f => f.Path)); // no checkpoint, no _last_checkpoint

        // The same write without the failure lands.
        string path = Checkpoints.Write(memory, snapshot);
        Assert.NotNull(memory.ReadAll(path));
        Assert.NotNull(memory.ReadAll("_delta_log/_last_checkpoint"));
    }

    [Fact]
    public void APartitionValueItsColumnCannotHold_IsNullInTheTypedValues_AndTheCheckpointIsWritten()
    {
        // The last add's partition value does not fit its byte column: its typed value is null (the map keeps the
        // text), as for any text that does not read as the column's type; it used to fail the checkpoint.
        var memory = new MemoryFileSystem();
        var metadata = new MetadataAction
        {
            Id = "t",
            SchemaString = """{"type":"struct","fields":[{"name":"id","type":"long","nullable":true,"metadata":{}},{"name":"p","type":"byte","nullable":true,"metadata":{}}]}""",
            PartitionColumns = ["p"],
        };
        Transaction transaction = Transaction.Create(memory, new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 2 }, metadata);
        for (int i = 0; i < 40_000; i++)
            transaction.Add(new AddAction { Path = $"p=1/part-{i:D6}.parquet", PartitionValues = new Dictionary<string, string?> { ["p"] = "1" }, Size = i, Stats = $$$"""{"numRecords":{{{i}}},"minValues":{"id":{{{i}}}},"maxValues":{"id":{{{i}}}}}""" });
        transaction.Add(new AddAction { Path = "p=1000/part-wide.parquet", PartitionValues = new Dictionary<string, string?> { ["p"] = "1000" }, Size = 1 });
        transaction.Commit();
        Snapshot snapshot = Snapshot.Load(memory);

        byte[] written = memory.ReadAll(Checkpoints.Write(memory, snapshot))!;
        List<string?> partitions = CheckpointRead.Column(written, "add", "partitionValues_parsed");
        Assert.Equal("{p:1}", partitions[2]);
        Assert.Equal("{}", partitions[^1]);
        Assert.Equal("1000", Snapshot.Load(memory).Files.Single(f => f.Path == "p=1000/part-wide.parquet").PartitionValues["p"]);
    }

    [Fact]
    public void Dates_and_timestamps_are_typed_as_Spark_types_them()
    {
        // Partition values as Spark's cast reads them (unpadded fields; a wall time's zone left out), statistics as its
        // JSON reader does (a wall time with a zone is none).
        var memory = new MemoryFileSystem();
        var metadata = new MetadataAction
        {
            Id = "t",
            SchemaString = """{"type":"struct","fields":[{"name":"ts","type":"timestamp_ntz","nullable":true,"metadata":{}},{"name":"d","type":"date","nullable":true,"metadata":{}},{"name":"w","type":"timestamp_ntz","nullable":true,"metadata":{}}]}""",
            PartitionColumns = ["d", "w"],
        };
        Transaction.Create(memory, new ProtocolAction { MinReaderVersion = 3, MinWriterVersion = 7, ReaderFeatures = ["timestampNtz"], WriterFeatures = ["timestampNtz"] }, metadata)
            .Add(new AddAction
            {
                Path = "a.parquet", Size = 1,
                PartitionValues = new Dictionary<string, string?> { ["d"] = "2024-1-5", ["w"] = "2024-01-01 08:00:00+08:00" },
                Stats = """{"numRecords":1,"minValues":{"ts":"2024-01-01T08:00:00.000+08:00"},"maxValues":{"ts":"2024-01-01T09:00:00.000"},"nullCount":{"ts":0}}""",
            })
            .Commit();

        byte[] written = memory.ReadAll(Checkpoints.Write(memory, Snapshot.Load(memory)))!;
        Assert.Equal("{d:19727d,w:1704096000000000us}", CheckpointRead.Column(written, "add", "partitionValues_parsed").Single(v => v is not null));
        string stats = CheckpointRead.Column(written, "add", "stats_parsed").Single(v => v is not null)!;
        Assert.Contains("maxValues:{ts:1704099600000000us}", stats);
        Assert.DoesNotContain("minValues:{ts:", stats);
    }
}
