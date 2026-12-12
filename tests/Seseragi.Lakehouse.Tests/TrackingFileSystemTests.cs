using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Seseragi.Lakehouse.Tests;

public class TrackingFileSystemTests
{
    private const string Schema = """{"type":"struct","fields":[{"name":"id","type":"long","nullable":true,"metadata":{}}]}""";

    private static MemoryFileSystem Table()
    {
        var fs = new MemoryFileSystem();
        Transaction.Create(fs, new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 2 }, new MetadataAction { Id = "t", SchemaString = Schema }).Commit();
        return fs;
    }

    [Fact]
    public void ARefusedCommit_DeletesTheFilesWritten()
    {
        MemoryFileSystem fs = Table();
        var tracking = new TrackingFileSystem(fs);
        Snapshot read = Snapshot.Load(fs);
        Assert.True(tracking.TryCreate("part-1.parquet", new byte[] { 1 }));
        // Another writer changes the metadata first: a conflict, so this commit certainly did not land.
        Transaction.Start(fs, read, "SET TBLPROPERTIES").SetMetadata(new MetadataAction { Id = "t", SchemaString = Schema, Description = "x" }).Commit();

        Assert.Throws<DeltaCommitConflictException>(() =>
            Transaction.Start(tracking, read, "WRITE").Add(new AddAction { Path = "part-1.parquet" }).Commit(maxRetries: 0));

        Assert.Equal(["part-1.parquet"], tracking.Rollback());
        Assert.Null(fs.ReadAll("part-1.parquet"));
    }

    [Fact]
    public void ALandedCommit_KeepsItsFiles_AndAFailureBeforeCommittingDoesNot()
    {
        MemoryFileSystem fs = Table();
        var committed = new TrackingFileSystem(fs);
        committed.TryCreate("kept.parquet", new byte[] { 1 });
        Transaction.Start(committed, Snapshot.Load(fs), "WRITE").Add(new AddAction { Path = "kept.parquet" }).Commit();
        Assert.Empty(committed.Rollback());
        Assert.NotNull(fs.ReadAll("kept.parquet"));

        var failed = new TrackingFileSystem(fs);
        failed.TryCreate("never.parquet", new byte[] { 1 });
        failed.TryCreate("deletion_vector_x.bin", new byte[] { 1 });
        Assert.Equal(["never.parquet", "deletion_vector_x.bin"], failed.Rollback());
        Assert.Null(fs.ReadAll("never.parquet"));
        Assert.NotNull(fs.ReadAll("kept.parquet"));
    }

    [Fact]
    public void ACommitWhoseFateIsUnknown_KeepsTheFiles()
    {
        MemoryFileSystem fs = Table();
        var tracking = new TrackingFileSystem(new FailingCommits(fs));
        tracking.TryCreate("maybe.parquet", new byte[] { 1 });

        Assert.Throws<IOException>(() =>
            Transaction.Start(tracking, Snapshot.Load(fs), "WRITE").Add(new AddAction { Path = "maybe.parquet" }).Commit());

        Assert.Empty(tracking.Rollback());
        Assert.NotNull(fs.ReadAll("maybe.parquet"));
    }

    [Fact]
    public async Task ACancelledRollback_ForgetsNoFile_AndCreatedIsACopy()
    {
        MemoryFileSystem fs = Table();
        using var cancel = new CancellationTokenSource();
        var tracking = new TrackingFileSystem(new CancelsAfterADelete(fs, cancel));
        tracking.TryCreate("a.parquet", "x"u8.ToArray());
        tracking.TryCreate("b.parquet", "x"u8.ToArray());
        IReadOnlyList<string> created = tracking.Created;

        // a is deleted, then the rollback is cancelled before b: b stays tracked.
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => tracking.RollbackAsync(async: true, cancel.Token).AsTask());
        tracking.Track("c.parquet");
        Assert.Equal(["a.parquet", "b.parquet"], created); // what it was when read, not the live list
        Assert.Equal(["b.parquet", "c.parquet"], tracking.Created);
        Assert.Null(fs.ReadAll("a.parquet"));
        Assert.Equal(["b.parquet"], tracking.Rollback()); // c never appeared
        Assert.Null(fs.ReadAll("b.parquet"));
        Assert.Empty(tracking.Created);
    }

    /// <summary>A store that cancels the token once it deleted a file (and honours it before deleting).</summary>
    private sealed class CancelsAfterADelete(MemoryFileSystem inner, CancellationTokenSource cancel) : ForwardingFileSystem(inner)
    {
        public override async ValueTask<bool> DeleteAsync(string path, bool async, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            bool deleted = await base.DeleteAsync(path, async, cancellationToken);
            await cancel.CancelAsync();
            return deleted;
        }
    }

    /// <summary>A store whose commit writes time out: the put may or may not have happened.</summary>
    private sealed class FailingCommits(MemoryFileSystem inner) : ForwardingFileSystem(inner)
    {
        public override ValueTask<bool> TryCreateAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken) =>
            path.StartsWith("_delta_log/", StringComparison.Ordinal)
                ? throw new IOException("timeout")
                : base.TryCreateAsync(path, content, async, cancellationToken);
    }
}
