using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Seseragi.Lakehouse.Tests;

public class VacuumTests
{
    private static readonly DateTimeOffset Now = DateTimeOffset.UtcNow;
    private static long DaysAgo(double days) => Now.AddDays(-days).ToUnixTimeMilliseconds();

    /// <summary>
    /// a.parquet removed 10 days ago, b.parquet removed a day ago, c.parquet live; plus files no commit references.
    /// Every data file was written long ago, except recent-orphan.parquet.
    /// </summary>
    private static (MemoryFileSystem Fs, Snapshot Latest) Table()
    {
        var fs = new MemoryFileSystem();
        var metadata = new MetadataAction { Id = "t", SchemaString = """{"type":"struct","fields":[{"name":"id","type":"long","nullable":true,"metadata":{}}]}""" };
        Transaction.Create(fs, new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 2 }, metadata).Commit();
        Transaction.Start(fs, Snapshot.Load(fs), "WRITE").Add(new AddAction { Path = "a.parquet", Size = 10 }).Add(new AddAction { Path = "b.parquet", Size = 20 }).Commit();
        Transaction.Start(fs, Snapshot.Load(fs), "DELETE")
            .Add(new RemoveAction { Path = "a.parquet", DeletionTimestamp = DaysAgo(10), ExtendedFileMetadata = true, Size = 10 })
            .Add(new AddAction { Path = "c.parquet", Size = 30 }).Commit();
        Transaction.Start(fs, Snapshot.Load(fs), "DELETE")
            .Add(new RemoveAction { Path = "b.parquet", DeletionTimestamp = DaysAgo(1), ExtendedFileMetadata = true, Size = 20 }).Commit();
        // A lite vacuum goes by the time of the commits: each was made when it removed its file.
        CommittedAt(fs, 20, 20, 10, 1);

        string[] paths = [
                     "a.parquet", "b.parquet", "c.parquet", "orphan.parquet", "region=east/old.parquet", "_change_data/cdc-1.parquet",
                     ".hidden/x.parquet", "_SUCCESS", "_staging/y.parquet", "region=east/.part.crc",
                 ];
        foreach (string path in paths)
            fs.PutBytes(path, [1, 2, 3]);
        fs.Put("recent-orphan.parquet", "x", Now);
        return (fs, Snapshot.Load(fs));
    }

    /// <summary>Sets the times of the commits from version 0 on, in days before now.</summary>
    private static void CommittedAt(MemoryFileSystem fs, params double[] daysAgo)
    {
        for (int version = 0; version < daysAgo.Length; version++)
            fs.Touch($"_delta_log/{version:D20}.json", Now.AddDays(-daysAgo[version]));
    }

    private static string LastVacuumInfo(MemoryFileSystem fs) => System.Text.Encoding.UTF8.GetString(fs.ReadAll("_delta_log/_last_vacuum_info")!);

    private static string[] Data(MemoryFileSystem fs) => [.. fs.ListAll("").Select(f => f.Path).Where(p => !p.StartsWith("_delta_log/", StringComparison.Ordinal))];

    [Fact]
    public void Lite_DeletesOnlyFilesRemovedLongerAgoThanTheRetention()
    {
        var (fs, latest) = Table();
        VacuumResult result = Vacuum.Run(fs, latest, mode: VacuumMode.Lite, now: Now);

        Assert.Equal(["a.parquet"], result.Files);
        Assert.Equal(10, result.Bytes);
        Assert.DoesNotContain("a.parquet", Data(fs));
        Assert.Contains("b.parquet", Data(fs));
        Assert.Contains("orphan.parquet", Data(fs));

        // The vacuum is in the history: a start and an end commit, without actions.
        Snapshot after = Snapshot.Load(fs);
        Assert.Equal(latest.Version + 2, after.Version);
        string end = System.Text.Encoding.UTF8.GetString(fs.ReadAll($"_delta_log/{after.Version:D20}.json")!);
        Assert.Contains("\"operation\":\"VACUUM END\"", end);
        Assert.Contains("\"numDeletedFiles\":\"1\"", end);
        Assert.Equal(latest.Files.Select(f => f.Path), after.Files.Select(f => f.Path));

        // As Spark, it records the last commit before the retention it read, and starts after it next time: nothing left.
        Assert.Equal("""{"latestCommitVersionOutsideOfRetentionWindow":2}""", LastVacuumInfo(fs));
        Assert.Empty(Vacuum.Run(fs, after, mode: VacuumMode.Lite, now: Now).Files);
        Assert.Equal(after.Version, Snapshot.Load(fs).Version);
    }

    /// <summary>The files are gone by then: that it ended is told of the table as another writer has altered it meanwhile.</summary>
    [Fact]
    public void ATableAlteredWhileFilesAreDeleted_IsNoConflict()
    {
        var (fs, latest) = Table();
        VacuumResult result = Vacuum.Run(new AlteredAtDelete(fs), latest, now: Now);
        Assert.Contains("a.parquet", result.Files);
        List<HistoryEntry> history = History.Read(fs);
        Assert.Equal(["VACUUM END", "SET TBLPROPERTIES", "VACUUM START"], history.Take(3).Select(static h => h.CommitInfo!.Operation));
    }

    private sealed class AlteredAtDelete(IWritableFileSystem inner) : ForwardingFileSystem(inner)
    {
        private bool _isDone;

        public override ValueTask<bool> DeleteAsync(string path, bool async, CancellationToken cancellationToken)
        {
            if (!_isDone) AlterTable.SetProperties(Inner, Snapshot.Load(Inner), new Dictionary<string, string> { ["my.owner"] = "me" });
            _isDone = true;
            return base.DeleteAsync(path, async, cancellationToken);
        }
    }

    [Fact]
    public void Lite_DeletesFilesWhoseRemovesACheckpointDropped()
    {
        // A checkpoint keeps only unexpired removes: the files of the others are known from the commits alone.
        var (fs, latest) = Table();
        Checkpoints.Write(fs, latest, Now);
        Snapshot fromCheckpoint = Snapshot.Load(fs);
        Assert.DoesNotContain(fromCheckpoint.Tombstones, r => r.Path == "a.parquet");

        Assert.Equal(["a.parquet"], Vacuum.Run(fs, fromCheckpoint, mode: VacuumMode.Lite, now: Now).Files);
    }

    [Fact]
    public void Lite_IsRefused_WhenCommitsSinceTheLastVacuumAreGone_AsSparkRefusesIt()
    {
        var (fs, latest) = Table();
        Checkpoints.Write(fs, latest, Now);
        fs.Delete("_delta_log/00000000000000000000.json");
        fs.Delete("_delta_log/00000000000000000001.json");
        Snapshot cleaned = Snapshot.Load(fs);

        Assert.Contains("Please run VACUUM FULL", Assert.Throws<DeltaException>(() => Vacuum.Run(fs, cleaned, mode: VacuumMode.Lite, now: Now)).Message);

        // A full vacuum records no commit; one that read the log up to a version still in it lets a lite one go on.
        Vacuum.Run(fs, cleaned, mode: VacuumMode.Full, now: Now);
        Assert.Equal("{}", LastVacuumInfo(fs));
        Assert.Throws<DeltaException>(() => Vacuum.Run(fs, Snapshot.Load(fs), mode: VacuumMode.Lite, now: Now));
        fs.Put("_delta_log/_last_vacuum_info", """{"latestCommitVersionOutsideOfRetentionWindow":2}""");
        Assert.Empty(Vacuum.Run(fs, Snapshot.Load(fs), mode: VacuumMode.Lite, now: Now).Files); // a.parquet went with the full vacuum
        Assert.Equal("""{"latestCommitVersionOutsideOfRetentionWindow":2}""", LastVacuumInfo(fs));
    }

    [Fact]
    public void Full_AlsoDeletesFilesNoCommitReferences_ButNotHiddenOrRecentOnes()
    {
        var (fs, latest) = Table();
        VacuumResult result = Vacuum.Run(fs, latest, mode: VacuumMode.Full, now: Now);

        Assert.Equal(["_change_data/cdc-1.parquet", "a.parquet", "orphan.parquet", "region=east/old.parquet"], result.Files);
        Assert.Equal(
            [".hidden/x.parquet", "_SUCCESS", "_staging/y.parquet", "b.parquet", "c.parquet", "recent-orphan.parquet", "region=east/.part.crc"],
            Data(fs));
    }

    [Fact]
    public void DryRun_DeletesNothing_AndShortRetentionsNeedTheCheckOff()
    {
        var (fs, latest) = Table();
        VacuumResult dry = Vacuum.Run(fs, latest, dryRun: true, mode: VacuumMode.Full, now: Now);
        Assert.True(dry.DryRun);
        Assert.Equal(4, dry.Files.Count);
        Assert.Contains("a.parquet", Data(fs));
        Assert.Equal(latest.Version, Snapshot.Load(fs).Version);

        Assert.Contains("shorter than the table's", Assert.Throws<DeltaException>(() => Vacuum.Run(fs, latest, TimeSpan.FromHours(1), mode: VacuumMode.Lite, now: Now)).Message);
        VacuumResult forced = Vacuum.Run(fs, latest, TimeSpan.FromHours(1), enforceRetention: false, mode: VacuumMode.Lite, now: Now);
        Assert.Equal(["a.parquet", "b.parquet"], forced.Files);
    }

    [Fact]
    public void DeletionVectorFiles_GoWithTheirExpiredRemoves_AndStayWhileReferenced()
    {
        var fs = new MemoryFileSystem();
        var metadata = new MetadataAction { Id = "t", SchemaString = """{"type":"struct","fields":[{"name":"id","type":"long","nullable":true,"metadata":{}}]}""" };
        var protocol = new ProtocolAction { MinReaderVersion = 3, MinWriterVersion = 7, ReaderFeatures = [TableFeatures.DeletionVectors], WriterFeatures = [TableFeatures.DeletionVectors] };
        Transaction.Create(fs, protocol, metadata).Commit();
        fs.PutBytes("f.parquet", [1]);
        using DeletionVector one = DeletionVector.FromRows([1]), two = DeletionVector.FromRows([1, 2]);
        DeletionVectorDescriptor first = Assert.Single(DeletionVector.WriteFile(fs, [one]));
        DeletionVectorDescriptor second = Assert.Single(DeletionVector.WriteFile(fs, [two]));
        Transaction.Start(fs, Snapshot.Load(fs), "WRITE").Add(new AddAction { Path = "f.parquet", DeletionVector = first }).Commit();
        Transaction.Start(fs, Snapshot.Load(fs), "DELETE")
            .Add(new RemoveAction { Path = "f.parquet", DeletionVector = first, DeletionTimestamp = DaysAgo(30) })
            .Add(new AddAction { Path = "f.parquet", DeletionVector = second }).Commit();
        CommittedAt(fs, 31, 31, 30);

        VacuumResult result = Vacuum.Run(fs, Snapshot.Load(fs), mode: VacuumMode.Lite, now: Now);

        Assert.Equal([first.FilePath()], result.Files);
        Assert.NotNull(fs.ReadAll(second.FilePath()));
        Assert.NotNull(fs.ReadAll("f.parquet"));
    }

    [Theory]
    [InlineData("_delta_log/00000000000000000000.json", "", false, true)]
    [InlineData("_change_data/cdc.parquet", "", false, false)]
    [InlineData("x/_change_data/cdc.parquet", "", false, false)]
    [InlineData("_delta_index/x.parquet", "", false, false)]
    [InlineData("_col=1/f.parquet", "_col", false, false)]
    [InlineData("_col=1/f.parquet", "", false, true)]
    [InlineData("_other=1/f.parquet", "_col", false, true)]
    [InlineData("region=east/_tmp/f.parquet", "region", false, true)]
    [InlineData("region=east/.f.crc", "region", false, true)]
    [InlineData("deletion_vector_x.bin", "", false, false)]
    [InlineData("metadata/00001-x.metadata.json", "", true, true)]
    [InlineData("metadata/00001-x.metadata.json", "", false, false)]
    [InlineData("data/metadata/f.parquet", "", true, true)]
    public void HiddenFiles_AsSparkJudgesEveryName(string path, string partitionColumn, bool icebergMetadata, bool hidden) =>
        Assert.Equal(hidden, Vacuum.IsHidden(path, partitionColumn.Length == 0 ? [] : [partitionColumn], icebergMetadata));

    [Fact]
    public void Full_DeletesTheFileOfARemoveWithoutATime_AsSparkReadsItAsTimeZero()
    {
        var fs = new MemoryFileSystem();
        var metadata = new MetadataAction { Id = "t", SchemaString = """{"type":"struct","fields":[{"name":"id","type":"long","nullable":true,"metadata":{}}]}""" };
        Transaction.Create(fs, new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 2 }, metadata).Commit();
        Transaction.Start(fs, Snapshot.Load(fs), "WRITE").Add(new AddAction { Path = "a.parquet", Size = 10 }).Commit();
        Transaction.Start(fs, Snapshot.Load(fs), "DELETE").Add(new RemoveAction { Path = "a.parquet" }).Commit();
        fs.PutBytes("a.parquet", [1, 2, 3]);

        Assert.Equal(["a.parquet"], Vacuum.Run(fs, Snapshot.Load(fs), mode: VacuumMode.Full, now: Now).Files);
    }

    [Fact]
    public void Lite_DeletesTheChangeDataFilesOfCommitsBeforeTheRetention()
    {
        var fs = new MemoryFileSystem();
        var metadata = new MetadataAction { Id = "t", SchemaString = """{"type":"struct","fields":[{"name":"id","type":"long","nullable":true,"metadata":{}}]}""" };
        Transaction.Create(fs, new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 2 }, metadata).Commit();
        Transaction.Start(fs, Snapshot.Load(fs), "WRITE").Add(new AddAction { Path = "a.parquet", Size = 10 })
            .Add(new CdcAction { Path = "_change_data/cdc-old.parquet", Size = 7 }).Commit();
        Transaction.Start(fs, Snapshot.Load(fs), "WRITE").Add(new CdcAction { Path = "_change_data/cdc-new.parquet", Size = 8 }).Commit();
        CommittedAt(fs, 20, 10, 1);
        fs.PutBytes("_change_data/cdc-old.parquet", [1]);
        fs.PutBytes("_change_data/cdc-new.parquet", [1]);

        VacuumResult result = Vacuum.Run(fs, Snapshot.Load(fs), mode: VacuumMode.Lite, now: Now);
        Assert.Equal(["_change_data/cdc-old.parquet"], result.Files);
        Assert.Equal(7, result.Bytes);
    }

    [Fact]
    public void A_vacuum_is_full_unless_asked_to_be_lite_as_in_Spark()
    {
        var (fs, latest) = Table();
        Assert.Contains("orphan.parquet", Vacuum.Run(fs, latest, dryRun: true, now: Now).Files);
        Assert.DoesNotContain("orphan.parquet", Vacuum.Run(fs, latest, dryRun: true, mode: VacuumMode.Lite, now: Now).Files);
    }
}
