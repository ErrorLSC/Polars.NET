using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Iceberg;

namespace Polars.CSharp;

public sealed partial class IcebergChange
{
    // ------------------------------------------------------------------ branches and tags

    /// <summary>
    /// Makes a branch (<c>CREATE BRANCH</c>): a name for a line of snapshots, which writes can move on its own while the
    /// table's current snapshot (<c>main</c>) stays. A table without a snapshot gets an empty one for it (as Spark makes
    /// it); <c>main</c> stays without one. Refused when the table has a branch or tag of the name (names compare with
    /// regard to case), unless <paramref name="ifNotExists"/>.
    /// </summary>
    /// <param name="name">The branch's name.</param>
    /// <param name="snapshotId">The snapshot it starts at; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (<c>RETAIN</c>; null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="minSnapshotsToKeep">The fewest snapshots expiry keeps on it (<c>WITH SNAPSHOT RETENTION n SNAPSHOTS</c>; null: the table's).</param>
    /// <param name="maxSnapshotAge">How long expiry keeps its snapshots (<c>WITH SNAPSHOT RETENTION n DAYS</c>; null: the table's).</param>
    /// <param name="ifNotExists">Pass over a ref of the name that exists instead of failing.</param>
    public static IcebergChange CreateBranch(string name, long? snapshotId = null, TimeSpan? maxRefAge = null, int? minSnapshotsToKeep = null,
        TimeSpan? maxSnapshotAge = null, bool ifNotExists = false) =>
        new(IcebergAlter.CreateBranch(name, snapshotId, maxRefAge, minSnapshotsToKeep, maxSnapshotAge, ifNotExists),
            $"CREATE BRANCH {(ifNotExists ? "IF NOT EXISTS " : "")}{name}{AsOf(snapshotId)}{Retain(maxRefAge)}{SnapshotRetention(minSnapshotsToKeep, maxSnapshotAge)}");

    /// <summary>
    /// Makes a tag (<c>CREATE TAG</c>): a name that keeps one snapshot (expiry keeps it), for reads of that state
    /// (<see cref="LazyFrame.ScanIceberg"/>'s <c>reference</c>). Refused on a table without a snapshot, and when the table
    /// has a branch or tag of the name, unless <paramref name="ifNotExists"/>.
    /// </summary>
    /// <param name="name">The tag's name.</param>
    /// <param name="snapshotId">The snapshot it names; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept (<c>RETAIN</c>; null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="ifNotExists">Pass over a ref of the name that exists instead of failing.</param>
    public static IcebergChange CreateTag(string name, long? snapshotId = null, TimeSpan? maxRefAge = null, bool ifNotExists = false) =>
        new(IcebergAlter.CreateTag(name, snapshotId, maxRefAge, ifNotExists), $"CREATE TAG {(ifNotExists ? "IF NOT EXISTS " : "")}{name}{AsOf(snapshotId)}{Retain(maxRefAge)}");

    /// <summary>
    /// Points a branch at another snapshot (<c>REPLACE BRANCH</c>), any snapshot of the table (<see cref="FastForward"/>
    /// moves it only forward); the retention given replaces the branch's, the rest is kept. <c>main</c> too: its snapshot
    /// becomes the table's current one. Refused for a tag, and for a missing branch unless <paramref name="orCreate"/>.
    /// </summary>
    /// <param name="name">The branch's name.</param>
    /// <param name="snapshotId">The snapshot; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving; null: as it was.</param>
    /// <param name="minSnapshotsToKeep">The fewest snapshots expiry keeps on it; null: as it was.</param>
    /// <param name="maxSnapshotAge">How long expiry keeps its snapshots; null: as it was.</param>
    /// <param name="orCreate">Make the branch when it does not exist (<c>CREATE OR REPLACE BRANCH</c>).</param>
    public static IcebergChange ReplaceBranch(string name, long? snapshotId = null, TimeSpan? maxRefAge = null, int? minSnapshotsToKeep = null,
        TimeSpan? maxSnapshotAge = null, bool orCreate = false) =>
        new(IcebergAlter.ReplaceBranch(name, snapshotId, maxRefAge, minSnapshotsToKeep, maxSnapshotAge, orCreate),
            $"{(orCreate ? "CREATE OR " : "")}REPLACE BRANCH {name}{AsOf(snapshotId)}{Retain(maxRefAge)}{SnapshotRetention(minSnapshotsToKeep, maxSnapshotAge)}");

    /// <summary>
    /// Points a tag at another snapshot (<c>REPLACE TAG</c>); a retention given replaces the tag's. Refused for a branch, and
    /// for a missing tag unless <paramref name="orCreate"/>.
    /// </summary>
    /// <param name="name">The tag's name.</param>
    /// <param name="snapshotId">The snapshot; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept; null: as it was.</param>
    /// <param name="orCreate">Make the tag when it does not exist (<c>CREATE OR REPLACE TAG</c>).</param>
    public static IcebergChange ReplaceTag(string name, long? snapshotId = null, TimeSpan? maxRefAge = null, bool orCreate = false) =>
        new(IcebergAlter.ReplaceTag(name, snapshotId, maxRefAge, orCreate), $"{(orCreate ? "CREATE OR " : "")}REPLACE TAG {name}{AsOf(snapshotId)}{Retain(maxRefAge)}");

    /// <summary>
    /// Drops a branch (<c>DROP BRANCH</c>); its snapshots stay until expiry removes those nothing else keeps. Refused for
    /// <c>main</c> and for a tag, and for a missing branch unless <paramref name="ifExists"/>.
    /// </summary>
    /// <param name="name">The branch's name.</param>
    /// <param name="ifExists">Pass over a missing branch instead of failing.</param>
    public static IcebergChange DropBranch(string name, bool ifExists = false) =>
        new(IcebergAlter.DropBranch(name, ifExists), $"DROP BRANCH {(ifExists ? "IF EXISTS " : "")}{name}");

    /// <summary>Drops a tag (<c>DROP TAG</c>). Refused for a branch, and for a missing tag unless <paramref name="ifExists"/>.</summary>
    /// <param name="name">The tag's name.</param>
    /// <param name="ifExists">Pass over a missing tag instead of failing.</param>
    public static IcebergChange DropTag(string name, bool ifExists = false) =>
        new(IcebergAlter.DropTag(name, ifExists), $"DROP TAG {(ifExists ? "IF EXISTS " : "")}{name}");

    /// <summary>
    /// Renames a branch, its snapshot and retention kept (Iceberg's <c>renameBranch</c>; Spark SQL has no statement for it).
    /// Refused for <c>main</c>, a tag, and a new name the table has a branch or tag of.
    /// </summary>
    /// <param name="name">The branch's name.</param>
    /// <param name="newName">Its new name.</param>
    public static IcebergChange RenameBranch(string name, string newName) =>
        new(IcebergAlter.RenameBranch(name, newName), $"RENAME BRANCH {name} TO {newName}");

    /// <summary>
    /// Sets the retention of a branch or a tag (Iceberg's <c>setMaxRefAgeMs</c>, <c>setMinSnapshotsToKeep</c>,
    /// <c>setMaxSnapshotAgeMs</c>), its snapshot kept; what is not given stays as it was. A tag keeps one snapshot, so only
    /// its <paramref name="maxRefAge"/> is set. At least one is given.
    /// </summary>
    /// <param name="name">The branch's or tag's name.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving.</param>
    /// <param name="minSnapshotsToKeep">The fewest snapshots expiry keeps on the branch.</param>
    /// <param name="maxSnapshotAge">How long expiry keeps the branch's snapshots.</param>
    public static IcebergChange SetRetention(string name, TimeSpan? maxRefAge = null, int? minSnapshotsToKeep = null, TimeSpan? maxSnapshotAge = null) =>
        new(IcebergAlter.SetRetention(name, maxRefAge, minSnapshotsToKeep, maxSnapshotAge),
            $"SET RETENTION OF {name}:{Retain(maxRefAge)}{SnapshotRetention(minSnapshotsToKeep, maxSnapshotAge)}");

    /// <summary>
    /// Moves a branch forward to the snapshot of <paramref name="to"/> (Spark's <c>fast_forward</c> procedure): the
    /// branch's snapshot must be that one or an ancestor of it (the branch has not moved on its own since), so no write
    /// of it is lost. A missing branch is made there. <c>main</c> too: the table's current snapshot moves with it.
    /// </summary>
    /// <param name="branch">The branch to move.</param>
    /// <param name="to">The branch or tag it moves to.</param>
    public static IcebergChange FastForward(string branch, string to) =>
        new(IcebergAlter.FastForward(branch, to), $"CALL fast_forward('{branch}', '{to}')");

    /// <summary>
    /// Makes an earlier snapshot of the table the current one (Spark's <c>rollback_to_snapshot</c>): the current snapshot
    /// or one of its ancestors (<see cref="SetCurrentSnapshot(long)"/> takes any). The snapshots after it stay, out of the
    /// current history, until expiry removes them.
    /// </summary>
    /// <param name="snapshotId">The snapshot.</param>
    public static IcebergChange RollbackTo(long snapshotId) =>
        new(IcebergAlter.RollbackTo(snapshotId), $"CALL rollback_to_snapshot({snapshotId})");

    /// <summary>
    /// Makes the table's state at a time its current one (Spark's <c>rollback_to_timestamp</c>): the newest of the current
    /// snapshot and its ancestors made before <paramref name="asOf"/>. Refused when none was.
    /// </summary>
    /// <param name="asOf">The time.</param>
    public static IcebergChange RollbackTo(DateTimeOffset asOf) =>
        new(IcebergAlter.RollbackTo(asOf), $"CALL rollback_to_timestamp(TIMESTAMP '{asOf.UtcDateTime:yyyy-MM-dd HH:mm:ss.fff}')");

    /// <summary>
    /// Makes any snapshot of the table the current one (Spark's <c>set_current_snapshot</c>), one off the current history
    /// too (a snapshot a rollback left, a branch's).
    /// </summary>
    /// <param name="snapshotId">The snapshot.</param>
    public static IcebergChange SetCurrentSnapshot(long snapshotId) =>
        new(IcebergAlter.SetCurrentSnapshot(snapshotId), $"CALL set_current_snapshot({snapshotId})");

    /// <summary>Makes the snapshot of a branch or tag the table's current one (Spark's <c>set_current_snapshot(ref => ...)</c>).</summary>
    /// <param name="reference">The branch or tag.</param>
    public static IcebergChange SetCurrentSnapshot(string reference) =>
        new(IcebergAlter.SetCurrentSnapshot(reference), $"CALL set_current_snapshot(ref => '{reference}')");

    private static string AsOf(long? snapshotId) => snapshotId is long id ? $" AS OF VERSION {id}" : "";

    private static string Retain(TimeSpan? age) => age is { } a ? $" RETAIN {Span(a)}" : "";

    private static string SnapshotRetention(int? minSnapshotsToKeep, TimeSpan? maxSnapshotAge) =>
        minSnapshotsToKeep is null && maxSnapshotAge is null ? ""
            : $" WITH SNAPSHOT RETENTION{(minSnapshotsToKeep is int n ? $" {n} SNAPSHOTS" : "")}{(maxSnapshotAge is { } a ? $" {Span(a)}" : "")}";

    private static string Span(TimeSpan a) => a switch
    {
        _ when a.Ticks % TimeSpan.TicksPerDay == 0 => $"{a.Ticks / TimeSpan.TicksPerDay} DAYS",
        _ when a.Ticks % TimeSpan.TicksPerHour == 0 => $"{a.Ticks / TimeSpan.TicksPerHour} HOURS",
        _ when a.Ticks % TimeSpan.TicksPerMinute == 0 => $"{a.Ticks / TimeSpan.TicksPerMinute} MINUTES",
        _ => $"{(long)a.TotalMilliseconds} MILLISECONDS",
    };
}

public static partial class Iceberg
{
    /// <summary>
    /// The branches and tags of an Apache Iceberg table, as Spark's <c>refs</c> metadata table lists them (sorted by
    /// name): <c>name</c>, <c>type</c> (<c>BRANCH</c> or <c>TAG</c>), <c>snapshot_id</c>, <c>max_reference_age_in_ms</c>,
    /// <c>min_snapshots_to_keep</c> and <c>max_snapshot_age_in_ms</c> (null where not set: the table's properties apply).
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">No Iceberg table is there.</exception>
    public static DataFrame Refs(string location, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(RefsCore(location, cloudOptions, async: false, default));

    /// <inheritdoc cref="Refs(string, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels reading the metadata.</param>
    public static Task<DataFrame> RefsAsync(string location, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        RefsCore(location, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask<DataFrame> RefsCore(string location, CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken) =>
        new(await IcebergKernelDetail.RefsAsync(location, CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken).ConfigureAwait(false));

    /// <summary>
    /// When each snapshot became an Apache Iceberg table's current one, as Spark's <c>history</c> metadata table lists
    /// the table's snapshot log: <c>made_current_at</c> (UTC), <c>snapshot_id</c>, <c>parent_id</c> and
    /// <c>is_current_ancestor</c> (false for a snapshot a rollback left out of the current history).
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">No Iceberg table is there.</exception>
    public static DataFrame History(string location, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(HistoryCore(location, cloudOptions, async: false, default));

    /// <inheritdoc cref="History(string, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels reading the metadata.</param>
    public static Task<DataFrame> HistoryAsync(string location, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        HistoryCore(location, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask<DataFrame> HistoryCore(string location, CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken) =>
        new(await IcebergKernelDetail.HistoryAsync(location, CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken).ConfigureAwait(false));

    /// <summary>Makes a branch (<see cref="IcebergChange.CreateBranch(string, long?, TimeSpan?, int?, TimeSpan?, bool)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The branch's name.</param>
    /// <param name="snapshotId">The snapshot it names; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="minSnapshotsToKeep">The fewest snapshots expiry keeps on the branch (null: the table's <c>history.expire.min-snapshots-to-keep</c>).</param>
    /// <param name="maxSnapshotAge">How long expiry keeps the branch's snapshots (null: the table's <c>history.expire.max-snapshot-age-ms</c>).</param>
    /// <param name="ifNotExists">Pass over a ref of the name that exists instead of failing.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void CreateBranch(string location, string name, long? snapshotId = null, TimeSpan? maxRefAge = null, int? minSnapshotsToKeep = null, TimeSpan? maxSnapshotAge = null, bool ifNotExists = false, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.CreateBranch(name, snapshotId, maxRefAge, minSnapshotsToKeep, maxSnapshotAge, ifNotExists)], cloudOptions);

    /// <inheritdoc cref="CreateBranch(string, string, long?, TimeSpan?, int?, TimeSpan?, bool, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The branch's name.</param>
    /// <param name="snapshotId">The snapshot it names; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="minSnapshotsToKeep">The fewest snapshots expiry keeps on the branch (null: the table's <c>history.expire.min-snapshots-to-keep</c>).</param>
    /// <param name="maxSnapshotAge">How long expiry keeps the branch's snapshots (null: the table's <c>history.expire.max-snapshot-age-ms</c>).</param>
    /// <param name="ifNotExists">Pass over a ref of the name that exists instead of failing.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task CreateBranchAsync(string location, string name, long? snapshotId = null, TimeSpan? maxRefAge = null, int? minSnapshotsToKeep = null, TimeSpan? maxSnapshotAge = null, bool ifNotExists = false, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.CreateBranch(name, snapshotId, maxRefAge, minSnapshotsToKeep, maxSnapshotAge, ifNotExists)], cloudOptions, cancellationToken);

    /// <summary>Makes a tag (<see cref="IcebergChange.CreateTag(string, long?, TimeSpan?, bool)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The tag's name.</param>
    /// <param name="snapshotId">The snapshot it names; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="ifNotExists">Pass over a ref of the name that exists instead of failing.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void CreateTag(string location, string name, long? snapshotId = null, TimeSpan? maxRefAge = null, bool ifNotExists = false, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.CreateTag(name, snapshotId, maxRefAge, ifNotExists)], cloudOptions);

    /// <inheritdoc cref="CreateTag(string, string, long?, TimeSpan?, bool, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The tag's name.</param>
    /// <param name="snapshotId">The snapshot it names; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="ifNotExists">Pass over a ref of the name that exists instead of failing.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task CreateTagAsync(string location, string name, long? snapshotId = null, TimeSpan? maxRefAge = null, bool ifNotExists = false, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.CreateTag(name, snapshotId, maxRefAge, ifNotExists)], cloudOptions, cancellationToken);

    /// <summary>Points a branch at another snapshot (<see cref="IcebergChange.ReplaceBranch(string, long?, TimeSpan?, int?, TimeSpan?, bool)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The branch's name.</param>
    /// <param name="snapshotId">The snapshot it names; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="minSnapshotsToKeep">The fewest snapshots expiry keeps on the branch (null: the table's <c>history.expire.min-snapshots-to-keep</c>).</param>
    /// <param name="maxSnapshotAge">How long expiry keeps the branch's snapshots (null: the table's <c>history.expire.max-snapshot-age-ms</c>).</param>
    /// <param name="orCreate">Make it when it does not exist instead of failing.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void ReplaceBranch(string location, string name, long? snapshotId = null, TimeSpan? maxRefAge = null, int? minSnapshotsToKeep = null, TimeSpan? maxSnapshotAge = null, bool orCreate = false, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.ReplaceBranch(name, snapshotId, maxRefAge, minSnapshotsToKeep, maxSnapshotAge, orCreate)], cloudOptions);

    /// <inheritdoc cref="ReplaceBranch(string, string, long?, TimeSpan?, int?, TimeSpan?, bool, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The branch's name.</param>
    /// <param name="snapshotId">The snapshot it names; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="minSnapshotsToKeep">The fewest snapshots expiry keeps on the branch (null: the table's <c>history.expire.min-snapshots-to-keep</c>).</param>
    /// <param name="maxSnapshotAge">How long expiry keeps the branch's snapshots (null: the table's <c>history.expire.max-snapshot-age-ms</c>).</param>
    /// <param name="orCreate">Make it when it does not exist instead of failing.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task ReplaceBranchAsync(string location, string name, long? snapshotId = null, TimeSpan? maxRefAge = null, int? minSnapshotsToKeep = null, TimeSpan? maxSnapshotAge = null, bool orCreate = false, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.ReplaceBranch(name, snapshotId, maxRefAge, minSnapshotsToKeep, maxSnapshotAge, orCreate)], cloudOptions, cancellationToken);

    /// <summary>Points a tag at another snapshot (<see cref="IcebergChange.ReplaceTag(string, long?, TimeSpan?, bool)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The tag's name.</param>
    /// <param name="snapshotId">The snapshot it names; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="orCreate">Make it when it does not exist instead of failing.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void ReplaceTag(string location, string name, long? snapshotId = null, TimeSpan? maxRefAge = null, bool orCreate = false, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.ReplaceTag(name, snapshotId, maxRefAge, orCreate)], cloudOptions);

    /// <inheritdoc cref="ReplaceTag(string, string, long?, TimeSpan?, bool, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The tag's name.</param>
    /// <param name="snapshotId">The snapshot it names; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="orCreate">Make it when it does not exist instead of failing.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task ReplaceTagAsync(string location, string name, long? snapshotId = null, TimeSpan? maxRefAge = null, bool orCreate = false, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.ReplaceTag(name, snapshotId, maxRefAge, orCreate)], cloudOptions, cancellationToken);

    /// <summary>Drops a branch (<see cref="IcebergChange.DropBranch(string, bool)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The branch's name.</param>
    /// <param name="ifExists">Pass over a missing one instead of failing.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void DropBranch(string location, string name, bool ifExists = false, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.DropBranch(name, ifExists)], cloudOptions);

    /// <inheritdoc cref="DropBranch(string, string, bool, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The branch's name.</param>
    /// <param name="ifExists">Pass over a missing one instead of failing.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task DropBranchAsync(string location, string name, bool ifExists = false, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.DropBranch(name, ifExists)], cloudOptions, cancellationToken);

    /// <summary>Drops a tag (<see cref="IcebergChange.DropTag(string, bool)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The tag's name.</param>
    /// <param name="ifExists">Pass over a missing one instead of failing.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void DropTag(string location, string name, bool ifExists = false, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.DropTag(name, ifExists)], cloudOptions);

    /// <inheritdoc cref="DropTag(string, string, bool, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The tag's name.</param>
    /// <param name="ifExists">Pass over a missing one instead of failing.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task DropTagAsync(string location, string name, bool ifExists = false, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.DropTag(name, ifExists)], cloudOptions, cancellationToken);

    /// <summary>Renames a branch (<see cref="IcebergChange.RenameBranch(string, string)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The branch's name.</param>
    /// <param name="newName">Its new name.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void RenameBranch(string location, string name, string newName, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.RenameBranch(name, newName)], cloudOptions);

    /// <inheritdoc cref="RenameBranch(string, string, string, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The branch's name.</param>
    /// <param name="newName">Its new name.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task RenameBranchAsync(string location, string name, string newName, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.RenameBranch(name, newName)], cloudOptions, cancellationToken);

    /// <summary>Sets a branch's or tag's retention (<see cref="IcebergChange.SetRetention(string, TimeSpan?, int?, TimeSpan?)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The branch's or tag's name.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="minSnapshotsToKeep">The fewest snapshots expiry keeps on the branch (null: the table's <c>history.expire.min-snapshots-to-keep</c>).</param>
    /// <param name="maxSnapshotAge">How long expiry keeps the branch's snapshots (null: the table's <c>history.expire.max-snapshot-age-ms</c>).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void SetRetention(string location, string name, TimeSpan? maxRefAge = null, int? minSnapshotsToKeep = null, TimeSpan? maxSnapshotAge = null, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.SetRetention(name, maxRefAge, minSnapshotsToKeep, maxSnapshotAge)], cloudOptions);

    /// <inheritdoc cref="SetRetention(string, string, TimeSpan?, int?, TimeSpan?, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The branch's or tag's name.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="minSnapshotsToKeep">The fewest snapshots expiry keeps on the branch (null: the table's <c>history.expire.min-snapshots-to-keep</c>).</param>
    /// <param name="maxSnapshotAge">How long expiry keeps the branch's snapshots (null: the table's <c>history.expire.max-snapshot-age-ms</c>).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task SetRetentionAsync(string location, string name, TimeSpan? maxRefAge = null, int? minSnapshotsToKeep = null, TimeSpan? maxSnapshotAge = null, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.SetRetention(name, maxRefAge, minSnapshotsToKeep, maxSnapshotAge)], cloudOptions, cancellationToken);

    /// <summary>Fast-forwards a branch (<see cref="IcebergChange.FastForward(string, string)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="branch">The branch to move (made when missing).</param>
    /// <param name="to">The branch or tag whose snapshot it moves to.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void FastForward(string location, string branch, string to, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.FastForward(branch, to)], cloudOptions);

    /// <inheritdoc cref="FastForward(string, string, string, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="branch">The branch to move (made when missing).</param>
    /// <param name="to">The branch or tag whose snapshot it moves to.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task FastForwardAsync(string location, string branch, string to, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.FastForward(branch, to)], cloudOptions, cancellationToken);

    /// <summary>Rolls the table back to a snapshot (<see cref="IcebergChange.RollbackTo(long)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="snapshotId">The snapshot: the current one or an ancestor of it.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void RollbackTo(string location, long snapshotId, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.RollbackTo(snapshotId)], cloudOptions);

    /// <inheritdoc cref="RollbackTo(string, long, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="snapshotId">The snapshot: the current one or an ancestor of it.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task RollbackToAsync(string location, long snapshotId, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.RollbackTo(snapshotId)], cloudOptions, cancellationToken);

    /// <summary>Rolls the table back to a time (<see cref="IcebergChange.RollbackTo(DateTimeOffset)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="asOf">The time: the newest ancestor of the current snapshot made before it becomes current.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void RollbackTo(string location, DateTimeOffset asOf, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.RollbackTo(asOf)], cloudOptions);

    /// <inheritdoc cref="RollbackTo(string, DateTimeOffset, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="asOf">The time: the newest ancestor of the current snapshot made before it becomes current.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task RollbackToAsync(string location, DateTimeOffset asOf, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.RollbackTo(asOf)], cloudOptions, cancellationToken);

    /// <summary>Makes a snapshot the current one (<see cref="IcebergChange.SetCurrentSnapshot(long)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="snapshotId">The snapshot.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void SetCurrentSnapshot(string location, long snapshotId, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.SetCurrentSnapshot(snapshotId)], cloudOptions);

    /// <inheritdoc cref="SetCurrentSnapshot(string, long, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="snapshotId">The snapshot.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task SetCurrentSnapshotAsync(string location, long snapshotId, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.SetCurrentSnapshot(snapshotId)], cloudOptions, cancellationToken);

    /// <summary>Makes a branch's or tag's snapshot the current one (<see cref="IcebergChange.SetCurrentSnapshot(string)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="reference">The branch or tag whose snapshot becomes current.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void SetCurrentSnapshot(string location, string reference, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.SetCurrentSnapshot(reference)], cloudOptions);

    /// <inheritdoc cref="SetCurrentSnapshot(string, string, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="reference">The branch or tag whose snapshot becomes current.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task SetCurrentSnapshotAsync(string location, string reference, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.SetCurrentSnapshot(reference)], cloudOptions, cancellationToken);

}

public sealed partial class IcebergRestCatalog
{
    /// <summary>The branches and tags of a table of the catalog, as <see cref="Iceberg.Refs"/> lists them.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">The catalog has no such table.</exception>
    public DataFrame Refs(string[] ns, string table) => DualMode.Sync(RefsCore(ns, table, async: false, default));

    /// <inheritdoc cref="Refs(string[], string)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="cancellationToken">Cancels loading the table.</param>
    public Task<DataFrame> RefsAsync(string[] ns, string table, CancellationToken cancellationToken = default) =>
        RefsCore(ns, table, async: true, cancellationToken).AsTask();

    internal async ValueTask<DataFrame> RefsCore(string[] ns, string table, bool async, CancellationToken cancellationToken) =>
        new(await _handle.RefsAsync(ns, table, async, cancellationToken).ConfigureAwait(false));

    /// <summary>The snapshot log of a table of the catalog, as <see cref="Iceberg.History"/> lists it.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">The catalog has no such table.</exception>
    public DataFrame History(string[] ns, string table) => DualMode.Sync(HistoryCore(ns, table, async: false, default));

    /// <inheritdoc cref="History(string[], string)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="cancellationToken">Cancels loading the table.</param>
    public Task<DataFrame> HistoryAsync(string[] ns, string table, CancellationToken cancellationToken = default) =>
        HistoryCore(ns, table, async: true, cancellationToken).AsTask();

    internal async ValueTask<DataFrame> HistoryCore(string[] ns, string table, bool async, CancellationToken cancellationToken) =>
        new(await _handle.HistoryAsync(ns, table, async, cancellationToken).ConfigureAwait(false));

    /// <summary>Makes a branch of a table of the catalog (<see cref="IcebergChange.CreateBranch(string, long?, TimeSpan?, int?, TimeSpan?, bool)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The branch's name.</param>
    /// <param name="snapshotId">The snapshot it names; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="minSnapshotsToKeep">The fewest snapshots expiry keeps on the branch (null: the table's <c>history.expire.min-snapshots-to-keep</c>).</param>
    /// <param name="maxSnapshotAge">How long expiry keeps the branch's snapshots (null: the table's <c>history.expire.max-snapshot-age-ms</c>).</param>
    /// <param name="ifNotExists">Pass over a ref of the name that exists instead of failing.</param>
    public void CreateBranch(string[] ns, string table, string name, long? snapshotId = null, TimeSpan? maxRefAge = null, int? minSnapshotsToKeep = null, TimeSpan? maxSnapshotAge = null, bool ifNotExists = false) =>
        AlterTable(ns, table, [IcebergChange.CreateBranch(name, snapshotId, maxRefAge, minSnapshotsToKeep, maxSnapshotAge, ifNotExists)]);

    /// <inheritdoc cref="CreateBranch(string[], string, string, long?, TimeSpan?, int?, TimeSpan?, bool)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The branch's name.</param>
    /// <param name="snapshotId">The snapshot it names; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="minSnapshotsToKeep">The fewest snapshots expiry keeps on the branch (null: the table's <c>history.expire.min-snapshots-to-keep</c>).</param>
    /// <param name="maxSnapshotAge">How long expiry keeps the branch's snapshots (null: the table's <c>history.expire.max-snapshot-age-ms</c>).</param>
    /// <param name="ifNotExists">Pass over a ref of the name that exists instead of failing.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task CreateBranchAsync(string[] ns, string table, string name, long? snapshotId = null, TimeSpan? maxRefAge = null, int? minSnapshotsToKeep = null, TimeSpan? maxSnapshotAge = null, bool ifNotExists = false, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.CreateBranch(name, snapshotId, maxRefAge, minSnapshotsToKeep, maxSnapshotAge, ifNotExists)], cancellationToken);

    /// <summary>Makes a tag of a table of the catalog (<see cref="IcebergChange.CreateTag(string, long?, TimeSpan?, bool)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The tag's name.</param>
    /// <param name="snapshotId">The snapshot it names; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="ifNotExists">Pass over a ref of the name that exists instead of failing.</param>
    public void CreateTag(string[] ns, string table, string name, long? snapshotId = null, TimeSpan? maxRefAge = null, bool ifNotExists = false) =>
        AlterTable(ns, table, [IcebergChange.CreateTag(name, snapshotId, maxRefAge, ifNotExists)]);

    /// <inheritdoc cref="CreateTag(string[], string, string, long?, TimeSpan?, bool)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The tag's name.</param>
    /// <param name="snapshotId">The snapshot it names; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="ifNotExists">Pass over a ref of the name that exists instead of failing.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task CreateTagAsync(string[] ns, string table, string name, long? snapshotId = null, TimeSpan? maxRefAge = null, bool ifNotExists = false, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.CreateTag(name, snapshotId, maxRefAge, ifNotExists)], cancellationToken);

    /// <summary>Points a branch at another snapshot of a table of the catalog (<see cref="IcebergChange.ReplaceBranch(string, long?, TimeSpan?, int?, TimeSpan?, bool)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The branch's name.</param>
    /// <param name="snapshotId">The snapshot it names; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="minSnapshotsToKeep">The fewest snapshots expiry keeps on the branch (null: the table's <c>history.expire.min-snapshots-to-keep</c>).</param>
    /// <param name="maxSnapshotAge">How long expiry keeps the branch's snapshots (null: the table's <c>history.expire.max-snapshot-age-ms</c>).</param>
    /// <param name="orCreate">Make it when it does not exist instead of failing.</param>
    public void ReplaceBranch(string[] ns, string table, string name, long? snapshotId = null, TimeSpan? maxRefAge = null, int? minSnapshotsToKeep = null, TimeSpan? maxSnapshotAge = null, bool orCreate = false) =>
        AlterTable(ns, table, [IcebergChange.ReplaceBranch(name, snapshotId, maxRefAge, minSnapshotsToKeep, maxSnapshotAge, orCreate)]);

    /// <inheritdoc cref="ReplaceBranch(string[], string, string, long?, TimeSpan?, int?, TimeSpan?, bool)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The branch's name.</param>
    /// <param name="snapshotId">The snapshot it names; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="minSnapshotsToKeep">The fewest snapshots expiry keeps on the branch (null: the table's <c>history.expire.min-snapshots-to-keep</c>).</param>
    /// <param name="maxSnapshotAge">How long expiry keeps the branch's snapshots (null: the table's <c>history.expire.max-snapshot-age-ms</c>).</param>
    /// <param name="orCreate">Make it when it does not exist instead of failing.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task ReplaceBranchAsync(string[] ns, string table, string name, long? snapshotId = null, TimeSpan? maxRefAge = null, int? minSnapshotsToKeep = null, TimeSpan? maxSnapshotAge = null, bool orCreate = false, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.ReplaceBranch(name, snapshotId, maxRefAge, minSnapshotsToKeep, maxSnapshotAge, orCreate)], cancellationToken);

    /// <summary>Points a tag at another snapshot of a table of the catalog (<see cref="IcebergChange.ReplaceTag(string, long?, TimeSpan?, bool)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The tag's name.</param>
    /// <param name="snapshotId">The snapshot it names; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="orCreate">Make it when it does not exist instead of failing.</param>
    public void ReplaceTag(string[] ns, string table, string name, long? snapshotId = null, TimeSpan? maxRefAge = null, bool orCreate = false) =>
        AlterTable(ns, table, [IcebergChange.ReplaceTag(name, snapshotId, maxRefAge, orCreate)]);

    /// <inheritdoc cref="ReplaceTag(string[], string, string, long?, TimeSpan?, bool)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The tag's name.</param>
    /// <param name="snapshotId">The snapshot it names; null for the current one.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="orCreate">Make it when it does not exist instead of failing.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task ReplaceTagAsync(string[] ns, string table, string name, long? snapshotId = null, TimeSpan? maxRefAge = null, bool orCreate = false, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.ReplaceTag(name, snapshotId, maxRefAge, orCreate)], cancellationToken);

    /// <summary>Drops a branch of a table of the catalog (<see cref="IcebergChange.DropBranch(string, bool)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The branch's name.</param>
    /// <param name="ifExists">Pass over a missing one instead of failing.</param>
    public void DropBranch(string[] ns, string table, string name, bool ifExists = false) =>
        AlterTable(ns, table, [IcebergChange.DropBranch(name, ifExists)]);

    /// <inheritdoc cref="DropBranch(string[], string, string, bool)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The branch's name.</param>
    /// <param name="ifExists">Pass over a missing one instead of failing.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task DropBranchAsync(string[] ns, string table, string name, bool ifExists = false, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.DropBranch(name, ifExists)], cancellationToken);

    /// <summary>Drops a tag of a table of the catalog (<see cref="IcebergChange.DropTag(string, bool)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The tag's name.</param>
    /// <param name="ifExists">Pass over a missing one instead of failing.</param>
    public void DropTag(string[] ns, string table, string name, bool ifExists = false) =>
        AlterTable(ns, table, [IcebergChange.DropTag(name, ifExists)]);

    /// <inheritdoc cref="DropTag(string[], string, string, bool)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The tag's name.</param>
    /// <param name="ifExists">Pass over a missing one instead of failing.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task DropTagAsync(string[] ns, string table, string name, bool ifExists = false, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.DropTag(name, ifExists)], cancellationToken);

    /// <summary>Renames a branch of a table of the catalog (<see cref="IcebergChange.RenameBranch(string, string)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The branch's name.</param>
    /// <param name="newName">Its new name.</param>
    public void RenameBranch(string[] ns, string table, string name, string newName) =>
        AlterTable(ns, table, [IcebergChange.RenameBranch(name, newName)]);

    /// <inheritdoc cref="RenameBranch(string[], string, string, string)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The branch's name.</param>
    /// <param name="newName">Its new name.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task RenameBranchAsync(string[] ns, string table, string name, string newName, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.RenameBranch(name, newName)], cancellationToken);

    /// <summary>Sets a branch's or tag's retention of a table of the catalog (<see cref="IcebergChange.SetRetention(string, TimeSpan?, int?, TimeSpan?)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The branch's or tag's name.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="minSnapshotsToKeep">The fewest snapshots expiry keeps on the branch (null: the table's <c>history.expire.min-snapshots-to-keep</c>).</param>
    /// <param name="maxSnapshotAge">How long expiry keeps the branch's snapshots (null: the table's <c>history.expire.max-snapshot-age-ms</c>).</param>
    public void SetRetention(string[] ns, string table, string name, TimeSpan? maxRefAge = null, int? minSnapshotsToKeep = null, TimeSpan? maxSnapshotAge = null) =>
        AlterTable(ns, table, [IcebergChange.SetRetention(name, maxRefAge, minSnapshotsToKeep, maxSnapshotAge)]);

    /// <inheritdoc cref="SetRetention(string[], string, string, TimeSpan?, int?, TimeSpan?)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="name">The branch's or tag's name.</param>
    /// <param name="maxRefAge">How long it is kept once it stops moving (null: the table's <c>history.expire.max-ref-age-ms</c>, by default forever).</param>
    /// <param name="minSnapshotsToKeep">The fewest snapshots expiry keeps on the branch (null: the table's <c>history.expire.min-snapshots-to-keep</c>).</param>
    /// <param name="maxSnapshotAge">How long expiry keeps the branch's snapshots (null: the table's <c>history.expire.max-snapshot-age-ms</c>).</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task SetRetentionAsync(string[] ns, string table, string name, TimeSpan? maxRefAge = null, int? minSnapshotsToKeep = null, TimeSpan? maxSnapshotAge = null, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.SetRetention(name, maxRefAge, minSnapshotsToKeep, maxSnapshotAge)], cancellationToken);

    /// <summary>Fast-forwards a branch of a table of the catalog (<see cref="IcebergChange.FastForward(string, string)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="branch">The branch to move (made when missing).</param>
    /// <param name="to">The branch or tag whose snapshot it moves to.</param>
    public void FastForward(string[] ns, string table, string branch, string to) =>
        AlterTable(ns, table, [IcebergChange.FastForward(branch, to)]);

    /// <inheritdoc cref="FastForward(string[], string, string, string)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="branch">The branch to move (made when missing).</param>
    /// <param name="to">The branch or tag whose snapshot it moves to.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task FastForwardAsync(string[] ns, string table, string branch, string to, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.FastForward(branch, to)], cancellationToken);

    /// <summary>Rolls the table back to a snapshot of a table of the catalog (<see cref="IcebergChange.RollbackTo(long)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="snapshotId">The snapshot: the current one or an ancestor of it.</param>
    public void RollbackTo(string[] ns, string table, long snapshotId) =>
        AlterTable(ns, table, [IcebergChange.RollbackTo(snapshotId)]);

    /// <inheritdoc cref="RollbackTo(string[], string, long)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="snapshotId">The snapshot: the current one or an ancestor of it.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task RollbackToAsync(string[] ns, string table, long snapshotId, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.RollbackTo(snapshotId)], cancellationToken);

    /// <summary>Rolls the table back to a time of a table of the catalog (<see cref="IcebergChange.RollbackTo(DateTimeOffset)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="asOf">The time: the newest ancestor of the current snapshot made before it becomes current.</param>
    public void RollbackTo(string[] ns, string table, DateTimeOffset asOf) =>
        AlterTable(ns, table, [IcebergChange.RollbackTo(asOf)]);

    /// <inheritdoc cref="RollbackTo(string[], string, DateTimeOffset)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="asOf">The time: the newest ancestor of the current snapshot made before it becomes current.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task RollbackToAsync(string[] ns, string table, DateTimeOffset asOf, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.RollbackTo(asOf)], cancellationToken);

    /// <summary>Makes a snapshot the current one of a table of the catalog (<see cref="IcebergChange.SetCurrentSnapshot(long)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="snapshotId">The snapshot.</param>
    public void SetCurrentSnapshot(string[] ns, string table, long snapshotId) =>
        AlterTable(ns, table, [IcebergChange.SetCurrentSnapshot(snapshotId)]);

    /// <inheritdoc cref="SetCurrentSnapshot(string[], string, long)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="snapshotId">The snapshot.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task SetCurrentSnapshotAsync(string[] ns, string table, long snapshotId, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.SetCurrentSnapshot(snapshotId)], cancellationToken);

    /// <summary>Makes a branch's or tag's snapshot the current one of a table of the catalog (<see cref="IcebergChange.SetCurrentSnapshot(string)"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="reference">The branch or tag whose snapshot becomes current.</param>
    public void SetCurrentSnapshot(string[] ns, string table, string reference) =>
        AlterTable(ns, table, [IcebergChange.SetCurrentSnapshot(reference)]);

    /// <inheritdoc cref="SetCurrentSnapshot(string[], string, string)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="reference">The branch or tag whose snapshot becomes current.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public Task SetCurrentSnapshotAsync(string[] ns, string table, string reference, CancellationToken cancellationToken = default) =>
        AlterTableAsync(ns, table, [IcebergChange.SetCurrentSnapshot(reference)], cancellationToken);

}
