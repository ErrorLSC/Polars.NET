using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Iceberg;

namespace Polars.CSharp;

public static partial class Iceberg
{
    // ------------------------------------------------------------------ write-audit-publish and cherry-picks

    /// <summary>
    /// Publishes the snapshot a write staged under <paramref name="wapId"/> (write-audit-publish: the writes' <c>wapId</c>,
    /// Spark's <c>spark.wap.id</c>) onto the table's <c>main</c> branch, as Spark's <c>publish_changes</c> procedure does:
    /// the one snapshot staged under the id is cherry-picked (<see cref="CherryPick(string, long, CloudOptions?)"/>).
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="wapId">The id the snapshot was staged under.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">No snapshot, or more than one, is staged under
    /// the id, it was published already, the snapshot cannot be cherry-picked, or the commit failed.</exception>
    /// <example>
    /// <code>
    /// rows.WriteIceberg("./lake/orders", wapId: "nightly-0412"); // staged: readers do not see its rows
    /// // Audit: Iceberg.Snapshots lists it (wap.id in its summary); ScanIceberg(location, snapshotId: id) reads it.
    /// Iceberg.PublishChanges("./lake/orders", "nightly-0412");    // its rows are main's now
    /// </code>
    /// </example>
    public static void PublishChanges(string location, string wapId, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(CherryPickCore(location, null, wapId, cloudOptions, async: false, default));

    /// <inheritdoc cref="PublishChanges(string, string, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="wapId">The id the snapshot was staged under.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the manifests written are then deleted); a commit sent is not cancelled.</param>
    public static Task PublishChangesAsync(string location, string wapId, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        CherryPickCore(location, null, wapId, cloudOptions, async: true, cancellationToken).AsTask();

    /// <summary>
    /// Applies a snapshot's changes to the table's <c>main</c> branch, as Spark's <c>cherrypick_snapshot</c> procedure
    /// does (Iceberg's Java library, 1.12): a snapshot staged by a write (<c>wapId</c>), or one of another branch.
    /// <para>
    /// A snapshot whose parent is <c>main</c>'s snapshot is fast-forwarded: <c>main</c> moves to it, whatever it changed,
    /// and no snapshot is made. Otherwise only an append and a dynamic partition overwrite
    /// (<see cref="IcebergSaveMode.OverwritePartitions"/>) are applied, as a new snapshot that adds the data files the
    /// picked one added (with new sequence numbers and, in version 3, new row ids) and, for the overwrite, removes those
    /// it removed; its summary names the snapshot (<c>source-snapshot-id</c>) and the id it was staged under
    /// (<c>published-wap-id</c>). Deletes, updates, merges and other overwrites are published only while <c>main</c>
    /// is still at their parent.
    /// </para>
    /// <para>
    /// Refused: a snapshot in <c>main</c>'s history or cherry-picked into it before; one whose write-audit-publish id
    /// <c>main</c>'s history holds already; an overwrite of partitions that <c>main</c> added files to after the
    /// overwrite's parent (publishing it would drop their rows).
    /// </para>
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="snapshotId">The snapshot (<see cref="Snapshots(string, CloudOptions?)"/> lists them).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">The table keeps no such snapshot, the snapshot
    /// cannot be cherry-picked (see above), or the commit failed.</exception>
    public static void CherryPick(string location, long snapshotId, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(CherryPickCore(location, snapshotId, null, cloudOptions, async: false, default));

    /// <inheritdoc cref="CherryPick(string, long, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="snapshotId">The snapshot (<see cref="Snapshots(string, CloudOptions?)"/> lists them).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the manifests written are then deleted); a commit sent is not cancelled.</param>
    public static Task CherryPickAsync(string location, long snapshotId, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        CherryPickCore(location, snapshotId, null, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask CherryPickCore(string location, long? snapshotId, string? wapId, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        if (snapshotId is null) ArgumentException.ThrowIfNullOrWhiteSpace(wapId);
        await IcebergMaintenance.CherryPickAsync(location, snapshotId, wapId, CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken).ConfigureAwait(false);
    }
}

public sealed partial class IcebergRestCatalog
{
    /// <summary>
    /// Publishes the snapshot a write staged under <paramref name="wapId"/> onto <c>main</c> of a table of the catalog, as
    /// <see cref="Iceberg.PublishChanges(string, string, CloudOptions?)"/> does at a path (the commit through the catalog).
    /// </summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="wapId">The id the snapshot was staged under.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication (the storage the catalog's credentials do not reach).</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">As <see cref="Iceberg.PublishChanges(string, string, CloudOptions?)"/>.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Catalog.CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    public void PublishChanges(string[] ns, string table, string wapId, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(CherryPickCore(ns, table, null, wapId, cloudOptions, async: false, default));

    /// <inheritdoc cref="PublishChanges(string[], string, string, CloudOptions?)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="wapId">The id the snapshot was staged under.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication (the storage the catalog's credentials do not reach).</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the manifests written are then deleted); a commit sent is not cancelled.</param>
    public Task PublishChangesAsync(string[] ns, string table, string wapId, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        CherryPickCore(ns, table, null, wapId, cloudOptions, async: true, cancellationToken).AsTask();

    /// <summary>
    /// Applies a snapshot's changes to <c>main</c> of a table of the catalog, as <see cref="Iceberg.CherryPick(string, long, CloudOptions?)"/>
    /// does at a path (the commit through the catalog).
    /// </summary>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="snapshotId">The snapshot.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication (the storage the catalog's credentials do not reach).</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">The catalog has no such table.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">As <see cref="Iceberg.CherryPick(string, long, CloudOptions?)"/>.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Catalog.CatalogException">The catalog refused it otherwise or could not be reached.</exception>
    public void CherryPick(string[] ns, string table, long snapshotId, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(CherryPickCore(ns, table, snapshotId, null, cloudOptions, async: false, default));

    /// <inheritdoc cref="CherryPick(string[], string, long, CloudOptions?)"/>
    /// <param name="ns">The table's namespace.</param>
    /// <param name="table">The table's name.</param>
    /// <param name="snapshotId">The snapshot.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication (the storage the catalog's credentials do not reach).</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the manifests written are then deleted); a commit sent is not cancelled.</param>
    public Task CherryPickAsync(string[] ns, string table, long snapshotId, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        CherryPickCore(ns, table, snapshotId, null, cloudOptions, async: true, cancellationToken).AsTask();

    internal async ValueTask CherryPickCore(string[] ns, string table, long? snapshotId, string? wapId, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(ns);
        ArgumentException.ThrowIfNullOrWhiteSpace(table);
        if (snapshotId is null) ArgumentException.ThrowIfNullOrWhiteSpace(wapId);
        await _handle.CherryPickAsync(ns, table, snapshotId, wapId, CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken).ConfigureAwait(false);
    }
}
