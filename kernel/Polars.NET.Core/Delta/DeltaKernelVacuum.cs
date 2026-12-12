using Kaminari.Seseragi.Lakehouse.Delta;
using Polars.NET.Core.Exceptions;
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Storage;

namespace Polars.NET.Core.Delta;

/// <summary>
/// Vacuums a Delta table through the managed kernel (see <see cref="Kaminari.Seseragi.Lakehouse.Delta.Vacuum"/>).
/// The public Delta API calls it.
/// </summary>
internal static class DeltaKernelVacuum
{
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="retentionHours">How long removed files are kept; the table's retention when null.</param>
    /// <param name="enforceRetention">Refuse a retention shorter than the table's.</param>
    /// <param name="dryRun">Only report what would be deleted.</param>
    /// <param name="full">List the whole table, so files no commit references go too (the default, as in Spark); else only the files the log removed (Spark's VACUUM LITE).</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    public static VacuumResult Vacuum(
        string tablePath, double? retentionHours = null, bool enforceRetention = true, bool dryRun = false, bool full = true,
        CloudArgs? cloud = null) =>
        DualMode.Sync(VacuumAsync(tablePath, retentionHours, enforceRetention, dryRun, full, cloud, async: false, default));

    /// <inheritdoc cref="Vacuum"/>
    /// <param name="async">Whether to run asynchronously (false: on the calling thread, complete when it returns).</param>
    /// <param name="cancellationToken">Cancels the vacuum between its deletes.</param>
    public static async ValueTask<VacuumResult> VacuumAsync(
        string tablePath, double? retentionHours, bool enforceRetention, bool dryRun, bool full, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken)
    {
        if (retentionHours < 0) throw new ArgumentOutOfRangeException(nameof(retentionHours), "The retention cannot be negative.");
        DmlTable table = await DmlTable.OpenAsync(tablePath, cloud, async, cancellationToken).ConfigureAwait(false);
        try
        {
            return await Kaminari.Seseragi.Lakehouse.Delta.Vacuum.RunAsync(
                table.FileSystem, table.Snapshot,
                retentionHours is double hours ? TimeSpan.FromHours(hours) : null,
                enforceRetention, dryRun, full ? VacuumMode.Full : VacuumMode.Lite, null, async, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            await table.CloseAsync(async).ConfigureAwait(false);
        }
    }
}
