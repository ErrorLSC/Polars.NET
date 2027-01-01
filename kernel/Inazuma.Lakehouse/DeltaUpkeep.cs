using Kaminari.Samidare.Sql;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Engine;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Lakehouse;

/// <summary>What is done with the versions of a table and the files only the old ones have: one brought back, files deleted.</summary>
internal static class DeltaUpkeep
{
    /// <summary>The table at one of its versions, whatever it is now.</summary>
    /// <param name="directory">Its directory.</param>
    /// <param name="name">Its name in statements, for a refusal.</param>
    /// <param name="version">The version.</param>
    /// <param name="async">Whether the log is waited for without a thread.</param>
    /// <param name="cancellationToken">Ends it.</param>
    /// <exception cref="SqlTableUnreadable">There is no such version.</exception>
    /// <exception cref="DeltaTableNotFoundException">There is no table.</exception>
    public static async ValueTask<DeltaTable> OpenAsync(string directory, string name, SqlTableVersion version, bool async, CancellationToken cancellationToken)
    {
        try
        {
            return await DeltaTable.OpenAsync(directory, version is SqlTableVersion.Number n ? n.Item : null, version is SqlTableVersion.Time t ? t.Item : null, async, cancellationToken).ConfigureAwait(false);
        }
        catch (DeltaException e) when (IsOfVersion(e))
        {
            throw NoVersion(name, e);
        }
    }

    /// <summary>Makes the table again what it was at a version, by one more: its rows, its columns and its properties.</summary>
    /// <param name="target">The table.</param>
    /// <param name="name">Its name in statements, for a refusal.</param>
    /// <param name="version">The version.</param>
    /// <param name="async">Whether files and the log are waited for without a thread.</param>
    /// <param name="cancellationToken">Ends it, until its commit is sent.</param>
    /// <exception cref="SqlTableUnreadable">There is no such version, or files of it were deleted.</exception>
    /// <exception cref="DeltaCommitConflictException">Another writer changed the table.</exception>
    public static async ValueTask RestoreAsync(DeltaTarget target, string name, SqlTableVersion version, bool async, CancellationToken cancellationToken)
    {
        LocalFileSystem files = new(target.Directory);
        Snapshot then;
        try
        {
            then = version is SqlTableVersion.Number n
                ? await Snapshot.LoadAsync(files, n.Item, async, cancellationToken).ConfigureAwait(false)
                : await Snapshot.LoadAsOfAsync(files, ((SqlTableVersion.Time)version).Item, async, cancellationToken).ConfigureAwait(false);
        }
        catch (DeltaException e) when (IsOfVersion(e))
        {
            throw NoVersion(name, e);
        }
        try
        {
            RestoreResult done = await Restore.RunAsync(files, target.Snapshot!, then, ignoreMissingFiles: false, protocolDowngradeAllowed: false, null, async, cancellationToken).ConfigureAwait(false);
            if (done.Version is { } made) await TableCommits.TryCheckpointAsync(files, target.Directory, made, async).ConfigureAwait(false);
        }
        catch (DeltaFilesMissingException e)
        {
            throw Refused($"{e.Files.Count} {(e.Files.Count == 1 ? "file" : "files")} of version {e.Version} of {name} {(e.Files.Count == 1 ? "is" : "are")} no longer there, such as {e.Files[0]}",
                "A VACUUM deletes the files that only versions older than the table keeps have: bring back a later one.");
        }
    }

    /// <summary>Deletes the files that no version has which the table keeps (<c>delta.deletedFileRetentionDuration</c>), and those no version ever had, if they are as old; or only tells them.</summary>
    /// <param name="directory">The table's directory.</param>
    /// <param name="table">What it is now.</param>
    /// <param name="name">Its name in statements, for a refusal.</param>
    /// <param name="hours">How long files are kept, where that is longer; null: as the table says.</param>
    /// <param name="tells">Whether none is deleted.</param>
    /// <param name="async">Whether files and the log are waited for without a thread.</param>
    /// <param name="cancellationToken">Ends it between two files.</param>
    /// <returns>The files, by their paths in the directory.</returns>
    /// <exception cref="SqlTableUnreadable">The table keeps them longer.</exception>
    public static async ValueTask<IReadOnlyList<string>> VacuumAsync(string directory, Snapshot table, string name, double? hours, bool tells, bool async, CancellationToken cancellationToken)
    {
        TimeSpan? kept = hours is { } given ? TimeSpan.FromHours(given) : null;
        if (kept < Checkpoints.Retention(table.Metadata))
        {
            throw Refused(FormattableString.Invariant($"{name} keeps its files for {Checkpoints.Retention(table.Metadata).TotalHours:0.##} hours, longer than {hours:0.##}"),
                "Who reads an older version, and who writes at this moment, needs them. What the table keeps is said by the table, for all who write it: " +
                FormattableString.Invariant($"ALTER TABLE {name} SET TBLPROPERTIES ('{Checkpoints.TombstoneRetentionKey}' = 'interval {Math.Ceiling(hours!.Value):0} hours')."));
        }
        return (await Vacuum.RunAsync(new LocalFileSystem(directory), table, kept, enforceRetention: true, tells, VacuumMode.Full, null, async, cancellationToken).ConfigureAwait(false)).Files;
    }

    /// <summary>Refuses an OPTIMIZE that says otherwise than the table how its rows lie.</summary>
    /// <param name="table">The table.</param>
    /// <param name="name">Its name in statements.</param>
    /// <param name="ordered">Whether the statement has a ZORDER BY.</param>
    /// <param name="chosen">Whether it has a condition.</param>
    /// <param name="full">Whether it says FULL.</param>
    /// <exception cref="SqlTableUnreadable">It does.</exception>
    public static void EnsureLaidOut(Snapshot table, string name, bool ordered, bool chosen, bool full)
    {
        if (Clustering.PhysicalColumns(table.DomainMetadata) is not { Count: > 0 } clustered)
        {
            if (full) throw Refused($"{name} is not clustered, and OPTIMIZE ... FULL clusters all rows of a table anew", $"Leave FULL out, or say by what its rows are to lie first: ALTER TABLE {name} CLUSTER BY (...).");
            return;
        }
        string columns = string.Join(", ", Clustering.Fields(table.Schema, clustered).Select(Clustering.LogicalName));
        if (ordered) throw Refused($"{name} is clustered by {columns}, and its rows are not laid out by others", $"Leave ZORDER BY out: OPTIMIZE {name} clusters what is new. ALTER TABLE {name} CLUSTER BY (...) names other columns.");
        if (chosen) throw Refused($"{name} is clustered by {columns}, and has no partitions to choose from", $"Leave the condition out: OPTIMIZE {name} takes the rows alone that are not clustered yet.");
    }

    /// <summary>A column an OPTIMIZE lays rows out by, as the table writes its name.</summary>
    /// <exception cref="SqlTableUnreadable">There is none, or rows are not laid out by it.</exception>
    public static string ZOrderColumn(Snapshot table, string column)
    {
        try
        {
            return Compaction.ZOrderColumn(table, column);
        }
        catch (DeltaException e)
        {
            throw new SqlTableUnreadable(e.Message.TrimEnd('.'), null);
        }
    }

    // (The log is there and is understood, and has not what was asked for.)
    private static bool IsOfVersion(DeltaException e) => e.GetType() == typeof(DeltaException) && e.InnerException is null;

    private static SqlTableUnreadable NoVersion(string name, DeltaException e) => Refused($"{name}: {e.Message.TrimEnd('.')}", $"DESCRIBE HISTORY {name} lists the versions there are.");

    private static SqlTableUnreadable Refused(string reason, string hint) => new(reason, FSharpOption<string>.Some(hint));
}
