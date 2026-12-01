using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>
/// The table a snapshot is committed to: its metadata as an attempt finds it, and how a snapshot made on that
/// metadata becomes the table's (a path's next metadata file, a catalog's commit).
/// </summary>
internal interface ICommitTarget : IDisposable
{
    /// <summary>The table, as messages name it.</summary>
    string Name { get; }

    /// <summary>The table's metadata as the current attempt finds it.</summary>
    TableMetadata Metadata { get; }

    /// <summary>
    /// Makes <paramref name="snapshot"/> (made on <see cref="Metadata"/>; its parent the current snapshot) the table's
    /// current one: false when another writer committed first (<see cref="RefreshAsync"/> then reads the table as it is).
    /// Asynchronously or (<paramref name="async"/> false) on the calling thread; never cancelled once sent: the commit
    /// either lands or it does not.
    /// </summary>
    /// <exception cref="IcebergCommitStateUnknownException">Whether the commit took is not known.</exception>
    ValueTask<bool> TryCommitAsync(Snapshot snapshot, bool async);

    /// <summary>Reads the table as it is now.</summary>
    ValueTask RefreshAsync(bool async, CancellationToken cancellationToken);
}

/// <summary>The blocking forms of <see cref="ICommitTarget"/>'s calls (each done on the calling thread).</summary>
internal static class CommitTargets
{
    /// <inheritdoc cref="ICommitTarget.TryCommitAsync"/>
    public static bool TryCommit(this ICommitTarget target, Snapshot snapshot) => DualMode.Sync(target.TryCommitAsync(snapshot, async: false));

    /// <inheritdoc cref="ICommitTarget.RefreshAsync"/>
    public static void Refresh(this ICommitTarget target) => DualMode.Sync(target.RefreshAsync(async: false, default));
}
