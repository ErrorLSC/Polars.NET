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
    /// current one: false when another writer committed first (<see cref="Refresh"/> then reads the table as it is).
    /// </summary>
    /// <exception cref="IcebergCommitStateUnknownException">Whether the commit took is not known.</exception>
    bool TryCommit(Snapshot snapshot);

    /// <summary>Reads the table as it is now.</summary>
    void Refresh();
}
