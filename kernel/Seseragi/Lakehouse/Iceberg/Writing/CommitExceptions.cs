namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>Another writer's commit conflicts with a change being committed: the change is to be made again on the table as it is now.</summary>
internal sealed class IcebergCommitConflictException(string message) : IcebergException(message);

/// <summary>Whether a catalog committed a change is not known (it answered 5xx, or not at all): the files written are kept.</summary>
internal sealed class IcebergCommitStateUnknownException(string message, Exception? inner = null) : IcebergException(message, inner);
