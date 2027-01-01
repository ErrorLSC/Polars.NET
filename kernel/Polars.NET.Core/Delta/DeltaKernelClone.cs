using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Storage;

namespace Polars.NET.Core.Delta;

/// <summary>
/// Shallow clones (<see cref="ShallowClone"/>) of a table by its path: both storages opened, which one set of cloud
/// settings is to reach. The public Delta API calls it.
/// </summary>
internal static class DeltaKernelClone
{
    /// <summary>Clones the source (at a version or a time, else its latest) into an empty location; returns 0.</summary>
    /// <param name="sourcePath">The source table: a local directory or a cloud URL.</param>
    /// <param name="targetPath">Where the clone goes: nothing there yet; both local, or both in buckets of one provider.</param>
    /// <param name="version">The source version; null for the latest (or the one <paramref name="timestamp"/> picks).</param>
    /// <param name="timestamp">The source version current at this time; null for the latest.</param>
    /// <param name="properties">Table properties set on the clone, over the source's.</param>
    /// <param name="cloud">Cloud settings, for both tables.</param>
    /// <exception cref="DeltaTableNotFoundException">There is no source table.</exception>
    /// <exception cref="DeltaException">The source cannot be read or is catalog-managed, the target is not empty or lies
    /// inside the source, one is local and the other in a bucket, the two are in buckets of different providers, or the
    /// clone cannot be committed.</exception>
    public static long Clone(
        string sourcePath, string targetPath, long? version, DateTimeOffset? timestamp, IReadOnlyDictionary<string, string>? properties,
        CloudArgs? cloud = null) =>
        DualMode.Sync(CloneAsync(sourcePath, targetPath, version, timestamp, properties, cloud, async: false, default));

    /// <inheritdoc cref="Clone"/>
    public static async ValueTask<long> CloneAsync(string sourcePath, string targetPath, long? version, DateTimeOffset? timestamp, IReadOnlyDictionary<string, string>? properties, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(sourcePath);
        ArgumentException.ThrowIfNullOrEmpty(targetPath);
        if (version is not null && timestamp is not null) throw new ArgumentException("Give a version or a timestamp, not both.");
        var (sourceRoot, targetRoot) = ShallowClone.Roots(sourcePath, targetPath);
        if (CloudArgs.Local.WithProviderFrom(sourceRoot).Provider is var from && CloudArgs.Local.WithProviderFrom(targetRoot).Provider is var to && from != to)
            throw new DeltaException($"Cannot clone {sourcePath} into {targetPath}: the source lies with {from} and the target with {to}; "
                                     + "the clone reads the source's files with the target's settings, so both must lie with one provider.");

        var (source, _) = await TableStorage.OpenAsync(sourcePath, cloud, async, cancellationToken).ConfigureAwait(false);
        IWritableFileSystem target = (await TableStorage.OpenAsync(targetPath, cloud, async, cancellationToken).ConfigureAwait(false)).Store;
        try
        {
            return await ShallowClone.CloneAsync(source, sourcePath, target, targetPath, version, timestamp, properties, async, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            (source as IDisposable)?.Dispose();
            (target as IDisposable)?.Dispose();
        }
    }
}

/// <summary>Converts a directory of Parquet files into a Delta table in place (see <see cref="ConvertToDelta"/>).</summary>
internal static class DeltaKernelConvert
{
    /// <summary>Converts; returns 0, or null when the directory holds a Delta table already.</summary>
    /// <param name="path">The directory: a local directory or a cloud URL.</param>
    /// <param name="partitionSchema">The partition columns and their types; null for none.</param>
    /// <param name="collectStatistics">Give each file the statistics of its footer.</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    public static long? Convert(string path, Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType? partitionSchema, bool collectStatistics, CloudArgs? cloud = null) =>
        DualMode.Sync(ConvertAsync(path, partitionSchema, collectStatistics, cloud, async: false, default));

    /// <inheritdoc cref="Convert"/>
    public static async ValueTask<long?> ConvertAsync(string path, Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType? partitionSchema, bool collectStatistics, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(path);
        IWritableFileSystem store = (await TableStorage.OpenAsync(path, cloud, async, cancellationToken).ConfigureAwait(false)).Store;
        try
        {
            long? version = await ConvertToDelta.ConvertAsync(store, partitionSchema, collectStatistics, null, async, cancellationToken).ConfigureAwait(false);
            if (version is long committed) await TableCommits.TryCheckpointAsync(store, path, committed, async).ConfigureAwait(false);
            return version;
        }
        finally
        {
            (store as IDisposable)?.Dispose();
        }
    }
}
