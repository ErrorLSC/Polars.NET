using System.Collections.Frozen;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Storage;
using Polars.NET.Core.Exceptions;
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Storage;

namespace Polars.NET.Core.Delta;

/// <summary>
/// Shallow clones, as Spark's <c>CREATE TABLE … SHALLOW CLONE</c>: a new table whose version 0 refers to the source's
/// data files (and deletion vector files) by their absolute paths, copying none. The public Delta API calls it.
/// </summary>
internal static class DeltaKernelClone
{
    /// <summary>The operation name, as Spark records it.</summary>
    public const string Operation = "CLONE";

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
        string sourceRoot = Root(sourcePath), targetRoot = Root(targetPath);
        // A clone refers to the source's files: it reads them where they are, in its bucket or another of the provider.
        if (StorageLocations.IsUrl(sourceRoot) != StorageLocations.IsUrl(targetRoot))
            throw new DeltaException($"Cannot clone {sourcePath} into {targetPath}: a clone refers to the source's files, so both must be local, or both in buckets.");
        if (CloudArgs.Local.WithProviderFrom(sourceRoot).Provider is var from && CloudArgs.Local.WithProviderFrom(targetRoot).Provider is var to && from != to)
            throw new DeltaException($"Cannot clone {sourcePath} into {targetPath}: the source lies with {from} and the target with {to}; "
                                     + "the clone reads the source's files with the target's settings, so both must lie with one provider.");
        if (sourceRoot == targetRoot || targetRoot.StartsWith(sourceRoot + "/", StringComparison.Ordinal))
            throw new DeltaException($"Cannot clone {sourcePath} into {targetPath}: the clone cannot be inside the source table.");

        var (source, _) = await TableStorage.OpenAsync(sourcePath, cloud, async, cancellationToken).ConfigureAwait(false);
        IWritableFileSystem target = (await TableStorage.OpenAsync(targetPath, cloud, async, cancellationToken).ConfigureAwait(false)).Store;
        try
        {
            Snapshot latest = await DeltaKernelWrite.TryLoadAsync(source, async, cancellationToken).ConfigureAwait(false) ?? throw new DeltaTableNotFoundException($"No Delta table at {sourcePath}.");
            if (CatalogManaged.IsCatalogManaged(latest.Protocol))
                throw new DeltaException($"Cannot clone {sourcePath}: it is a catalog-managed table, read through its catalog only.");
            Snapshot snapshot = version is long v ? await Snapshot.LoadAsync(source, v, async, cancellationToken).ConfigureAwait(false)
                : timestamp is DateTimeOffset t ? await Snapshot.LoadAsOfAsync(source, t, async, cancellationToken).ConfigureAwait(false)
                : latest;
            TableFeatures.EnsureReadable(snapshot.Protocol, snapshot.Metadata);
            if ((await target.ListAllAsync("", async, cancellationToken).ConfigureAwait(false)).Count > 0)
                throw new DeltaException($"Cannot clone into {targetPath}: the location is not empty.");

            // In-commit timestamps of the source start at a version of its own: the clone has them from version 0.
            var configuration = snapshot.Metadata.Configuration
                .Where(p => p.Key is not (Kaminari.Seseragi.Lakehouse.Delta.Log.CommitTimeline.EnablementVersionKey or Kaminari.Seseragi.Lakehouse.Delta.Log.CommitTimeline.EnablementTimestampKey))
                .ToDictionary(StringComparer.Ordinal);
            foreach (var (key, value) in properties ?? FrozenDictionary<string, string>.Empty)
            {
                if (key.StartsWith(Constraints.ConfigurationPrefix, StringComparison.OrdinalIgnoreCase))
                    throw new DeltaException(AlterTable.ConstraintPropertyRefused(key));
                configuration[key] = value;
            }
            // The source's protocol, raised for what the properties turn on.
            ProtocolAction needed = DeltaKernelWrite.ProtocolFor(snapshot.Schema, configuration, out Dictionary<string, string> kept);
            ProtocolAction protocol = DeltaKernelCreate.AtLeast(snapshot.Protocol, needed);
            MetadataAction metadata = new()
            {
                Id = Guid.NewGuid().ToString(), Name = snapshot.Metadata.Name, Description = snapshot.Metadata.Description,
                FormatProvider = snapshot.Metadata.FormatProvider, FormatOptions = snapshot.Metadata.FormatOptions,
                SchemaString = snapshot.Metadata.SchemaString, PartitionColumns = snapshot.Metadata.PartitionColumns,
                Configuration = kept, CreatedTime = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            };
            Transaction transaction = Transaction.Create(target, protocol, metadata, Operation)
                .WithParameter("source", $"delta.`{sourceRoot}`")
                .WithParameter("sourceVersion", snapshot.Version.ToString(System.Globalization.CultureInfo.InvariantCulture))
                .WithMetric("removedFilesSize", 0)
                .WithMetric("numRemovedFiles", 0)
                .WithMetric("sourceTableSize", snapshot.Files.Sum(f => f.Size))
                .WithMetric("numCopiedFiles", 0)
                .WithMetric("copiedFilesSize", 0)
                .WithMetric("sourceNumOfFiles", snapshot.Files.Count);
            foreach (DomainMetadataAction domain in snapshot.DomainMetadata.Values) transaction.Add(domain);
            foreach (AddAction file in snapshot.Files) transaction.Add(Referenced(file, sourceRoot));
            return await transaction.CommitAsync(null, async, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            (source as IDisposable)?.Dispose();
            (target as IDisposable)?.Dispose();
        }
    }

    /// <summary>The source's file as the clone refers to it: by its absolute path, its deletion vector too.</summary>
    private static AddAction Referenced(AddAction file, string sourceRoot) => new()
    {
        Path = Absolute(file.Path, sourceRoot), PartitionValues = file.PartitionValues, Size = file.Size,
        ModificationTime = file.ModificationTime, DataChange = true, Stats = file.Stats, Tags = file.Tags,
        DeletionVector = file.DeletionVector is { StorageType: "u" } dv
            ? new DeletionVectorDescriptor
            {
                StorageType = "p", PathOrInlineDv = Absolute(StorageLocations.Encode(dv.FilePath()), sourceRoot),
                Offset = dv.Offset, SizeInBytes = dv.SizeInBytes, Cardinality = dv.Cardinality,
            }
            : file.DeletionVector,
        BaseRowId = file.BaseRowId, DefaultRowCommitVersion = file.DefaultRowCommitVersion, ClusteringProvider = file.ClusteringProvider,
    };

    /// <summary>
    /// A path of the source as its log writes it (encoded) made absolute, as the clone's log writes it: under the
    /// source's root, encoded too (a local one as Spark writes it, <c>file:/dir/file</c>, which Spark needs to match a
    /// file's deletion vector); one that is absolute already (a clone's) stays.
    /// </summary>
    private static string Absolute(string escaped, string sourceRoot) =>
        StorageLocations.IsAbsolute(Uri.UnescapeDataString(escaped)) ? escaped : StorageLocations.EncodeAbsolute(sourceRoot) + "/" + escaped;

    /// <summary>A table location normalized: a URL without its trailing slash, a local directory made absolute.</summary>
    private static string Root(string path) => StorageLocations.TableLocation(path) is var at && StorageLocations.IsUrl(at)
        ? at.TrimEnd('/')
        : Path.GetFullPath(at).TrimEnd(Path.DirectorySeparatorChar);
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
            if (version is long committed) await DeltaKernelWrite.TryCheckpointAsync(store, path, committed, async).ConfigureAwait(false);
            return version;
        }
        finally
        {
            (store as IDisposable)?.Dispose();
        }
    }
}
