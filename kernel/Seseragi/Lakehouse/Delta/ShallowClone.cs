using System.Globalization;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Log;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Storage;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>
/// Shallow clones, as Spark's <c>CREATE TABLE … SHALLOW CLONE</c>: a new table whose version 0 refers to the source's
/// data files (and deletion vector files) by their absolute paths, copying none.
/// </summary>
internal static class ShallowClone
{
    /// <summary>The operation name, as Spark records it.</summary>
    public const string Operation = "CLONE";

    /// <summary>The two locations normalized, before either is opened.</summary>
    /// <param name="sourcePath">The source table: a local directory or a URL.</param>
    /// <param name="targetPath">Where the clone goes.</param>
    /// <exception cref="DeltaException">One is local and the other in a bucket, or the target lies inside the source.</exception>
    public static (string Source, string Target) Roots(string sourcePath, string targetPath)
    {
        string sourceRoot = Root(sourcePath), targetRoot = Root(targetPath);
        // A clone refers to the source's files: it reads them where they are, in its bucket or another of the provider.
        if (StorageLocations.IsUrl(sourceRoot) != StorageLocations.IsUrl(targetRoot))
            throw new DeltaException($"Cannot clone {sourcePath} into {targetPath}: a clone refers to the source's files, so both must be local, or both in buckets.");
        if (sourceRoot == targetRoot || targetRoot.StartsWith(sourceRoot + "/", StringComparison.Ordinal))
            throw new DeltaException($"Cannot clone {sourcePath} into {targetPath}: the clone cannot be inside the source table.");
        return (sourceRoot, targetRoot);
    }

    /// <summary>Clones the source (at a version or a time, else its latest) into an empty location; returns 0.</summary>
    /// <param name="source">The source table's storage.</param>
    /// <param name="sourcePath">Its location, as it was given.</param>
    /// <param name="target">The storage of the clone, which refers to the source's files where they are: it is to reach them.</param>
    /// <param name="targetPath">Its location, as it was given.</param>
    /// <param name="version">The source version; null for the latest (or the one <paramref name="timestamp"/> picks).</param>
    /// <param name="timestamp">The source version current at this time; null for the latest.</param>
    /// <param name="properties">Table properties set on the clone, over the source's.</param>
    /// <param name="async">Whether to run asynchronously.</param>
    /// <param name="cancellationToken">Cancels the clone until its commit is sent.</param>
    /// <exception cref="DeltaTableNotFoundException">There is no source table.</exception>
    /// <exception cref="DeltaException">The source cannot be read or is catalog-managed, the target is not empty or lies
    /// inside the source, or the clone cannot be committed.</exception>
    public static async ValueTask<long> CloneAsync(
        IFileSystem source, string sourcePath, IWritableFileSystem target, string targetPath, long? version, DateTimeOffset? timestamp,
        IReadOnlyDictionary<string, string>? properties, bool async, CancellationToken cancellationToken)
    {
        string sourceRoot = Roots(sourcePath, targetPath).Source;
        Snapshot latest = await TableCommits.TryLoadAsync(source, async, cancellationToken).ConfigureAwait(false) ?? throw new DeltaTableNotFoundException($"No Delta table at {sourcePath}.");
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
            .Where(p => p.Key is not (CommitTimeline.EnablementVersionKey or CommitTimeline.EnablementTimestampKey))
            .ToDictionary(StringComparer.Ordinal);
        foreach (var (key, value) in DeltaProperties.Checked(properties, refuseUnknown: false)) configuration[key] = value;
        // The source's protocol, raised for what the properties turn on.
        ProtocolAction needed = TableDefinitions.ProtocolFor(snapshot.Schema, configuration, out Dictionary<string, string> kept);
        ProtocolAction protocol = TableDefinitions.AtLeast(snapshot.Protocol, needed);
        MetadataAction metadata = new()
        {
            Id = Guid.NewGuid().ToString(), Name = snapshot.Metadata.Name, Description = snapshot.Metadata.Description,
            FormatProvider = snapshot.Metadata.FormatProvider, FormatOptions = snapshot.Metadata.FormatOptions,
            SchemaString = snapshot.Metadata.SchemaString, PartitionColumns = snapshot.Metadata.PartitionColumns,
            Configuration = kept, CreatedTime = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        };
        Transaction transaction = Transaction.Create(target, protocol, metadata, Operation)
            .WithParameter("source", $"delta.`{sourceRoot}`")
            .WithParameter("sourceVersion", snapshot.Version.ToString(CultureInfo.InvariantCulture))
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
