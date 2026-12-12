using System.Text;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>
/// Tables at a path, as Iceberg's Hadoop catalog keeps them: the metadata files <c>metadata/vN.metadata.json</c>, a
/// commit the creation of the next one (put-if-absent: of two writers, one wins), then <c>version-hint.text</c> naming
/// it (readers follow the versions after a hint that lags).
/// </summary>
internal static class PathTables
{
    /// <summary>Creates a table at the root of <paramref name="fileSystem"/>: its first metadata file, then the hint.</summary>
    /// <exception cref="IcebergException">A table is there already (or another writer created one meanwhile).</exception>
    public static void Create(IWritableFileSystem fileSystem, NewTableMetadata table, string shown) =>
        DualMode.Sync(CreateAsync(fileSystem, table, shown, async: false, default));

    /// <inheritdoc cref="Create"/>
    public static async ValueTask CreateAsync(IWritableFileSystem fileSystem, NewTableMetadata table, string shown, bool async, CancellationToken cancellationToken)
    {
        await RefuseExistingAsync(fileSystem, shown, async, cancellationToken).ConfigureAwait(false);
        using NativeBufferWriter json = MetadataJson.Create(table);
        if (!await fileSystem.TryCreateAsync(MetadataPath(1), json.WrittenMemory, async, cancellationToken).ConfigureAwait(false))
            throw new IcebergException($"An Iceberg table was created at {shown} meanwhile.");
        await WriteHintAsync(fileSystem, 1, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// A table to be created at the root of <paramref name="fileSystem"/> by its first commit, as Iceberg's create
    /// transactions (Spark's CREATE TABLE AS SELECT) make one: nothing is written now; a <see cref="PathTarget"/> over it
    /// creates the first metadata file with the first snapshot (or, with <see cref="PathTarget.CommitCreateAsync"/>,
    /// without one), so a write that fails leaves no table.
    /// </summary>
    /// <returns>The table, of version 0 (none written); the caller disposes it.</returns>
    /// <exception cref="IcebergException">A table is there already.</exception>
    public static async ValueTask<PathTable> StageAsync(IWritableFileSystem fileSystem, NewTableMetadata table, string shown, bool async,
        CancellationToken cancellationToken)
    {
        await RefuseExistingAsync(fileSystem, shown, async, cancellationToken).ConfigureAwait(false);
        NativeBufferWriter json = MetadataJson.Create(table);
        try
        {
            return new PathTable(MetadataParser.Parse(json.WrittenSpan), 0, json, null);
        }
        catch
        {
            json.Dispose();
            throw;
        }
    }

    /// <summary>The metadata file of version <paramref name="version"/>, relative to the table.</summary>
    public static string MetadataPath(int version) => $"metadata/v{version}.metadata.json";

    /// <summary>Names version <paramref name="version"/> in the hint (readers that find it lagging follow the versions after it).</summary>
    public static void WriteHint(IWritableFileSystem fileSystem, int version) =>
        DualMode.Sync(WriteHintAsync(fileSystem, version, async: false, default));

    /// <inheritdoc cref="WriteHint"/>
    public static async ValueTask WriteHintAsync(IWritableFileSystem fileSystem, int version, bool async, CancellationToken cancellationToken) =>
        await fileSystem.OverwriteAsync("metadata/version-hint.text", Encoding.ASCII.GetBytes(version.ToString(System.Globalization.CultureInfo.InvariantCulture)),
            async, cancellationToken).ConfigureAwait(false);

    /// <summary>Refuses a location that holds a table's metadata already (any metadata file, a hint).</summary>
    private static async ValueTask RefuseExistingAsync(IWritableFileSystem fileSystem, string shown, bool async, CancellationToken cancellationToken)
    {
        IReadOnlyList<FileEntry> files = await fileSystem.ListAsync("metadata", null, async, cancellationToken).ConfigureAwait(false);
        if (files.Any(static f => f.Path.EndsWith(".metadata.json", StringComparison.Ordinal) || f.Path.EndsWith(".metadata.json.gz", StringComparison.Ordinal)
                                  || f.Path.EndsWith("version-hint.text", StringComparison.Ordinal)))
            throw new IcebergException($"An Iceberg table exists at {shown} already.");
    }

    /// <summary>The table at the root of <paramref name="fileSystem"/>, checked to be one this writer commits to.</summary>
    /// <param name="fileSystem">The table's storage.</param>
    /// <param name="location">Where the table was opened (its location in the metadata must be this one).</param>
    /// <returns>Null when there is no table; the caller disposes the table.</returns>
    /// <exception cref="IcebergException">The table is not of format version 2 or 3, its current metadata file is not a
    /// path table's (<c>vN.metadata.json</c>), or its metadata names another location.</exception>
    public static PathTable? Load(IFileSystem fileSystem, string location) =>
        DualMode.Sync(LoadAsync(fileSystem, location, async: false, default));

    /// <inheritdoc cref="Load"/>
    public static ValueTask<PathTable?> LoadAsync(IFileSystem fileSystem, string location, bool async, CancellationToken cancellationToken) =>
        LoadAsync(fileSystem, location, anyFormatVersion: false, async, cancellationToken);

    /// <inheritdoc cref="Load"/>
    /// <param name="fileSystem">The table's storage.</param>
    /// <param name="location">Where the table was opened (its location in the metadata must be this one).</param>
    /// <param name="anyFormatVersion">Whether a table of any format version this kernel reads is loaded (for commits that
    /// change only what every version holds alike: snapshots removed, refs); else versions 2 and 3 only.</param>
    /// <param name="async">Whether to run asynchronously.</param>
    /// <param name="cancellationToken">Cancels the load.</param>
    public static async ValueTask<PathTable?> LoadAsync(IFileSystem fileSystem, string location, bool anyFormatVersion, bool async, CancellationToken cancellationToken)
    {
        TableMetadata metadata;
        string path;
        try
        {
            (metadata, path) = await MetadataFiles.LoadAsync(fileSystem, null, async, cancellationToken).ConfigureAwait(false);
        }
        catch (IcebergTableNotFoundException)
        {
            return null;
        }
        if (metadata.FormatVersion is not (2 or 3) && !anyFormatVersion)
            throw new IcebergException(metadata.FormatVersion < MetadataJson.FormatVersion
                ? $"The table at {location} is of format version {metadata.FormatVersion}; this writer writes version 2 and 3 tables. Upgrade it in "
                  + "place first (set its property format-version to 2 or 3, as Spark's ALTER TABLE ... SET TBLPROPERTIES ('format-version'='2') does: "
                  + "it rewrites no data, and cannot be undone)."
                : $"The table at {location} is of format version {metadata.FormatVersion}; this writer writes version 2 and 3 tables.");
        int version = MetadataFiles.Version(path[(path.LastIndexOf('/') + 1)..])
            ?? throw new IcebergException($"The current metadata file of the table at {location} is '{path}', which a catalog names: write the table "
                                          + "through its catalog, not at its path.");
        if (!SameLocation(metadata.Location, location))
            throw new IcebergException($"The table at {location} names its location '{metadata.Location}' in its metadata; a table is written where its "
                                       + "metadata says it is.");
        return new PathTable(metadata, version, (await MetadataFiles.ReadAsync(fileSystem, path, async, cancellationToken).ConfigureAwait(false))!, path);
    }

    /// <summary>Whether a metadata location names the directory a table was opened at (<c>file:</c> forms of a local path alike).</summary>
    internal static bool SameLocation(string metadataLocation, string opened) => Plain(metadataLocation) == Plain(opened);

    /// <summary>
    /// A file's location relative to <paramref name="directory"/> (<c>file:</c> forms of a local path alike), as a store
    /// rooted there names it; null when the file is not under it.
    /// </summary>
    internal static string? Relative(string file, string directory)
    {
        string f = Plain(file), d = Plain(directory);
        return f.Length > d.Length + 1 && f.StartsWith(d, StringComparison.Ordinal) && f[d.Length] == '/' ? f[(d.Length + 1)..] : null;
    }

    /// <summary>A location without the <c>file:</c> scheme of a local one (Spark's and Java's form of a local path) and a trailing slash.</summary>
    internal static string Plain(string location)
    {
        string l = location.Trim().TrimEnd('/');
        if (l.StartsWith("file:", StringComparison.Ordinal)) l = "/" + l["file:".Length..].TrimStart('/');
        return l;
    }
}
