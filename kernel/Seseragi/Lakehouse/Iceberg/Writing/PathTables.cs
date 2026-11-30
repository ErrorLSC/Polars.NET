using System.Text;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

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
    public static void Create(IWritableFileSystem fileSystem, NewTableMetadata table, string shown)
    {
        RefuseExisting(fileSystem, shown);
        using NativeBufferWriter json = MetadataJson.Create(table);
        if (!fileSystem.TryCreate(MetadataPath(1), json.WrittenMemory))
            throw new IcebergException($"An Iceberg table was created at {shown} meanwhile.");
        WriteHint(fileSystem, 1);
    }

    /// <summary>The metadata file of version <paramref name="version"/>, relative to the table.</summary>
    public static string MetadataPath(int version) => $"metadata/v{version}.metadata.json";

    /// <summary>Names version <paramref name="version"/> in the hint (readers that find it lagging follow the versions after it).</summary>
    public static void WriteHint(IWritableFileSystem fileSystem, int version) =>
        fileSystem.Overwrite("metadata/version-hint.text", Encoding.ASCII.GetBytes(version.ToString(System.Globalization.CultureInfo.InvariantCulture)));

    /// <summary>Refuses a location that holds a table's metadata already (any metadata file, a hint).</summary>
    private static void RefuseExisting(IWritableFileSystem fileSystem, string shown)
    {
        IReadOnlyList<FileEntry> files = fileSystem.List("metadata");
        if (files.Any(static f => f.Path.EndsWith(".metadata.json", StringComparison.Ordinal) || f.Path.EndsWith(".metadata.json.gz", StringComparison.Ordinal)
                                  || f.Path.EndsWith("version-hint.text", StringComparison.Ordinal)))
            throw new IcebergException($"An Iceberg table exists at {shown} already.");
    }

    /// <summary>The table at the root of <paramref name="fileSystem"/>, checked to be one this writer commits to.</summary>
    /// <param name="fileSystem">The table's storage.</param>
    /// <param name="location">Where the table was opened (its location in the metadata must be this one).</param>
    /// <returns>Null when there is no table; the caller disposes the table.</returns>
    /// <exception cref="IcebergException">The table is not of format version 2, its current metadata file is not a
    /// path table's (<c>vN.metadata.json</c>), or its metadata names another location.</exception>
    public static PathTable? Load(IFileSystem fileSystem, string location)
    {
        TableMetadata metadata;
        string path;
        try
        {
            (metadata, path) = MetadataFiles.Load(fileSystem);
        }
        catch (IcebergTableNotFoundException)
        {
            return null;
        }
        if (metadata.FormatVersion != MetadataJson.FormatVersion)
            throw new IcebergException(metadata.FormatVersion < MetadataJson.FormatVersion
                ? $"The table at {location} is of format version {metadata.FormatVersion}; this writer writes version 2 tables only. Upgrade it in "
                  + "place first (set its property format-version to 2, as Spark's ALTER TABLE ... SET TBLPROPERTIES ('format-version'='2') does: "
                  + "it rewrites no data, and cannot be undone)."
                : $"The table at {location} is of format version {metadata.FormatVersion}; this writer writes version 2 tables only.");
        int version = MetadataFiles.Version(path[(path.LastIndexOf('/') + 1)..])
            ?? throw new IcebergException($"The current metadata file of the table at {location} is '{path}', which a catalog names: write the table "
                                          + "through its catalog, not at its path.");
        if (!SameLocation(metadata.Location, location))
            throw new IcebergException($"The table at {location} names its location '{metadata.Location}' in its metadata; a table is written where its "
                                       + "metadata says it is.");
        return new PathTable(metadata, version, MetadataFiles.Read(fileSystem, path)!);
    }

    /// <summary>Whether a metadata location names the directory a table was opened at (<c>file:</c> forms of a local path alike).</summary>
    internal static bool SameLocation(string metadataLocation, string opened)
    {
        return Plain(metadataLocation) == Plain(opened);

        static string Plain(string location)
        {
            string l = location.Trim().TrimEnd('/');
            if (l.StartsWith("file:", StringComparison.Ordinal)) l = "/" + l["file:".Length..].TrimStart('/');
            return l;
        }
    }
}
