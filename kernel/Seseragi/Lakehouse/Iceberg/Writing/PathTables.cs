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
}
