#nullable enable
using System.Buffers;
using System.Text.Json;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// The Iceberg read corpus in TestData/iceberg (Spark 4.1.1 + Iceberg 1.12 and pyiceberg 0.12; generators beside it):
/// its tables, their cases and expected rows, and the storage that reads them. The tables were written under
/// <see cref="GeneratedRoot"/> and their metadata names absolute paths there; <see cref="Storage"/> maps that prefix
/// to the copy in TestData.
/// </summary>
internal static class IcebergCorpus
{
    /// <summary>Where the generators wrote the corpus (the prefix of every path in its metadata).</summary>
    public const string GeneratedRoot = "/tmp/iceberg-corpus";

    /// <summary>The corpus in the test output.</summary>
    public static string Root { get; } = Path.Combine(AppContext.BaseDirectory, "TestData", "iceberg");

    private static readonly Lazy<JsonDocument> Index = new(() => JsonDocument.Parse(File.ReadAllBytes(Path.Combine(Root, "corpus.json"))));

    /// <summary>The corpus's description of the tables (corpus.json's <c>tables</c>).</summary>
    public static JsonElement Tables => Index.Value.RootElement.GetProperty("tables");

    /// <summary>Every table's name.</summary>
    public static IEnumerable<string> TableNames => Tables.EnumerateObject().Select(t => t.Name);

    /// <summary>The corpus's entry for a table.</summary>
    public static JsonElement Table(string name) => Tables.GetProperty(name);

    /// <summary>Whether pyiceberg wrote the table (its directory and metadata file differ from Spark's).</summary>
    public static bool IsPyiceberg(string name) => Table(name).GetProperty("writer").GetString() == "pyiceberg";

    /// <summary>A table's directory, as the metadata names it (under <see cref="GeneratedRoot"/>).</summary>
    public static string TableLocation(string name) =>
        IsPyiceberg(name) ? $"{GeneratedRoot}/pyiceberg/warehouse/db/{name}" : $"{GeneratedRoot}/warehouse/db/{name}";

    /// <summary>A pyiceberg table's current metadata file (catalog-named: its directory alone does not tell it), else null.</summary>
    public static string? MetadataFile(string name) =>
        Table(name).TryGetProperty("metadata_location", out JsonElement location) ? $"{GeneratedRoot}/{location.GetString()}" : null;

    /// <summary>The table's storage, rooted at its directory, reading the corpus where its metadata points.</summary>
    public static IFileSystem Storage(string name) => new Remapped(TableLocation(name));

    /// <summary>
    /// A local file system rooted at a table directory under the generated root, every path under that root (as a plain
    /// path, <c>file:/...</c> or <c>file:///...</c>) read from the corpus copy instead.
    /// </summary>
    private sealed class Remapped(string generatedTableDirectory) : IFileSystem
    {
        private readonly LocalFileSystem _local = new(Map(generatedTableDirectory));

        public IReadOnlyList<FileEntry> List(string directory, string? startFrom = null) => _local.List(Map(directory), startFrom);

        public bool TryReadAll(string path, IBufferWriter<byte> into) => _local.TryReadAll(Map(path), into);

        public int ReadRange(string path, long offset, Span<byte> destination) => _local.ReadRange(Map(path), offset, destination);
    }

    /// <summary>
    /// Where a path the metadata names (under the generated root, as a plain path, <c>file:/...</c> or
    /// <c>file:///...</c>) is in the corpus copy; a relative path is left as it is.
    /// </summary>
    public static string Map(string path)
    {
        foreach (string prefix in (string[])["file://" + GeneratedRoot, "file:" + GeneratedRoot, GeneratedRoot])
        {
            if (path.StartsWith(prefix, StringComparison.Ordinal) && (path.Length == prefix.Length || path[prefix.Length] == '/'))
                return Root + path[prefix.Length..];
        }
        if (path.Contains(':') || path.StartsWith('/'))
            throw new InvalidOperationException($"The corpus reads only paths under {GeneratedRoot}, not '{path}'.");
        return path; // relative to the table directory
    }
}

/// <summary>A new directory under the temporary directory, deleted with what it holds when disposed.</summary>
/// <param name="prefix">The start of its name.</param>
internal sealed class TempDirectory(string prefix) : IDisposable
{
    /// <summary>Its path.</summary>
    public string Path { get; } = Directory.CreateTempSubdirectory(prefix).FullName;

    public void Dispose()
    {
        if (Directory.Exists(Path)) Directory.Delete(Path, recursive: true);
    }
}
