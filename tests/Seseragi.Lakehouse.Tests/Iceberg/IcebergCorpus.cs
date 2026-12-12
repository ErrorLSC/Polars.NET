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

    /// <summary>
    /// The prefix of the tables of the Avro corpus (the same tables with Avro data and delete files, generated with
    /// ICE_FORMAT=avro under <see cref="GeneratedRoot"/>/avro): <c>avro/types_v2</c>.
    /// </summary>
    public const string Avro = "avro/";

    /// <summary>
    /// The prefix of the tables of the ORC corpus (the same tables with ORC data and delete files, generated with
    /// ICE_FORMAT=orc under <see cref="GeneratedRoot"/>/orc): <c>orc/types_v2</c>.
    /// </summary>
    public const string Orc = "orc/";

    private static readonly Lazy<JsonDocument> Index = new(() => JsonDocument.Parse(File.ReadAllBytes(Path.Combine(Root, "corpus.json"))));

    private static readonly Lazy<JsonDocument> AvroIndex = new(() => JsonDocument.Parse(File.ReadAllBytes(Path.Combine(Root, "avro", "corpus.json"))));

    private static readonly Lazy<JsonDocument> OrcIndex = new(() => JsonDocument.Parse(File.ReadAllBytes(Path.Combine(Root, "orc", "corpus.json"))));

    /// <summary>The corpus's description of the tables (corpus.json's <c>tables</c>).</summary>
    public static JsonElement Tables => Index.Value.RootElement.GetProperty("tables");

    /// <summary>Every table's name (of the Parquet corpus).</summary>
    public static IEnumerable<string> TableNames => Tables.EnumerateObject().Select(t => t.Name);

    /// <summary>Every table's name of the Avro corpus, prefixed (<see cref="Avro"/>).</summary>
    public static IEnumerable<string> AvroTableNames => AvroIndex.Value.RootElement.GetProperty("tables").EnumerateObject().Select(t => Avro + t.Name);

    /// <summary>Every table's name of the ORC corpus, prefixed (<see cref="Orc"/>).</summary>
    public static IEnumerable<string> OrcTableNames => OrcIndex.Value.RootElement.GetProperty("tables").EnumerateObject().Select(t => Orc + t.Name);

    /// <summary>Whether a table is of the Avro corpus.</summary>
    public static bool IsAvro(string name) => name.StartsWith(Avro, StringComparison.Ordinal);

    /// <summary>Whether a table is of the ORC corpus.</summary>
    public static bool IsOrc(string name) => name.StartsWith(Orc, StringComparison.Ordinal);

    // The corpus prefix of a table (null: the Parquet corpus).
    private static string? PrefixOf(string name) => IsAvro(name) ? Avro : IsOrc(name) ? Orc : null;

    /// <summary>A table's name in its corpus (the prefix left out).</summary>
    public static string Bare(string name) => PrefixOf(name) is { } prefix ? name[prefix.Length..] : name;

    /// <summary>The corpus's entry for a table.</summary>
    public static JsonElement Table(string name) => PrefixOf(name) switch
    {
        Avro => AvroIndex.Value.RootElement.GetProperty("tables").GetProperty(Bare(name)),
        Orc => OrcIndex.Value.RootElement.GetProperty("tables").GetProperty(Bare(name)),
        _ => Tables.GetProperty(name),
    };

    /// <summary>A case's expected rows file (its corpus's relative <c>file</c>), in the corpus copy.</summary>
    public static string ExpectedFile(string table, string relative) =>
        PrefixOf(table) is { } prefix ? Path.Combine(Root, prefix.TrimEnd('/'), relative) : Path.Combine(Root, relative);

    /// <summary>Whether pyiceberg wrote the table (its directory and metadata file differ from Spark's).</summary>
    public static bool IsPyiceberg(string name) => Table(name).GetProperty("writer").GetString() == "pyiceberg";

    /// <summary>A table's directory, as the metadata names it (under <see cref="GeneratedRoot"/>).</summary>
    public static string TableLocation(string name) =>
        PrefixOf(name) is { } prefix ? $"{GeneratedRoot}/{prefix}warehouse/db/{Bare(name)}"
        : IsPyiceberg(name) ? $"{GeneratedRoot}/pyiceberg/warehouse/db/{name}" : $"{GeneratedRoot}/warehouse/db/{name}";

    /// <summary>A pyiceberg table's current metadata file (catalog-named: its directory alone does not tell it), else null.</summary>
    public static string? MetadataFile(string name) =>
        Table(name).TryGetProperty("metadata_location", out JsonElement location) ? $"{GeneratedRoot}/{location.GetString()}" : null;

    /// <summary>The table's storage, rooted at its directory, reading the corpus where its metadata points.</summary>
    public static IFileSystem Storage(string name) => new Remapped(TableLocation(name));

    private static readonly Lazy<JsonDocument> LineageIndex = new(() => JsonDocument.Parse(File.ReadAllBytes(Path.Combine(Root, "lineage", "corpus.json"))));

    /// <summary>
    /// The row lineage corpus (TestData/iceberg/lineage, gen_lineage_corpus.py): its tables, each with every snapshot's
    /// rows as Spark reads them with <c>_row_id</c> and <c>_last_updated_sequence_number</c> (<c>[id, row id, sequence]</c>).
    /// </summary>
    public static JsonElement LineageTables => LineageIndex.Value.RootElement.GetProperty("tables");

    /// <summary>A lineage corpus table's directory, as its metadata names it.</summary>
    public static string LineageLocation(string name) => $"{GeneratedRoot}/lineage/warehouse/db/{name}";

    /// <summary>A lineage corpus table's storage (as <see cref="Storage"/>).</summary>
    public static IFileSystem LineageStorage(string name) => new Remapped(LineageLocation(name));

    /// <summary>
    /// A local file system rooted at a table directory under the generated root, every path under that root (as a plain
    /// path, <c>file:/...</c> or <c>file:///...</c>) read from the corpus copy instead.
    /// </summary>
    private sealed class Remapped(string generatedTableDirectory) : IFileSystem
    {
        private readonly LocalFileSystem _local = new(Map(generatedTableDirectory));

        public ValueTask<IReadOnlyList<FileEntry>> ListAsync(string directory, string? startFrom, bool async, CancellationToken cancellationToken) =>
            _local.ListAsync(Map(directory), startFrom, async, cancellationToken);

        public ValueTask<bool> TryReadAllAsync(string path, IBufferWriter<byte> into, bool async, CancellationToken cancellationToken) =>
            _local.TryReadAllAsync(Map(path), into, async, cancellationToken);

        public ValueTask<FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string? version, bool async,
            CancellationToken cancellationToken) =>
            _local.ReadRangeAsync(Map(path), offset, destination, version, async, cancellationToken);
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
