using System.Globalization;
using System.IO.Compression;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

/// <summary>
/// Finds and reads a table's metadata file. Given a metadata file, that one; given only the table's directory, as
/// Iceberg's Hadoop tables find it: the version <c>metadata/version-hint.text</c> names, then the versions after it
/// while they exist (a hint may lag a commit), else the highest <c>metadata/vN.metadata.json</c>. Files a catalog names (<c>NNNNN-uuid.metadata.json</c>) are not guessed at: a failed commit
/// leaves such files behind, so the newest is not necessarily the table's. GZIP-compressed files
/// (<c>vN.gz.metadata.json</c>, <c>vN.metadata.json.gz</c>) are told by their content.
/// </summary>
internal static class MetadataFiles
{
    /// <summary>The metadata of the table <paramref name="fileSystem"/> is rooted at, and the file read.</summary>
    /// <param name="fileSystem">The table's storage, rooted at its directory.</param>
    /// <param name="metadataFile">The metadata file to read (absolute, or relative to the root); null finds it.</param>
    /// <exception cref="IcebergTableNotFoundException">No metadata file is there.</exception>
    /// <exception cref="IcebergException">The metadata is not valid, or the current file cannot be told.</exception>
    public static (TableMetadata Metadata, string Path) Load(IFileSystem fileSystem, string? metadataFile = null) =>
        DualMode.Sync(LoadAsync(fileSystem, metadataFile, async: false, default));

    /// <inheritdoc cref="Load"/>
    public static async ValueTask<(TableMetadata Metadata, string Path)> LoadAsync(IFileSystem fileSystem, string? metadataFile, bool async, CancellationToken cancellationToken)
    {
        string path = metadataFile ?? await CurrentAsync(fileSystem, async, cancellationToken).ConfigureAwait(false);
        using NativeBufferWriter text = await ReadAsync(fileSystem, path, async, cancellationToken).ConfigureAwait(false)
            ?? throw new IcebergTableNotFoundException($"The metadata file '{path}' does not exist.");
        try
        {
            return (MetadataParser.Parse(text.WrittenSpan), path);
        }
        catch (IcebergException e)
        {
            throw new IcebergException($"{path}: {e.Message}", e);
        }
    }

    /// <summary>The current metadata file of a Hadoop-style table (see the class).</summary>
    private static async ValueTask<string> CurrentAsync(IFileSystem fileSystem, bool async, CancellationToken cancellationToken)
    {
        IReadOnlyList<FileEntry> files = await fileSystem.ListAsync("metadata", null, async, cancellationToken).ConfigureAwait(false);
        if (await fileSystem.ReadFileAsync("metadata/version-hint.text", async, cancellationToken).ConfigureAwait(false) is { } hint)
        {
            using (hint)
            {
                string text = System.Text.Encoding.UTF8.GetString(hint.Span).Trim();
                if (int.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out int hinted) && Versioned(files, hinted) is { } named)
                {
                    // The versions after the hinted one, while they follow each other (as HadoopTableOperations.refresh).
                    while (Versioned(files, hinted + 1) is { } next)
                    {
                        named = next;
                        hinted++;
                    }
                    return named;
                }
            }
            // A hint naming no file (being rewritten, or stale): the listing decides, as Iceberg's Hadoop tables do.
        }
        string? best = null;
        int highest = -1;
        bool catalogNamed = false;
        foreach (FileEntry file in files)
        {
            string name = Name(file.Path);
            if (Version(name) is int v)
            {
                if (v > highest) (highest, best) = (v, $"metadata/{name}");
            }
            else if (name.EndsWith(".metadata.json", StringComparison.Ordinal) || name.EndsWith(".metadata.json.gz", StringComparison.Ordinal))
                catalogNamed = true;
        }
        if (best is not null) return best;
        if (catalogNamed)
            throw new IcebergException("The table's metadata files are named by a catalog (NNNNN-uuid.metadata.json) and it has no version-hint.text: the current "
                                       + "one cannot be told from the files (a failed commit leaves others behind). Give the metadata file's path, or read the "
                                       + "table through its catalog.");
        throw new IcebergTableNotFoundException("There is no Iceberg table here: the metadata directory holds no metadata file.");
    }

    /// <summary>The file of version <paramref name="version"/> in the listing (any of the names it may have), or null.</summary>
    private static string? Versioned(IReadOnlyList<FileEntry> files, int version)
    {
        foreach (FileEntry file in files)
        {
            string name = Name(file.Path);
            if (Version(name) == version) return $"metadata/{name}";
        }
        return null;
    }

    /// <summary>N of <c>vN.metadata.json</c>, <c>vN.gz.metadata.json</c> or <c>vN.metadata.json.gz</c>; null for another name.</summary>
    internal static int? Version(string name)
    {
        if (name.Length < 2 || name[0] != 'v') return null;
        int end = 1;
        while (end < name.Length && char.IsAsciiDigit(name[end])) end++;
        if (end == 1) return null;
        ReadOnlySpan<char> suffix = name.AsSpan(end);
        if (suffix is not (".metadata.json" or ".gz.metadata.json" or ".metadata.json.gz")) return null;
        return int.TryParse(name.AsSpan(1, end - 1), NumberStyles.None, CultureInfo.InvariantCulture, out int v) ? v : null;
    }

    private static string Name(string path) => path[(path.LastIndexOf('/') + 1)..];

    /// <summary>A metadata file's JSON (decompressed when it is GZIP), or null when it does not exist.</summary>
    internal static NativeBufferWriter? Read(IFileSystem fileSystem, string path) =>
        DualMode.Sync(ReadAsync(fileSystem, path, async: false, default));

    /// <inheritdoc cref="Read"/>
    internal static async ValueTask<NativeBufferWriter?> ReadAsync(IFileSystem fileSystem, string path, bool async, CancellationToken cancellationToken)
    {
        using FileBytes? bytes = await fileSystem.ReadFileAsync(path, async, cancellationToken).ConfigureAwait(false);
        if (bytes is null) return null;
        var text = new NativeBufferWriter();
        try
        {
            ReadOnlySpan<byte> raw = bytes.Span;
            if (raw is [0x1F, 0x8B, ..])
            {
                using var gzip = new GZipStream(new ReadOnlyMemoryStream(bytes.Memory), CompressionMode.Decompress);
                int read;
                while ((read = gzip.Read(text.GetSpan(64 * 1024))) > 0) text.Advance(read);
            }
            else
            {
                raw.CopyTo(text.GetSpan(raw.Length));
                text.Advance(raw.Length);
            }
            return text;
        }
        catch (InvalidDataException e)
        {
            text.Dispose();
            throw new IcebergException($"{path}: the metadata file is not valid GZIP: {e.Message}", e);
        }
        catch
        {
            text.Dispose();
            throw;
        }
    }
}
