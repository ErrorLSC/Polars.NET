using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Kaminari.Seseragi.Lakehouse.Parquet;

/// <summary>
/// The sizes and footers of files just written, as a commit needs them for its add actions. A footer is read as
/// <see cref="ParquetFile"/> opens a file: the file's last 64 KiB, then the footer apart when it is longer, that second
/// read of the version the first one saw (a file replaced in between fails rather than giving another file's footer);
/// a file of up to 64 KiB must start with <c>PAR1</c>. Encrypted files are refused. Errors name the file.
/// </summary>
public static class ParquetFooters
{
    /// <summary>How many footers are read at once.</summary>
    internal const int Parallelism = 16;

    /// <summary>
    /// The size and footer of every file, in the given order. A file system that reads tails gives both in one read
    /// per file (the footer from the tail when it holds it); any other is listed once per directory for the sizes,
    /// then the footers are read.
    /// </summary>
    /// <exception cref="FileNotFoundException">A file does not exist.</exception>
    /// <exception cref="ParquetFormatException">A file is not a Parquet file, or is encrypted.</exception>
    public static (long Size, ParquetMetadata Footer)[] Read(IFileSystem fileSystem, IReadOnlyList<string> paths) =>
        DualMode.Sync(ReadAsync(fileSystem, paths, async: false, default));

    /// <inheritdoc cref="Read"/>
    /// <remarks>
    /// Several files at once in both modes (a work group: the caller reads too, pool threads help when free).
    /// </remarks>
    public static async ValueTask<(long Size, ParquetMetadata Footer)[]> ReadAsync(IFileSystem fileSystem, IReadOnlyList<string> paths, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        ArgumentNullException.ThrowIfNull(paths);
        if (fileSystem is ITailReadable { CanReadTails: true } tails)
        {
            var result = new (long Size, ParquetMetadata Footer)[paths.Count];
            await WorkGroup.ForAsync(paths.Count, Parallelism, async (i, ct) =>
            {
                using FileTail end = await tails.ReadTailAsync(paths[i], ParquetMetadata.TailGuess, async, ct).ConfigureAwait(false) ?? throw Missing(paths[i]);
                result[i] = (end.Size, await FooterFromTailAsync(fileSystem, paths[i], end, async, ct).ConfigureAwait(false));
            }, async, cancellationToken).ConfigureAwait(false);
            return result;
        }

        // Sizes from one listing per directory (the store has no per-file size call), then the footers of known size.
        var sizes = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (string directory in paths.Select(DirectoryOf).Distinct(StringComparer.Ordinal))
        {
            foreach (FileEntry entry in await fileSystem.ListAsync(directory, null, async, cancellationToken).ConfigureAwait(false)) sizes[entry.Path] = entry.Size;
        }
        (string Path, long Size)[] files = [.. paths.Select(path => sizes.TryGetValue(path, out long size) ? (path, size) : throw Missing(path))];
        ParquetMetadata[] footers = await ReadAsync(fileSystem, files, async, cancellationToken).ConfigureAwait(false);
        return [.. files.Select((file, i) => (file.Size, footers[i]))];

        static string DirectoryOf(string relative) => relative.LastIndexOf('/') is int i and >= 0 ? relative[..i] : "";
    }

    /// <summary>
    /// The footers of files whose sizes are known (from a listing, or the log's add actions): no listing needed, each
    /// footer in at most two ranged reads, several files at once.
    /// </summary>
    /// <exception cref="FileNotFoundException">A file does not exist.</exception>
    /// <exception cref="ParquetFormatException">A file is not a Parquet file, or is encrypted.</exception>
    public static async ValueTask<ParquetMetadata[]> ReadAsync(IFileSystem fileSystem, IReadOnlyList<(string Path, long Size)> files, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        ArgumentNullException.ThrowIfNull(files);
        var result = new ParquetMetadata[files.Count];
        await WorkGroup.ForAsync(files.Count, Parallelism, async (i, ct) =>
            result[i] = await ReadFooterAsync(fileSystem, files[i].Path, files[i].Size, async, ct).ConfigureAwait(false), async, cancellationToken).ConfigureAwait(false);
        return result;
    }

    /// <summary>Reads the footer of a file of known size with at most two ranged reads.</summary>
    /// <exception cref="ParquetFormatException">The file is not a Parquet file, is encrypted, or its footer is damaged.</exception>
    /// <exception cref="FileNotFoundException">The file does not exist.</exception>
    public static ParquetMetadata ReadFooter(IFileSystem fileSystem, string path, long size) =>
        DualMode.Sync(ReadFooterAsync(fileSystem, path, size, async: false, default));

    /// <inheritdoc cref="ReadFooter"/>
    public static async ValueTask<ParquetMetadata> ReadFooterAsync(IFileSystem fileSystem, string path, long size, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        using var source = new FileSystemRandomAccess(fileSystem, path, size);
        return await ParquetMetadata.ReadFooterAsync(source, path, EndedEarly(path), async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Reads the footer of a file from its end (as <see cref="ITailReadable.ReadTailAsync"/> gives it, still the
    /// caller's to dispose): from the tail when it holds the footer, else with one more ranged read, of the tail's
    /// version.
    /// </summary>
    /// <exception cref="ParquetFormatException">The file is not a Parquet file, is encrypted, or its footer is damaged.</exception>
    /// <exception cref="FileNotFoundException">The file does not exist.</exception>
    public static ParquetMetadata FooterFromTail(IFileSystem fileSystem, string path, FileTail end) =>
        DualMode.Sync(FooterFromTailAsync(fileSystem, path, end, async: false, default));

    /// <inheritdoc cref="FooterFromTail"/>
    public static ValueTask<ParquetMetadata> FooterFromTailAsync(IFileSystem fileSystem, string path, FileTail end, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        ArgumentNullException.ThrowIfNull(end);
        // Not disposed: the tail it reads from stays the caller's (the source holds nothing else).
        var source = new FileSystemRandomAccess(fileSystem, path, end.Size, end.Version, end);
        return ParquetMetadata.ReadFooterAsync(source, path, EndedEarly(path), async, cancellationToken);
    }

    /// <summary>The failure of a read that gave fewer bytes than the file's size promised.</summary>
    private static Func<long, int, int, Exception> EndedEarly(string path) => (offset, read, length) =>
        new ParquetFormatException($"{path} ended early: {read} of {length} bytes at offset {offset} (it may have changed while it was read).");

    private static FileNotFoundException Missing(string path) =>
        new($"The data file {path} does not exist.", path);
}
