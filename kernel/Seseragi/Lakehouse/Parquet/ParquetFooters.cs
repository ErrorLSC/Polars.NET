using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using System.Runtime.ExceptionServices;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Kaminari.Seseragi.Lakehouse.Parquet;

/// <summary>The sizes and footers of files just written, as a commit needs them for its add actions.</summary>
public static class ParquetFooters
{
    /// <summary>How many footers are read at once from a file system that reads tails.</summary>
    internal const int Parallelism = 16;

    /// <summary>
    /// The size and footer of every file, in the given order. A file system that reads tails gives both in one read
    /// per file, several files at once; any other is listed once per directory for the sizes, then each footer is
    /// read.
    /// </summary>
    /// <exception cref="FileNotFoundException">A file does not exist.</exception>
    /// <exception cref="ParquetFormatException">A file is not a Parquet file.</exception>
    public static (long Size, ParquetMetadata Footer)[] Read(IFileSystem fileSystem, IReadOnlyList<string> paths) =>
        DualMode.Sync(ReadAsync(fileSystem, paths, async: false, default));

    /// <inheritdoc cref="Read"/>
    /// <remarks>
    /// Several files at once in both modes (a work group: the caller reads too, pool threads help when free); without
    /// tail reads, one listing per directory for the sizes, then the footers one after another.
    /// </remarks>
    public static async ValueTask<(long Size, ParquetMetadata Footer)[]> ReadAsync(IFileSystem fileSystem, IReadOnlyList<string> paths, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        ArgumentNullException.ThrowIfNull(paths);
        var result = new (long Size, ParquetMetadata Footer)[paths.Count];

        if (fileSystem is ITailReadable { CanReadTails: true } tails)
        {
            await WorkGroup.ForAsync(paths.Count, Parallelism, async (i, ct) =>
            {
                using FileTail end = (async
                                   ? await tails.ReadTailAsync(paths[i], ParquetMetadata.TailGuess, async: true, ct).ConfigureAwait(false)
                                   : tails.ReadTail(paths[i], ParquetMetadata.TailGuess))
                               ?? throw Missing(paths[i]);
                result[i] = (end.Size, async
                    ? await FooterFromTailAsync(fileSystem, paths[i], end, async: true, ct).ConfigureAwait(false)
                    : FooterFromTail(fileSystem, paths[i], end));
            }, async, cancellationToken).ConfigureAwait(false);
            return result;
        }

        // Sizes from one listing per directory (the store has no per-file size call), then each footer.
        var sizes = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (string directory in paths.Select(DirectoryOf).Distinct(StringComparer.Ordinal))
        {
            foreach (FileEntry entry in await fileSystem.ListAsync(directory, null, async, cancellationToken).ConfigureAwait(false)) sizes[entry.Path] = entry.Size;
        }
        for (int i = 0; i < paths.Count; i++)
        {
            if (!sizes.TryGetValue(paths[i], out long size)) throw Missing(paths[i]);
            result[i] = (size, await ReadFooterAsync(fileSystem, paths[i], size, async, cancellationToken).ConfigureAwait(false));
        }
        return result;
    }

    /// <summary>
    /// The footers of files whose sizes are known (from a listing, or the log's add actions): no listing needed, each
    /// footer in at most two ranged reads, several files at once.
    /// </summary>
    /// <exception cref="FileNotFoundException">A file does not exist.</exception>
    /// <exception cref="ParquetFormatException">A file is not a Parquet file.</exception>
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
    /// <exception cref="ParquetFormatException">The file is not a Parquet file, or its footer is damaged.</exception>
    /// <exception cref="FileNotFoundException">The file does not exist.</exception>
    public static ParquetMetadata ReadFooter(IFileSystem fileSystem, string path, long size) =>
        DualMode.Sync(ReadFooterAsync(fileSystem, path, size, async: false, default));

    /// <inheritdoc cref="ReadFooter"/>
    public static async ValueTask<ParquetMetadata> ReadFooterAsync(IFileSystem fileSystem, string path, long size, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        if (size < 12) throw new ParquetFormatException($"{path} is too short to be a Parquet file.");
        // Most footers are small: one read of the last 64 KiB usually holds the whole footer.
        int guess = (int)Math.Min(size, ParquetMetadata.TailGuess);
        // A managed tail, as FooterFromTailAsync takes a FileTail (whose bytes are an array).
        byte[] tail = new byte[guess];
        FileRead read = await fileSystem.ReadRangeAsync(path, size - guess, tail, null, async, cancellationToken).ConfigureAwait(false)
                        ?? throw new FileNotFoundException($"{path} does not exist.", path);
        if (read.Count != guess) throw new ParquetFormatException($"{path} is shorter than its listed size.");
        using var end = new FileTail(tail, size);
        return await FooterFromTailAsync(fileSystem, path, end, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Reads the footer of a file from its end (as <see cref="ITailReadable.ReadTailAsync"/> gives it), with one more
    /// ranged read when the footer is longer than the tail.
    /// </summary>
    /// <exception cref="ParquetFormatException">The file is not a Parquet file, or its footer is damaged.</exception>
    /// <exception cref="FileNotFoundException">The file does not exist.</exception>
    public static ParquetMetadata FooterFromTail(IFileSystem fileSystem, string path, FileTail end) =>
        DualMode.Sync(FooterFromTailAsync(fileSystem, path, end, async: false, default));

    /// <inheritdoc cref="FooterFromTail"/>
    public static async ValueTask<ParquetMetadata> FooterFromTailAsync(IFileSystem fileSystem, string path, FileTail end, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        var (offset, length) = ParquetMetadata.FooterRange(end.Span, end.Size, path);
        long tailStart = end.Size - end.Length;
        if (offset >= tailStart) return ParquetMetadata.Parse(end.Span.Slice((int)(offset - tailStart), length));
        using var footer = new NativeBufferWriter(length);
        Memory<byte> bytes = footer.GetMemory(length)[..length];
        FileRead read = await fileSystem.ReadRangeAsync(path, offset, bytes, null, async, cancellationToken).ConfigureAwait(false)
                        ?? throw new FileNotFoundException($"{path} does not exist.", path);
        if (read.Count != length) throw new ParquetFormatException($"{path} is shorter than its footer says (it may have changed while read).");
        return ParquetMetadata.Parse(bytes.Span[..read.Count]);
    }

    private static FileNotFoundException Missing(string path) =>
        new($"The data file {path} does not exist.", path);

    private static string DirectoryOf(string relative) => relative.LastIndexOf('/') is int i and >= 0 ? relative[..i] : "";
}
