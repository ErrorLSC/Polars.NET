using System.Buffers;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Lakehouse.Engine;

/// <summary>A storage that hands every call to another, which it owns: one that wraps a storage overrides the calls it changes or watches.</summary>
/// <param name="inner">The wrapped storage.</param>
public abstract class ForwardingFileSystem(IWritableFileSystem inner) : IWritableFileSystem, ITailReadable, IDisposable
{
    /// <summary>The wrapped storage.</summary>
    public IWritableFileSystem Inner { get; } = inner ?? throw new ArgumentNullException(nameof(inner));

    /// <summary>Disposes the wrapped storage.</summary>
    public void Dispose() => (Inner as IDisposable)?.Dispose();

    /// <inheritdoc/>
    public virtual ValueTask<IReadOnlyList<FileEntry>> ListAsync(string directory, string? startFrom, bool async, CancellationToken cancellationToken) =>
        Inner.ListAsync(directory, startFrom, async, cancellationToken);

    /// <inheritdoc/>
    public virtual ValueTask<bool> TryReadAllAsync(string path, IBufferWriter<byte> into, bool async, CancellationToken cancellationToken) =>
        Inner.TryReadAllAsync(path, into, async, cancellationToken);

    /// <inheritdoc/>
    public virtual ValueTask<FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string? version, bool async,
        CancellationToken cancellationToken) =>
        Inner.ReadRangeAsync(path, offset, destination, version, async, cancellationToken);

    /// <inheritdoc/>
    public virtual ValueTask<bool> TryCreateAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken) =>
        Inner.TryCreateAsync(path, content, async, cancellationToken);

    /// <inheritdoc/>
    public virtual ValueTask OverwriteAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken) =>
        Inner.OverwriteAsync(path, content, async, cancellationToken);

    /// <inheritdoc/>
    public virtual FileWriteStream OpenWrite(string path, bool createOnly) => Inner.OpenWrite(path, createOnly);

    /// <inheritdoc/>
    public virtual ValueTask<bool> DeleteAsync(string path, bool async, CancellationToken cancellationToken) =>
        Inner.DeleteAsync(path, async, cancellationToken);

    /// <inheritdoc/>
    public virtual ValueTask<IReadOnlyList<FileEntry>> ListAllAsync(string directory, bool async, CancellationToken cancellationToken) =>
        Inner.ListAllAsync(directory, async, cancellationToken);

    /// <inheritdoc/>
    public virtual IReadOnlyList<string> ListDirectories(string directory) => Inner.ListDirectories(directory);

    /// <inheritdoc/>
    public virtual bool DeleteDirectoryIfEmpty(string directory) => Inner.DeleteDirectoryIfEmpty(directory);

    /// <inheritdoc/>
    public virtual void CreateDirectory(string directory) => Inner.CreateDirectory(directory);

    /// <inheritdoc/>
    public virtual bool CanReadTails => Inner is ITailReadable { CanReadTails: true };

    /// <inheritdoc/>
    public virtual ValueTask<FileTail?> ReadTailAsync(string path, int length, bool async, CancellationToken cancellationToken) =>
        Inner is ITailReadable tails ? tails.ReadTailAsync(path, length, async, cancellationToken)
            : throw new NotSupportedException("The wrapped storage cannot read tails.");
}
