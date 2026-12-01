using System.Buffers;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Seseragi.Lakehouse.Tests;

/// <summary>A file system handing every call to <paramref name="inner"/>: test doubles override the calls they watch or break.</summary>
internal class ForwardingFileSystem(IWritableFileSystem inner) : IWritableFileSystem, ITailReadable
{
    /// <summary>The wrapped file system.</summary>
    protected IWritableFileSystem Inner { get; } = inner;

    public virtual ValueTask<IReadOnlyList<FileEntry>> ListAsync(string directory, string? startFrom, bool async, CancellationToken cancellationToken) =>
        Inner.ListAsync(directory, startFrom, async, cancellationToken);

    public virtual ValueTask<bool> TryReadAllAsync(string path, IBufferWriter<byte> into, bool async, CancellationToken cancellationToken) =>
        Inner.TryReadAllAsync(path, into, async, cancellationToken);

    public virtual ValueTask<FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string? version, bool async,
        CancellationToken cancellationToken) =>
        Inner.ReadRangeAsync(path, offset, destination, version, async, cancellationToken);

    public virtual ValueTask<bool> TryCreateAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken) =>
        Inner.TryCreateAsync(path, content, async, cancellationToken);

    public virtual ValueTask OverwriteAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken) =>
        Inner.OverwriteAsync(path, content, async, cancellationToken);

    public virtual FileWriteStream OpenWrite(string path, bool createOnly) => Inner.OpenWrite(path, createOnly);

    public virtual ValueTask<bool> DeleteAsync(string path, bool async, CancellationToken cancellationToken) =>
        Inner.DeleteAsync(path, async, cancellationToken);

    public virtual ValueTask<IReadOnlyList<FileEntry>> ListAllAsync(string directory, bool async, CancellationToken cancellationToken) =>
        Inner.ListAllAsync(directory, async, cancellationToken);

    public virtual IReadOnlyList<string> ListDirectories(string directory) => Inner.ListDirectories(directory);

    public virtual bool DeleteDirectoryIfEmpty(string directory) => Inner.DeleteDirectoryIfEmpty(directory);

    public virtual void CreateDirectory(string directory) => Inner.CreateDirectory(directory);

    public virtual bool CanReadTails => Inner is ITailReadable { CanReadTails: true };

    public virtual ValueTask<FileTail?> ReadTailAsync(string path, int length, bool async, CancellationToken cancellationToken) =>
        ((ITailReadable)Inner).ReadTailAsync(path, length, async, cancellationToken);
}
