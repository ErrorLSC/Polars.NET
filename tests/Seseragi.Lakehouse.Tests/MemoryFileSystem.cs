using System.Buffers;
using System.Text;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Delta.Log;

namespace Seseragi.Lakehouse.Tests;

/// <summary>A table held in memory, built commit by commit. Its calls complete at once in both modes.</summary>
internal sealed class MemoryFileSystem : IWritableFileSystem
{
    private readonly SortedDictionary<string, (byte[] Content, DateTimeOffset Modified)> _files = new(StringComparer.Ordinal);

    public MemoryFileSystem Put(string path, string content, DateTimeOffset? modified = null)
    {
        _files[path] = (Encoding.UTF8.GetBytes(content), modified ?? DateTimeOffset.UnixEpoch);
        return this;
    }

    public MemoryFileSystem Commit(long version, params string[] actionLines) =>
        Put(LogFile.CommitPath(version), string.Join("\n", actionLines), DateTimeOffset.UnixEpoch.AddSeconds(version));

    public ValueTask<IReadOnlyList<FileEntry>> ListAsync(string directory, string? startFrom, bool async, CancellationToken cancellationToken)
    {
        lock (_files) return ValueTask.FromResult<IReadOnlyList<FileEntry>>(ListLocked(directory, startFrom));
    }

    private List<FileEntry> ListLocked(string directory, string? startFrom)
    {
        string prefix = directory.Length == 0 ? "" : directory.TrimEnd('/') + "/";
        var result = new List<FileEntry>();
        foreach (var (path, file) in _files)
        {
            if (!path.StartsWith(prefix, StringComparison.Ordinal)) continue;
            string name = path[prefix.Length..];
            if (name.Contains('/')) continue;
            if (startFrom is not null && string.CompareOrdinal(name, startFrom) < 0) continue;
            result.Add(new FileEntry(path, file.Content.Length, file.Modified));
        }
        return result;
    }

    public ValueTask<bool> TryCreateAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
    {
        lock (_files)
        {
            if (_files.ContainsKey(path)) return ValueTask.FromResult(false);
            _files[path] = (content.ToArray(), DateTimeOffset.UtcNow);
            return ValueTask.FromResult(true);
        }
    }

    public ValueTask<IReadOnlyList<FileEntry>> ListAllAsync(string directory, bool async, CancellationToken cancellationToken)
    {
        string prefix = directory.Length == 0 ? "" : directory.TrimEnd('/') + "/";
        lock (_files)
            return ValueTask.FromResult<IReadOnlyList<FileEntry>>([.. _files.Where(f => f.Key.StartsWith(prefix, StringComparison.Ordinal))
                .Select(f => new FileEntry(f.Key, f.Value.Content.Length, f.Value.Modified))]);
    }

    public ValueTask<bool> DeleteAsync(string path, bool async, CancellationToken cancellationToken)
    {
        lock (_files) return ValueTask.FromResult(_files.Remove(path));
    }

    public ValueTask OverwriteAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
    {
        lock (_files) _files[path] = (content.ToArray(), DateTimeOffset.UtcNow);
        return ValueTask.CompletedTask;
    }

    /// <summary>Sets the modification time of a file.</summary>
    public MemoryFileSystem Touch(string path, DateTimeOffset modified)
    {
        lock (_files) _files[path] = (_files[path].Content, modified);
        return this;
    }

    public MemoryFileSystem PutBytes(string path, byte[] content)
    {
        _files[path] = (content, DateTimeOffset.UnixEpoch);
        return this;
    }

    /// <summary>The paths read whole, in order.</summary>
    public List<string> Reads { get; } = [];

    public ValueTask<bool> TryReadAllAsync(string path, IBufferWriter<byte> into, bool async, CancellationToken cancellationToken)
    {
        lock (_files)
        {
            Reads.Add(path);
            if (!_files.TryGetValue(path, out var file)) return ValueTask.FromResult(false);
            into.Write(file.Content);
            return ValueTask.FromResult(true);
        }
    }

    /// <summary>The ranges read, in order.</summary>
    public List<(string Path, long Offset, int Length)> RangeReads { get; } = [];

    public ValueTask<FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string? version, bool async,
        CancellationToken cancellationToken)
    {
        lock (_files) RangeReads.Add((path, offset, destination.Length));
        if (!_files.TryGetValue(path, out var file)) return ValueTask.FromResult<FileRead?>(null);
        if (offset >= file.Content.Length) return ValueTask.FromResult<FileRead?>(new FileRead(0, null));
        int count = (int)Math.Min(destination.Length, file.Content.Length - offset);
        file.Content.AsSpan((int)offset, count).CopyTo(destination.Span);
        return ValueTask.FromResult<FileRead?>(new FileRead(count, null));
    }
}

internal static class Lines
{
    public const string Protocol = """{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}""";

    public static string Metadata(string partitionColumns = "", string configuration = "") =>
        """{"metaData":{"id":"t1","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}},{\"name\":\"p\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[__PC__],"configuration":{__CFG__},"createdTime":1}}"""
            .Replace("__PC__", partitionColumns).Replace("__CFG__", configuration);

    public static string Add(string path, string? dv = null) =>
        "{\"add\":{\"path\":\"" + path + "\",\"partitionValues\":{},\"size\":10,\"modificationTime\":5,\"dataChange\":true" + Dv(dv) + "}}";

    public static string Remove(string path, string? dv = null) =>
        "{\"remove\":{\"path\":\"" + path + "\",\"deletionTimestamp\":9,\"dataChange\":true" + Dv(dv) + "}}";

    private static string Dv(string? id) => id is null
        ? ""
        : ",\"deletionVector\":{\"storageType\":\"u\",\"pathOrInlineDv\":\"" + id + "\",\"offset\":1,\"sizeInBytes\":34,\"cardinality\":2}";
}
