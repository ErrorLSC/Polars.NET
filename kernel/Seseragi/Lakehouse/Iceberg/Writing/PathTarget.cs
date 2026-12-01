using System.Globalization;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>A table at a path as a write finds it: its metadata, the file read, and that file's JSON (in native memory: dispose it).</summary>
/// <param name="metadata">The metadata.</param>
/// <param name="version">The version of the metadata file (<c>vN.metadata.json</c>).</param>
/// <param name="json">The file's JSON (decompressed); a table with a long history has a large one.</param>
/// <param name="file">The file, relative to the table (<c>metadata/vN.metadata.json</c>, or a compressed form such as
/// <c>metadata/vN.gz.metadata.json</c>); null for a table staged, of none yet.</param>
internal sealed class PathTable(TableMetadata metadata, int version, NativeBufferWriter json, string? file) : IDisposable
{
    public TableMetadata Metadata { get; } = metadata;

    public int Version { get; } = version;

    /// <summary>The metadata file read, relative to the table, as its storage names it; null for a table staged.</summary>
    public string? File { get; } = file;

    /// <summary>The metadata file read, by its full location (the table's location and the file), as logs name it; null for a table staged.</summary>
    public string? Location => File is null ? null : $"{Metadata.Location.TrimEnd('/')}/{File}";

    /// <summary>The file's JSON.</summary>
    public ReadOnlySpan<byte> Text => json.WrittenSpan;

    /// <summary>The file's JSON, as memory.</summary>
    public ReadOnlyMemory<byte> Json => json.WrittenMemory;

    public void Dispose() => json.Dispose();
}

/// <summary>
/// A table at a path as a commit target: its next metadata file (<c>vN.metadata.json</c>) created only if no other writer
/// created it first; with <c>write.metadata.delete-after-commit.enabled</c>, the metadata files its log no longer names
/// are deleted after the commit (as Java's library does). A table staged (<see cref="PathTables.StageAsync"/>, version 0) is made by its first commit: its first
/// metadata file created with the snapshot, or by <see cref="CommitCreateAsync"/> without one.
/// </summary>
internal sealed class PathTarget(IWritableFileSystem fileSystem, PathTable table, string location) : ICommitTarget
{
    private readonly PathTable _given = table;
    private PathTable _current = table;

    public string Name => $"at {location}";

    /// <summary>Whether the table is read again whatever its format version (for changes every version holds alike).</summary>
    public bool AnyFormatVersion { get; init; }

    public TableMetadata Metadata => _current.Metadata;

    /// <summary>Whether the table is staged and not made yet (no commit made it).</summary>
    public bool Staged => _current.Version == 0 && !_made;

    private bool _made;

    /// <exception cref="IcebergException">The table is staged and another writer created a table there meanwhile.</exception>
    public async ValueTask<bool> TryCommitAsync(TableChange change, bool async)
    {
        TableMetadata now = _current.Metadata;
        string? previous = _current.Version == 0 ? null : _current.Location;
        long updated = change.Added?.TimestampMs ?? Math.Max(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), now.LastUpdatedMs);
        int keep = PreviousVersionsMax(now);
        using (NativeBufferWriter json = MetadataJson.Commit(_current.Text, new MetadataCommit(change, previous, now.LastUpdatedMs, updated), keep))
        {
            if (!await CreateNextAsync(json.WrittenMemory, async).ConfigureAwait(false)) return false;
        }
        if (previous is not null && Flag(now, "write.metadata.delete-after-commit.enabled"))
        {
            // Best effort, as Java's: a file left is an orphan file (its removal finds it).
            foreach (string file in MetadataJson.LeftOutOfLog(now, previous, keep))
            {
                if (PathTables.Relative(file, now.Location) is { } relative)
                {
                    try
                    {
                        await fileSystem.DeleteAsync(relative, async, CancellationToken.None).ConfigureAwait(false);
                    }
                    catch (Exception e) when (e is not OutOfMemoryException)
                    {
                        // The commit took: nothing after it may fail it (its files would be removed as a failed commit's).
                    }
                }
            }
        }
        return true;
    }

    private static bool Flag(TableMetadata m, string key) =>
        m.Properties.TryGetValue(key, out string? v) && v.Trim().Equals("true", StringComparison.OrdinalIgnoreCase);

    /// <summary>Makes a staged table without a snapshot (nothing was written); not cancelled, as a commit.</summary>
    /// <exception cref="InvalidOperationException">The table is not staged, or was made.</exception>
    /// <exception cref="IcebergException">Another writer created a table there meanwhile.</exception>
    public async ValueTask CommitCreateAsync(bool async)
    {
        if (!Staged) throw new InvalidOperationException($"The table {Name} is there already.");
        await CreateNextAsync(_current.Json, async).ConfigureAwait(false);
    }

    // Creates the next metadata file, then names it in the hint; false when another writer created it first (refused for
    // a staged table's first: a table another writer made meanwhile is not this write's).
    private async ValueTask<bool> CreateNextAsync(ReadOnlyMemory<byte> json, bool async)
    {
        int next = _current.Version + 1;
        if (!await fileSystem.TryCreateAsync(PathTables.MetadataPath(next), json, async, CancellationToken.None).ConfigureAwait(false))
        {
            if (next == 1) throw new IcebergException($"An Iceberg table was created {Name} while this write created it; write to it again.");
            return false;
        }
        await PathTables.WriteHintAsync(fileSystem, next, async, CancellationToken.None).ConfigureAwait(false);
        if (next == 1) _made = true;
        return true;
    }

    public async ValueTask RefreshAsync(bool async, CancellationToken cancellationToken)
    {
        PathTable again = await PathTables.LoadAsync(fileSystem, location, AnyFormatVersion, async, cancellationToken).ConfigureAwait(false)
                          ?? throw new IcebergException($"The table at {location} is gone.");
        if (!ReferenceEquals(_current, _given)) _current.Dispose();
        _current = again;
    }

    /// <summary>Disposes the tables read again; the one given stays its owner's.</summary>
    public void Dispose()
    {
        if (!ReferenceEquals(_current, _given)) _current.Dispose();
    }

    /// <summary>How many earlier metadata files the metadata log keeps (<c>write.metadata.previous-versions-max</c>).</summary>
    private static int PreviousVersionsMax(TableMetadata m) =>
        m.Properties.TryGetValue("write.metadata.previous-versions-max", out string? v) && int.TryParse(v, NumberStyles.None, CultureInfo.InvariantCulture, out int n)
            ? n
            : MetadataJson.DefaultPreviousVersionsMax;
}
