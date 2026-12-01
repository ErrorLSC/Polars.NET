using System.Globalization;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>A table at a path as a write finds it: its metadata, the file read, and that file's JSON (in native memory: dispose it).</summary>
/// <param name="metadata">The metadata.</param>
/// <param name="version">The version of the metadata file (<c>vN.metadata.json</c>).</param>
/// <param name="json">The file's JSON (decompressed); a table with a long history has a large one.</param>
internal sealed class PathTable(TableMetadata metadata, int version, NativeBufferWriter json) : IDisposable
{
    public TableMetadata Metadata { get; } = metadata;

    public int Version { get; } = version;

    /// <summary>The file's JSON.</summary>
    public ReadOnlySpan<byte> Text => json.WrittenSpan;

    public void Dispose() => json.Dispose();
}

/// <summary>A table at a path as a commit target: its next metadata file (<c>vN.metadata.json</c>) created only if no other writer created it first.</summary>
internal sealed class PathTarget(IWritableFileSystem fileSystem, PathTable table, string location) : ICommitTarget
{
    private readonly PathTable _given = table;
    private PathTable _current = table;

    public string Name => $"at {location}";

    public TableMetadata Metadata => _current.Metadata;

    public async ValueTask<bool> TryCommitAsync(Snapshot snapshot, bool async)
    {
        TableMetadata now = _current.Metadata;
        string previous = $"{now.Location.TrimEnd('/')}/{PathTables.MetadataPath(_current.Version)}";
        using NativeBufferWriter json = MetadataJson.Commit(_current.Text, new SnapshotCommit(snapshot, previous, now.LastUpdatedMs), PreviousVersionsMax(now));
        if (!await fileSystem.TryCreateAsync(PathTables.MetadataPath(_current.Version + 1), json.WrittenMemory, async, CancellationToken.None).ConfigureAwait(false))
            return false;
        await PathTables.WriteHintAsync(fileSystem, _current.Version + 1, async, CancellationToken.None).ConfigureAwait(false);
        return true;
    }

    public async ValueTask RefreshAsync(bool async, CancellationToken cancellationToken)
    {
        PathTable again = await PathTables.LoadAsync(fileSystem, location, async, cancellationToken).ConfigureAwait(false)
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
