using System.Buffers;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Lakehouse.Engine;

/// <summary>
/// Wraps the storage of one write operation and remembers the files it creates (data, change data, deletion
/// vectors), so that when the operation fails before its commit lands they can be deleted again instead of being
/// left for a full vacuum.
/// </summary>
/// <remarks>
/// Deleting is only safe when the commit certainly did not happen. That is the case when the operation failed
/// before trying to write its commit, or when the commit was refused (put-if-absent said the version exists, up to
/// a <see cref="DeltaCommitConflictException"/>). When writing the commit file itself failed (a timeout, a broken
/// connection), the store may still have taken it: the files are kept. For a catalog-managed table the catalog
/// decides instead: ratified is committed, refused is not, and a commit whose fate the catalog could not tell is
/// unknown.
/// </remarks>
public sealed class TrackingFileSystem(IWritableFileSystem inner) : IWritableFileSystem, ITailReadable, ICatalogManagedStorage, IDisposable
{
    /// <summary>Disposes the wrapped storage, which this wrapper owns.</summary>
    public void Dispose() => (Inner as IDisposable)?.Dispose();

    private readonly List<string> _created = [];
    private bool _committed;
    private bool _commitOutcomeUnknown;

    /// <summary>The wrapped storage.</summary>
    public IWritableFileSystem Inner { get; } = inner ?? throw new ArgumentNullException(nameof(inner));

    /// <summary>The wrapped storage's managing catalog, watched for the commit's fate; null when there is none.</summary>
    public ICatalogCommitter? Catalog => field ??= CatalogManaged.CatalogOf(Inner) is { } catalog ? new TrackedCatalog(catalog, this) : null;

    /// <summary>Marks the operation committed when the catalog ratifies, its fate unknown when the catalog cannot tell.</summary>
    private sealed class TrackedCatalog(ICatalogCommitter inner, TrackingFileSystem owner) : ICatalogCommitter
    {
        public ValueTask<CatalogLog> GetLogAsync(bool async, CancellationToken cancellationToken) => inner.GetLogAsync(async, cancellationToken);

        public async ValueTask<CatalogCommitOutcome> RatifyAsync(CatalogCommit commit, bool async, CancellationToken cancellationToken)
        {
            try
            {
                CatalogCommitOutcome outcome = await inner.RatifyAsync(commit, async, cancellationToken).ConfigureAwait(false);
                if (outcome == CatalogCommitOutcome.Ratified) owner._committed = true;
                return outcome;
            }
            catch (Exception e) when (e is not CatalogCommitRejectedException)
            {
                // Anything but a definite refusal may have reached the catalog.
                owner._commitOutcomeUnknown = true;
                throw;
            }
        }
    }

    /// <summary>
    /// Records a file about to be written to this storage by another writer (the engine's own), so a rollback deletes
    /// it too. Rollback tolerates a tracked file that never appeared.
    /// </summary>
    public void Track(string path)
    {
        ArgumentNullException.ThrowIfNull(path);
        lock (_created) _created.Add(path);
    }

    /// <summary>The files created so far, outside the log (a copy: writes go on while it is read).</summary>
    public string[] Created
    {
        get
        {
            lock (_created) return [.. _created];
        }
    }

    /// <summary>
    /// Deletes the files this operation created, when its commit certainly did not land. Best effort: a file that
    /// cannot be deleted is left. Returns the files deleted. Cancelled, the files not deleted yet stay tracked (a later
    /// rollback deletes them).
    /// </summary>
    public IReadOnlyList<string> Rollback() => DualMode.Sync(RollbackAsync(async: false, default));

    /// <inheritdoc cref="Rollback"/>
    public async ValueTask<IReadOnlyList<string>> RollbackAsync(bool async, CancellationToken cancellationToken)
    {
        if (_committed || _commitOutcomeUnknown) return [];
        string[] paths;
        lock (_created)
        {
            paths = [.. _created];
            _created.Clear();
        }
        List<string> deleted = [];
        for (int i = 0; i < paths.Length; i++)
        {
            try
            {
                if (await Inner.DeleteAsync(paths[i], async, cancellationToken).ConfigureAwait(false)) deleted.Add(paths[i]);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                lock (_created) _created.InsertRange(0, paths[i..]);
                throw;
            }
            catch (Exception e) // best effort: the operation is failing already, its own exception goes on
            {
                System.Diagnostics.Trace.TraceWarning($"Could not delete {paths[i]} after a failed write: {e.Message}");
            }
        }
        return deleted;
    }

    /// <inheritdoc/>
    public async ValueTask<bool> TryCreateAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
    {
        // Under a catalog, writing a commit file publishes a commit the catalog already ratified (see Catalog).
        if (!IsCommit(path) || Catalog is not null)
        {
            bool created = await Inner.TryCreateAsync(path, content, async, cancellationToken).ConfigureAwait(false);
            if (created && !path.StartsWith("_delta_log/", StringComparison.Ordinal))
            {
                lock (_created) _created.Add(path);
            }
            return created;
        }
        try
        {
            bool landed = await Inner.TryCreateAsync(path, content, async, cancellationToken).ConfigureAwait(false);
            _committed |= landed;
            return landed;
        }
        catch
        {
            _commitOutcomeUnknown = true;
            throw;
        }
    }

    private static bool IsCommit(string path) =>
        path.StartsWith("_delta_log/", StringComparison.Ordinal) && path.EndsWith(".json", StringComparison.Ordinal)
        && path.Length == "_delta_log/".Length + 25 && path.AsSpan("_delta_log/".Length, 20).IndexOfAnyExceptInRange('0', '9') < 0;

    /// <inheritdoc/>
    /// <remarks>
    /// Recorded as <see cref="TryCreateAsync"/> records: a file outside the log once its commit created it (a refused
    /// create-only commit is another writer's file); a commit file marks the operation committed, or its fate unknown
    /// when committing it failed.
    /// </remarks>
    public FileWriteStream OpenWrite(string path, bool createOnly)
    {
        FileWriteStream inner = Inner.OpenWrite(path, createOnly);
        if (IsCommit(path) && Catalog is null)
            return new ObservedWriteStream(inner, landed => _committed |= landed, () => _commitOutcomeUnknown = true);
        if (path.StartsWith("_delta_log/", StringComparison.Ordinal)) return inner;
        return new ObservedWriteStream(inner, landed =>
        {
            if (landed)
            {
                lock (_created) _created.Add(path);
            }
        }, null);
    }

    /// <summary>A stream that reports how its commit ended.</summary>
    private sealed class ObservedWriteStream(FileWriteStream inner, Action<bool> committed, Action? failed) : FileWriteStream
    {
        public override bool SyncOnCommit
        {
            get => inner.SyncOnCommit;
            set => inner.SyncOnCommit = value;
        }

        public override long BufferedBytes => inner.BufferedBytes;

        protected override void WriteCore(ReadOnlySpan<byte> buffer) => inner.Write(buffer);

        protected override ValueTask WriteCoreAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken) =>
            inner.WriteAsync(buffer, cancellationToken);

        protected override bool CommitCore()
        {
            bool landed;
            try
            {
                landed = inner.Commit();
            }
            catch
            {
                failed?.Invoke();
                throw;
            }
            committed(landed);
            return landed;
        }

        protected override async ValueTask<bool> CommitCoreAsync(CancellationToken cancellationToken)
        {
            bool landed;
            try
            {
                landed = await inner.CommitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                failed?.Invoke();
                throw;
            }
            committed(landed);
            return landed;
        }

        protected override void Abort() => inner.Dispose();

        protected override ValueTask AbortAsync() => inner.DisposeAsync();

        protected override void Release() => inner.Dispose();
    }

    /// <inheritdoc/>
    public ValueTask OverwriteAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken) =>
        Inner.OverwriteAsync(path, content, async, cancellationToken);
    /// <inheritdoc/>
    public ValueTask<bool> DeleteAsync(string path, bool async, CancellationToken cancellationToken) => Inner.DeleteAsync(path, async, cancellationToken);
    /// <inheritdoc/>
    public ValueTask<IReadOnlyList<FileEntry>> ListAllAsync(string directory, bool async, CancellationToken cancellationToken) =>
        Inner.ListAllAsync(directory, async, cancellationToken);
    /// <inheritdoc/>
    public IReadOnlyList<string> ListDirectories(string directory) => Inner.ListDirectories(directory);
    /// <inheritdoc/>
    public bool DeleteDirectoryIfEmpty(string directory) => Inner.DeleteDirectoryIfEmpty(directory);

    /// <inheritdoc/>
    public void CreateDirectory(string directory) => Inner.CreateDirectory(directory);
    /// <inheritdoc/>
    public ValueTask<IReadOnlyList<FileEntry>> ListAsync(string directory, string? startFrom, bool async, CancellationToken cancellationToken) =>
        Inner.ListAsync(directory, startFrom, async, cancellationToken);
    /// <inheritdoc/>
    public ValueTask<bool> TryReadAllAsync(string path, IBufferWriter<byte> into, bool async, CancellationToken cancellationToken) =>
        Inner.TryReadAllAsync(path, into, async, cancellationToken);
    /// <inheritdoc/>
    public ValueTask<FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string? version, bool async,
        CancellationToken cancellationToken) =>
        Inner.ReadRangeAsync(path, offset, destination, version, async, cancellationToken);
    /// <inheritdoc/>
    public bool CanReadTails => Inner is ITailReadable { CanReadTails: true };
    /// <inheritdoc/>
    public ValueTask<FileTail?> ReadTailAsync(string path, int length, bool async, CancellationToken cancellationToken) =>
        Inner is ITailReadable tails ? tails.ReadTailAsync(path, length, async, cancellationToken)
            : throw new NotSupportedException("The wrapped storage cannot read tails.");
}
