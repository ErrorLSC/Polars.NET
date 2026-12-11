using System.Text.Json;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Log;
using Kaminari.Seseragi.Lakehouse.Engine;

using Kaminari.Seseragi.Lakehouse.Delta.Uniform;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>
/// Another writer committed first, in a way this transaction cannot be moved past: what it committed conflicts with
/// what this transaction read or changes (or a table was created where one now exists, or the retries ran out).
/// The transaction did not happen.
/// </summary>
public sealed class DeltaCommitConflictException(long version, string reason)
    : DeltaException($"The commit conflicts with version {version}, written by another writer: {reason}.")
{
    /// <summary>The version of the other writer's commit.</summary>
    public long Version { get; } = version;

    /// <summary>What conflicts.</summary>
    public string Reason { get; } = reason;
}

/// <summary>Which concurrent commits a transaction tolerates (the isolation levels of Delta).</summary>
public enum DeltaIsolationLevel
{
    /// <summary>
    /// The default: files another writer appended blindly (without reading the table) may be committed alongside
    /// this transaction even where this transaction read; everything else as <see cref="Serializable"/>.
    /// </summary>
    WriteSerializable,

    /// <summary>Any file another writer added where this transaction read is a conflict.</summary>
    Serializable,
}

/// <summary>
/// A set of actions committed to a table as one new version, or not at all. The commit is a put-if-absent of the
/// next commit file, so of two writers starting from the same version exactly one succeeds.
/// </summary>
/// <remarks>
/// The transaction checks what the protocol asks of every writer and the table's writer features. It does not
/// write data files: the actions point at files the engine has written. Writing the change data files an update or
/// delete needs on a table with the change data feed is up to the caller, as is keeping the data files in the
/// table's column mapping.
/// </remarks>
public sealed class Transaction
{
    /// <summary>The name this kernel gives in <c>commitInfo.engineInfo</c>.</summary>
    public const string EngineInfo = "Kaminari.Seseragi.Lakehouse";

    private readonly IWritableFileSystem _fileSystem;
    private readonly Snapshot? _read;
    private readonly List<DeltaAction> _actions = [];
    private readonly Dictionary<string, object> _operationParameters = new(StringComparer.Ordinal); // string or bool
    private readonly Dictionary<string, long> _operationMetrics = new(StringComparer.Ordinal);
    private ProtocolAction? _protocol;
    private MetadataAction? _metadata;
    private readonly List<Kaminari.Seseragi.Lakehouse.Skipping.Predicate> _readPredicates = [];
    private bool _readWholeTable;
    private readonly HashSet<(string Path, string? Dv)> _readFiles = [];
    /// <summary>The row id high water mark of the newest commit seen (the read state, then concurrent commits).</summary>
    private long? _rowIdHighWaterMark;
    /// <summary>The unique id of this transaction, in <c>commitInfo.txnId</c>.</summary>
    private readonly string _txnId = Guid.NewGuid().ToString();
    /// <summary>For a catalog-managed table, what its catalog said last (refreshed after each conflict).</summary>
    private CatalogLog? _catalogLog;
    /// <summary>Whether this transaction writes version 0 of a catalog-managed table its catalog then registers.</summary>
    private bool _createsForCatalog;

    private Transaction(IWritableFileSystem fileSystem, Snapshot? read, string operation)
    {
        _fileSystem = fileSystem;
        _read = read;
        Operation = operation;
    }

    /// <summary>Starts a transaction that creates a table: it commits version 0 with this protocol and metadata.</summary>
    public static Transaction Create(IWritableFileSystem fileSystem, ProtocolAction protocol, MetadataAction metadata, string operation = "CREATE TABLE")
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        ArgumentNullException.ThrowIfNull(protocol);
        ArgumentNullException.ThrowIfNull(metadata);
        var transaction = new Transaction(fileSystem, null, operation);
        transaction.SetProtocol(protocol);
        transaction.SetMetadata(metadata);
        return transaction;
    }

    /// <summary>
    /// Starts a transaction that writes version 0 of a catalog-managed table at the location its catalog staged for it:
    /// a published commit, as Delta Spark writes it, since the catalog does not know the table yet. The caller then
    /// registers the table with the catalog; from then on every commit goes through the catalog.
    /// </summary>
    /// <exception cref="DeltaProtocolException">The protocol does not name <see cref="TableFeatures.CatalogManaged"/>.</exception>
    public static Transaction CreateCatalogManaged(
        IWritableFileSystem fileSystem, ProtocolAction protocol, MetadataAction metadata, string operation = "CREATE TABLE")
    {
        Transaction transaction = Create(fileSystem, protocol, metadata, operation);
        if (!CatalogManaged.IsCatalogManaged(protocol))
            throw new DeltaProtocolException(
                $"The protocol given does not name the feature '{TableFeatures.CatalogManaged}', which a catalog-managed table's protocol names: add it to its reader and writer features.");
        transaction._createsForCatalog = true;
        return transaction;
    }

    /// <summary>Starts a transaction on the table state it read; it commits the version after that state.</summary>
    public static Transaction Start(IWritableFileSystem fileSystem, Snapshot read, string operation)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        ArgumentNullException.ThrowIfNull(read);
        TableFeatures.EnsureWritable(read.Protocol, read.Metadata);
        return new Transaction(fileSystem, read, operation);
    }

    /// <summary>How strictly concurrent commits are checked; WriteSerializable by default.</summary>
    public DeltaIsolationLevel IsolationLevel { get; set; } = DeltaIsolationLevel.WriteSerializable;

    /// <summary>
    /// Records that the transaction read the rows matching <paramref name="predicate"/> (null: the whole table), so a
    /// concurrent commit adding such rows is a conflict. A transaction that records no read is a blind append.
    /// </summary>
    public Transaction ReadPredicate(Kaminari.Seseragi.Lakehouse.Skipping.Predicate? predicate)
    {
        if (predicate is null) _readWholeTable = true;
        else _readPredicates.Add(predicate);
        return this;
    }

    /// <summary>Records data files the transaction read, so a concurrent commit removing one of them is a conflict.</summary>
    public Transaction ReadFiles(IEnumerable<AddAction> files)
    {
        ArgumentNullException.ThrowIfNull(files);
        foreach (AddAction file in files) _readFiles.Add((file.Path, file.DeletionVector?.UniqueId));
        return this;
    }

    private bool ReadAnything => _readWholeTable || _readPredicates.Count > 0 || _readFiles.Count > 0;

    /// <summary>The operation name recorded in <c>commitInfo</c>, such as WRITE or DELETE.</summary>
    public string Operation { get; set; }

    /// <summary>The version this transaction read; -1 when it creates the table.</summary>
    public long ReadVersion => _read?.Version ?? -1;

    /// <summary>The actions added so far, in order.</summary>
    public IReadOnlyList<DeltaAction> Actions => _actions;

    /// <summary>Records an operation parameter in <c>commitInfo.operationParameters</c>.</summary>
    public Transaction WithParameter(string name, string value)
    {
        _operationParameters[name] = value;
        return this;
    }

    /// <summary>Records a boolean operation parameter (written as JSON true / false, as Spark writes some).</summary>
    public Transaction WithParameter(string name, bool value)
    {
        _operationParameters[name] = value;
        return this;
    }

    /// <summary>Records an operation metric in <c>commitInfo.operationMetrics</c>, such as <c>numDeletedRows</c>.</summary>
    public Transaction WithMetric(string name, long value)
    {
        _operationMetrics[name] = value;
        return this;
    }

    /// <summary>Adds a data file, change file, file removal, application transaction or domain metadata.</summary>
    public Transaction Add(DeltaAction action)
    {
        switch (action)
        {
            case ProtocolAction protocol:
                return SetProtocol(protocol);
            case MetadataAction metadata:
                return SetMetadata(metadata);
            case CommitInfoAction:
                throw new ArgumentException("The transaction writes its own commitInfo.", nameof(action));
            case DomainMetadataAction { Domain: RowTracking.Domain, Removed: false }:
                throw new ArgumentException("The transaction records the row id high water mark itself.", nameof(action));
            case null:
                throw new ArgumentNullException(nameof(action));
            default:
                _actions.Add(action);
                return this;
        }
    }

    /// <summary>Changes the protocol in this commit.</summary>
    public Transaction SetProtocol(ProtocolAction protocol)
    {
        if (_protocol is not null) throw new InvalidOperationException("A commit holds at most one protocol action.");
        _protocol = protocol ?? throw new ArgumentNullException(nameof(protocol));
        return this;
    }

    /// <summary>Changes the metadata (schema, partitioning, properties) in this commit.</summary>
    public Transaction SetMetadata(MetadataAction metadata)
    {
        if (_metadata is not null) throw new InvalidOperationException("A commit holds at most one metaData action.");
        _metadata = metadata ?? throw new ArgumentNullException(nameof(metadata));
        return this;
    }

    /// <summary>
    /// Writes the commit. Returns the version it became. When another writer committed the next version first, the
    /// commits in between are checked against this transaction; if none conflicts, the transaction is committed
    /// after them.
    /// </summary>
    /// <param name="now">The writer's clock; the current time when null.</param>
    /// <param name="maxRetries">How often to move past concurrent commits before giving up.</param>
    /// <exception cref="DeltaCommitConflictException">A concurrent commit conflicts, or the retries ran out.</exception>
    /// <exception cref="DeltaProtocolException">The commit would break a rule of the protocol or of the table.</exception>
    /// <exception cref="CatalogCommitRejectedException">A catalog-managed table's catalog refused the commit.</exception>
    /// <exception cref="CatalogCommitOutcomeUnknownException">Whether the catalog took the commit is not known.</exception>
    /// <remarks>
    /// A catalog-managed table is committed to through its catalog (which the storage brings along): the commit is
    /// written as a staged file, ratified by the catalog, then published to the log. Commits other writers left
    /// unpublished are published first, in order. Once ratified the commit stands: publishing it is best effort.
    /// </remarks>
    public long Commit(DateTimeOffset? now = null, int maxRetries = 20) => DualMode.Sync(CommitAsync(now, maxRetries, async: false, default));

    /// <inheritdoc cref="Commit"/>
    /// <param name="now">The writer's clock; the current time when null.</param>
    /// <param name="async">Whether to run asynchronously (false: on the calling thread, complete when it returns).</param>
    /// <param name="cancellationToken">
    /// Cancels the commit until the commit file (or, for a catalog-managed table, the staged commit) is written; from
    /// then on the commit runs to its end, so that it is either made or not.
    /// </param>
    public ValueTask<long> CommitAsync(DateTimeOffset? now, bool async, CancellationToken cancellationToken) =>
        CommitAsync(now, 20, async, cancellationToken);

    /// <inheritdoc cref="CommitAsync(DateTimeOffset?, bool, CancellationToken)"/>
    /// <param name="now">The writer's clock; the current time when null.</param>
    /// <param name="maxRetries">How often to move past concurrent commits before giving up.</param>
    /// <param name="async">Whether to run asynchronously (false: on the calling thread, complete when it returns).</param>
    /// <param name="cancellationToken">Cancels the commit until the commit request is sent.</param>
    public async ValueTask<long> CommitAsync(DateTimeOffset? now, int maxRetries, bool async, CancellationToken cancellationToken)
    {
        ProtocolAction protocol = _protocol ?? _read?.Protocol ?? throw new DeltaProtocolException("A new table needs a protocol action.");
        MetadataAction metadata = _metadata ?? _read?.Metadata ?? throw new DeltaProtocolException("A new table needs a metaData action.");
        TableFeatures.EnsureWritable(protocol, metadata);
        Validate(metadata);
        IcebergCompat.Check(protocol, metadata, _read, _actions, Operation);
        long timestamp = (now ?? DateTimeOffset.UtcNow).ToUnixTimeMilliseconds();
        ICatalogCommitter? catalog = await ManagingCatalogAsync(protocol, metadata, async, cancellationToken).ConfigureAwait(false);

        // Suspension is read from the metadata this commit leaves (Spark reads the snapshot's): one ALTER can then
        // lift it and turn tracking on, with the backfilled files getting their ids in that same commit.
        bool rowTracking = !RowTracking.IsSuspended(metadata) && RowTracking.IsSupported(protocol);
        _rowIdHighWaterMark = _read is null ? null : RowTracking.HighWaterMark(_read.DomainMetadata);

        long version = ReadVersion + 1;
        for (int attempt = 0; ; attempt++)
        {
            long? inCommitTimestamp = await InCommitTimestampAsync(metadata, timestamp, version - 1, async, cancellationToken).ConfigureAwait(false);
            var actions = new List<DeltaAction>(_actions.Count + 4)
            {
                // The commitInfo goes first: with in-commit timestamps the protocol requires it there.
                CommitInfo(timestamp, inCommitTimestamp),
            };
            if (_protocol is not null) actions.Add(_protocol);
            if (_metadata is not null) actions.Add(_metadata);
            long? mark = _rowIdHighWaterMark;
            if (rowTracking)
            {
                // Row ids and default commit versions depend on the version this attempt commits and on the ids
                // concurrent commits assigned: given afresh each attempt.
                var (tracked, assigned) = RowTracking.AssignFresh(_actions, ref mark, version);
                actions.AddRange(tracked);
                if (assigned && mark is long newMark) actions.Add(RowTracking.DomainFor(newMark));
            }
            else
            {
                actions.AddRange(_actions);
            }

            byte[] content = ActionWriter.WriteCommit(actions);
            // A table with UniForm Iceberg whose catalog keeps its Iceberg metadata: this attempt converted first, as
            // Delta Spark does (the catalog takes no commit of such a table without it).
            UniformConversion.Result? uniform = catalog is not null && IcebergCompat.UniformIceberg(metadata.Configuration)
                ? await ConvertForCatalogAsync(version, actions, metadata, mark, inCommitTimestamp!.Value, async, cancellationToken).ConfigureAwait(false)
                : null;
            bool committed;
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                // From here an attempt runs uncancelled: a commit whose request is on its way either lands or does not.
                committed = catalog is null
                    ? await _fileSystem.TryCreateAsync(LogFile.CommitPath(version), content, async, CancellationToken.None).ConfigureAwait(false)
                    : await TryCommitThroughCatalogAsync(catalog, version, content, inCommitTimestamp!.Value, uniform?.Metadata, async).ConfigureAwait(false);
            }
            catch (Exception e) when (uniform is not null && e is not CatalogCommitOutcomeUnknownException)
            {
                // The commit did not happen: its Iceberg metadata is nobody's. (When whether it happened is not known,
                // the catalog may point at it: it stays.)
                await UniformConversion.DeleteAsync(_fileSystem, uniform, async).ConfigureAwait(false);
                throw;
            }
            if (!committed && uniform is not null) await UniformConversion.DeleteAsync(_fileSystem, uniform, async).ConfigureAwait(false);
            if (committed)
            {
                // As Delta Spark lays out a new catalog-managed table: writers whose storage needs the directory to
                // exist (Hadoop's local file system) stage their commits there.
                if (_createsForCatalog) _fileSystem.CreateDirectory(CatalogManaged.StagedDirectory);
                return version;
            }

            if (_read is null) throw new DeltaCommitConflictException(version, "the table was created concurrently");
            if (attempt >= maxRetries) throw new DeltaCommitConflictException(version, $"still behind after {maxRetries} retries");

            // Check every commit made since the last attempt, then try after the newest of them.
            if (catalog is not null) _catalogLog = await catalog.GetLogAsync(async, cancellationToken).ConfigureAwait(false);
            while (await ReadCommitAsync(version, async, cancellationToken).ConfigureAwait(false) is { } winner)
            {
                CheckConflicts(version, winner);
                version++;
            }
        }
    }

    /// <summary>
    /// The catalog to commit through, for a catalog-managed table (whose storage must bring it); null for a table
    /// committed to by path.
    /// </summary>
    private async ValueTask<ICatalogCommitter?> ManagingCatalogAsync(ProtocolAction protocol, MetadataAction metadata, bool async,
        CancellationToken cancellationToken)
    {
        if (!CatalogManaged.IsCatalogManaged(protocol)) return null;
        if (_read is null && !_createsForCatalog)
            throw new DeltaProtocolException("A catalog-managed table is created through its catalog, which registers its version 0.");
        ICatalogCommitter? catalog = _read is null ? null : CatalogManaged.CatalogOf(_fileSystem) ?? throw new DeltaProtocolException(
            "The table is catalog-managed (catalogManaged): it is written through the catalog that manages it, not by its path.");
        if (!InCommitTimestampsOn(metadata))
            throw new DeltaProtocolException("A catalog-managed table needs in-commit timestamps (delta.enableInCommitTimestamps = true).");
        // Version 0 is written by path, published, before the catalog registers the table.
        if (catalog is null) return null;
        _catalogLog = await catalog.GetLogAsync(async, cancellationToken).ConfigureAwait(false);
        return catalog;
    }

    /// <summary>The commit of <paramref name="version"/> (for a catalog-managed table, as its catalog has it), or null.</summary>
    private ValueTask<List<DeltaAction>?> ReadCommitAsync(long version, bool async, CancellationToken cancellationToken) =>
        CatalogManaged.ReadCommitAsync(_fileSystem, _catalogLog, version, async, cancellationToken);

    /// <summary>
    /// Offers the commit to the catalog: publishes what others ratified before it, writes it as a staged file, has
    /// the catalog ratify it, then publishes it. False when another writer's commit took the version. Not cancelled:
    /// it is the commit itself.
    /// </summary>
    private async ValueTask<bool> TryCommitThroughCatalogAsync(ICatalogCommitter catalog, long version, byte[] content, long inCommitTimestamp,
        UniformIcebergMetadata? uniform, bool async)
    {
        CancellationToken none = CancellationToken.None;
        long published = await PublishRatifiedBeforeAsync(version, async).ConfigureAwait(false);
        string name = CatalogManaged.NewStagedName(version);
        string staged = CatalogManaged.StagedPath(name);
        if (!await _fileSystem.TryCreateAsync(staged, content, async, none).ConfigureAwait(false))
            throw new DeltaException($"The staged commit {staged} exists already.");
        DateTimeOffset written = (await _fileSystem.ListAsync(CatalogManaged.StagedDirectory, name, async, none).ConfigureAwait(false))
            .Where(f => f.Path == staged).Select(f => f.LastModified).DefaultIfEmpty(DateTimeOffset.UtcNow).First();
        var commit = new CatalogCommit(
            version, name, content.Length, written, inCommitTimestamp, published, _read!.Protocol, _read.Metadata,
            _protocol, _metadata, [.. _actions.OfType<DomainMetadataAction>()], uniform);
        if (await catalog.RatifyAsync(commit, async, none).ConfigureAwait(false) == CatalogCommitOutcome.Conflict) return false;

        // Ratified: the version is this commit's whatever happens next. A later writer publishes it if this one cannot.
        await TryPublishAsync(version, content, async).ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// The Iceberg metadata of this attempt's commit (of <paramref name="version"/>), converted onto the metadata the
    /// catalog last recorded, as Delta Spark converts a commit of a table with UniForm Iceberg before its catalog commit.
    /// </summary>
    private async ValueTask<UniformConversion.Result> ConvertForCatalogAsync(long version, List<DeltaAction> actions, MetadataAction metadata,
        long? highWaterMark, long timestamp, bool async, CancellationToken cancellationToken)
    {
        string location = _catalogLog?.Location ?? throw new DeltaException(
            "The table has UniForm Iceberg on, but its catalog does not give the table's location, which the Iceberg metadata names.");
        return await UniformConversion.ConvertAsync(
            _fileSystem, location, _catalogLog.Uniform, new UniformConversion.Commit(version, actions), metadata, highWaterMark, timestamp,
            ReadCommitAsync, (a, ct) => LiveFilesAsync(version, actions, a, ct), async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The table's live files with this attempt's commit (of <paramref name="version"/>): those read, then the commits
    /// of other writers since, then this one's; null when one of those commits cannot be read.
    /// </summary>
    private async ValueTask<IReadOnlyList<AddAction>?> LiveFilesAsync(long version, List<DeltaAction> actions, bool async, CancellationToken cancellationToken)
    {
        Dictionary<string, AddAction> live = new(StringComparer.Ordinal);
        foreach (AddAction file in _read?.Files ?? []) live[file.DecodedPath] = file;
        for (long v = ReadVersion + 1; v < version; v++)
        {
            if (await ReadCommitAsync(v, async, cancellationToken).ConfigureAwait(false) is not { } winner) return null;
            Apply(winner);
        }
        Apply(actions);
        return [.. live.Values];

        void Apply(List<DeltaAction> commit)
        {
            foreach (DeltaAction action in commit)
            {
                switch (action)
                {
                    case AddAction add: live[add.DecodedPath] = add; break;
                    case RemoveAction remove: live.Remove(Uri.UnescapeDataString(remove.Path)); break;
                }
            }
        }
    }

    /// <summary>
    /// Publishes, in order, the commits before <paramref name="version"/> the catalog ratified but nobody published,
    /// so that the log has no gap once this commit is published. Returns the newest version published without a gap.
    /// </summary>
    private async ValueTask<long> PublishRatifiedBeforeAsync(long version, bool async)
    {
        CancellationToken none = CancellationToken.None;
        foreach (RatifiedCommit commit in (_catalogLog?.Commits ?? []).Where(c => c.Version < version).OrderBy(c => c.Version))
        {
            if ((await _fileSystem.ListAsync(LogFile.LogDirectory, $"{commit.Version:D20}", async, none).ConfigureAwait(false))
                .Any(f => f.Path == LogFile.CommitPath(commit.Version)))
                continue;
            using FileBytes? content = await _fileSystem.ReadFileAsync(CatalogManaged.StagedPath(commit.FileName), async, none).ConfigureAwait(false);
            if (content is null || !await TryPublishAsync(commit.Version, content.Memory, async).ConfigureAwait(false)) return commit.Version - 1;
        }
        return version - 1;
    }

    /// <summary>
    /// Copies a ratified commit to <c>_delta_log</c>. Best effort: false when it could not be written (an existing
    /// file holds the same ratified commit, which counts as published).
    /// </summary>
    private async ValueTask<bool> TryPublishAsync(long version, ReadOnlyMemory<byte> content, bool async)
    {
        try
        {
            await _fileSystem.TryCreateAsync(LogFile.CommitPath(version), content, async, CancellationToken.None).ConfigureAwait(false);
            return true;
        }
        catch (Exception e)
        {
            System.Diagnostics.Trace.TraceWarning($"Could not publish the ratified commit of version {version}: {e.Message}");
            return false;
        }
    }

    /// <summary>Throws when a concurrent commit conflicts with what this transaction read or changes.</summary>
    private void CheckConflicts(long version, List<DeltaAction> winner)
    {
        var info = winner.OfType<CommitInfoAction>().FirstOrDefault();
        bool winnerBlindAppend = info is not null && IsBlindAppend(info);

        var ourRemoves = _actions.OfType<RemoveAction>().Select(r => (r.Path, r.DeletionVector?.UniqueId)).ToHashSet();
        var ourApps = _actions.OfType<TxnAction>().Select(t => t.AppId).ToHashSet(StringComparer.Ordinal);
        var ourDomains = _actions.OfType<DomainMetadataAction>().Select(d => d.Domain).ToHashSet(StringComparer.Ordinal);
        Skipping.FileFilter[] filters = [.. _readPredicates.Select(p => new Skipping.FileFilter(_read!.Schema, _read.PartitionColumns, p))];

        foreach (DeltaAction action in winner)
        {
            switch (action)
            {
                case DomainMetadataAction { Domain: RowTracking.Domain } rowIds:
                    // Not a conflict: this transaction takes ids after the ones the other writer assigned.
                    if (RowTracking.HighWaterMark(rowIds) is long mark && mark > (_rowIdHighWaterMark ?? -1)) _rowIdHighWaterMark = mark;
                    break;
                case ProtocolAction:
                    throw new DeltaCommitConflictException(version, "it changed the protocol");
                case MetadataAction:
                    throw new DeltaCommitConflictException(version, "it changed the table metadata");
                case TxnAction txn when ourApps.Contains(txn.AppId):
                    throw new DeltaCommitConflictException(version, $"it also committed for application '{txn.AppId}'");
                case DomainMetadataAction domain when ourDomains.Contains(domain.Domain):
                    throw new DeltaCommitConflictException(version, $"it also changed the domain '{domain.Domain}'");
                case RemoveAction remove when _readFiles.Contains((remove.Path, remove.DeletionVector?.UniqueId)):
                    throw new DeltaCommitConflictException(version, $"it removed the file {remove.Path}, which this transaction read");
                case RemoveAction remove when ourRemoves.Contains((remove.Path, remove.DeletionVector?.UniqueId)):
                    throw new DeltaCommitConflictException(version, $"it removed the file {remove.Path}, which this transaction removes too");
                case AddAction { DataChange: true } add when !(winnerBlindAppend && IsolationLevel == DeltaIsolationLevel.WriteSerializable):
                    if (_readWholeTable || filters.Any(f => f.MightMatch(add)))
                        throw new DeltaCommitConflictException(version, $"it added the file {add.Path}, where this transaction read");
                    break;
            }
        }

        // A transaction that changes the protocol or metadata does not move past any concurrent commit.
        if ((_protocol is not null || _metadata is not null) && winner.Any(a => a is not CommitInfoAction))
            throw new DeltaCommitConflictException(version, "this transaction changes the protocol or metadata");
    }

    private static bool IsBlindAppend(CommitInfoAction info)
    {
        using JsonDocument doc = JsonDocument.Parse(info.Json);
        return doc.RootElement.TryGetProperty("isBlindAppend", out JsonElement v) && v.ValueKind == JsonValueKind.True;
    }

    private void Validate(MetadataAction metadata)
    {
        bool appendOnly = metadata.Configuration.TryGetValue(TableFeatures.AppendOnlyKey, out string? flag)
            && string.Equals(flag, "true", StringComparison.OrdinalIgnoreCase);
        var added = new HashSet<(string, string?)>();
        foreach (DeltaAction action in _actions)
        {
            switch (action)
            {
                case RemoveAction { DataChange: true } when appendOnly:
                    throw new DeltaProtocolException("The table is append-only: its data cannot be removed.");
                case AddAction add when !added.Add((add.Path, add.DeletionVector?.UniqueId)):
                    throw new DeltaProtocolException($"The file {add.Path} is added twice in one commit.");
                case AddAction { DeletionVector: not null } when !SupportsDeletionVectors(_protocol ?? _read!.Protocol):
                    throw new DeltaProtocolException("The table does not support deletion vectors.");
            }
        }
    }

    private static bool SupportsDeletionVectors(ProtocolAction protocol) =>
        protocol.MinWriterVersion >= 7 && (protocol.WriterFeatures ?? []).Contains(TableFeatures.DeletionVectors);

    /// <summary>The in-commit timestamp to write, or null when the table does not use them.</summary>
    private async ValueTask<long?> InCommitTimestampAsync(MetadataAction metadata, long now, long previousVersion, bool async,
        CancellationToken cancellationToken)
    {
        if (!InCommitTimestampsOn(metadata)) return null;
        if (_read is null) return now; // on from the first version

        if (!InCommitTimestampsOn(_read.Metadata))
        {
            // Turned on by this commit: the metadata names this version and its in-commit timestamp (as Spark does).
            if (metadata.Configuration.TryGetValue(CommitTimeline.EnablementVersionKey, out string? v) && v == (previousVersion + 1).ToString(System.Globalization.CultureInfo.InvariantCulture)
                && metadata.Configuration.TryGetValue(CommitTimeline.EnablementTimestampKey, out string? t) && long.TryParse(t, out long enabledAt))
                return enabledAt;
            throw new DeltaProtocolException(
                "Turning in-commit timestamps on for an existing table needs the enablement version and timestamp in the same commit; set the property through the table properties.");
        }

        // Strictly after the previous commit's own in-commit timestamp, whatever the clock says.
        List<DeltaAction> previous = await ReadCommitAsync(previousVersion, async, cancellationToken).ConfigureAwait(false)
            ?? throw new DeltaException($"The commit of version {previousVersion} is missing.");
        long? last = (previous.OfType<CommitInfoAction>().FirstOrDefault()?.InCommitTimestamp) ?? throw new DeltaException($"The commit of version {previousVersion} has no in-commit timestamp.");
        return Math.Max(now, last.Value + 1);
    }

    private static bool InCommitTimestampsOn(MetadataAction metadata) =>
        metadata.Configuration.TryGetValue(CommitTimeline.InCommitTimestampsKey, out string? on)
        && string.Equals(on, "true", StringComparison.OrdinalIgnoreCase);

    private CommitInfoAction CommitInfo(long timestamp, long? inCommitTimestamp)
    {
        bool blindAppend = _read is not null && !ReadAnything && _protocol is null && _metadata is null
            && _actions.All(a => a is AddAction { DataChange: true } or CdcAction or TxnAction);
        using var stream = new MemoryStream();
        using (var json = new Utf8JsonWriter(stream, Kaminari.Seseragi.Lakehouse.Delta.Actions.ActionWriter.JsonOptions))
        {
            json.WriteStartObject();
            if (inCommitTimestamp is long ict) json.WriteNumber("inCommitTimestamp", ict);
            json.WriteNumber("timestamp", timestamp);
            json.WriteString("operation", Operation);
            json.WriteStartObject("operationParameters");
            foreach (var (name, value) in _operationParameters)
            {
                if (value is bool flag) json.WriteBoolean(name, flag);
                else json.WriteString(name, (string)value);
            }
            json.WriteEndObject();
            if (_operationMetrics.Count > 0)
            {
                // Written as strings, as Spark writes them.
                json.WriteStartObject("operationMetrics");
                foreach (var (name, value) in _operationMetrics) json.WriteString(name, value.ToString(System.Globalization.CultureInfo.InvariantCulture));
                json.WriteEndObject();
            }
            if (_read is not null) json.WriteNumber("readVersion", _read.Version);
            json.WriteBoolean("isBlindAppend", blindAppend);
            json.WriteString("engineInfo", EngineInfo);
            // A unique id per transaction, as Spark writes it (the catalogManaged feature requires it).
            json.WriteString("txnId", _txnId);
            json.WriteEndObject();
        }
        return new CommitInfoAction
        {
            Json = System.Text.Encoding.UTF8.GetString(stream.ToArray()),
            Timestamp = timestamp,
            InCommitTimestamp = inCommitTimestamp,
            Operation = Operation,
        };
    }
}
