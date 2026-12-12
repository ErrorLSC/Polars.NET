using System.Globalization;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance;

/// <summary>
/// Rewrites a table's manifests, as Iceberg's Java library does (<c>RewriteManifestsSparkAction</c>, 1.12, the
/// <c>rewrite_manifests</c> procedure): the current snapshot's manifests of the current partition spec, data and delete
/// manifests apart, are written again as ⌈their size / <c>commit.manifest.target-size-bytes</c> (8 MiB)⌉ manifests
/// (a single manifest that stays one is left alone), their live entries clustered by partition (a partition's entries
/// together) and kept as they were (<c>EXISTING</c>, with the snapshot that added them and their sequence numbers); the
/// files do not change. Committed as a <c>replace</c> snapshot; nothing to rewrite commits nothing.
/// </summary>
internal static class RewriteManifests
{
    /// <summary>The target size of a manifest when the table does not set one (8 MiB, as Java's).</summary>
    public const long DefaultTargetSize = 8L * 1024 * 1024;

    /// <summary>
    /// Rewrites the manifests of the table <paramref name="target"/> holds (see the class); a commit another writer beat
    /// is made again on the table as it is then (<c>commit.retry.*</c>), planned anew when a manifest it replaces is gone.
    /// </summary>
    /// <param name="target">The table.</param>
    /// <param name="files">The storage of the table's files, rooted at <see cref="TableLocations.Root"/> of its metadata.</param>
    /// <param name="async">Whether to run asynchronously.</param>
    /// <param name="cancellationToken">Cancels the rewrite until its commit is sent (the manifests written are then deleted).</param>
    /// <returns>The snapshot committed; null when there was nothing to rewrite.</returns>
    /// <exception cref="IcebergException">The table is of format version 1, or other writers committed first every time.</exception>
    public static async ValueTask<Snapshot?> RunAsync(ICommitTarget target, IWritableFileSystem files, bool async, CancellationToken cancellationToken)
    {
        RetryPolicy retry = RetryPolicy.Of(target.Metadata.Properties);
        List<string> written = [];
        int attempt = 0;
        try
        {
            while (true)
            {
                // The plan, on the table as it is now: the manifests replaced and those written in their place.
                TableMetadata m = target.Metadata;
                if (m.FormatVersion is not (2 or 3))
                    throw new IcebergException($"The table {target.Name} is of format version {m.FormatVersion}; rewriting manifests writes version 2 and 3 "
                                               + "tables only (Java's rewrites version 1 too). Upgrade it in place first (set its property format-version to "
                                               + "2 or 3, as Spark's ALTER TABLE ... SET TBLPROPERTIES ('format-version'='2') does: it rewrites no data, and "
                                               + "cannot be undone).");
                if (m.CurrentSnapshot is not { ManifestList: { } listPath }) return null;
                TableLocations locations = TableLocations.Of(m);
                IReadOnlyList<ManifestFile> current = await ManifestReader.ReadListAsync(files, locations.Relative(listPath), async, cancellationToken).ConfigureAwait(false);
                long snapshotId = SnapshotProducer.NewSnapshotId(m);
                long targetSize = TargetSize(m);
                List<ManifestFile> replaced = [], created = [];
                foreach (ManifestContent content in (ManifestContent[])[ManifestContent.Data, ManifestContent.Deletes])
                {
                    List<ManifestFile> chosen = [.. current.Where(f => f.Content == content && f.SpecId == m.DefaultSpecId)];
                    long count = (chosen.Sum(static f => f.Length) + targetSize - 1) / targetSize;
                    if (chosen.Count == 0 || (count <= 1 && chosen.Count == 1)) continue;
                    replaced.AddRange(chosen);
                    created.AddRange(await WriteAsync(files, locations, m, chosen, content, count, snapshotId, written, async, cancellationToken).ConfigureAwait(false));
                }
                if (replaced.Count == 0) return null;
                HashSet<string> gone = [.. replaced.Select(static f => f.Path)];

                // Each try lists the table's manifests as it finds them, those replaced giving way to the new ones; one
                // replaced gone (another writer rewrote it), or the spec changed, makes the plan anew.
                while (true)
                {
                    attempt++;
                    TableMetadata now = target.Metadata;
                    if (now.CurrentSnapshot is not { ManifestList: { } nowList } head || now.DefaultSpecId != m.DefaultSpecId || now.FormatVersion != m.FormatVersion) break;
                    IReadOnlyList<ManifestFile> listed = ReferenceEquals(now, m) ? current
                        : await ManifestReader.ReadListAsync(files, locations.Relative(nowList), async, cancellationToken).ConfigureAwait(false);
                    if (listed.Count(f => gone.Contains(f.Path)) < gone.Count) break;
                    long sequence = now.LastSequenceNumber + 1;
                    List<ManifestFile> kept = [.. listed.Where(f => !gone.Contains(f.Path))];
                    List<ManifestFile> manifests =
                    [
                        .. created.Where(static f => f.Content == ManifestContent.Data).Select(f => f with { SequenceNumber = sequence }),
                        .. kept.Where(static f => f.Content == ManifestContent.Data),
                        .. created.Where(static f => f.Content != ManifestContent.Data).Select(f => f with { SequenceNumber = sequence }),
                        .. kept.Where(static f => f.Content != ManifestContent.Data),
                    ];
                    string listLocation = locations.MetadataFile($"snap-{snapshotId}-{attempt}-{Guid.NewGuid()}.avro"), list = locations.Relative(listLocation);
                    written.Add(list);
                    // Row lineage (v3): the new manifests (their entries' ids written out) take ids of their own, as Java's do.
                    long? firstRowId = RowIds.First(now), addedRows = RowIds.Assign(manifests, firstRowId);
                    await ManifestWriter.WriteListAsync(files, list, snapshotId, head.SnapshotId, sequence, manifests, now.FormatVersion, firstRowId, async, cancellationToken).ConfigureAwait(false);
                    Dictionary<string, string> summary = SnapshotSummary.Of(head, new SnapshotChange { Operation = "replace" }, [], [], created.Count, kept.Count, replaced.Count);
                    summary["entries-processed"] = "0";
                    var snapshot = new Snapshot(snapshotId, head.SnapshotId, sequence, Math.Max(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), now.LastUpdatedMs),
                        listLocation, null, summary, now.CurrentSchemaId, firstRowId, addedRows);
                    cancellationToken.ThrowIfCancellationRequested();
                    if (await target.TryCommitAsync(snapshot, async).ConfigureAwait(false)) return snapshot;
                    // Another writer committed first: this list is not the table's.
                    await files.DeleteAsync(list, async, CancellationToken.None).ConfigureAwait(false);
                    written.Remove(list);
                    if (attempt > retry.Retries)
                        throw new IcebergException($"Rewriting the manifests of the table {target.Name} failed {attempt} times: other writers committed first each time.");
                    await DualMode.Delay(retry.Wait(attempt), async, cancellationToken).ConfigureAwait(false);
                    await target.RefreshAsync(async, cancellationToken).ConfigureAwait(false);
                }
                foreach (string file in written) await files.DeleteAsync(file, async, CancellationToken.None).ConfigureAwait(false);
                written.Clear();
                if (attempt > retry.Retries)
                    throw new IcebergException($"Rewriting the manifests of the table {target.Name} failed {attempt} times: other writers changed them each time.");
            }
        }
        catch (Exception e) when (e is not IcebergCommitStateUnknownException)
        {
            foreach (string file in written) await files.DeleteAsync(file, async, CancellationToken.None).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>The table's <c>commit.manifest.target-size-bytes</c> (8 MiB when it sets none).</summary>
    internal static long TargetSize(TableMetadata m) =>
        m.Properties.TryGetValue("commit.manifest.target-size-bytes", out string? v) && long.TryParse(v, NumberStyles.None, CultureInfo.InvariantCulture, out long n) && n > 0
            ? n
            : DefaultTargetSize;

    /// <summary>
    /// The live entries of <paramref name="chosen"/> written as <paramref name="count"/> manifests at most: partitioned,
    /// in partition order, a partition's entries in one manifest; unpartitioned, split evenly.
    /// </summary>
    private static async ValueTask<List<ManifestFile>> WriteAsync(IWritableFileSystem files, TableLocations locations, TableMetadata m, List<ManifestFile> chosen,
        ManifestContent content, long count, long snapshotId, List<string> written, bool async, CancellationToken cancellationToken)
    {
        PartitionSpec spec = m.Spec(m.DefaultSpecId);
        IcebergSchema schema = m.CurrentSchema;
        List<ManifestEntry> entries = [];
        foreach (ManifestFile manifest in chosen)
        {
            foreach (ContentFile f in await ManifestReader.ReadEntriesAsync(files, manifest with { Path = locations.Relative(manifest.Path) }, m, async, cancellationToken).ConfigureAwait(false))
            {
                if (f.Status == EntryStatus.Deleted) continue;
                entries.Add(new ManifestEntry(EntryStatus.Existing, f.SnapshotId ?? manifest.AddedSnapshotId ?? snapshotId, f.DataSequenceNumber, f.FileSequenceNumber,
                    f with { Status = EntryStatus.Existing }));
            }
        }
        // The chunks: whole partitions (in order) filled up to an even share of the entries.
        long share = Math.Max(1, (entries.Count + count - 1) / count);
        List<List<ManifestEntry>> chunks = [];
        if (spec.Fields.Count == 0)
        {
            chunks.AddRange(entries.Chunk((int)Math.Min(share, int.MaxValue)).Select(static c => c.ToList()));
        }
        else
        {
            Comparison<object?[]> order = PartitionOrder(spec, schema);
            entries.Sort((a, b) => order(a.File.Partition, b.File.Partition));
            List<ManifestEntry> chunk = [];
            for (int i = 0; i < entries.Count; i++)
            {
                chunk.Add(entries[i]);
                bool partitionEnds = i + 1 == entries.Count || order(entries[i].File.Partition, entries[i + 1].File.Partition) != 0;
                if (partitionEnds && chunk.Count >= share)
                {
                    chunks.Add(chunk);
                    chunk = [];
                }
            }
            if (chunk.Count > 0) chunks.Add(chunk);
        }

        List<ManifestFile> made = [];
        foreach (List<ManifestEntry> chunk in chunks)
        {
            string location = locations.MetadataFile($"optimized-m-{Guid.NewGuid()}.avro");
            written.Add(locations.Relative(location));
            long length = await ManifestWriter.WriteManifestAsync(files, locations.Relative(location), m, spec, chunk, content, m.FormatVersion, async, cancellationToken).ConfigureAwait(false);
            List<ContentFile> held = [.. chunk.Select(static e => e.File)];
            made.Add(new ManifestFile(location, length, spec.SpecId, content, 0, held.Min(static f => f.DataSequenceNumber), snapshotId,
                0, held.Count, 0, 0, held.Sum(static f => f.RecordCount), 0, PartitionSummaries.Of(ManifestWriter.PartitionType(spec, m), held), null));
        }
        return made;
    }

    /// <summary>Partition tuples in order: field by field, nulls first, values as their bounds compare.</summary>
    private static Comparison<object?[]> PartitionOrder(PartitionSpec spec, IcebergSchema schema)
    {
        PrimitiveKind[] kinds = [.. spec.Fields.Select(f => ManifestWriter.ResultType(f, schema).Kind)];
        return (a, b) =>
        {
            for (int i = 0; i < kinds.Length; i++)
            {
                int c = (a[i], b[i]) switch
                {
                    (null, null) => 0,
                    (null, _) => -1,
                    (_, null) => 1,
                    var (x, y) => PartitionSummaries.Compare(PartitionSummaries.SingleValue(x), PartitionSummaries.SingleValue(y), kinds[i]),
                };
                if (c != 0) return c;
            }
            return 0;
        };
    }
}
