using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>The checks a commit that lost to another writer makes on the table as it is now, before it is made again.</summary>
internal static class CommitValidation
{
    /// <summary>
    /// Checks <paramref name="change"/> on the table as a later attempt finds it: no data file another writer added
    /// since the change's base conflicts with it, nor any delete file another writer added when the change removes
    /// files it read (their rows might have been deleted meanwhile), nor did another writer remove a data file whose
    /// rows the change deletes by position (<see cref="SnapshotChange.MustExist"/>; Java's <c>validateDataFilesExist</c>),
    /// nor did it add delete files that may apply to rows the change is for (<see cref="SnapshotChange.ConflictsWithDeletes"/>),
    /// nor a deletion vector for a data file the change adds one for (<see cref="SnapshotChange.VectorsFor"/>).
    /// </summary>
    public static void Validate(IFileSystem files, TableLocations locations, TableMetadata now, SnapshotChange change, IReadOnlyList<ManifestFile> manifests,
        string name) =>
        DualMode.Sync(ValidateAsync(files, locations, now, change, manifests, name, async: false, default));

    /// <inheritdoc cref="Validate"/>
    public static async ValueTask ValidateAsync(IFileSystem files, TableLocations locations, TableMetadata now, SnapshotChange change, IReadOnlyList<ManifestFile> manifests, string name, bool async, CancellationToken cancellationToken)
    {
        if (change.ConflictsWith is null && change.Required is null && change.MustExist is null && change.ConflictsWithDeletes is null && change.VectorsFor is null) return;
        // The snapshots committed to the change's branch since the base: the branch's snapshot's ancestors after it.
        HashSet<long> newer = [];
        bool descends = false;
        foreach (Snapshot s in now.Ancestors(SnapshotProducer.Head(now, change.Branch, name)))
        {
            descends = s.SnapshotId == change.BaseSnapshotId;
            if (descends) break;
            newer.Add(s.SnapshotId);
        }
        // The branch was pointed at a snapshot that does not descend from the one the change read: what changed is not known.
        if (!descends && change.BaseSnapshotId is long based && now.FindSnapshot(based) is not null)
            throw new IcebergCommitConflictException($"The branch '{change.Branch}' of the table {name} was moved to a snapshot that does not descend from the one this change read.");
        if (newer.Count == 0) return;
        if (change.MustExist is { Count: > 0 } mustExist)
        {
            // Each newer snapshot's own manifests tell the data files it removed (later snapshots drop those entries).
            foreach (long id in newer)
            {
                if (now.FindSnapshot(id)?.ManifestList is not { } list) continue;
                foreach (ManifestFile manifest in await ManifestReader.ReadListAsync(files, locations.Relative(list), async, cancellationToken).ConfigureAwait(false))
                {
                    if (manifest.Content != ManifestContent.Data || manifest.AddedSnapshotId != id || manifest.DeletedFiles == 0) continue;
                    foreach (ContentFile f in await ManifestReader.ReadEntriesAsync(files, manifest with { Path = locations.Relative(manifest.Path) }, now, async, cancellationToken).ConfigureAwait(false))
                        if (f.Status == EntryStatus.Deleted && f.SnapshotId == id && mustExist.Contains(f.FilePath))
                            throw new IcebergCommitConflictException($"Another writer removed the data file {f.FilePath} of the table {name}, whose rows "
                                                                     + "this change deletes by position.");
                }
            }
        }
        foreach (ManifestFile manifest in manifests)
        {
            if (manifest.AddedSnapshotId is long by && !newer.Contains(by)) continue;
            foreach (ContentFile f in await ManifestReader.ReadEntriesAsync(files, manifest with { Path = locations.Relative(manifest.Path) }, now, async, cancellationToken).ConfigureAwait(false))
            {
                if (f.Status == EntryStatus.Deleted || f.SnapshotId is not long id || !newer.Contains(id)) continue;
                if (f.Content == FileContent.Data && change.ConflictsWith?.Invoke(f) == true)
                    throw new IcebergCommitConflictException($"Another writer added a data file to the table {name} that may hold rows this change "
                                                             + $"is for ({f.FilePath}).");
                // A rewrite that keeps its files' sequence number lets delete files through (ConflictsWithDeletes checks them).
                if (f.Content != FileContent.Data && change.Required is { Count: > 0 } && change.AddedDataSequenceNumber is null)
                    throw new IcebergCommitConflictException($"Another writer added deletes to the table {name} while this change rewrote its files.");
                if (f.Content != FileContent.Data && DeletionVectorFiles.IsVector(f) && f.ReferencedDataFile is { } referenced && change.VectorsFor?.Contains(referenced) == true)
                    throw new IcebergCommitConflictException($"Another writer added a deletion vector for the data file {referenced} of the table {name}, "
                                                             + "for which this change adds one too (a data file has one).");
                if (f.Content != FileContent.Data && change.ConflictsWithDeletes?.Invoke(f) == true)
                    throw new IcebergCommitConflictException($"Another writer added deletes to the table {name} that may apply to rows this change "
                                                             + $"is for ({f.FilePath}).");
            }
        }
    }
}
