# Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance

A table kept small and quick to read: snapshots expired, files nobody reaches found, data files compacted or Z-ordered,
manifests rewritten.

## Which one to use

| You need | Use |
|---|---|
| Old snapshots and refs removed, with the files only they reached | `ExpireSnapshots.RunAsync`; `ExpireSnapshots.Plan` for which they are |
| The files under a table that no metadata reaches | `OrphanFiles.FindAsync`, its age by `OrphanFiles.Checked` |
| Such files deleted, each one tried | `ExpireSnapshots.DeleteAsync` |
| Which data files to rewrite together | `RewriteDataFiles.Plan` |
| The commit of their rewrite | `RewriteDataFiles.Change`, in a plan given to `Writing/PlannedCommit` |
| The keys to sort rows by along a Z-order curve | `ZOrdering.Columns`, then `ZOrdering.Keys` |
| A snapshot's manifests put together by partition | `RewriteManifests.RunAsync` |

## Files

| File | What it holds |
|---|---|
| `ExpireSnapshots.cs` | `ExpireSnapshots`, `ExpiryPlan`, `ExpiredSnapshots`: which snapshots stay, the commit, the files deleted after it; the `gc.enabled` check. |
| `OrphanFiles.cs` | `OrphanFiles`: a listing held against everything the metadata reaches. |
| `RewriteDataFiles.cs` | `RewriteDataFiles`, `RewriteGroup`: candidates, groups and output sizes; what the rewrite removes and conflicts with. |
| `RewriteManifests.cs` | `RewriteManifests`: live entries written again, clustered by partition. |
| `ZOrdering.cs` | `ZOrdering`, `ZOrderColumn`: each column's value as eight ordered bytes, interleaved. |

## Rules

* **Commit first, delete after.** An expiry deletes files only once its commit has landed; one that cannot be deleted is an
  orphan file from then on, and the error says so.
* **Nothing to do commits nothing.**
* **`gc.enabled` off refuses every deletion**: another table may use the files.
* **Orphan files need an age**: a young file may be one of a write still running.
* **The rows are the caller's work.** `RewriteDataFiles` and `ZOrdering` only plan, make keys and describe the commit; the
  engine reads, sorts and writes.
* **A rewrite keeps the sequence number of the snapshot it read**, so that equality deletes committed meanwhile still apply to
  the new files; position deletes of a rewritten file are a conflict.
