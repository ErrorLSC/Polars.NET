# Kaminari.Seseragi.Lakehouse.Iceberg.Manifests

Manifest lists and manifests (Avro) read into the files a snapshot holds. They are written by `Writing/ManifestWriter`.

## Which one to use

| You need | Use |
|---|---|
| The manifests of a snapshot, of any format version | `ManifestReader.OfSnapshotAsync` |
| The manifests a list file holds | `ManifestReader.ReadList` |
| The files of a manifest | `ManifestReader.ReadEntries` |
| Whether two files are of one partition | `PartitionTuples.FileKey` (spec and values), `PartitionTuples.TupleKey` (values) |
| The data file a position delete file is of | `PositionDeleteScope.ReferencedFile` |
| The live files of a snapshot with their deletes | not this: `Scan/TableScan` |

## Files

| File | What it holds |
|---|---|
| `Manifests.cs` | `ManifestFile` (an entry of a list) with its `FieldSummary`s; `ContentFile` (a data or delete file with its entry's status, sequence numbers and metrics); the enums `ManifestContent`, `EntryStatus`, `FileContent`, `TableFileFormat`; `ManifestReader`. |
| `PartitionTuples.cs` | `PartitionTuples`: a partition's values as a key. |
| `PositionDeleteScope.cs` | `PositionDeleteScope`: which data files a position delete file or a deletion vector is of. |

## Rules

* **Deleted entries are returned.** A caller that wants live files leaves out `EntryStatus.Deleted`.
* **What an entry inherits is filled in**: sequence numbers and, for live data files, first row ids come from the
  `ManifestFile` passed in. Read entries with the manifest its list gave, not with one made up for the path.
* **Pass the table's metadata to compare partitions.** With it, partition values come in the types the table has now, so
  that files written before and after a column was widened are of one partition; without it, as the manifest holds them.
* **Partition values are plain .NET values**, listed at `ContentFile`; dates, times and timestamps are their counts.
  Compare tuples by `PartitionTuples.TupleKey`, never by `Equals`.
* **Fields are found by id**, never by name or position: writers and format versions differ in both.
