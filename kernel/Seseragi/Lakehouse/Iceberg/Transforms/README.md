# Kaminari.Seseragi.Lakehouse.Iceberg.Transforms

The partition transforms computed over Arrow columns: which partition a row falls into, and how that partition is named.

## Which one to use

| You need | Use |
|---|---|
| The partition of each row of a batch, as key columns to group by | `PartitionKeys.Compute` |
| A partition's values as a manifest holds them | `PartitionKeys.Values` |
| A partition's directory | `PartitionKeys.PathOf` |
| Whether two files are of one partition | not this: `Manifests/PartitionTuples` |
| The types of a spec's partition values | `PartitionTypes.PartitionType`; of one field `PartitionTypes.ResultType` |
| The bucket of a column's values, or of one value's hash | `IcebergBuckets.Of`, with `Hash`, `HashNanos`, `HashDecimal` |
| The range a partition value tells of its source column | not this: `Scan/DataFileSkipping.Range` |

## Files

| File | What it holds |
|---|---|
| `PartitionKeys.cs` | `PartitionKeys`: a spec's transforms over batches, in native memory; values and directories of partitions. |
| `PartitionTypes.cs` | `PartitionTypes`: what type a transform gives of its source column's. |
| `IcebergBuckets.cs` | `IcebergBuckets`: the bucket transform, by type. |

## Rules

* **Floats are keyed by their bits**: -0.0 and 0.0 are two partitions, every NaN is one. The key columns of an identity
  float are integers for that; `Values` turns them back.
* **Key columns are the caller's** to dispose.
* **Timestamps are in the table's unit**; nanoseconds are floored to microseconds before they are hashed, so that both
  units bucket alike.
* **A source inside a struct that is null in some rows is refused**, not taken for a null.
* **A uuid may come as text**: it hashes as its 16 bytes.
