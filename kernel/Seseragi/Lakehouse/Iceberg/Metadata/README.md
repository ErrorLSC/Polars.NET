# Kaminari.Seseragi.Lakehouse.Iceberg.Metadata

What a table is, as one metadata file holds it: its types and schemas, partition specs, sort orders, snapshots, refs and
properties, read from JSON. It knows no other folder of the Iceberg kernel. The JSON is written in `Writing/MetadataJson`.

## Which one to use

| You need | Use |
|---|---|
| The metadata of the table at a directory, or of a metadata file | `MetadataFiles.Load` |
| A metadata file's JSON, decompressed | `MetadataFiles.Read` |
| JSON as metadata, or a schema alone | `MetadataParser.Parse`, `MetadataParser.ParseSchema` |
| A field by its id; the fields down to it, or their dotted path | `IcebergSchema.FindField`; `IcebergSchema.PathTo`, `IcebergSchema.PathOf` |
| Every field inside a type, with its dotted path | `IcebergType.Descend` |
| A snapshot with its ancestors | `TableMetadata.Ancestors` |
| The snapshots, the refs or the history of a table as rows | `MetadataTables` |
| A whole-number property, a bad value refused; one that is true or false | `TableProperties.Long`, `TableProperties.Int`; `TableProperties.Bool` |
| A partition value or a bound to its binary form, back, and compared | `SingleValues.Of`, `SingleValues.Decode`, `SingleValues.Compare` |
| A value as a column's default | `DefaultValues.Json` (read back by `Scan/IcebergDefaults`) |
| A geometry or geography type to or from GeoArrow | `IcebergGeo` |

## Files

| File | What it holds |
|---|---|
| `TableMetadata.cs` | `TableMetadata` and its parts: `PartitionSpec`, `PartitionField`, `Transform`, `SortOrder`, `Snapshot`, `SnapshotRef`, the logs, `StatisticsFile`. |
| `IcebergTypes.cs` | The types: `IcebergPrimitive`, `IcebergStruct`, `IcebergList`, `IcebergMap`; `IcebergField`, `IcebergSchema`. |
| `FieldIds.cs` | `FieldIds`: new field ids for a type, of a new table or of a column added. |
| `MetadataParser.cs` | `MetadataParser`: metadata JSON of every format version, type names, transforms. |
| `MetadataFiles.cs` | `MetadataFiles`: the current metadata file of a table at a path (by the version hint, then the listing), GZIP files. |
| `MetadataTables.cs` | `MetadataTables`: `snapshots`, `refs` and `history`, as Spark's metadata tables have them, as Arrow batches. |
| `TableProperties.cs` | `TableProperties`: properties read as numbers, and as true or false, by Java's rules. |
| `DefaultValues.cs` | `DefaultValues`: a .NET value as the JSON of a column default, as Java prints it. |
| `SingleValues.cs` | `SingleValues`: the single-value serialization; `IcebergDecimal`: a decimal partition value. |
| `IcebergGeo.cs` | `IcebergGeo`: CRS and edges between Iceberg and GeoArrow, the defaults written out, which columns can be written. |

## Rules

* **Versions read alike.** The parser gives a version 1 table the later shape: its schema and spec as lists, sequence
  numbers 0, `main` in `Refs`. Only `Snapshot.Manifests` stays its own (manifests listed inline).
* **An unknown transform is kept**, as `TransformKind.Unknown` with its text: such a field filters nothing, and nothing is
  written by it.
* **Defaults are JSON text** in `IcebergField` (`InitialDefault`, `WriteDefault`), compared as text: make them by
  `DefaultValues`.
* **A table whose files a catalog names is not guessed at.** `MetadataFiles` refuses it: the newest file may be one a failed
  commit left.
