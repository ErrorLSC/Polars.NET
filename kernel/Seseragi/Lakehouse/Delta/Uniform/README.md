# Kaminari.Seseragi.Lakehouse.Delta.Uniform

UniForm Iceberg: a Delta commit (or a new table's version 0) converted into a new Iceberg metadata file, so that
Iceberg readers read the table. It runs inside `Transaction` for catalog commits, and writes through the Iceberg
module (`MetadataJson`, `SnapshotProducer`, `TableEditor`). The writer-side rules (IcebergCompat V2 and V3) are in
`IcebergCompat` in the folder above.

## Files

| File | What it holds |
|---|---|
| `UniformConversion.cs` | The entry: the commits since the catalog's last Iceberg metadata replayed (or the live files rebuilt), Iceberg snapshots written as Spark's converter writes them, the metadata file written; the files of a conversion whose commit did not happen removed. |
| `UniformFiles.cs` | Add actions as Iceberg data files (partition values, metrics from the Delta statistics); deletion vectors as Puffin deletion-vector delete files. |
| `UniformSchema.cs` | The Delta schema as an Iceberg schema (ids from column mapping and nested ids, comments as docs, write defaults); the identity partition spec; the name-mapping property. |
| `UniformIcebergMetadata.cs` | `UniformIcebergMetadata`: the catalog's pointer to the Iceberg metadata; `HadoopPaths`: locations as Hadoop's `Path.toString` writes them. |
