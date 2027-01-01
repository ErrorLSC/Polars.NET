# Kaminari.Seseragi.Lakehouse.Delta.Schema

A table's schema as the log holds it (`metaData.schemaString`) and how it changes: the type model, schema evolution
for writes, merges and DDL, and column names as Spark writes them.

## Which one to use

| You need | Use |
|---|---|
| A schema read from or written to the log | `StructType.Parse`, `ToJson`; one field as `commitInfo` records it: `StructType.FieldJson` |
| A write's schema met with the table's (implicit casts, type widening, mergeSchema) | `SchemaEvolution.Merge` |
| The schema of data with its names and maps as the table has them, before that | `TableSpelling` |
| An overwrite's or REPLACE's schema; column-mapping ids added or removed | `SchemaEvolution` (`Replace`, `Redefine`, `WithAddedFields`, `WithNameMapping`, `WithoutColumnMapping`) |
| Dotted, backticked column names | `ColumnNames` (`Split`, `Quoted`, `Display`) |

## Files

| File | What it holds |
|---|---|
| `DeltaArrow.cs` | The Arrow types a table's columns are read in; the ids of mapped columns on them, and by the names files have. |
| `DeltaType.cs` | `DeltaType`, `PrimitiveType`, `DecimalType`, `ArrayType`, `MapType`, `StructField`, `StructType`: the schema model, field metadata kept as read, column-mapping id and physical name; the fields at any depth, read (`AllFields`) or changed (`WithFields`). |
| `ParquetTypes.cs` | The type a leaf of a Parquet file's schema is read as (CONVERT, and which files hold an older type). |
| `SchemaEvolution.cs` | Schema changes for writes, merges and DDL: casts, type widening (with `delta.typeChanges`), mergeSchema, overwrite and REPLACE schemas, column-mapping ids, IcebergCompat nested ids, the timestampNtz feature. |
| `TableSpelling.cs` | Data's column and field names spelled as the table's (Spark matches them in any case), and its lists of two-field structs taken as maps where the table has maps. |
| `ColumnNames.cs` | Column names split, quoted for table properties, and shown as `commitInfo` shows them. |
