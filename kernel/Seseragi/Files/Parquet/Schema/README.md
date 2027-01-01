# Kaminari.Seseragi.Files.Parquet.Schema

How a file's Parquet schema becomes the Arrow schema it is read as: the schema tree with each node's Dremel levels, the
Arrow type of each leaf, groups as structs, lists and maps with the levels that assemble them, refined by the Arrow
schema a writer stored, and what is derived from a footer's schema once and shared by the files of a dataset.
Everything here is internal; `ParquetFile.Schema` gives the result.

## Which one to use

| You need | Use |
|---|---|
| The schema tree of a footer (nodes, leaves in column order, levels) | `SchemaShape.Tree` (`ParquetSchemaTree`, `SchemaNode`) |
| The Arrow schema and the read plan of each top-level column, for given read options | `SchemaShape.Mapping(options)` (`ColumnMapping`, `ReadNode`) |
| A column narrowed to the struct fields on some paths | `ArrowMapping.Prune` |
| The Arrow type of one leaf and how its values get there | `LeafTypes.Resolve` (`LeafType`, `ValueKind`) |
| What a footer says of its geospatial columns | `GeoColumns.Of`, `GeoColumns.Native` |
| What the footers of a dataset's files share | `FooterInterner` |

## Leaves

`LeafTypes.Resolve` maps a leaf by its logical type when that is known and fits the physical type, else by its
converted type, else by the physical type alone (an annotation that does not fit is ignored, as the specification
asks). `ValueKind` says how values reach the column: copied, narrowed with a range check, a decimal from integers or
big-endian bytes, an INT96 or 12-byte timestamp, a half float, an interval, strings (checked as UTF-8) or bytes.
Decimals take up to 76 digits (Decimal128 up to 38, Decimal256 above; Decimal64 up to 18, for the columns an engine asks for so: `ArrowMapping.Narrowed`); a fixed-length decimal must fit its byte width.
INT96 timestamps take the unit and zone the read options give (`Int96Unit`, `Int96Timezone`).

## Groups and levels

* **Each `ReadNode`** carries the levels that assemble it from its leaves' entries: an entry makes a slot of the node at
  `rep <= SlotRep` and `def >= SlotDef`, a null one below `NullDef`; for lists and maps an entry is an element from
  `ElementDef`, and entries at `ElementRep` add elements to the current slot.
* **Lists** follow LogicalTypes.md, its backward-compatibility rules included (two-level lists, `array` and `_tuple`
  elements); a repeated node outside a LIST or MAP is a required list of required elements. A FINITE_VECTOR, or a list
  the stored schema marks fixed-size, is a fixed-size list when its items are leaves.
* **Maps** are a repeated group of a key and a value; a map without values reads as the list of its keys. A null key
  is refused (`RejectNulls`).
* **Variants** are read as their Parquet fields and handed out as `struct<metadata, value>` tagged
  `arrow.parquet.variant` (`ReadNode.BuildType` is the struct they are assembled in).
* **Field ids** become `PARQUET:field_id` metadata. A group without fields is refused (an Arrow struct cannot be empty).

## The stored Arrow schema

The writer's `ARROW:schema` (the last such key) refines the mapping where Parquet cannot say it: zone names of
UTC-adjusted timestamps, durations, INT96 units and zones, fixed-size lists, dictionary-encoded string and binary
columns, field metadata. Where it disagrees with the Parquet types they win, as in pyarrow: a timestamp keeps its stored
unit, an unannotated integer its physical width, a local timestamp never becomes an instant nor an instant local. A
stored schema that does not decode is ignored. Strings and binaries become view types unless the options or a
dictionary say otherwise.

## Geospatial columns

GEOMETRY and GEOGRAPHY binaries, and the WKB columns a GeoParquet 1.x `geo` key lists (by top-level position, so a
renamed column keeps its tag), are tagged `geoarrow.wkb` with their CRS and edges. The logical type wins over the `geo`
key, which wins over the stored schema's field metadata; a `projjson:key` CRS is resolved through the file's key-value
metadata. Damaged `geo` JSON leaves the columns plain binaries.

## Shapes shared across files

A `SchemaShape` holds a footer's schema elements and stored Arrow schema and what is derived from them once: the tree,
the leaf count, the public schema elements, a mapping per combination of the options that shape types (views, binaries
as strings, INT96 unit and zone). It is read-only once made and safe from any thread. A dataset reads its footers
through one `FooterInterner`: schema element lists, key-value lists, column paths and texts with the same bytes are read
once, and files of the same elements, stored schema and geospatial metadata share one shape; up to 64 distinct values
of each (4,096 paths) are kept, beyond which footers read their own. `SchemaShape.WithStored` makes the shape of a
file read through renamed columns (a dataset matching columns by field id).

## The files

| File | What it holds |
|---|---|
| `SchemaTree.cs` | `SchemaNode` (element, parent, children, maximum definition and repetition levels, leaf index, path) and `ParquetSchemaTree` (built from the depth-first elements; unknown physical types and FIXED_LEN_BYTE_ARRAY without a length refused) |
| `LeafTypes.cs` | `LeafTypes`, `LeafType`, `ValueKind` |
| `ArrowMapping.cs` | `ArrowMapping` (the mapping, the stored schema read, `Prune`), `ColumnMapping`, `ReadNode`, `ReadKind` |
| `GeoColumns.cs` | `GeoColumns`: PROJJSON keys and GeoParquet WKB columns of a footer, the `geoarrow.wkb` metadata of a column |
| `SchemaShape.cs` | `SchemaShape`, `FooterInterner` |
