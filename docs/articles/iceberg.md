# Apache Iceberg Tables

[Apache Iceberg](https://iceberg.apache.org/) is an open table format: a table is a tree of metadata files (`metadata/vN.metadata.json`, manifest lists, Avro manifests) over Parquet data files, with snapshots, partitioning that readers prune by, row-level deletes and catalogs that keep track of the tables.

**Polars.NET reads and writes Iceberg tables in managed code** (the Seseragi kernel), with no JVM and no Python: it plans each scan from the metadata and manifests, reads the data files with its own Parquet, Avro and ORC readers, and writes data files, manifests and metadata itself. Its behaviour is checked against Apache Spark 4.1 with Iceberg 1.12 and against pyiceberg 0.12 in both directions: tables either one writes, the other reads and writes. Tables are read from a path (as Iceberg's Hadoop tables keep them) or through a catalog that serves the [Iceberg REST catalog API](#_10-rest-catalogs).

* **Reading** (format versions 1 to 3): Parquet, Avro and ORC data files (a table may have several formats), columns matched by field id (through the table's name mapping for files written without ids), schema evolution, position deletes, deletion vectors and equality deletes applied (a key below a struct is null where the struct is, as the spec says), a column a file lacks read as its initial default.
* **Writing** (format versions 2 and 3): appends, overwrites (whole table, by a predicate, by partition), deletes, updates and merges (copy-on-write, or merge-on-read with position delete files in version 2 and deletion vectors in version 3), each one snapshot, with row lineage in version 3 ([Format version 3](#format-version-3-row-lineage-and-deletion-vectors)) and its nanosecond timestamps, variants (from JSON text too) and geospatial types ([Format version 3 types](#format-version-3-types-nanosecond-timestamps-variants-geometries)), with the partition transforms of the spec and the column metrics readers prune by; schema, partition spec and property changes (`ALTER TABLE`), and writes and merges that evolve the schema; branches and tags (made, moved, dropped, rollbacks), and writes to a branch; writes staged under a write-audit-publish id, published, and cherry-picks onto `main`.

---

## 1. Reading, Writing & Partitioning

`WriteIceberg` (`DataFrame`) and `SinkIceberg` (`LazyFrame`, streamed) write the rows to the table at a path; a table that is not there is created from the rows' columns, partitioned by the fields given, by the commit of the rows: its first metadata file holds their snapshot, so a write that fails makes no table (as Spark's `CREATE TABLE AS SELECT`). `ScanIceberg` and `ReadIceberg` read it, by its directory (the current metadata is found as Iceberg's Hadoop tables find it: `metadata/version-hint.text`, else the highest `vN.metadata.json`) or by one of its metadata files, as a catalog names it.

::: code-group

```csharp [C# (Fluent)]
using Polars.CSharp;
using static Polars.CSharp.Polars;

var df = DataFrame.From<Reading>([
    new(1, "north", new DateTime(2026, 3, 1, 8, 0, 0), 12.5),
    new(2, "north", new DateTime(2026, 3, 2, 9, 30, 0), 14.0),
    new(3, "south", new DateTime(2026, 3, 1, 10, 15, 0), 21.25),
]);

// 1. Create the table, partitioned by site and by day
df.WriteIceberg(
    "./lake/readings",
    partitionBy: [IcebergPartitionField.Identity("Site"), IcebergPartitionField.Day("At")]);

// 2. Scan it: only the files of partition "north" are read
var north = LazyFrame.ScanIceberg("./lake/readings")
    .Filter(Col("Site") == "north")
    .Collect();

record Reading(long Id, string Site, DateTime At, double Value);
```

```fsharp [F# (Pipeline)]
open System
open Polars.FSharp

type Reading = { Id: int64; Site: string; At: DateTime; Value: float }

let df =
    DataFrame.ofRecords [
        { Id = 1L; Site = "north"; At = DateTime(2026, 3, 1, 8, 0, 0); Value = 12.5 }
        { Id = 2L; Site = "north"; At = DateTime(2026, 3, 2, 9, 30, 0); Value = 14.0 }
        { Id = 3L; Site = "south"; At = DateTime(2026, 3, 1, 10, 15, 0); Value = 21.25 }
    ]

// 1. Create the table, partitioned by site and by day
df.WriteIceberg(
    "./lake/readings",
    partitionBy = [ IcebergPartitionField.Identity "Site"; IcebergPartitionField.Day "At" ])

// 2. Scan it: only the files of partition "north" are read
let north =
    LazyFrame.ScanIceberg "./lake/readings"
    |> LazyFrame.filter (pl.col "Site" .== pl.lit "north")
    |> LazyFrame.collect
```

:::

**Partition fields** are made by the static members of `IcebergPartitionField`: `Identity`, `Bucket(column, buckets)`, `Truncate(column, width)`, `Year`, `Month`, `Day` and `Hour`, each named as Iceberg names it when no name is given (`At_day`, `Id_bucket`); a nested column is named dotted (`address.city`).

**Column types** are taken without loss: integers of 8 to 32 bits as `int`, 64-bit as `long`, categorical and enum columns as `string`, datetimes as `timestamp` (with a time zone: `timestamptz`), times as `time`. Every column a write creates is optional. A write to a table that is there matches the rows to its columns by name: a column the rows lack is written null, and each is cast to its column's type where no value can change (`int` to `long`, `float` to `double`, a decimal to a wider one). Struct fields match by name too, at any depth (in lists and map values as well) and in any order: a field the rows lack is written null unless the table requires it, a field the table lacks is refused (with `canEvolve: true`, added: see [Schema & Partition Evolution](#_5-schema-partition-evolution)). Names match as written (case-sensitive).

**Fixed and uuid columns** (which tables made by Spark or Java may have) take binaries: a `fixed[L]` column binaries of `L` bytes; a `uuid` column binaries of 16 bytes or text in the canonical form (`8c5e2f1a-0b3c-4d5e-8f60-718293a4b5c6`, either case). A value that does not fit is refused, naming the column and the value. Reads give both as binaries.

**Data files** are written in the table's format, `write.format.default`:

* `parquet` (the default): Parquet with field ids and the column metrics readers prune by, compressed as the table says (`write.parquet.compression-codec`, `zstd` by default, as Iceberg's Java library sets it).
* `avro`: Avro files as Iceberg's Java library writes them (its writer schema, the table's schema in the header, no column metrics), compressed as `write.avro.compression-codec` says (`gzip`, the default, `zstd`, `snappy` or `uncompressed`). Scans skip Avro files by their partitions alone, and filter their rows as they are decoded.
* `orc`: ORC files as Iceberg's Java library writes them (its type attributes, field ids among them; statistics in every stripe and the footer, and the column metrics Java takes from them), compressed as `write.orc.compression-codec` says (`zlib`, the default, `snappy`, `zstd`, `lz4` or `none`; not `lzo`) and, for zlib, `write.orc.compression-strategy` (`speed`, the default, or `compression`: smaller files, written more slowly), in stripes of `write.orc.stripe-size-bytes` (or ORC's own `orc.stripe.size`; 64 MiB, at most 1 GiB). The files carry a row index (groups of 10000 rows, each with its statistics), so readers such as Spark skip the groups a filter rules out. Columns named in `write.orc.bloom.filter.columns` (or ORC's own `orc.bloom.filter.columns`: comma-separated, dotted paths into structs, `*` for all; names that match no column are passed over) get a bloom filter per row group, sized for `write.orc.bloom.filter.fpp` (0.05), against which such readers test equality and `IN` filters; delete files take the same columns. A timestamp in the last second before 1970 whose fraction reaches a millisecond is refused: every ORC reader reads it a second late.

Files are cut at `write.target-file-size-bytes`. Table properties are given with `properties` when the table is created.

**Buckets.** A table's files may lie in several buckets (or containers) of one provider: data files `add_files` brought from elsewhere, or a table whose `write.data.path` or `write.metadata.path` names another bucket than its location. Scans read each file from its bucket, and writes put data and delete files under `write.data.path` and manifests under `write.metadata.path`, wherever they are; one `cloudOptions` reaches them all. Files of another provider (`gs://` beside `s3://`), or local directories beside buckets, are refused.

`Iceberg.CreateTable` creates an empty table from a schema:

::: code-group

```csharp [C# (Fluent)]
using Polars.CSharp;

Iceberg.CreateTable(
    "./lake/events",
    PolarsSchema.From<Event>(),
    partitionBy: [IcebergPartitionField.Bucket("UserId", 16), IcebergPartitionField.Month("At")],
    properties: new Dictionary<string, string> { ["write.target-file-size-bytes"] = "268435456" });

record Event(long UserId, string Kind, DateTimeOffset At);
```

```fsharp [F# (Pipeline)]
open System
open Polars.FSharp

type Event = { UserId: int64; Kind: string; At: DateTimeOffset }

Iceberg.CreateTable(
    "./lake/events",
    PolarsSchema.FromRecord<Event>(),
    partitionBy = [ IcebergPartitionField.Bucket("UserId", 16); IcebergPartitionField.Month "At" ],
    properties = Map [ ("write.target-file-size-bytes", "268435456") ])
```

:::

### Skipping files with filters, LINQ and SQL

A scan reads only the manifests and data files its filter may match, judged by the manifests' partition summaries, the files' partition values and their column metrics (bounds, null and NaN counts), and of those only the columns, row groups, pages and leading rows the query uses. The filter can come from the DataFrame API's `Filter`, a LINQ `Where` or a SQL `WHERE` over a registered scan. The snapshot is chosen when the frame is made.

::: code-group

```csharp [C# (LINQ & SQL)]
using Polars.CSharp;
using Polars.CSharp.Linq;

using var lf = LazyFrame.ScanIceberg("./lake/readings");

// LINQ: only the files of partition "south" are read
var south = lf.AsQueryable<Reading>()
    .Where(r => r.Site == "south")
    .ToList();

// SQL over the same scan
using var sql = new SqlContext();
sql.Register("readings", lf);
var high = sql.Execute("""SELECT "Id", "Value" FROM readings WHERE "Value" > 13""").Collect();

record Reading(long Id, string Site, DateTime At, double Value);
```

```fsharp [F# (Query)]
open System
open Polars.FSharp
open Polars.FSharp.Query

type Reading = { Id: int64; Site: string; At: DateTime; Value: float }

let lf = LazyFrame.ScanIceberg "./lake/readings"

// Query expression: only the files of partition "south" are read
let south =
    query {
        for r in lf.AsQueryable<Reading>() do
        where (r.Site = "south")
        select r
    }
    |> Seq.toList

// SQL over the same scan
let sql = new SqlContext()
sql.Register("readings", lf)
let high = sql.Execute("""SELECT "Id", "Value" FROM readings WHERE "Value" > 13""").Collect()
```

:::

`includePathColumn` adds a last column holding each row's data file, as the table's manifests name it (Spark's `_file`).

### Format version 3: row lineage and deletion vectors

Tables are made in format version 2 unless their properties say `format-version` `3` (as Spark's are); `IcebergChange.UpgradeFormatVersion(3)` upgrades a table in place, rewriting no data (a format version is never lowered). A version 3 table keeps **row lineage**: every snapshot assigns ids to the rows it adds, as Iceberg's Java library does, and `includeRowLineage` reads them as two more columns after the table's, `_row_id` and `_last_updated_sequence_number` (the sequence number of the commit that last changed the row; Spark's metadata columns of those names). A row keeps its id through updates, merges, copy-on-write rewrites and compaction; rows of snapshots made before an upgrade have none (null) until a later commit. Its merge-on-read deletes are **deletion vectors**: one Puffin file per commit, one vector per data file holding every row deleted in it.

::: code-group

```csharp [C# (Fluent)]
using Polars.CSharp;
using static Polars.CSharp.Polars;

var df = DataFrame.From<Order>([new(1, "open"), new(2, "open"), new(3, "open")]);
df.WriteIceberg("./lake/orders", properties: new Dictionary<string, string>
{
    ["format-version"] = "3",
    ["write.delete.mode"] = "merge-on-read",
    ["write.update.mode"] = "merge-on-read",
});

Iceberg.Update("./lake/orders", Col("Id") == 2, new Dictionary<string, Expr> { ["Status"] = Lit("shipped") });
Iceberg.Delete("./lake/orders", Col("Id") == 3); // a deletion vector

// Row 2 keeps its _row_id; its _last_updated_sequence_number is the update's
using var lineage = DataFrame.ReadIceberg("./lake/orders", includeRowLineage: true);

// An older table: upgraded in place, row ids from its next commit on
Iceberg.AlterTable("./lake/readings", [IcebergChange.UpgradeFormatVersion(3)]);

record Order(long Id, string Status);
```

```fsharp [F#]
open Polars.FSharp

type Order = { Id: int64; Status: string }

let df = DataFrame.ofRecords [ { Id = 1L; Status = "open" }; { Id = 2L; Status = "open" }; { Id = 3L; Status = "open" } ]
df.WriteIceberg(
    "./lake/orders",
    properties = Map [ ("format-version", "3"); ("write.delete.mode", "merge-on-read"); ("write.update.mode", "merge-on-read") ])

Iceberg.Update("./lake/orders", Map [ ("Status", pl.lit "shipped") ], predicate = (pl.col "Id" .== pl.lit 2L))
Iceberg.Delete("./lake/orders", pl.col "Id" .== pl.lit 3L) // a deletion vector

// Row 2 keeps its _row_id; its _last_updated_sequence_number is the update's
let lineage = DataFrame.ReadIceberg("./lake/orders", includeRowLineage = true)

// An older table: upgraded in place, row ids from its next commit on
Iceberg.AlterTable("./lake/readings", [ IcebergChange.UpgradeFormatVersion 3 ])
```

:::

### Format version 3 types: nanosecond timestamps, variants, geometries

Version 3 tables also hold the spec's new types (a version 2 table refuses them, naming the way on: make the table with `format-version` `3`, or upgrade it):

* **Nanosecond timestamps** (`timestamp_ns`, `timestamptz_ns`): `Datetime(Nanoseconds)` columns, with or without a time zone. Microsecond columns go into them too (a value past 2262 fails the write); nanoseconds never go into a microsecond column. Every partition transform takes them, as Iceberg's Java library computes them.
* **Variants** (`variant`): the `arrow.parquet.variant` extension columns reads give, written as they are (in structs, lists and maps too); and **JSON text**: text written to a top-level variant column (by a write, an update's value or a merge source's column) is encoded as Spark's `parse_json` encodes it (text that is not JSON, or an object with a key twice, fails the write and names the row). Variants are written unshredded (the table property `write.parquet.shred-variants` is not followed): compacting a table whose files Spark shredded rewrites them unshredded, the values the same.
* **Geometries and geographies** (`geometry(C)`, `geography(C, A)`): `geoarrow.wkb` extension columns, a geography when their metadata names edges; or plain binary columns of well-known binaries (in writes, updates and merges alike), written as the table's column says. Values whose metadata names another CRS or other edges are refused. A geometry's file bounds are the x/y box of its values, as Java's writer writes them.
* **Unknown** (`unknown`): a column of the engine's null type; its values are all null, and no data file holds it.

Reads give them back as these types: geometry columns with their CRS and edges in the extension metadata. Variants and geospatial values partition nothing and key no merge. Column write defaults, multi-argument transforms and encryption are not written yet: such tables are refused with a message that names them.

::: code-group

```csharp [C# (Fluent)]
using Polars.CSharp;
using static Polars.CSharp.Polars;

var variant = DataType.Extension("arrow.parquet.variant",
    DataType.Struct(new Field("metadata", DataType.Binary), new Field("value", DataType.Binary)));
var point = DataType.Extension("geoarrow.wkb", DataType.Binary, """{"crs":"OGC:CRS84"}""");
(string, DataType)[] columns =
[
    ("Id", DataType.Int64),
    ("At", DataType.Datetime(TimeUnit.Nanoseconds, "UTC")),
    ("Payload", variant),
    ("Place", point),
];
Iceberg.CreateTable("./lake/events", columns, partitionBy: [IcebergPartitionField.Day("At")],
    properties: new Dictionary<string, string> { ["format-version"] = "3" });

// JSON text into the variant column, well-known binaries into the geometry column,
// microseconds into the nanosecond column
var events = DataFrame.From<Event>(
[
    new(1, new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero), """{"kind":"click","tags":["a","b"]}""",
        Convert.FromHexString("0101000000000000000000F03F0000000000000040")), // POINT (1 2)
]);
events.WriteIceberg("./lake/events");

using var read = DataFrame.ReadIceberg("./lake/events"); // Payload: arrow.parquet.variant, Place: geoarrow.wkb

record Event(long Id, DateTimeOffset At, string Payload, byte[] Place);
```

```fsharp [F#]
open System
open Polars.FSharp

type Event = { Id: int64; At: DateTimeOffset; Payload: string; Place: byte[] }

let variant =
    DataType.Extension("arrow.parquet.variant",
        DataType.Struct [ { Name = "metadata"; DataType = DataType.Binary }; { Name = "value"; DataType = DataType.Binary } ])
let point = DataType.Extension("geoarrow.wkb", DataType.Binary, """{"crs":"OGC:CRS84"}""")
let schema =
    new PolarsSchema([ "Id", DataType.Int64; "At", DataType.Datetime(TimeUnit.Nanoseconds, "UTC"); "Payload", variant; "Place", point ])
Iceberg.CreateTable("./lake/events", schema, partitionBy = [ IcebergPartitionField.Day "At" ], properties = Map [ ("format-version", "3") ])

// JSON text into the variant column, well-known binaries into the geometry column,
// microseconds into the nanosecond column
let events =
    DataFrame.ofRecords
        [ { Id = 1L
            At = DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero)
            Payload = """{"kind":"click","tags":["a","b"]}"""
            Place = Convert.FromHexString "0101000000000000000000F03F0000000000000040" } ] // POINT (1 2)
events.WriteIceberg "./lake/events"

let read = DataFrame.ReadIceberg "./lake/events" // Payload: arrow.parquet.variant, Place: geoarrow.wkb
```

:::

---

## 2. Time Travel

Every commit to an Iceberg table adds a snapshot. A scan reads the current one, or the one asked for: by its id (`snapshotId`), by a branch or tag (`reference`), or the snapshot that was current at a time (`asOf`). A branch is read in the table's current schema; a tag, a snapshot id and a time in the schema of their snapshot, unless `useCurrentSchema` asks for the current one.

::: code-group

```csharp [C# (Fluent)]
using Polars.CSharp;

using var snapshots = Iceberg.Snapshots("./lake/readings");
long first = snapshots.GetValue<long>(0, "snapshot_id");
DateTimeOffset firstCommitted = snapshots.GetValue<DateTimeOffset>(0, "committed_at");

// 1. By snapshot id
var atFirst = DataFrame.ReadIceberg("./lake/readings", snapshotId: first);

// 2. As of a time
var asOf = DataFrame.ReadIceberg("./lake/readings", asOf: firstCommitted);

// 3. By branch or tag
var main = DataFrame.ReadIceberg("./lake/readings", reference: "main");

// 4. An old snapshot under the columns' names and types of today
var inCurrentSchema = DataFrame.ReadIceberg("./lake/readings", snapshotId: first, useCurrentSchema: true);
```

```fsharp [F# (Pipeline)]
open System
open Polars.FSharp

let snapshots = Iceberg.Snapshots "./lake/readings"
let first = snapshots.["snapshot_id"].GetValue<int64> 0L
let firstCommitted = snapshots.["committed_at"].GetValue<DateTimeOffset> 0L

// 1. By snapshot id
let atFirst = DataFrame.ReadIceberg("./lake/readings", snapshotId = first)

// 2. As of a time
let asOf = DataFrame.ReadIceberg("./lake/readings", asOf = firstCommitted)

// 3. By branch or tag
let main = DataFrame.ReadIceberg("./lake/readings", reference = "main")

// 4. An old snapshot under the columns' names and types of today
let inCurrentSchema = DataFrame.ReadIceberg("./lake/readings", snapshotId = first, useCurrentSchema = true)
```

:::

**An old snapshot in the current schema.** `useCurrentSchema` (on `ScanIceberg`, `ReadIceberg` and a REST catalog's `ScanTable` and `ReadTable`) reads a snapshot id, a tag or a time as a branch is read: the snapshot's rows, its deletes applied, in the table's schema of today. Columns are matched by their field ids, so:

| Changed since the snapshot | Read as |
| :--- | :--- |
| Renamed (nested fields too) | the new name |
| Widened | the wide type |
| Added | its initial default, else null |
| Dropped | not read, although the old files hold it |
| Dropped, and added again under the same name | another column: its initial default or null, not the old values |

Filters, LINQ and SQL over the scan name the columns as they are today, and prune the snapshot's files by them. The current snapshot and branches are read so anyway: the option changes nothing for them.

### Branches & tags

A **tag** names one snapshot, which expiry then keeps: a release, an audited state. A **branch** names a line of snapshots that writes move on their own, while the table's current snapshot (its `main` branch) stays: changes staged on `dev` and checked before they reach `main`. Both are refs of the table's metadata, read and written by Spark and every Iceberg reader. They are changed as Spark's `ALTER TABLE … BRANCH|TAG` statements and snapshot procedures change them, by `IcebergChange` (in `Iceberg.AlterTable`, with any other changes, in one commit) or by their single-change forms (`Iceberg.CreateBranch`, …, and the same on a REST catalog's tables):

| Change | Spark |
| --- | --- |
| `CreateBranch(name, snapshotId, maxRefAge, minSnapshotsToKeep, maxSnapshotAge, ifNotExists)` | `CREATE BRANCH … AS OF VERSION … RETAIN … WITH SNAPSHOT RETENTION …` |
| `CreateTag(name, snapshotId, maxRefAge, ifNotExists)` | `CREATE TAG … AS OF VERSION … RETAIN …` |
| `ReplaceBranch(name, snapshotId, …, orCreate)`, `ReplaceTag(name, snapshotId, maxRefAge, orCreate)` | `[CREATE OR] REPLACE BRANCH` / `TAG` |
| `DropBranch(name, ifExists)`, `DropTag(name, ifExists)` | `DROP BRANCH` / `TAG` |
| `RenameBranch(name, newName)`, `SetRetention(name, …)` | Iceberg's `renameBranch`, `setMaxRefAgeMs`, … (no SQL) |
| `FastForward(branch, to)` | `CALL system.fast_forward` |
| `RollbackTo(snapshotId)`, `RollbackTo(asOf)` | `CALL system.rollback_to_snapshot` / `rollback_to_timestamp` |
| `SetCurrentSnapshot(snapshotId)`, `SetCurrentSnapshot(reference)` | `CALL system.set_current_snapshot` |

* A ref is made at a snapshot the table keeps, the current one when none is given. A branch made on a table without a snapshot starts at an empty one (as Spark makes it); a tag needs a snapshot. Branches and tags share their names, which compare with regard to case; `main` is never dropped or renamed.
* Retention says what expiry keeps (see [Table Maintenance](#_7-table-maintenance)): `maxRefAge` how long the ref is kept once it stops moving, `minSnapshotsToKeep` and `maxSnapshotAge` how many and how old of a branch's snapshots. A replace keeps what it is not given. A tag keeps its one snapshot, so only its `maxRefAge` is set.
* `FastForward` moves a branch only forward (its snapshot an ancestor of the other's), so no write on it is lost; `ReplaceBranch` moves it anywhere. `RollbackTo` makes an ancestor of the current snapshot current (by its id, or the newest made before a time); `SetCurrentSnapshot` any snapshot, one a rollback left too. Every change of `main` is logged in the table's history.
* `Iceberg.Refs` lists the refs as Spark's `refs` metadata table does, `Iceberg.History` the snapshot log as its `history` table (`is_current_ancestor` false for a snapshot a rollback left).

**Writes to a branch.** `WriteIceberg`, `SinkIceberg`, `Iceberg.Delete`, `Iceberg.Update`, `MergeIceberg` and `Iceberg.Table<TRow>` take a `branch` (and so do a REST catalog's): the change reads the branch's snapshot, by the table's current schema, as Spark reads a branch, and commits its snapshot to the branch alone; `main` and the history stay. The branch must exist and be a branch: a write to a tag, or to a branch that is not there, is refused before a row is written (a table is made on `main`). A change another writer beat is made again on the branch as it is then (a write to `main` meanwhile does not conflict). A schema change is the table's, wherever it is made.

::: code-group

```csharp [C# (Fluent)]
using Polars.CSharp;
using static Polars.CSharp.Polars;

string table = "./lake/readings";
Iceberg.CreateTag(table, "v1", maxRefAge: TimeSpan.FromDays(365));
Iceberg.CreateBranch(table, "dev", minSnapshotsToKeep: 5);

// Staged on dev: main does not see them.
using DataFrame fixes = DataFrame.From<Reading>([new(42, "eu", 17.5)]);
fixes.MergeIceberg(table, ["Id"], branch: "dev").WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
Iceberg.Delete(table, Col("Value") < 0, branch: "dev");
using DataFrame staged = DataFrame.ReadIceberg(table, reference: "dev");

// Published: main moves forward to dev's snapshot.
Iceberg.FastForward(table, "main", "dev");
using DataFrame refs = Iceberg.Refs(table);

// Undone: back to the tagged state.
Iceberg.SetCurrentSnapshot(table, "v1");

record Reading(long Id, string Region, double Value);
```

```fsharp [F# (Pipeline)]
open System
open Polars.FSharp

type Reading = { Id: int64; Region: string; Value: float }

let table = "./lake/readings"
Iceberg.CreateTag(table, "v1", maxRefAge = TimeSpan.FromDays 365.0)
Iceberg.CreateBranch(table, "dev", minSnapshotsToKeep = 5)

// Staged on dev: main does not see them.
let fixes = DataFrame.ofRecords [ { Id = 42L; Region = "eu"; Value = 17.5 } ]
let merged = fixes.MergeIceberg(table, [ "Id" ], branch = "dev").WhenMatchedUpdate().WhenNotMatchedInsert().Execute()
Iceberg.Delete(table, pl.col "Value" .< pl.lit 0.0, branch = "dev")
let staged = DataFrame.ReadIceberg(table, reference = "dev")

// Published: main moves forward to dev's snapshot.
Iceberg.FastForward(table, "main", "dev")

// Undone: back to the tagged state.
Iceberg.SetCurrentSnapshot(table, "v1")
```

:::

Not offered: compaction or expiry of one branch alone.

### Write-audit-publish & cherry-picks

A write can be **staged** instead of committed: given a `wapId` (Spark's `spark.wap.id`), its snapshot is added to the table with the id in its summary (`wap.id`), made on `main`'s snapshot (or the `branch`'s), and no branch moves to it, so no reader, Spark included, sees its rows. Audit them by the snapshot's id (`Iceberg.Snapshots` lists it, `ReadIceberg(table, snapshotId: …)` reads it), then publish them with `Iceberg.PublishChanges(table, wapId)` (Spark's `publish_changes`), or leave them: expiry removes a snapshot no branch reaches once it is old enough. `Iceberg.CherryPick(table, snapshotId)` (Spark's `cherrypick_snapshot`) applies any snapshot to `main` the same way, a staged one or another branch's.

* Every write takes a `wapId`: `WriteIceberg`, `SinkIceberg`, `Iceberg.Delete`, `Iceberg.Update`, `MergeIceberg`, `Iceberg.Table<TRow>`, and a REST catalog's. Unlike Spark, the table's `write.wap.enabled` is not needed (each write asks for it), and a delete of whole files is staged too (Spark commits that one to `main`). An id is used once: a write under an id a snapshot of the table has, staged or published, is refused before a row is written. A staged write that evolves the schema (`canEvolve`) changes it for every reader at once, as Spark's does; only its rows wait. Not offered: Spark's `spark.wap.branch` (writes to a branch made on the fly); write to a branch made first instead.
* A snapshot whose parent is `main`'s snapshot is published by a fast-forward: `main` moves to it, and nothing is written. Once `main` has moved on, only an append and a partition overwrite (`OverwritePartitions`) are applied, as a new snapshot that adds the same data files (with new sequence numbers and, in format version 3, new row ids) and, for the overwrite, removes those it replaced; its summary names its source (`source-snapshot-id`) and the id (`published-wap-id`). A delete, update, merge or other overwrite is refused then: make it again on `main` as it is.
* Refused too: a snapshot already in `main`'s history or cherry-picked into it, an id published already, an id under which no snapshot (or more than one) is staged, and an overwrite of partitions that `main` added files to after the overwrite's parent (publishing it would drop their rows). The rules are checked again when a commit another writer beat is made again.

::: code-group

```csharp [C# (Fluent)]
using Polars.CSharp;

string table = "./lake/readings";

// Staged: no reader sees these rows yet.
using DataFrame batch = DataFrame.From<Reading>([new(43, "us", 12.0), new(44, "eu", 9.5)]);
batch.WriteIceberg(table, wapId: "batch-0412");

// Audited: the staged snapshot (the newest), read by its id.
using DataFrame snapshots = Iceberg.Snapshots(table);
long staged = snapshots["snapshot_id"].ToArray<long>()[^1];
using DataFrame audit = DataFrame.ReadIceberg(table, snapshotId: staged);

// Published: main's rows now.
Iceberg.PublishChanges(table, "batch-0412");

record Reading(long Id, string Region, double Value);
```

```fsharp [F# (Pipeline)]
open Polars.FSharp

type Reading = { Id: int64; Region: string; Value: float }

let table = "./lake/readings"

// Staged: no reader sees these rows yet.
let batch = DataFrame.ofRecords [ { Id = 43L; Region = "us"; Value = 12.0 }; { Id = 44L; Region = "eu"; Value = 9.5 } ]
batch.WriteIceberg(table, wapId = "batch-0412")

// Audited: the staged snapshot (the newest), read by its id.
let snapshots = Iceberg.Snapshots table
let staged = snapshots.["snapshot_id"].ToArray<int64>() |> Array.last
let audit = DataFrame.ReadIceberg(table, snapshotId = staged)

// Published: main's rows now.
Iceberg.PublishChanges(table, "batch-0412")
```

:::

---

## 3. Overwrites & Deletes

The save mode tells what a write does with a table that is there:

| `IcebergSaveMode` | What the write does |
|---|---|
| `Append` (the default) | Adds the rows. |
| `Overwrite` | Replaces every row; with `overwriteWhere`, the rows the predicate matches. |
| `OverwritePartitions` | Replaces the partitions the rows fall into (of the table's current partitioning; an unpartitioned table's every row). |
| `ErrorIfExists` | Refuses to write. |
| `Ignore` | Writes nothing. |

Overwrites and deletes are **copy-on-write**, each one snapshot: a data file whose every row is replaced is removed (by its partition values and metrics alone where they tell it, without reading it), and a file holding some is written again without them. With `overwriteWhere`, every row written must match the predicate too; a row for which the predicate is null is kept. `Iceberg.Delete` deletes the rows a predicate matches, and commits nothing when no row matches.

A table whose `write.delete.mode` property is `merge-on-read` has its deletes written as Spark writes them there: the data files stay, and the rows deleted are written to **position delete files** (`write.delete.format.default`, else the data files' format; Parquet, Avro or ORC), one per data file holding again the rows of that file's earlier delete files, which it replaces (`write.delete.granularity` `file`, the default), or one per partition (`partition`). When the partition values and metrics alone tell that every file the predicate may match it matches in every row, those files are removed instead. Overwrites are copy-on-write either way; an overwrite, and a delete that removes files by the metadata alone, also removes the delete files of the partitions it replaces whole, as Spark does.

::: code-group

```csharp [C# (Fluent)]
using Polars.CSharp;
using static Polars.CSharp.Polars;

// 1. Replace the rows of site "north"
var north = DataFrame.From<Reading>([new(10, "north", new DateTime(2026, 3, 3, 7, 0, 0), 11.0)]);
north.WriteIceberg("./lake/readings", IcebergSaveMode.Overwrite, overwriteWhere: Col("Site") == "north");

// 2. Replace the partitions the rows fall into (site "south", day 2026-03-01)
var south = DataFrame.From<Reading>([new(11, "south", new DateTime(2026, 3, 1, 12, 0, 0), 20.0)]);
south.WriteIceberg("./lake/readings", IcebergSaveMode.OverwritePartitions);

// 3. Delete rows
Iceberg.Delete("./lake/readings", Col("Value") < 12.0);

record Reading(long Id, string Site, DateTime At, double Value);
```

```fsharp [F# (Pipeline)]
open System
open Polars.FSharp

type Reading = { Id: int64; Site: string; At: DateTime; Value: float }

// 1. Replace the rows of site "north"
let north = DataFrame.ofRecords [ { Id = 10L; Site = "north"; At = DateTime(2026, 3, 3, 7, 0, 0); Value = 11.0 } ]
north.WriteIceberg("./lake/readings", mode = IcebergSaveMode.Overwrite, overwriteWhere = (pl.col "Site" .== pl.lit "north"))

// 2. Replace the partitions the rows fall into (site "south", day 2026-03-01)
let south = DataFrame.ofRecords [ { Id = 11L; Site = "south"; At = DateTime(2026, 3, 1, 12, 0, 0); Value = 20.0 } ]
south.WriteIceberg("./lake/readings", mode = IcebergSaveMode.OverwritePartitions)

// 3. Delete rows
Iceberg.Delete("./lake/readings", pl.col "Value" .< pl.lit 12.0)
```

:::

---

## 4. Updates & Merges

`Iceberg.Update` sets columns of the rows a predicate matches, as SQL `UPDATE ... SET ... WHERE`: each value is evaluated over the row before the update and cast to the column's type (a value that does not fit fails the update); a row for which the predicate is null is kept; with no predicate every row is updated.

`MergeIceberg` merges rows into the table by key columns, as SQL `MERGE INTO`. The clauses are evaluated in the order they are added, and each row takes the first whose state and condition hold; a row no clause takes stays as it is. Conditions and values see the table's columns as `m.Target(name)` and the source's as `m.Source(name)`:

| Clause | Takes | Does |
|---|---|---|
| `WhenMatchedUpdate` | table rows a source row matches | sets the columns named (`set`), or every table column the source has |
| `WhenMatchedDelete` | table rows a source row matches | deletes them |
| `WhenNotMatchedInsert` | source rows no table row matches | inserts the columns named (the others null), or the source row |
| `WhenNotMatchedBySourceUpdate` | table rows no source row matches | sets the columns named, from the table's columns only |
| `WhenNotMatchedBySourceDelete` | table rows no source row matches | deletes them |

With no clause, a merge updates the matched rows and inserts the others (an upsert). A key that is null matches nothing. With an update of matched rows, a table row that more than one source row matches fails the merge (as Spark's cardinality check). A clause that takes whole source rows passes over source columns the table lacks (as Spark; writes do not add columns); a table column the source lacks is refused, as Spark refuses it, unless the merge has `canEvolve`: then it keeps its value in an update and takes its write default (else null) in an insert. A source column no clause takes is not looked at. The clauses of rows no source row matches read the whole table; the others read only the files whose key range the source's keys fall into.

The table's `write.update.mode` and `write.merge.mode` say how rows are changed, as Spark changes them: copy-on-write (the default) writes again the data files holding changed rows; merge-on-read writes the new rows to new data files and the rows they replace to position delete files. A merge that only inserts appends. When an update or a merge changes nothing, nothing is committed.

::: code-group

```csharp [C# (Fluent)]
using Polars.CSharp;
using static Polars.CSharp.Polars;

// 1. Update the rows of site "north"
Iceberg.Update("./lake/readings", Col("Site") == "north", new Dictionary<string, Expr> { ["Value"] = Col("Value") + 1.0 });

// 2. Merge corrections: delete the retracted readings, correct the others, insert the new ones
var corrections = DataFrame.From<Correction>([
    new(1, "north", new DateTime(2026, 3, 1, 8, 0, 0), 12.75, false),
    new(2, "north", new DateTime(2026, 3, 2, 9, 30, 0), 0, true),
    new(20, "east", new DateTime(2026, 3, 4, 9, 0, 0), 8.0, false),
]);
MergeCounts counts = corrections.MergeIceberg("./lake/readings", ["Id"])
    .WhenMatchedDelete(m => m.Source("Retracted"))
    .WhenMatchedUpdate(set: s => s.Set("Value", m => m.Source("Value")))
    .WhenNotMatchedInsert(set: s => s
        .Set("Id", m => m.Source("Id")).Set("Site", m => m.Source("Site"))
        .Set("At", m => m.Source("At")).Set("Value", m => m.Source("Value")))
    .Execute();
Console.WriteLine($"{counts.Inserted} inserted, {counts.Updated} updated, {counts.Deleted} deleted");

record Correction(long Id, string Site, DateTime At, double Value, bool Retracted);
```

```fsharp [F# (Pipeline)]
open System
open Polars.FSharp

type Correction = { Id: int64; Site: string; At: DateTime; Value: float; Retracted: bool }

// 1. Update the rows of site "north"
Iceberg.Update("./lake/readings", Map [ ("Value", pl.col "Value" + pl.lit 1.0) ], predicate = (pl.col "Site" .== pl.lit "north"))

// 2. Merge corrections: delete the retracted readings, correct the others, insert the new ones
let corrections =
    DataFrame.ofRecords [
        { Id = 1L; Site = "north"; At = DateTime(2026, 3, 1, 8, 0, 0); Value = 12.75; Retracted = false }
        { Id = 2L; Site = "north"; At = DateTime(2026, 3, 2, 9, 30, 0); Value = 0.0; Retracted = true }
        { Id = 20L; Site = "east"; At = DateTime(2026, 3, 4, 9, 0, 0); Value = 8.0; Retracted = false } ]

let counts =
    corrections
        .MergeIceberg("./lake/readings", [ "Id" ])
        .WhenMatchedDelete(fun m -> m.SourceCol "Retracted")
        .WhenMatchedUpdate(set = SetterSpec.Dynamic(fun m -> Map [ ("Value", m.SourceCol "Value") ]))
        .WhenNotMatchedInsert(set = SetterSpec.Dynamic(fun m -> Map [ for c in [ "Id"; "Site"; "At"; "Value" ] -> c, m.SourceCol c ]))
        .Execute()

printfn "%d inserted, %d updated, %d deleted" counts.Inserted counts.Updated counts.Deleted
```

:::

`Execute` (and `ExecuteAsync`) returns the rows the merge's clauses inserted, updated and deleted, as SQL's `MERGE` counts them (`MergeCounts`: `Inserted`, `Updated`, `Deleted`, `Affected`). A row an update clause takes counts as updated whether or not its values change; a row no clause takes is not counted.

In C#, `Iceberg.Table<T>(location)` (and `IcebergRestCatalog.Table<T>(ns, table)`) names a table by the type of its rows; its `Merge` takes a source of any rows (a list, an array, a LINQ query over a frame) and key selectors, and the clauses are lambdas over those types, compiled to the engine as LINQ queries are. Keys may have different names on the two sides. A clause of whole rows (`m.Update()`, `n.Insert()`, or no clause) sets the table's columns the source's type has: the others keep their values in an update and take their write defaults in an insert. The rules above apply:

```csharp
var corrections = new List<Correction> { new(1, "north", new DateTime(2026, 3, 1, 8, 0, 0), 12.75, false), new(2, "north", new DateTime(2026, 3, 2, 9, 30, 0), 0, true) };

Iceberg.Table<Reading>("./lake/readings")
    .Merge(corrections, t => t.Id, s => s.ReadingId)
    .WhenMatched((t, s) => s.Retracted, m => m.Delete())
    .WhenMatched(m => m.Update(set => set.Set(t => t.Value, (t, s) => s.Value)))
    .WhenNotMatchedByTarget(n => n.Insert())
    .Execute();

record Reading(long Id, string Site, DateTime At, double Value);
record Correction(long ReadingId, string Site, DateTime At, double Value, bool Retracted);
```

---

## 5. Schema & Partition Evolution

`Iceberg.AlterTable` changes a table's schema, partitioning and properties as Spark's `ALTER TABLE` statements do, any number of changes in **one commit**: they apply one after another (each sees what the ones before it made) and either all take or none does. The changes are made by `IcebergChange`:

| Change | Spark statement |
| --- | --- |
| `AddColumn(column, type, comment, after, first, defaultValue, required)` | `ADD COLUMN` (also `s.f`, `l.element.f`, `m.value.f`; a default and `NOT NULL`: see [Column defaults](#column-defaults)) |
| `RenameColumn(column, newName)` | `RENAME COLUMN` |
| `DropColumn(column, ifExists)` | `DROP COLUMN` |
| `ChangeColumnType(column, type)` | `ALTER COLUMN … TYPE`: `int` to `long`, `float` to `double`, a decimal's precision (its scale kept) |
| `DropColumnNotNull(column)` | `ALTER COLUMN … DROP NOT NULL` |
| `SetColumnComment(column, comment)` | `ALTER COLUMN … COMMENT` |
| `SetColumnDefault(column, value)` | `ALTER COLUMN … SET` / `DROP DEFAULT` (see [Column defaults](#column-defaults)) |
| `MoveColumn(column, after)` | `ALTER COLUMN … FIRST` / `AFTER` |
| `AddPartitionField(field)`, `DropPartitionField(name)`, `ReplacePartitionField(name, field)` | `ADD` / `DROP` / `REPLACE PARTITION FIELD` |
| `SetTableProperties(properties)`, `UnsetTableProperties(keys, ifExists)` | `SET` / `UNSET TBLPROPERTIES` |
| `SetSortOrder(fields)`, `RemoveSortOrder()` | `WRITE ORDERED BY` / `WRITE UNORDERED` (see [Sorting tables](#sorting-tables)) |

Each has a single-change form too: `Iceberg.AddColumns`, `Iceberg.RenameColumn`, `Iceberg.DropColumns`, `Iceberg.ChangeColumnType`, `Iceberg.DropColumnNotNull`, `Iceberg.SetColumnComment`, `Iceberg.SetColumnDefault`, `Iceberg.MoveColumn`, `Iceberg.AddPartitionField`, `Iceberg.DropPartitionField`, `Iceberg.ReplacePartitionField`, `Iceberg.SetTableProperties`, `Iceberg.UnsetTableProperties`, `Iceberg.SetSortOrder`, `Iceberg.RemoveSortOrder` (and `catalog.AlterTable(ns, table, changes)` with the same forms for a REST catalog's tables).

* A column is named by its dotted path (`address.zip`; a list's element as `element`, a map's key and value as `key` and `value`), as written: names compare with regard to case, and a new name that differs from another column of its struct only by case is refused (readers that ignore case, as Spark, would take one for the other).
* Readers find columns by field id, so no data is rewritten: a renamed column keeps its data, a dropped one is no longer read, and a column added later under a dropped column's name is a new column (field ids are never reused). The rows written before a column was added read null for it.
* A changed schema gets the next schema id; one equal to a schema the table had (a rename undone) is made current again. Likewise a changed partition spec, and a transform of a column some earlier spec had keeps that partition field's id. The data written from then on is partitioned by the new spec; files written before keep theirs (`RewriteDataFiles` rewrites them into the current one).
* Refused as Spark refuses them, naming the column and why: a column that is a source of the current partition spec (drop the partition field first), an identifier field, a narrowing or other type change, a required column added without a default, a partition field the spec has, `format-version` and the properties Iceberg keeps itself. Nothing is committed then, nor when the changes change nothing.
* Added partition fields are named as Spark names them (`id_bucket_16`, `name_trunc_4`, `ts_day`) unless the field is named.

::: code-group

```csharp [C# (Fluent)]
using Polars.CSharp;

Iceberg.AlterTable("./lake/orders", [
    IcebergChange.RenameColumn("qty", "quantity"),
    IcebergChange.ChangeColumnType("quantity", DataType.Int64),
    IcebergChange.AddColumn("discount", DataType.Float64, after: "price"),
    IcebergChange.AddPartitionField(IcebergPartitionField.Day("ordered_at")),
]);
Iceberg.SetTableProperties("./lake/orders", new Dictionary<string, string> { ["write.target-file-size-bytes"] = "268435456" });
```

```fsharp [F# (Pipeline)]
open Polars.FSharp

Iceberg.AlterTable("./lake/orders",
    [ IcebergChange.RenameColumn("qty", "quantity")
      IcebergChange.ChangeColumnType("quantity", DataType.Int64)
      IcebergChange.AddColumn("discount", DataType.Float64, after = "price")
      IcebergChange.AddPartitionField(IcebergPartitionField.Day "ordered_at") ])
Iceberg.SetTableProperties("./lake/orders", Map [ "write.target-file-size-bytes", "268435456" ])
```

:::

**Writes and merges that evolve the schema.** With `canEvolve: true`, a write (`WriteIceberg`, `SinkIceberg`, `catalog.WriteTable`, `catalog.SinkTable`, any save mode) takes rows of another shape as Spark's `merge-schema` writes do: a column the rows have and the table lacks is added (optional, at the end of the table or of its struct, in lists and map values too), and a column the rows hold wider values of (`long` in an `int` column, `double` in a `float` one, a decimal of more precision) is widened. Columns the rows lack are written null (or their [write default](#column-defaults)), as always; a column that differs from the table's only by case is refused. The schema change is committed **with the rows**, in one commit (Spark commits it first, by itself); a write of no rows commits the schema change alone. A merge started with `canEvolve: true` (`MergeIceberg(location, keys, canEvolve: true)`) does the same for the source's columns a clause takes, as Spark's `MERGE WITH SCHEMA EVOLUTION` takes them: every one when a clause takes whole rows (`WhenMatchedUpdate()` or `WhenNotMatchedInsert()` without assignments), else those a matched update's or an insert's assignments name (in the source column's type, the value cast to it); `WhenNotMatchedBySourceUpdate` adds none. A merge's source structs are taken by field name. One lacking a field of the table's struct is refused, as Spark refuses it, unless the merge has `canEvolve`: then a whole row's struct keeps an updated row's value of the field and gives an inserted row the field's write default (or null), and an assigned struct gets the write default (or null) in every clause, as Delta Spark's `MERGE WITH SCHEMA EVOLUTION` writes null. Structs inside lists and maps are taken alike (fields in another order matched by name, as Spark matches them), but there a field the source lacks gets its write default (or null) in updated rows too: the elements do not correspond to the table row's. Fields they have beyond the table's are added with `canEvolve` (null in the table's other elements). A field the table requires and has no write default for must be given. Spark's `MERGE WITH SCHEMA EVOLUTION` fails on Iceberg tables; these follow Delta Spark's.

::: code-group

```csharp [C# (Fluent)]
using DataFrame rows = DataFrame.From<Order>([new(7, 19.9, "web")]);
rows.WriteIceberg("./lake/orders", canEvolve: true); // adds the column channel

record Order(long id, double price, string channel);
```

```fsharp [F# (Pipeline)]
let rows = DataFrame.create [| Series.create("id", [ 7L ]); Series.create("price", [ 19.9 ]); Series.create("channel", [ "web" ]) |]
rows.WriteIceberg("./lake/orders", canEvolve = true) // adds the column channel
```

:::

Changes, writes and merges read and change a table by its current schema: an update or merge after a rename uses the new name. A change another writer's commit beat is made again on the table as it is then (each change checked again). Tables of format version 2.

### Column defaults

A column of a table of format version 3 may have a default: `AddColumn(..., defaultValue: v)` gives the new column both of Iceberg's defaults, as Iceberg's Java library adds one: its **initial default**, the value the rows written before read for it, and its **write default**, the value written where rows lack the column. `SetColumnDefault(column, value)` changes the write default alone (the rows already written keep reading what they did); `null` removes it. A column added with a default may be required (`required: true`): every row then holds a value. Spark SQL sets no defaults on Iceberg tables (`DEFAULT` clauses are refused there); Spark writes and reads the defaults set here, or by Java's `UpdateSchema`.

* Writes fill a column's write default in where the rows lack the column: `WriteIceberg`, `SinkIceberg` and the catalog's writes (any save mode), and a merge's inserts whose assignments (or source) leave the column out, as Spark's `INSERT INTO t (id, s)` and `MERGE … INSERT (id, s)` do. A column given stays as given, nulls too. A partition column filled so is partitioned by its default.
* A struct field the rows' struct lacks takes its write default too, as the spec has writers do (Spark refuses such rows).
* A required column without a write default (removed) must be given, as Spark requires it.
* Defaults are values of primitive columns, given as .NET values of the column's type: `bool`, integers, `float` and `double` (finite: Java's library writes NaN and infinities as text it cannot read back), `decimal` (of the column's scale or fewer digits after the point), `string`, `DateOnly`, `TimeOnly`, `DateTime` (a timestamp without a time zone), `DateTimeOffset` (one with), `byte[]` (binaries, fixed values), `Guid` (uuids). The schema holds them as Java writes them (`1.0E20`, `"12.30"`, `"2024-01-02T03:04:05.1+00:00"`). A float column widened to double keeps its defaults' values.
* The fields of a map's key take no default, as Java's library refuses to change map keys.
* A table of format version 2 takes write defaults (`SetColumnDefault`) but no initial default, as Java's library: add the column without one, or upgrade the table first (`IcebergChange.UpgradeFormatVersion(3)`, in the same `AlterTable` if you like).

::: code-group

```csharp [C# (Fluent)]
using Polars.CSharp;

Iceberg.AlterTable("./lake/orders", [
    IcebergChange.AddColumn("channel", DataType.String, defaultValue: "web"),            // the rows before read "web"
    IcebergChange.AddColumn("priority", DataType.Int32, defaultValue: 3, required: true),
]);
Iceberg.SetColumnDefault("./lake/orders", "channel", "store");                           // rows written from now on

using DataFrame rows = DataFrame.From<Order>([new(8, 5.5)]);
rows.WriteIceberg("./lake/orders"); // written with channel "store" and priority 3

record Order(long id, double price);
```

```fsharp [F# (Pipeline)]
open Polars.FSharp

type Order = { id: int64; price: float }

Iceberg.AlterTable("./lake/orders",
    [ IcebergChange.AddColumn("channel", DataType.String, defaultValue = box "web")      // the rows before read "web"
      IcebergChange.AddColumn("priority", DataType.Int32, defaultValue = box 3, required = true) ])
Iceberg.SetColumnDefault("./lake/orders", "channel", box "store")                        // rows written from now on

let rows = DataFrame.ofRecords [ { id = 8L; price = 5.5 } ]
rows.WriteIceberg "./lake/orders" // written with channel "store" and priority 3
```

:::

### Sorting tables

A table's **sort order** says how the rows of its data files are sorted: by columns (a struct's field as `s.f`), or by a transform of one (`Bucket` of N buckets, `Truncate` to a width, `Year`, `Month`, `Day`, `Hour`), each ascending or descending, nulls first or last (by default first when ascending, last when descending, as Iceberg's). A table gets one when it is made (`Iceberg.CreateTable(..., sortOrder: [...])`), or from `Iceberg.SetSortOrder` (Spark's `WRITE ORDERED BY`); `Iceberg.RemoveSortOrder` leaves it unsorted (`WRITE UNORDERED`). An order the table had before is made its order again (its id kept), setting the order it has commits nothing, and a column of the order is not dropped while it is the order.

Every data file written into a sorted table is **sorted** by the order and says so (its `sort_order_id`, which Spark and other readers see): writes and lazy sinks of every save mode, the files that deletes, updates and merges write, and compaction, as Spark sorts its writes into such a table. `Iceberg.RewriteDataFiles` on a sorted table sorts each group of files it rewrites as a whole, as Spark's `rewrite_data_files` with `strategy => 'sort'` does, so the files it writes hold disjoint ranges of the order; besides the files Spark's rules pick, it rewrites the files that were not written in the table's current order (those written before the order was set, or in another order), so one compaction sorts a table whose order just changed. A data file whose rows are sorted has narrow column statistics, so a filter on the leading sort column skips most files and row groups (see [Skipping files](#skipping-files-with-filters-linq-and-sql)).

* Rows are sorted by the engine's streaming sort, which holds a write's rows to sort them and spills them to disk past its memory budget (see [the memory budget](lazy.md#spilling-to-disk-the-memory-budget), which counts the rows read from a table too, as compaction reads them); values are compared as Iceberg orders them: numbers by value (NaN after every number), strings and binaries by their bytes, a transform by its value first, then by the next field.
* A `Bucket` sorts rows by bucket number, the bucket of each value computed as Iceberg's spec defines it (the hash its bucket partitions use). A uuid's bucket is that of its 16 bytes; Spark sorts uuids by the hash of their text instead, so both sort the same uuids into other orders (both valid).
* A table another writer sorted by a transform this library does not know is written unsorted (`sort_order_id` 0), which Iceberg allows, and compacted by size.
* Spark's `WRITE ORDERED BY` also sets `write.distribution-mode` (how Spark spreads rows over its tasks); these orders do not, as Iceberg's Java API does not.

::: code-group

```csharp [C# (Fluent)]
using Polars.CSharp;

Iceberg.SetSortOrder("./lake/orders", [IcebergSortField.Asc("ordered_at", IcebergTransform.Day), IcebergSortField.Desc("price")]);
Iceberg.RewriteDataFiles("./lake/orders"); // sorts the files written before

IcebergTableDetail detail = Iceberg.Detail("./lake/orders");
Console.WriteLine(string.Join(", ", detail.SortOrder)); // days(ordered_at) ASC NULLS FIRST, price DESC NULLS LAST
```

```fsharp [F# (Pipeline)]
open Polars.FSharp

Iceberg.SetSortOrder("./lake/orders", [ IcebergSortField.Asc("ordered_at", IcebergTransform.Day); IcebergSortField.Desc "price" ])
Iceberg.RewriteDataFiles "./lake/orders" // sorts the files written before

let detail = Iceberg.Detail "./lake/orders"
printfn "%s" (detail.SortOrder |> List.map string |> String.concat ", ")
```

:::

---

## 6. Snapshots & Table Details

`Iceberg.Snapshots` lists the table's snapshots as Spark's `snapshots` metadata table does: `committed_at` (UTC), `snapshot_id`, `parent_id`, `operation` (`append`, `overwrite`, `delete`, `replace`), `manifest_list` and `summary`, a map of the snapshot's summary (files and records added and removed, totals). `Iceberg.Detail` tells what the current metadata says about the table, without reading a data file: its id, location, format version, current snapshot, partition fields, sort order, file and record counts, properties, branches and tags.

::: code-group

```csharp [C# (Fluent)]
using Polars.CSharp;

using var snapshots = Iceberg.Snapshots("./lake/readings");
snapshots.Select("snapshot_id", "operation").Show();

IcebergTableDetail detail = Iceberg.Detail("./lake/readings");
Console.WriteLine($"{detail.NumRecords} rows in {detail.NumFiles} files, partitioned by {string.Join(", ", detail.PartitionBy)}");
```

```fsharp [F# (Pipeline)]
open Polars.FSharp

let snapshots = Iceberg.Snapshots "./lake/readings"
snapshots.Select([ pl.col "snapshot_id"; pl.col "operation" ]).Show()

let detail = Iceberg.Detail "./lake/readings"
printfn "%A rows in %A files, partitioned by %A" detail.NumRecords detail.NumFiles detail.PartitionBy
```

:::

---

## 7. Table Maintenance

Every commit adds a snapshot, and the files of old snapshots stay for time travel. `Iceberg.ExpireSnapshots` removes the snapshots no branch or tag keeps any longer, in one commit, then deletes the files only they reached: their manifest lists, the manifests and the data and delete files no kept snapshot reaches, and their statistics files. It keeps what Spark's `expire_snapshots` procedure keeps:

* Each branch keeps its newest snapshot, its newest `retainLast` snapshots and those younger than `olderThan`. A branch's own retention settings (`WITH SNAPSHOT RETENTION`) win over these. With neither given, the table's properties say: `history.expire.max-snapshot-age-ms` (five days) and `history.expire.min-snapshots-to-keep` (one).
* Each tag keeps its snapshot. A branch or tag older than its `max-ref-age-ms` (else the table's `history.expire.max-ref-age-ms`) is removed; `main` never is.
* A snapshot no branch or tag reaches (a rolled-back one, a dropped branch's) goes once it is older than `olderThan`.

When nothing expires, nothing is committed. Time travel to an expired snapshot is no longer possible. A table whose `gc.enabled` is anything but `true` is refused (its files may be other tables' too), as Spark refuses it.

`Iceberg.FindOrphanFiles` lists the files under the table's location that no metadata of the table reaches (left by failed writes or other tools), older than `olderThan`: three days unless given, 24 hours at least, since a younger file may belong to a write that is still running. `Iceberg.RemoveOrphanFiles` deletes them, as Spark's `remove_orphan_files` does. Only the table's location is searched (a `write.data.path` elsewhere may hold other tables' files), and hidden files and directories (names starting with `_` or `.`) are passed over.

A table with `write.metadata.delete-after-commit.enabled` keeps only the newest `write.metadata.previous-versions-max` metadata files: each commit deletes those its metadata log leaves out. Expiry and orphan removal work on tables of format versions 1 to 3; a REST catalog's tables are maintained the same way (`catalog.ExpireSnapshots(ns, table, ...)`), with the credentials the catalog vends.

::: code-group

```csharp [C# (Fluent)]
using Polars.CSharp;

// Keep a week of history, and at least the newest ten snapshots of each branch.
Iceberg.ExpireSnapshots("./lake/readings", olderThan: TimeSpan.FromDays(7), retainLast: 10);

List<string> orphans = Iceberg.FindOrphanFiles("./lake/readings");
Console.WriteLine($"{orphans.Count} orphan files");
Iceberg.RemoveOrphanFiles("./lake/readings");
```

```fsharp [F# (Pipeline)]
open System
open Polars.FSharp

// Keep a week of history, and at least the newest ten snapshots of each branch.
Iceberg.ExpireSnapshots("./lake/readings", olderThan = TimeSpan.FromDays 7.0, retainLast = 10)

let orphans = Iceberg.FindOrphanFiles "./lake/readings"
printfn "%d orphan files" orphans.Length
Iceberg.RemoveOrphanFiles "./lake/readings"
```

:::

An expiry can be cancelled until its commit is sent; the files are then deleted whatever the token says. Deletion is tried for every file: files that cannot be deleted (the storage refuses) are told in an error after the commit, and are orphan files from then on.

### Compacting data files and manifests

Many small writes leave many small files (and many manifests), and merge-on-read deletes leave delete files every read applies. `Iceberg.RewriteDataFiles` compacts them as Spark's `rewrite_data_files` procedure does by default (bin-packing): the files are read with their deletes applied and written again as files of about the table's target size (`write.target-file-size-bytes`, 512 MiB), in one `replace` commit. The rows do not change.

* A data file is rewritten when its size is under 75% or over 180% of the target size, or when its position deletes remove 30% of its rows or more.
* Such files are taken partition by partition: a partition's only when it has five of them or more, more than the target size of them, or a file deletes made heavy. Files of an older partition spec are taken together and written into the current spec.
* With `where`, only the files whose partition values and column statistics show they may hold a row it matches are looked at (each rewritten whole). A predicate that cannot choose files that way (a window, a shift) is refused.
* Delete files that apply to no row any more go in the same commit: position deletes and deletion vectors of a rewritten file, and delete files older than every data file left. (Spark leaves the former in place.)
* The new files keep the sequence number of the snapshot the rewrite read, so equality deletes committed meanwhile still apply to their rows.
* Small groups of files are rewritten several at a time (up to four, as long as their input together stays within 64 MiB; larger groups one at a time), as Spark rewrites up to `max-concurrent-file-group-rewrites` (five) at once; the files are committed in the groups' order, and when one group fails the files of the others are deleted too.

`Iceberg.RewriteManifests` rewrites the manifests of the current snapshot as Spark's `rewrite_manifests` does: those of the current partition spec (data and delete manifests apart) become as few manifests of about `commit.manifest.target-size-bytes` (8 MiB) each, the files of a partition together, so that a scan reads fewer manifests and skips more of them by partition. The files keep their snapshots and sequence numbers.

On a sorted table the rewritten files are sorted by its order, and files not written in that order are rewritten too (see [Sorting tables](#sorting-tables)). When nothing is to be rewritten, nothing is committed. Both work on tables of format version 2 (`catalog.RewriteDataFiles(ns, table, ...)` and `catalog.RewriteManifests(ns, table)` for a REST catalog's), and can be cancelled until their commit is sent (the files written are then deleted).

With `zOrderColumns`, `Iceberg.RewriteDataFiles` **Z-orders** the table instead: every data file (those `where` may match, when given) is rewritten, partition by partition, its rows sorted along a Z-order curve over the columns, as Spark's `rewrite_data_files(strategy => 'sort', sort_order => 'zorder(...)', options => map('rewrite-all', 'true'))` does. Rows close in every one of the columns end up in the same files, so a filter on any of them skips files, where sorting by columns helps filters on the first one most.

* The curve is Iceberg's, so Spark and this library lay rows out alike: each value becomes 8 ordered bytes, as Iceberg's Java library makes them, and the columns' bits are interleaved, the first column's first. The columns are top-level columns of types int, long, float, double, boolean, string and binary (by their first 8 bytes), fixed, uuid, date, timestamp and timestamptz (by whole seconds, as Spark keys it), named exactly. Identity partition columns are passed over: their value is one per partition.
* Every file is rewritten each time (there is no "already Z-ordered" check) into files of about the target size, each a contiguous range of the curve.
* The files record no sort order (`sort_order_id` 0, as Spark's): in a sorted table, a later compaction without `zOrderColumns` sorts them by the table's order again.
* A partition's rows are sorted together by the engine's streaming sort, which spills to disk past its memory budget.

::: code-group

```csharp [C# (Fluent)]
using Polars.CSharp;
using static Polars.CSharp.Polars;

// Compact last month's partitions, then the manifests.
Iceberg.RewriteDataFiles("./lake/readings", where: Col("Day") >= new DateOnly(2026, 11, 1));
Iceberg.RewriteManifests("./lake/readings");

// Lay every file's rows out along a Z-order curve over two columns.
Iceberg.RewriteDataFiles("./lake/readings", zOrderColumns: ["Site", "Value"]);
```

```fsharp [F# (Pipeline)]
open System
open Polars.FSharp

// Compact last month's partitions, then the manifests.
Iceberg.RewriteDataFiles("./lake/readings", where = (pl.col "Day" .>= pl.lit (DateOnly(2026, 11, 1))))
Iceberg.RewriteManifests "./lake/readings"

// Lay every file's rows out along a Z-order curve over two columns.
Iceberg.RewriteDataFiles("./lake/readings", zOrderColumns = [ "Site"; "Value" ])
```

:::

---

## 8. Concurrency

A commit writes the next `metadata/vN.metadata.json` only if no other writer wrote it first (put-if-absent). A commit another writer beat is made again on the table as it is then, within the table's `commit.retry.*` settings. An overwrite or delete whose files the other writer removed, or (with serializable isolation, `write.delete.isolation-level`'s default) to which it added files that may hold rows it matches, is made again from the start on the new snapshot; with `snapshot` isolation only the removed files are checked. Delete files another writer added to the same data files do not conflict with a merge-on-read delete: both commit, and every row either deletes stays deleted. A merge-on-read update or merge is stricter, as Spark's: delete files another writer added in partitions it may change, or a delete file it replaces that another writer removed, make it again too (a row it rewrites might have been deleted meanwhile).

A compaction (`RewriteDataFiles`) is made again when another writer removed a file it rewrites, or deleted rows of one by position; appends and equality deletes meanwhile do not conflict with it (its files keep the sequence number of the snapshot it read, so those deletes apply to them). A manifest rewrite keeps the manifests other writers added meanwhile, and is planned again when one it replaces is gone. A schema, spec or property change is checked again and made again on the table as another writer left it; a write or merge that evolves the schema fails when another writer changed the schema meanwhile (write it again).

---

## 9. Asynchronous operations

The writes, deletes, updates and merges have asynchronous forms (`WriteIcebergAsync`, `SinkIcebergAsync`, `Iceberg.DeleteAsync`, `Iceberg.UpdateAsync`, a merge builder's `ExecuteAsync`, `Iceberg.CreateTableAsync`, `Iceberg.ExpireSnapshotsAsync`, `Iceberg.FindOrphanFilesAsync`, `Iceberg.RemoveOrphanFilesAsync`, `Iceberg.RewriteDataFilesAsync`, `Iceberg.RewriteManifestsAsync`, `Iceberg.AlterTableAsync` and the single-change forms, `Iceberg.SetSortOrderAsync` and `Iceberg.CreateBranchAsync` among them), as do the reads of the metadata (`Iceberg.DetailAsync`, `Iceberg.SnapshotsAsync`, `Iceberg.RefsAsync`, `Iceberg.HistoryAsync`, `LazyFrame.ScanIcebergAsync`, which make the frame) and every operation of a REST catalog (`ListNamespacesAsync`, `CreateTableAsync`, `ScanTableAsync`, `WriteTableAsync`, `DeleteAsync`, ...). They return a `Task` (F#: `Task`, with an optional `cancellationToken`).

An asynchronous operation awaits the metadata, the catalog, the uploads and the commit, and runs the engine's part (the queries that compute the rows and stream them into data files, and the position delete files it writes) on a thread of its own: the calling thread is free while it runs. A cancellation is honoured until the commit is sent: the engine stops at its next batch and the files written are deleted, so the table is left as it was. A write that would have made a table makes none, as Spark's `CREATE TABLE AS SELECT` that fails: a table at a path is made by the commit of its first rows (its first metadata file holds their snapshot), one in a REST catalog is staged and made by that commit (a catalog that makes it at once drops it again). Once sent, a commit is not cancelled.

::: code-group

```csharp [C# (Fluent)]
using var cancel = new CancellationTokenSource(TimeSpan.FromMinutes(5));
using DataFrame readings = DataFrame.From<Reading>([new(1, "eu", 0.5), new(2, "us", 1.5)]);

await readings.WriteIcebergAsync("./lake/readings", partitionBy: [IcebergPartitionField.Identity("Region")], cancellationToken: cancel.Token);
await Iceberg.DeleteAsync("./lake/readings", Pl.Col("Value") < 1.0, cancellationToken: cancel.Token);
IcebergTableDetail detail = await Iceberg.DetailAsync("./lake/readings");
Console.WriteLine($"{detail.SnapshotCount} snapshots, {detail.NumRecords} rows");

record Reading(long Id, string Region, double Value);
```

```fsharp [F# (Pipeline)]
task {
    use cancel = new CancellationTokenSource(TimeSpan.FromMinutes 5.0)
    let readings = DataFrame.create [| Series.create("Id", [ 1L; 2L ]); Series.create("Region", [ "eu"; "us" ]); Series.create("Value", [ 0.5; 1.5 ]) |]

    do! readings.WriteIcebergAsync("./lake/readings", partitionBy = [ IcebergPartitionField.Identity "Region" ], cancellationToken = cancel.Token)
    do! Iceberg.DeleteAsync("./lake/readings", pl.col "Value" .< pl.lit 1.0, cancellationToken = cancel.Token)
    let! detail = Iceberg.DetailAsync "./lake/readings"
    printfn "%d snapshots" detail.SnapshotCount
}
```

:::

A scan made asynchronously reads the schema of the table's first data file blocking.

---

## 10. REST Catalogs

`IcebergRestCatalog` works with catalogs that serve the Iceberg REST catalog API (it is checked against Apache Polaris and Apache Iceberg's REST fixture). It covers the catalog's namespaces and tables, and it scans and writes tables with the storage settings and credentials the catalog vends. Vended credentials are renewed before they expire. A catalog that plans the scans of a table itself (`scan-planning-mode` `server`) is asked to: scans, and the deletes, updates and merges of the table, send it the snapshot and the filter (the part an Iceberg expression can carry; the rest is applied to the rows read) and read the files it plans with their delete files, waiting while it plans asynchronously and fetching its plan in parts as it hands them out; credentials it vends with a plan read the files. A catalog that restricts reads (`read-restrictions`) is refused. Namespaces are given by their levels (`["sales"]`, `["sales", "eu"]`).

Credentials:
* `IcebergRestCredentials.Bearer(token)`: a token sent with every request.
* `IcebergRestCredentials.OAuth2(clientId, clientSecret, scope, tokenUri)`: client credentials, with the token renewed before it expires. The scope defaults to `catalog`; Apache Polaris refuses that scope and grants `PRINCIPAL_ROLE:ALL`.
* `IcebergRestCredentials.SigV4(region, signingName)`: AWS Signature Version 4, for catalogs AWS serves, with the environment's AWS credentials.

::: code-group

```csharp [C# (Fluent)]
using Polars.CSharp;
using static Polars.CSharp.Polars;

using var catalog = new IcebergRestCatalog(
    "http://localhost:8181",
    IcebergRestCredentials.OAuth2("client-id", "client-secret", scope: "PRINCIPAL_ROLE:ALL"),
    warehouse: "lake");

catalog.CreateNamespace(["sensors"]);

// 1. Write: a table the catalog lacks is made by the commit of the rows
var df = DataFrame.From<Reading>([new(1, "north", new DateTime(2026, 3, 1, 8, 0, 0), 12.5)]);
catalog.WriteTable(["sensors"], "readings", df, partitionBy: [IcebergPartitionField.Identity("Site")]);

// 2. Read, delete, list snapshots
var rows = catalog.ScanTable(["sensors"], "readings").Filter(Col("Site") == "north").Collect();
catalog.Delete(["sensors"], "readings", Col("Id") == 1);
using var snapshots = catalog.Snapshots(["sensors"], "readings");

record Reading(long Id, string Site, DateTime At, double Value);
```

```fsharp [F# (Pipeline)]
open System
open Polars.FSharp

type Reading = { Id: int64; Site: string; At: DateTime; Value: float }

let catalog =
    new IcebergRestCatalog(
        "http://localhost:8181",
        IcebergRestCredentials.OAuth2("client-id", "client-secret", Some "PRINCIPAL_ROLE:ALL", None),
        "lake")

catalog.CreateNamespace [| "sensors" |]

// 1. Write: a table the catalog lacks is made by the commit of the rows
let df = DataFrame.ofRecords [ { Id = 1L; Site = "north"; At = DateTime(2026, 3, 1, 8, 0, 0); Value = 12.5 } ]
catalog.WriteTable([| "sensors" |], "readings", df, partitionBy = [ IcebergPartitionField.Identity "Site" ])

// 2. Read, delete, list snapshots
let rows =
    catalog.ScanTable([| "sensors" |], "readings")
    |> LazyFrame.filter (pl.col "Site" .== pl.lit "north")
    |> LazyFrame.collect
catalog.Delete([| "sensors" |], "readings", pl.col "Id" .== pl.lit 1L)
let snapshots = catalog.Snapshots([| "sensors" |], "readings")
```

:::

Writes to a catalog's tables take the same save modes, `overwriteWhere` and partitioning as writes at a path. The files go to the table's locations (`write.data.path`, `write.metadata.path`, the object-storage layout), and the snapshot is committed through the catalog, requiring the table and its branches and tags to be as the write found them. A commit another writer beat is made again on the table as it is then. A table the catalog lacks is staged and made by the commit of the rows, so it exists with its rows or not at all. A commit the catalog answered with a server error (or did not answer) may have taken: the files are kept, and the exception says so. `CreateTable`, `DropTable` (with `purge` to delete the files too), `RenameTable`, `RegisterTable`, `ListTables`, `TableExists` and `Detail` manage the catalog's tables, and `ListNamespaces`, `NamespaceProperties`, `UpdateNamespaceProperties` and `DropNamespace` its namespaces.
