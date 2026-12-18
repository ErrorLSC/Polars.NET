# Delta Lake & Modern Lakehouse Storage

[Delta Lake](https://delta.io/) is an open storage format that brings **ACID transactions**, **Time Travel**, **metadata versioning**, and **high-throughput MERGE/Upsert** capabilities on top of Apache Parquet data files.

Traditional .NET applications accessing Delta Lake often rely on external JVM bridges, Apache Spark clusters, or REST services. **Polars.NET implements the Delta protocol in managed code** (the Seseragi kernel): it reads and commits the transaction log itself and lets the Polars engine read and write the Parquet data files, so you can read, write, time-travel, and maintain Delta Lake tables within a single .NET process without any JVM dependencies. Its behaviour is checked against Apache Spark with delta-spark, in both directions: tables either one writes, the other reads and writes.

---

## 1. Reading, Writing & Partitioning

Polars.NET supports both Eager (`DataFrame`) and Lazy (`LazyFrame`) modes for Delta Lake tables:
* **Reading**: Resolves the table from the `_delta_log` (checkpoints, deletion vectors, column mapping, type widening) and scans its files; LINQ queries also skip files by their statistics.
* **Writing**: Streams the rows into Parquet files with Polars.NET's own Parquet writer (nothing is collected in memory; on a cloud store the bytes go up in parts as they are written), split by partition and by size, and commits them as one ACID transaction. Map columns are written as Parquet maps. Statistics for data skipping come from the files' footers.

> [!NOTE] File sizes
> `approxBytesPerFile` and the table's `delta.targetFileSize` (128 MB when unset) are sizes **on disk**: a file closes when one more row would take it past the target, as far as its compressed bytes so far tell (files come close to it).

> [!NOTE] Writer settings (environment variables)
> * `POLARS_NET_DELTA_SINK_MEMORY` caps the memory the files being written hold together (pages not written yet, upload buffers, files still being published): a size (`2GiB`, `512MiB`) or a share of the memory the process may use (`25%`; a container's limit, not the machine's). By default an eighth of it, at least 256 MB. Beyond it, the largest files end their row groups early, then close early (smaller files): a partitioned write into many partitions may need more.
> * Where Polars.NET's own storage clients do not serve the store (`https://` and SOCKS proxies, S3 Express, checksums, Microsoft Fabric, or `POLARS_NET_OBJECT_STORE=native`), the files go through the engine's object store, which takes each file whole: a file is held in memory until it closes, within the same cap.

> [!TIP] File layout on object stores
> With `DeltaTableProperties.RandomizeFilePrefixes` set to `true`, new files go into directories of random letters and digits (`Ab/part-…`, length `DeltaTableProperties.RandomPrefixLength`, 2 by default) instead of partition directories, spreading the requests over the store's prefixes, as Spark does. The partition values stay in the log, so partition filters skip files as before. Tables with column mapping always place files this way.

<div class="pl-pipeline">
  <div class="pl-step">
    <div class="pl-step-badge">1. Memory Pipeline</div>
    <div class="pl-step-name">DataFrame / LazyFrame</div>
    <div class="pl-step-desc">Columnar batch processing</div>
  </div>
  <div class="pl-arrow">&rarr;</div>
  <div class="pl-step">
    <div class="pl-step-badge">2. Columnar Disk Write</div>
    <div class="pl-step-name">Parquet Data Files</div>
    <div class="pl-step-desc">Hive-style directory partitioning</div>
  </div>
  <div class="pl-arrow">&rarr;</div>
  <div class="pl-step">
    <div class="pl-step-badge">3. Atomic Commit</div>
    <div class="pl-step-name">_delta_log/*.json</div>
    <div class="pl-step-desc">ACID transaction commit & version bump</div>
  </div>
</div>

::: code-group

```csharp [C# (Fluent)]
using Polars.CSharp;
using static Polars.CSharp.Polars;

var df = DataFrame.From<DeviceReading>([new(1, "A", 45.2), new(2, "A", 78.0), new(3, "B", 22.5), new(4, "B", 91.3)]);

// 1. Atomically overwrite a Delta table with Hive-style directory partitioning
df.WriteDelta(
    path: "./lake/devices",
    partitionBy: Col("Device"),
    mode: DeltaSaveMode.Overwrite,
    mkdir: true
);

// 2. Lazily scan the Delta table and filter its rows
var lf = LazyFrame.ScanDelta("./lake/devices");
var collected = lf.Filter(Col("Device") == "A").Collect();

record DeviceReading(int Id, string Device, double Reading);
```

```fsharp [F# (Pipeline)]
open Polars.FSharp

let df =
    DataFrame.create [
        pl.series "Id" [ 1; 2; 3; 4 ]
        pl.series "Device" [ "A"; "A"; "B"; "B" ]
        pl.series "Reading" [ 45.2; 78.0; 22.5; 91.3 ]
    ]

// 1. Write partitioned Delta table
df.WriteDelta(
    path = "./lake/devices",
    partitionBy = pl.cs.byName [ "Device" ],
    mode = DeltaSaveMode.Overwrite,
    mkdir = true
)

// 2. Scan and filter the rows
let collected =
    LazyFrame.ScanDelta "./lake/devices"
    |> LazyFrame.filter (pl.col "Device" .== pl.lit "A")
    |> LazyFrame.collect
```

:::

### Skipping files with LINQ

A LINQ query over the frame `ScanDelta` (or `ScanCatalogTable`) returns reads only the data files that may hold a row its `Where` keeps: the partition values and file statistics of the log rule the others out, before anything is read. It reads the version the scan read. What can rule files out: comparisons with values, ranges, `&&`, `||` and `!`, `Contains` on a list of values, null checks, `StartsWith` (ordinal), `double.IsNaN`, integer arithmetic and two columns compared, on top-level columns and struct fields. Not: array and map columns, culture-sensitive string comparisons (`CompareTo`), queries over a frame changed after the scan (`ScanDelta(...).Filter(...).AsQueryable()`), and scans with `nRows` or `rowIndexName` (leaving files out would change which rows those are). The DataFrame API's `Filter` filters the rows read but leaves no file out. Should the table not be scanned again (the catalog client was disposed, or the version's log was cleaned up), the query reads the frame whole: the same rows, without skipping.

::: code-group

```csharp [C# (LINQ)]
using Polars.CSharp;
using Polars.CSharp.Linq;

using var lf = LazyFrame.ScanDelta("./lake/devices");
// Only the files of partition A, and of those only files whose readings reach 50, are read.
var high = lf.AsQueryable<DeviceReading>()
    .Where(r => r.Device == "A" && r.Reading >= 50)
    .ToList();

record DeviceReading(int Id, string Device, double Reading);
```

```fsharp [F# (Query)]
open Polars.FSharp
open Polars.FSharp.Query

type DeviceReading = { Id: int; Device: string; Reading: float }

use lf = LazyFrame.ScanDelta "./lake/devices"
let high =
    query {
        for r in lf.AsQueryable<DeviceReading>() do
        where (r.Device = "A" && r.Reading >= 50.0)
        select r
    }
    |> Seq.toList
```

:::

---

## 2. Time Travel & Point-in-Time Auditing

Every commit to a Delta table records a discrete snapshot in the transaction log; the first write to a new table is version 0. You can query any prior snapshot by **Version** or **as of a time** (`asOf`, a `DateTimeOffset`; a commit's time is the time its log file was written, or its in-commit timestamp when the table has them):

::: code-group

```csharp [C# (Fluent)]
// 1. Query by table commit version (e.g., Version 1 snapshot)
var v1Df = LazyFrame.ScanDelta("./lake/devices", version: 1).Collect();

// 2. Query point-in-time snapshot by timestamp
var snapshotDf = LazyFrame.ScanDelta(
    "./lake/devices",
    asOf: new DateTimeOffset(2026, 2, 9, 12, 0, 0, TimeSpan.Zero)
).Collect();
```

```fsharp [F# (Pipeline)]
// 1. Query Version 1 snapshot
let v1Df = LazyFrame.ScanDelta("./lake/devices", version = 1L).Collect()

// 2. Query point-in-time snapshot
let snapshotDf =
    LazyFrame.ScanDelta("./lake/devices", asOf = DateTimeOffset(2026, 2, 9, 12, 0, 0, TimeSpan.Zero)).Collect()
```

:::

### Live Execution Output: Time Travel (Version 1 Snapshot)

<!--@include: ../snippets/delta_time_travel.html-->

---

## 3. Transaction History & Restoration (`History` & `Restore`)

Using `Delta.History(path)`, you can retrieve a DataFrame detailing table operations (`WRITE`, `MERGE`, `VACUUM`), execution modes, and engine versions.

If erroneous data is committed, `Delta.Restore` rolls back the table to any valid prior state:

::: code-group

```csharp [C# (Fluent)]
// 1. Inspect audit trail and commit provenance
var historyDf = Delta.History("./lake/devices");

// 2. Roll back table to Version 1 (records a new legitimate Restore commit)
long newVersion = Delta.Restore("./lake/devices", version: 1);
```

```fsharp [F# (Pipeline)]
// 1. Inspect table provenance
let historyDf = Delta.History "./lake/devices"

// 2. Roll back to Version 1
let newVersion = Delta.Restore("./lake/devices", version = 1L)
```

:::

### Live Execution Output: ACID Commit History Table (`Delta.History()`)

<!--@include: ../snippets/delta_history.html-->

---

## 4. Compaction & File Hygiene (`Optimize` & `Vacuum`)

Frequent incremental writes create many small Parquet files. This fragmentation degrades read performance.

Polars.NET provides native table maintenance operations:
* **Bin-packing**: Merges small files into target sizes (e.g. 128 MB), and materializes deletion vectors. Small bins are rewritten several at a time (up to four, as long as their files together stay within 64 MiB; larger bins one at a time).
* **Z-Order Clustering**: Rewrites every file of the chosen partitions with its rows sorted along a Z-order curve over the given columns, so that filters on any of them skip files, row groups and pages. As in Spark's `OPTIMIZE ZORDER BY`, each value is keyed by its range among up to 1,000 ranges sampled from its column, and the rows are cut into `max(1, ⌊bytes / target size⌋)` files; the ranges are spread over one width, so that a column of few values clusters as well as one of many. As in Spark, partition filters may name partition columns only, and Z-order columns may not be partition columns.
* **Vacuum**: Purges obsolete data files older than the configured retention threshold.

::: code-group

```csharp [C# (Fluent)]
// 1. Bin-pack small files and apply Z-Order clustering on Id and Device
long compactedFiles = Delta.Optimize(
    path: "./lake/devices",
    targetSizeMb: 128,
    zOrderColumns: ["Id", "Device"]
);

// 2. Purge unreferenced files older than 7 days (168 hours)
long deletedFiles = Delta.Vacuum(
    path: "./lake/devices",
    retentionHours: 168,
    enforceRetention: true
);
```

```fsharp [F# (Pipeline)]
// 1. Optimize layout and cluster with Z-Order
let compactedFiles =
    Delta.Optimize(
        path = "./lake/devices",
        targetSizeMb = 128L,
        zOrderColumns = [| "Id"; "Device" |]
    )

// 2. Vacuum orphaned data files
let deletedFiles =
    Delta.Vacuum(
        path = "./lake/devices",
        retentionHours = 168,
        enforceRetention = true
    )
```

:::

---

## 5. Change Data Feed (CDC)

When `DeltaTableProperties.EnableChangeDataFeed` is enabled, row-level mutations are recorded in the Delta log: writes, deletes, merges and restores feed it. Consumers can subscribe to these mutations incrementally without scanning the full table.

> [!NOTE] Reading the feed
> As in Spark, the feed can be read only for versions at which it was enabled; a range that starts earlier is refused. `_commit_version` is `Int64` and `_commit_timestamp` is `Datetime(us, UTC)`.
>
> The changes are read with one schema, as Spark reads them: the table's at the end version when it maps columns, else its latest. The feed records data changes only, not schema changes, so a range across a column rename, drop or type change is refused, as in Spark: read the parts before and after the change separately, so that whoever consumes the feed can apply the change in between. `allowSchemaChanges: true` reads such a range anyway (Spark's `unsafeBatchReadOnIncompatibleSchemaChanges`): earlier changes come in the read schema, under a renamed column's new name, and without the values of dropped columns.

::: code-group

```csharp [C# (Fluent)]
// Enable Change Data Feed on the table
Delta.SetTableProperties("./lake/devices", new Dictionary<string, string>
{
    [DeltaTableProperties.EnableChangeDataFeed] = "true"
});

// Stream row-level mutations between Version 2 and Version 5
var cdcStream = Delta.ReadChangeDataFeed(
    path: "./lake/devices",
    startVersion: 2,
    endVersion: 5
);

// Results include _change_type ('insert', 'update_preimage', 'update_postimage', 'delete')
var changes = cdcStream.Collect();
```

```fsharp [F# (Pipeline)]
// Enable Change Data Feed on the table
Delta.SetTableProperties("./lake/devices", [ DeltaTableProperties.EnableChangeDataFeed, "true" ])

// Stream incremental CDC changes
let cdcStream =
    Delta.ReadChangeDataFeed(
        path = "./lake/devices",
        startVersion = 2L,
        endVersion = 5L
    )

let changes = cdcStream.Collect()
```

:::

---

## 6. Order-Preserving SQL MERGE (Upsert & Deletion Vectors)

In complex ETL pipelines, out-of-order evaluations of matched and non-matched conditions can cause unexpected data overwrites.

Polars.NET provides `MergeDeltaOrdered`, ensuring strict evaluation matching ANSI SQL MERGE semantics. As in Spark with Delta: a source row with a null key matches nothing; a target row that several source rows match fails the merge, unless the merge only inserts or its one clause of matched rows is an unconditional delete; source values are cast to the table's column types, struct values matched to the table's fields by name, and source columns the table lacks are passed over unless `canEvolve` adds them (a source column no clause takes is not looked at). A clause that takes whole rows needs every column of the table in the source, as Spark's `UPDATE SET *` and `INSERT *` do (identity and generated columns, whose values the table gives, excepted): a source lacking one is refused, unless the merge has `canEvolve`, which keeps an updated row's value and gives an inserted row the column's default (else null). With `canEvolve`, as Spark's `MERGE WITH SCHEMA EVOLUTION`, a clause that takes whole rows (`WhenMatchedUpdate()` or `WhenNotMatchedInsert()` without assignments) adds every source column the table lacks; otherwise only the source columns a matched update's or an insert's assignments name are added (in the source column's type: `Set("z", m => m.Source("x"))` adds the source's `z` and casts the value to it), and their struct fields merged; `WhenNotMatchedBySourceUpdate` adds none. A source struct lacking a field of the table's is refused, unless the merge has `canEvolve`: then a whole row's struct keeps an updated row's value of the field and gives an inserted row null, and an assigned struct gets null in every clause, as Spark writes it. Structs inside arrays and maps are taken alike (fields in another order matched by name), but there a field the source lacks is null in updated rows too, as Spark writes it (the elements do not correspond to the table row's); with `canEvolve`, fields they have beyond the table's are added (null in the table's other elements):

::: code-group

```csharp [C# (Fluent)]
var sourceBatch = DataFrame.From<IncomingReading>([new(2, "A", 85.0, false), new(4, "B", 95.5, true), new(5, "C", 33.1, false)]);

// Chain merge actions in strict evaluation order
MergeCounts counts = sourceBatch.MergeDeltaOrdered(
    path: "./lake/devices",
    mergeKeys: ["Id"],
    canEvolve: true // Enable automatic schema evolution
)
// 1. Delete rows marked as deleted in the source
.WhenMatchedDelete(m => m.Source("IsDeleted"))

// 2. Update matched rows when the incoming reading is newer
.WhenMatchedUpdate(m => m.Source("Reading") > m.Target("Reading"))

// 3. Insert non-matching rows from the source
.WhenNotMatchedInsert()

// 4. Atomically commit the transaction
.Execute();

Console.WriteLine($"{counts.Inserted} inserted, {counts.Updated} updated, {counts.Deleted} deleted");

record IncomingReading(int Id, string Device, double Reading, bool IsDeleted);
```

```fsharp [F# (Pipeline)]
let sourceBatch =
    DataFrame.create [
        pl.series "Id" [ 2; 4; 5 ]
        pl.series "Device" [ "A"; "B"; "C" ]
        pl.series "Reading" [ 85.0; 95.5; 33.1 ]
        pl.series "IsDeleted" [ false; true; false ]
    ]

let counts =
    sourceBatch.MergeDeltaOrdered("./lake/devices", [| "Id" |], canEvolve = true)
        .WhenMatchedDelete(Delta.Source("IsDeleted") .== pl.lit true)
        .WhenMatchedUpdate(Delta.Source("Reading") .> Delta.Target("Reading"))
        .WhenNotMatchedInsert()
        .Execute()

printfn "%d inserted, %d updated, %d deleted" counts.Inserted counts.Updated counts.Deleted
```

:::

`Execute` (and `ExecuteAsync`) returns the rows the merge's clauses inserted, updated and deleted, as SQL's `MERGE` counts them (`MergeCounts`: `Inserted`, `Updated`, `Deleted`, `Affected`): those its commit records as `numTargetRowsInserted`, `numTargetRowsUpdated` and `numTargetRowsDeleted`. A row an update clause takes counts as updated whether or not its values change; a row no clause takes is not counted.

Clauses can name the columns they set, as SQL `UPDATE SET col = …` and `INSERT (cols) VALUES (…)`; values see both sides. `WhenNotMatchedBySourceUpdate` updates the target rows no source row matches, from the target's columns only (it reads the whole table). A column a clause gives no value keeps the target's value in an update, and takes its default (else null, or an identity column's next value) in an insert; generated columns are computed from the new row, and checked where a clause sets them:

::: code-group

```csharp [C# (Fluent)]
var readings = DataFrame.From<DeviceReading>([new(2, "A", 86.5), new(9, "Z", 12.0)]);

readings.MergeDeltaOrdered("./lake/devices", ["Id"])
    // Matched: only the reading changes, the device stays.
    .WhenMatchedUpdate(set: s => s.Set("Reading", m => m.Source("Reading")))
    // New: the id and reading; the other columns take their defaults.
    .WhenNotMatchedInsert(set: s => s.Set("Id", m => m.Source("Id")).Set("Reading", m => m.Source("Reading")))
    // Devices this batch did not report: marked stale.
    .WhenNotMatchedBySourceUpdate(s => s.Set("IsDeleted", Lit(true)), m => m.Target("Reading") < 0.0)
    .Execute();

record DeviceReading(int Id, string Device, double Reading);
```

```fsharp [F# (Pipeline)]
let readings =
    DataFrame.create [
        pl.series "Id" [ 2; 9 ]
        pl.series "Device" [ "A"; "Z" ]
        pl.series "Reading" [ 86.5; 12.0 ]
    ]

let counts =
    readings.MergeDeltaOrdered("./lake/devices", [| "Id" |])
        .WhenMatchedUpdate(SetterSpec.Dynamic(fun m -> Map [ ("Reading", m.SourceCol "Reading") ]))
        .WhenNotMatchedInsert(SetterSpec.Dynamic(fun m -> Map [ ("Id", m.SourceCol "Id"); ("Reading", m.SourceCol "Reading") ]))
        .WhenNotMatchedBySourceUpdate(SetterSpec.Explicit(Map [ ("IsDeleted", pl.lit true) ]), (fun m -> m.TargetCol "Reading" .< pl.lit 0.0))
        .Execute()
```

:::

### Typed merges

In C#, `Delta.Table<T>(path)` (and `UnityCatalog.Table<T>(catalog, schema, table)`) names a table by the type of its rows; its `Merge` takes a source of any rows (a list, an array, a LINQ query over a frame) and key selectors, and the clauses are lambdas over those types, compiled to the engine as LINQ queries are. Keys may have different names on the two sides. A clause of whole rows (`m.Update()`, `n.Insert()`, or no clause) sets the table's columns the source's type has: the others keep their values in an update and take their defaults in an insert. The same rules apply as above:

```csharp
var changes = new List<PriceChange> { new(2, 86.5, false), new(4, 0, true), new(9, 12.0, false) };

Delta.Table<DeviceRow>("./lake/devices")
    .Merge(changes, t => t.Id, s => s.DeviceId)
    .WhenMatched((t, s) => s.Retired, m => m.Delete())
    .WhenMatched((t, s) => s.Reading != t.Reading, m => m.Update(set => set.Set(t => t.Reading, (t, s) => s.Reading)))
    .WhenNotMatchedByTarget(n => n.Insert(set => set.Set(t => t.Id, s => s.DeviceId).Set(t => t.Reading, s => s.Reading)))
    .WhenNotMatchedBySource(t => t.Reading < 0, b => b.Update(set => set.Set(t => t.IsDeleted, true)))
    .Execute();

record DeviceRow(int Id, string Device, double Reading, bool IsDeleted);
record PriceChange(int DeviceId, double Reading, bool Retired);
```

### Deletion Vectors & Merge-on-Read (MoR)

> [!TIP] High-Throughput Updates and Deletions
> By default, Delta Lake uses **Copy-on-Write (CoW)**: updating or deleting a single row requires rewriting the entire containing Parquet file.
> 
> When Deletion Vectors are enabled via `Delta.AddFeature(path, DeltaTableFeatures.DeletionVectors)` (which also sets `delta.enableDeletionVectors`), Polars.NET switches to **Merge-on-Read (MoR)**. Deleted rows are recorded in lightweight bitmap vector files without rewriting underlying Parquet files. During subsequent `Delta.Optimize` operations, affected partitions are compacted and rewritten cleanly in the background.

### Update

`Delta.Update` runs SQL's `UPDATE table SET col = expr WHERE predicate`. Each value is evaluated over the row before the update and cast to the column's type; columns not named keep their values, and a null predicate updates every row. Identity columns cannot be updated. The commit is an `UPDATE` in the history.

To update target rows from a frame by key, `UpdateDelta` is a merge with only a `WHEN MATCHED UPDATE` clause: unmatched rows of the frame are ignored, nothing is inserted. A condition can compare both sides: `m.Source(name)` is the frame's column, `m.Target(name)` the table's (`Delta.Source` / `Delta.Target` in F#).

On Unity Catalog tables the same two updates are `uc.UpdateCatalogRecords(catalog, schema, table, predicate, set)` and `frame.UpdateCatalogRecords(uc, catalog, schema, table, mergeKeys, condition)`.

::: code-group

```csharp [C# (Fluent)]
// Double the reading of device 2 only
Delta.Update("./lake/devices", Pl.Col("Id") == 2,
    new Dictionary<string, Expr> { ["Reading"] = Pl.Col("Reading") * 2.0 });

// Update matched rows by key; unmatched rows are not inserted
sourceBatch.UpdateDelta("./lake/devices", mergeKeys:  ["Id"]);

// Only where the incoming reading is higher than the stored one
sourceBatch.UpdateDelta("./lake/devices", ["Id"], m => m.Source("Reading") > m.Target("Reading"));
```

```fsharp [F# (Pipeline)]
// Double the reading of device 2 only
Delta.Update(
    "./lake/devices",
    [ "Reading", pl.col "Reading" * pl.lit 2.0 ],
    predicate = (pl.col "Id" .== pl.lit 2L))

// Update matched rows by key; unmatched rows are not inserted
sourceBatch.UpdateDelta("./lake/devices", [ "Id" ])

// Only where the incoming reading is higher than the stored one
sourceBatch.UpdateDelta("./lake/devices", [ "Id" ], condition = (Delta.Source "Reading" .> Delta.Target "Reading"))
```

:::

---

## 7. Concurrency

Writers coordinate through the log alone: a commit is a put-if-absent of the next log file. When another writer committed first, a commit that does not conflict with it lands after it; a delete, update, merge or optimize that does conflict is planned again from the new table state and retried, up to `POLARS_DELTA_MAX_RETRIES` times (5 by default). Files written by a failed attempt are removed again.

---

## 8. Asynchronous operations

Every operation that changes a table has an asynchronous form: writes and sinks (`WriteDeltaAsync`, `SinkDeltaAsync`), deletes, updates and merges (`Delta.DeleteAsync`, `Delta.UpdateAsync`, `UpdateDeltaAsync`, a merge builder's `ExecuteAsync`), the table operations (`CreateTableAsync`, `ReplaceTableAsync`, the column and constraint changes, `OptimizeAsync`, `VacuumAsync`, `RestoreAsync`, `CloneAsync`, `ConvertToDeltaAsync`, the feature and property changes), and Unity Catalog's (`ScanCatalogTableAsync`, `SinkCatalogTableAsync`, `DeleteCatalogRecordsAsync`, ...). So do the reads of the log: `Delta.DetailAsync`, `Delta.HistoryAsync`, `LazyFrame.ScanDeltaAsync` and `Delta.ReadChangeDataFeedAsync` (they make the frame; running it is the engine's, as for any frame). They return a `Task` (F#: `Task`, with an optional `cancellationToken`); the blocking forms stay.

An asynchronous operation awaits the log, the catalog, the uploads and the commit, and runs the engine's part (the queries that compute the rows and stream them into files) on a thread of its own: the calling thread is free while it runs. A blocking operation does it all on the calling thread, as before.

A cancellation is honoured until the commit is sent: the engine stops at its next batch, and the files written are deleted, so the table is left as it was (a write that would have made the table makes none). Once the commit is sent it is not cancelled; it lands or fails as any commit, and a checkpoint or a catalog registration that follows it is not cancelled either.

::: code-group

```csharp [C# (Fluent)]
using var cancel = new CancellationTokenSource(TimeSpan.FromMinutes(5));
using DataFrame batch = DataFrame.From<Device>([new(1, 0.5), new(2, -1.0), new(3, 2.5)]);

await batch.WriteDeltaAsync("./lake/devices", cancellationToken: cancel.Token);
await Delta.DeleteAsync("./lake/devices", Pl.Col("Reading") < 0, cancellationToken: cancel.Token);
await batch.Lazy().MergeDeltaOrdered("./lake/devices", ["Id"]).ExecuteAsync(cancel.Token);

DeltaTableDetail detail = await Delta.DetailAsync("./lake/devices");
using LazyFrame devices = await LazyFrame.ScanDeltaAsync("./lake/devices");
Console.WriteLine($"version {detail.Version}: {devices.Collect().Height} rows");

record Device(long Id, double Reading);
```

```fsharp [F# (Pipeline)]
task {
    use cancel = new CancellationTokenSource(TimeSpan.FromMinutes 5.0)
    let batch = DataFrame.create [| Series.create("Id", [ 1L; 2L; 3L ]); Series.create("Reading", [ 0.5; -1.0; 2.5 ]) |]

    do! batch.WriteDeltaAsync("./lake/devices", cancellationToken = cancel.Token)
    do! Delta.DeleteAsync("./lake/devices", pl.col "Reading" .< pl.lit 0.0, cancellationToken = cancel.Token)
    do! batch.MergeDeltaOrdered("./lake/devices", [ "Id" ]).WhenMatchedUpdate().WhenNotMatchedInsert().ExecuteAsync(cancel.Token)

    let! detail = Delta.DetailAsync "./lake/devices"
    let! devices = LazyFrame.ScanDeltaAsync "./lake/devices"
    printfn "version %d: %d rows" detail.Version (devices.Collect().Height)
}
```

:::

Stores the managed object store clients do not serve (reached through the engine's object store) are read and written blocking, also by the asynchronous operations.

---

## More on Delta Lake

* [Delta Lake: Advanced Table Features](/articles/delta-advanced) - Identity columns, row tracking, liquid clustering, and renaming, dropping and widening columns.
* [Delta Lake: Compatibility & Known Limitations](/articles/delta-limitations) - The table features supported, what cannot be written yet, and where the behaviour deliberately differs from Spark.
