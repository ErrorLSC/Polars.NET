---
name: polars-dotnet
description: >-
  Idiomatic usage guide, architecture routing, and anti-hallucination reference for Polars.NET
  (Polars.CSharp, Polars.FSharp, and the LINQ provider). Use this skill whenever writing, reviewing,
  migrating, or debugging Polars.NET code, DataFrame/LazyFrame/Expr/Series pipelines, C# LINQ
  queries, or F# query computation expressions.
---

# Polars.NET Usage & Best Practices Skill

Polars.NET provides high-performance, strongly-typed C# and F# bindings and a native LINQ / F# Query provider over the Rust Polars engine with zero-copy Apache Arrow interop.

> [!IMPORTANT]
> **Native Runtime Dependency (Different from Python!)**:
> Unlike Python (where `pip install polars` automatically bundles precompiled wheels), .NET separates managed API packages from native binaries. You **must** reference the native package matching your execution environment (e.g., `Polars.NET.Native.linux-x64`, `Polars.NET.Native.win-x64`, `Polars.NET.Native.osx-arm64`). See [references/interop.md](./references/interop.md#1-native-runtime-packages-different-from-python).

---

## 1. Entrypoint Routing (Choose by Developer Background)

### A. Coming from C# / .NET (Prefer LINQ)
Open `Polars.CSharp.Linq` to write standard C# LINQ queries that compile directly into native Rust Polars LazyPlans:
```csharp
using Polars.CSharp;
using Polars.CSharp.Linq;

using var df = DataFrame.ReadParquet("orders.parquet");

// 1. Direct LINQ entrypoints:
// - From DataFrame/LazyFrame:
var query1 = df.AsQueryable<OrderRecord>();

// - From In-Memory Collections (List<T>, arrays, IEnumerable<T>):
List<OrderRecord> orders = GetOrders();
var query2 = orders.AsPolarsQueryable();

// - From Database Streams (ADO.NET IDataReader):
using IDataReader reader = dbCommand.ExecuteReader();
var query3 = reader.AsPolarsQueryable<OrderRecord>(batchSize: 50_000);

// Convert DataFrame or LazyFrame to IQueryable<T> (supports records, readonly record structs, POCOs, tuples)
var query = query2
    .Where(o => o.Amount > 100.0 && o.CustomerName.StartsWith("A"))
    .GroupBy(o => o.CustomerName)
    .Select(g => new { Customer = g.Key, Total = g.Sum(x => x.Amount), Count = g.Count() })
    .OrderByDescending(x => x.Total);

// Inspect native Polars plan vs Hybrid/Fallback status
Console.WriteLine(query.Explain());

// Materialize back to Polars DataFrame/LazyFrame (zero object hydration!) or to .NET objects (.ToList() / .ToArray())
using DataFrame resultDf = query.ToDataFrame();
```
- **LINQ compiler**: queries compile to an optimized logical plan and run natively. All 22 TPC-H and 99 TPC-DS queries run as LINQ without client-side fallback. Results follow .NET semantics by default (null, NaN, integer division, ordinal strings): see the semantics cheat sheet and the mapped BCL table in [references/linq-and-query-ce.md](./references/linq-and-query-ce.md).
- **Standard BCL Mappings**: `string.*` (`Contains`, `StartsWith`, `ToUpper`, `Trim`, `Replace`, `Substring`, etc.), `Math.*`, `DateTime` / `DateOnly` properties and date arithmetic with constant amounts, `Regex.*`, JSON, list-column operators, window functions, subqueries (`Any`, `All`, `Count`, `Sum`), and multi-key `Join` / `GroupJoin` (`DefaultIfEmpty` Left Join) are natively translated.
- **Native Managed UDF Pushdown (Where, Select, GroupBy, Multidimensional Grouping & TypedMerge)**:
  - Custom C# static/instance methods, lambdas, and extension methods are natively pushed down to Rust Polars via zero-copy Arrow batch callbacks (`ArrowUdfBatchAdapter`).
  - **Filter & Projection UDFs**: Supported in `.Where(...)`, `.Select(...)`, `.OrderBy(...)` and group keys, for one column or several columns to one value (e.g. `where CheckSecurity(e.Name, e.Salary)`). Pushdown is on by default. `Pl.Config.SetDisallowUdfPushdown(true)` turns it off.
  - **Group-Level Aggregation UDFs**: Supported inside `.GroupBy(...)`, `.RollUp(...)`, `.Cube(...)`, and `.GroupingSets(...)` over sequences, arrays, or lists (e.g. `Spread = g.Select(x => x.Salary).CustomSpread()`, `WeightedAvg = MyStats.WeightedAverage(g.Select(x => x.Salary), g.Select(x => x.Age))`, `AggSum = g.Select(x => x.Salary).Aggregate(...)`, or whole group `TotalPayroll(g)`).
  - **TypedMerge UDFs**: Fully supported in `WhenMatched` / `WhenNotMatchedByTarget` / `WhenNotMatchedBySource` conditions and `Update` / `Insert` value setters.
  - **Diagnostic Report**: `query.Explain()` explicitly marks `[Query Plan - 100% Native Pushdown (with C# UDF Callback)]` and enumerates all pushed-down UDF signatures.
- **Multidimensional Grouping Extensions (ROLLUP, CUBE, GROUPING SETS)**:
  - Natively compiles hierarchical subtotals and grand totals across key dimensions into unified Rust LazyFrame execution plans:
    - `.RollUp(...)` / `.Rollup(...)`: Hierarchical rollup across dimensions.
    - `.Cube(...)`: Power-set combinations across all dimensions.
    - `.GroupingSets(...)`: Explicit list of grouping dimension sets.
  - Supports both **Scheme A** (result selector: `.RollUp((key, g) => new { ... })`) and **Scheme B** (modifier followed by standard projection: `.RollUp().Select(g => new { ... })`).
  - Use `.Grouping()` (e.g. `key.Dept.Grouping()` or `key.Grouping(k => k.Dept)`) to identify aggregated/subtotal rows (returns `1` if collapsed/subtotal, `0` otherwise).
  - Fully supports mixing native aggregations (`Sum`, `Count`, `Average`) and custom C# UDF aggregations at every rollup level with 100% Native Pushdown.
- **Seamless In-Memory Collection Interop**:
  - Arbitrary in-memory collections (`List<T>`, arrays, `IEnumerable<T>`) can be passed directly as operands into `.Join(inMemoryList, ...)`, `.Concat(inMemoryList)`, and `.Union(inMemoryList)`. The LINQ provider automatically transposes the in-memory sequence into native Arrow/LazyFrame structures on the fly and achieves Tier-1 100% native pushdown in Rust without intermediate object allocation.
  - Strongly-typed `Merge` (`TypedMerge`) can also be initiated directly on a plain in-memory `List<T>` (`list.Merge(...)`).
- **Client Fallback & Policy (`PolarsPushdownException`)**:
  - By default, `ClientEvaluationPolicy.Strict` is active.
  - Custom C# methods in `Where`, `Select`, and `GroupBy` are pushed down via native Arrow UDF callbacks automatically.
  - If an expression contains an untranslatable operation (e.g. a method that takes the whole row object, as in `Where(x => IsValid(x))`) or if UDF pushdown is blocked via `Pl.Config.SetDisallowUdfPushdown(true)`, Polars.NET throws `PolarsPushdownException` under Strict policy, or falls back to client evaluation (`Hybrid Execution`) under `ClientEvaluationPolicy.Allow`.
- **3-Tier Strategy for Operations Beyond Standard LINQ**:
  1. **Standard LINQ**: Use standard clauses (`Where`, `Select`, `GroupBy`, `Join`, `OrderBy`).
  2. **Polars LINQ Extensions**: For analytical operations not covered by standard LINQ syntax, use extensions inside `using Polars.CSharp.Linq;`:
     - Multidimensional Grouping: `.RollUp()`, `.Cube()`, `.GroupingSets()`, `.Grouping()` and `.GroupingId()`
     - Window functions: `.Over(e => e.DeptId)` / `.Over(partitionBy, orderBy)`
     - Time-series lag/lead: `x.Close.Shift(1)`
     - Differencing: `x.Close.Diff(1)`
     - Interpolation: `x.Value.Interpolate(InterpolationMethod.Linear)` / `.InterpolateBy(x.Time)`
     - Ranking & Stats: `x.Score.Rank()`, `x.Price.PctChange()`, `x.Val.CumSum()`, `x.Val.Std()`, `x.Val.Median()`.
  3. **Bidirectional Escape Hatch**:
     - **LINQ -> Polars API**: If an operation cannot be expressed in LINQ (e.g. specialized regex pivots, unnesting structs, Aho-Corasick matching), call `query.ToLazyFrame()` to retrieve the underlying `LazyFrame` and continue with the raw Polars DSL.
     - **Polars API -> LINQ**: Vice-versa, any `LazyFrame` or `DataFrame` can re-enter LINQ at any time via `lf.AsQueryable<T>()`!
- Deep dive: [references/linq-and-query-ce.md](./references/linq-and-query-ce.md)

---

### B. Coming from C# / Rust / Python (Prefer Expression DSL)
Choose one of two idiomatic import styles in C#:

1. **Python-like Alias Style (Recommended for clarity in large files)**:
   ```csharp
   using Polars.CSharp;
   using Pl = Polars.CSharp.Polars;
   using Cs = Polars.CSharp.Polars.Selectors;

   using var res = df.Lazy()
       .Filter(Pl.Col("age") >= 18 & Pl.Col("status") == "active")
       .WithColumns(
           (Pl.Col("salary") * 1.1).Alias("new_salary"),
           Cs.Numeric().FillNull(0)
       )
       .Collect();
   ```
2. **Rust-like Static Import Style (Concise DSL)**:
   ```csharp
   using Polars.CSharp;
   using static Polars.CSharp.Polars;
   using static Polars.CSharp.Polars.Selectors;

   using var res = df.Select(
       Col("name"),
       When(Col("score") >= 60).Then(Lit("Pass")).Otherwise(Lit("Fail")).Alias("grade")
   );
   ```
- Deep dive: [references/csharp-idioms.md](./references/csharp-idioms.md)

---

### C. Coming from F# (`Polars.FSharp`)
F# developers have three complementary styles that interoperate seamlessly:

1. **F# `query { }` Computation Expression (`open Polars.FSharp.Query`)**:
   ```fsharp
   open System.Linq
   open Polars.FSharp
   open Polars.FSharp.Query

   let q =
       query {
           for d in dfDepts.AsQueryable<Department>() do
           leftOuterJoin e in dfEmps.AsQueryable<Employee>() on (d.DeptId = e.DeptId) into empGroup
           for e in empGroup.DefaultIfEmpty() do
           where (d.DeptId > 10)
           sortBy d.DeptName
           select {| Dept = d.DeptName; Emp = if isNull (box e) then "None" else e.Name |}
       }
   use resDf = q.ToDataFrame() // Or q.ToList(), q.Explain()
   ```
   - Supports F# `Record`, `Anon Record {| ... |}`, `Tuple`, `option`, and `voption` seamlessly.
   - If a custom F# function cannot be pushed down in `where`, insert `.AsSeq()` or `|> Query.asSeq` before client-side `Seq` operations.

2. **Functional Pipeline Modules (`pl`, `DataFrame`, `LazyFrame`, `Series`, `cs`)**:
   - Module functions are **camelCase** (`DataFrame.select`, `LazyFrame.withColumns`, `pl.col`, `pl.lit`, `pl.alias`).
   - Use **dot-prefixed comparison & logical operators** on `Expr`: `.==`, `.!=`, `.>`, `.>=`, `.<`, `.<=`, `.&&`, `.||` (because bare `=`, `>`, `<` in F# return `bool`).
   ```fsharp
   open Polars.FSharp

   use res =
       df
       |> DataFrame.filter (pl.col "age" .>= pl.lit 18 .&& (pl.col "dept" .== pl.lit "IT"))
       |> DataFrame.withColumns [
           (pl.col "salary" * pl.lit 1.15) |> pl.alias "boosted"
       ]
   ```

3. **Member Methods (When Module Functions Don't Cover an Option or Sub-namespace)**:
   - Sub-namespaces (`.Str`, `.Dt`, `.List`, `.Array`, `.Struct`, `.Cat`, `.Bin`, `.Meta`, `.Name`) and methods with many optional parameters (default arguments) are exposed as **PascalCase member methods** on `Expr`, `DataFrame`, `LazyFrame`, and `Series`.
   - Whenever a function or optional overload isn't in the `pl.*` / `DataFrame.*` module, call the member method directly:
     ```fsharp
     (pl.col "ts").Str.ToDatetime("%Y-%m-%d").Alias "date"
     df.Pivot(index = ["date"], on = ["type"], values = ["val"], aggregateFunction = PivotAgg.Sum)
     ```
- Deep dive: [references/fsharp-idioms.md](./references/fsharp-idioms.md)

---

### D. Coming from Python Polars (Key Differences & `Into*` Union Types)
1. **PascalCase Naming**: Python `snake_case` maps to `.NET` `PascalCase` (`with_columns` -> `WithColumns`, `fill_null` -> `FillNull`, `group_by` -> `GroupBy`, `collect` -> `Collect`).
2. **Sub-namespaces are Properties, Not Methods**:
   - Write `expr.Str.Contains("x")`, `expr.Dt.Year()`, `expr.List.Get(0)`, `expr.Name.Prefix("p_")` (NOT `expr.str().contains()`).
3. **`Into*` and `*OrExpr` Implicit Union Types (Python Ergonomics with Static Typing)**:
   Polars.CSharp uses `readonly struct` implicit conversion wrappers so methods accept strings, primitives, `Expr`, `Selector`, or `Type` without manual wrapping:

   | Wrapper Type | Where Used | Implicitly Accepts |
   | :--- | :--- | :--- |
   | `IntoExprColumn` | `Select`, `GroupBy`, `Sort`, `Filter`, `Then`, `Otherwise` | `string` (parsed as **column name** `Pl.Col(s)`!), `Expr`, `Selector`, `Series`, `DataType`, `Type`, numbers/dates/arrays (as `Lit`) |
   | `IntoExpr` | `FillNull`, `Lit` | `string` (parsed as **string literal** `Pl.Lit(s)`!), `Expr`, `Series`, numbers, `bool`, `DateTime`, `DateOnly`, `TimeSpan` |
   | `IntoSelector` | `Drop`, `Unique`, `Unpivot`, `df[...]` | `Selector` (`Cs.*`), `string` (column name), `DataType`, `Type` (e.g. `typeof(int)`), column-selection `Expr` |
   | `StringOrExpr` | `Expr.Str.*` (`Contains`, `Replace`, etc.) | `string` pattern/literal OR `Expr` |
   | `IntOrExpr` | `Gather`, `Slice`, `Shift`, `Reshape` | `int` / `long` OR `Expr` |
   | `IntoDuration` / `DurationOrExpr` | `GroupByDynamic`, `Rolling`, `Dt.Truncate` | Polars duration `string` (`"1d"`, `"2h30m"`, `"1mo"`) OR `.NET` `TimeSpan` (and `Expr` for `DurationOrExpr`) |
   | `IntoDataTypeExpr` | `Cast`, `DataTypeExpr` | `DataType`, `DataTypeExpr`, or `.NET` `Type` (e.g. `expr.Cast(typeof(double))`) |
   | `IntoSchema` | Schema validation / IO | `PolarsSchema`, `DataFrame`, `LazyFrame`, `Dictionary<string, DataType>`, `(string, DataType)[]` |

   > [!IMPORTANT]
   > **`IntoExprColumn` vs `IntoExpr` for `string`**:
   > In `df.Select("a", "b")`, `"a"` is an `IntoExprColumn` so it means `Pl.Col("a")`.
   > In `expr.FillNull("unknown")`, the parameter is `IntoExpr` so `"unknown"` means `Pl.Lit("unknown")`!
   > In `Pl.When(...).Then("yes").Otherwise("no")`, the parameters are `IntoExprColumn`, so `"yes"` means `Pl.Col("yes")`. Write `.Then(Pl.Lit("yes"))` for a text value.
   > A null literal is `Pl.LitNull()` (F# `pl.litNull ()`), e.g. `.Then(Pl.LitNull())`; it takes the type of the other branch. `Pl.Lit(null)` does not compile: the call is ambiguous.
   > In binary operators like `Pl.Col("a") == "foo"`, `"foo"` is compared as a literal value; to compare two columns, write `Pl.Col("a") == Pl.Col("b")`.
4. **First-Class .NET Collection Protocols**:
   - **`DataFrame` implements `IEnumerable<Series>` (`seq<Series>`)**:
     - **C# 12 Collection Expressions**: Directly build DataFrames using `[ ... ]` syntax (via `[CollectionBuilder]`):
       ```csharp
       DataFrame df = [
           Series.From("id", [1, 2, 3]),
           Series.From("name", ["Alice", "Bob", "Charlie"])
       ];
       ```
       > [WARNING] Anti-Hallucination: In C#, construct Series using `Series.From(name, data)` or `Polars.Series(name, data)`. There is **NO** `Series.Create` in C# (that is F# `Series.create` / `pl.series`).
     - **Column Iteration**: Directly enumerate columns via `foreach (Series col in df)` or in F# `for col in df do ...` / `df |> Seq.iter ...`.
   - **`PolarsSchema` implements `IReadOnlyDictionary<string, DataType>`**:
     - Direct dictionary indexing: `schema["age"]` -> `DataType.Int32`.
     - Standard dictionary members: `schema.ContainsKey("name")`, `schema.Count`, `schema.Keys`, `schema.Values`.
     - KeyValuePair enumeration: `foreach (var (name, dtype) in schema)` or F# `schema |> Seq.iter ...`.

---

## 2. Resource, Ownership & Lifecycle Rules
- **`IDisposable` Native Handles**: `DataFrame`, `LazyFrame`, `Series`, `PolarsSchema`, and `DataType` wrap native Rust handles and implement `IDisposable`. Always use `using var` in C# and `use` in F#.
- **`Expr` is an Immutable, Freely Reusable Expression Tree**:
  - `Expr` in both C# and F# is immutable and non-destructive.
  - Calling methods (`.Clip()`, `.Alias()`, `.Filter()`), applying operators, or chaining sub-namespace operations (`.Dt`, `.Str`, `.Name`, etc.) clones handles internally so the source expression is never consumed or invalidated.
  - You can safely define an `Expr` once (e.g. `var col = Pl.Col("price");`) and reuse it across multiple selections, filters, and aggregations.
- **`LazyFrame` is an Immutable Query Plan**:
  - Unlike Rust's moving `collect(self)`, Polars.NET's `LazyFrame` is **non-consuming and safe to reuse multiple times**!
  - Calling `.Collect()`, `.CollectAsync()`, or any `.Sink*()` method (`SinkParquet`, `SinkCsv`, etc.) clones the plan handle internally. The original `LazyFrame` remains fully valid and can be collected, branched, or inspected repeatedly.
  - Lifecycle is governed cleanly by standard .NET `using` / `use` scopes or GC finalization:
    ```csharp
    // Safe to branch or reuse LazyFrame in C#:
    using var baseLf = LazyFrame.ScanParquet("events.parquet");
    using var df1 = baseLf.Filter(Pl.Col("status") == "success").Collect();
    using var df2 = baseLf.Filter(Pl.Col("status") == "failed").Collect(); // baseLf is NOT consumed!
    ```
    ```fsharp
    // Safe to branch or reuse LazyFrame in F#:
    use baseLf = LazyFrame.ScanParquet "events.parquet"
    use df1 = baseLf |> LazyFrame.filter (pl.col "status" .== pl.lit "success") |> LazyFrame.collect
    use df2 = baseLf |> LazyFrame.filter (pl.col "status" .== pl.lit "failed") |> LazyFrame.collect
    ```
- **Fast-Path Typed Row Iteration (`df.Rows<T>()`) & Stack Enumerators**:
  - When row-by-row iteration is genuinely required, use strongly-typed `df.Rows<T>()`. There is no untyped `df.Rows()`.
  - In C#, `df.Rows<T>()` returns `DataFrameRowEnumerator<T>`, a stack-allocated `ref struct` with pre-compiled fast-path accessors and zero GC heap allocations. A `ref struct` cannot cross an `await`, so use `ToAsyncEnumerable<T>()` in async code.
  - In F#, `df.Rows<'T>()` returns a `[<Struct>] RowEnumerator<'T>`. Use the `Rows` module for inlined stack-based functional combinators: `Rows.fold`, `Rows.reduce`, `Rows.scan`, `Rows.iter`, and `Rows.mapToArray`. Also supported: `df.MapRows<'TIn, 'TOut>(mapping)` and `df.IterRows<'T>(action)`.
  - In F#, `series.As<'T>()` returns a `[<Struct>] SeriesEnumerator<'T>` for zero-allocation duck-typed `for item in series.As<int>() do ...`. Supported higher-order functions include `Series.map`, `Series.mapi`, `Series.mapOption`, `Series.iter`, `Series.iterOpt`, `Series.exists`, `Series.forall`, `Series.contains`.
- **Asynchronous Streaming (`IAsyncEnumerable`)**:
  - `DataFrame` and `LazyFrame` stream rows as cooperative, cancellation-aware `IAsyncEnumerable<T>` via `.ToAsyncEnumerable<T>()` without thread starvation.
  - `LazyFrame.CollectBatchesAsync(engine: Engine.Streaming)` emits native DataFrame batches as Rust computes them; on the default `Engine.Auto` (the in-memory engine in polars 0.55) the query runs fully first.
  - LINQ queries support `query.AsAsyncEnumerable()` and `IAsyncEnumerable<T>.ToDataFrameAsync()`.
  - F# supports `df.RowsAsync<'T>()`, `lf.RowsAsync<'T>()`, and `RowsAsync.*` pipeline operators (`toList`, `fold`, `filter`, `map`).
- **Delta Lake runs on a managed kernel** (since 1.2.0): Spark semantics for MERGE, schema evolution and the change data feed (readable only for versions where `delta.enableChangeDataFeed` was on). A new table's first write is version 0. `ScanDelta`'s glob/hive options and `SinkDelta`'s `includeKeys`/`statistics`/`compatLevel`/`mkdir` are ignored. `approxBytesPerFile` / `delta.targetFileSize` are in-memory sizes (files on disk are smaller).
- **Apache Iceberg runs on a managed kernel**: `ScanIceberg` / `ReadIceberg` read format versions 1 to 3 (Parquet, Avro and ORC data files; position deletes, deletion vectors, equality deletes; `useCurrentSchema` reads a snapshot, tag or time in the table's current schema); `WriteIceberg` / `SinkIceberg` / `Iceberg.CreateTable` / `Iceberg.Delete` write format versions 2 and 3 (new tables are v2 unless `properties: {"format-version": "3"}`; `IcebergChange.UpgradeFormatVersion(3)` upgrades in place; v3 keeps row lineage, read with `includeRowLineage: true` as `_row_id` / `_last_updated_sequence_number`, and its merge-on-read deletes are deletion vectors; v3 tables also take `Datetime(Nanoseconds)` columns as `timestamp_ns`, `arrow.parquet.variant` extension columns as `variant` (a string column of JSON text written to a variant column is encoded as Spark's `parse_json`; written unshredded), `geoarrow.wkb` columns (or plain WKB binaries into a geometry column) as `geometry(crs)` / `geography(crs, edges)`, and the null type as `unknown`; a v2 table refuses them); `Iceberg.Update` and `lf.MergeIceberg(location, keys)` (clauses as SQL MERGE, incl. by-source update/delete and named `set` columns) too (deletes, updates and merges copy-on-write, or merge-on-read as position delete files when the table's `write.delete.mode` / `write.update.mode` / `write.merge.mode` says so; overwrites copy-on-write), data files in the table's `write.format.default` (parquet or avro; ORC refused). `overwriteWhere` needs `IcebergSaveMode.Overwrite` and every written row must match it. Schema, partition and property changes with `Iceberg.AlterTable(location, [IcebergChange.AddColumn(...), IcebergChange.RenameColumn(...), ...])` (one commit, changes applied in order; single forms `Iceberg.AddColumns`, `RenameColumn`, `DropColumns`, `ChangeColumnType`, `AddPartitionField`, `SetTableProperties`, ...; column paths dotted and case-sensitive); `canEvolve: true` on writes and `MergeIceberg(location, keys, canEvolve: true)` adds/widens columns in the commit of the rows (pass `cloudOptions:` by name). Sort orders: `Iceberg.CreateTable(location, schema, partitionBy, sortOrder: [IcebergSortField.Asc("x"), IcebergSortField.Desc("ts", IcebergTransform.Day)])` (pass `properties:` by name), `Iceberg.SetSortOrder` / `RemoveSortOrder` (or `IcebergChange.SetSortOrder` in `AlterTable`); every data file written into a sorted table is sorted by its order (bucket orders too). Branches and tags: `Iceberg.CreateBranch` / `CreateTag` / `ReplaceBranch` / `DropBranch` / `RenameBranch` / `SetRetention` / `FastForward` / `RollbackTo(id or time)` / `SetCurrentSnapshot` (or the same `IcebergChange` members in `AlterTable`), `Iceberg.Refs` / `History` listings; writes, deletes, updates and merges take `branch:` (the branch must exist; main stays) — pass `branch:` and `cloudOptions:` by name. Write-audit-publish: the same writes take `wapId:` (snapshot staged, no ref moved, an id used once; no `write.wap.enabled` needed), `Iceberg.PublishChanges(location, wapId)` publishes it and `Iceberg.CherryPick(location, snapshotId)` applies a snapshot to main (fast-forward, or a copy of an append / partition overwrite; others refused once main moved). Maintenance: `Iceberg.ExpireSnapshots`, `FindOrphanFiles` / `RemoveOrphanFiles`, `RewriteDataFiles(location, where)` (bin-packing; on a sorted table it sorts each group and rewrites files not in the current order; `zOrderColumns: ["a", "b"]` rewrites every chosen file along Iceberg's Z-order curve, as Spark's `zorder(...)` with `rewrite-all`) and `RewriteManifests`. REST catalogs through `IcebergRestCatalog` (namespaces as level arrays; the same operations as members). F# `IcebergSaveMode` cases must be qualified.
- **Off-Heap Serialization**:
  - `df.WriteIpcStreamNativeMemory()` and its Parquet, IPC, CSV, JSON and Avro siblings return a `NativeBuffer` of native bytes (Avro's are written by the managed writer), without a managed `byte[]`. Dispose it, and do not use its spans afterwards.
- **Avro is managed** (Seseragi.Files, since 1.3.0): `ReadAvro(..., parallel: true)` (F# `?paralleling`), `LazyFrame.ScanAvro` / `ReadAvro(path)` (a file, directory, glob or cloud URL read as one dataset: `glob`, `hivePartitioning`, `includePathColumn`, `rowIndexName`, `schema`, `cloudOptions`; blocks decoded side by side, filters applied as rows are decoded), `LazyFrame.SinkAvro`, codecs incl. `AvroCompression.Zstandard`. Avro maps read as `List(Struct{key, value})`, enums as `Categorical`, `duration` as `Struct{months, days, nanoseconds}`, decimals over 38 digits are refused, other unions as structs `member0..n` (Spark rules). Zoned datetimes keep their zone in the `kaminari.timezone` schema attribute.
  - `Scan*` / `Read*` over bytes: `byte[]` and `ReadOnlySpan<byte>` are copied, `ReadOnlyMemory<byte>` is read in place and pinned until the engine drops it (free unmanaged memory only after `MemoryManager.Unpin`).
  - Every `Write*Async` / `Sink*Async` has a `PipeWriter` overload that streams with backpressure. It flushes the writer but never completes it, so complete it yourself.
  - See [references/interop.md](./references/interop.md#9-off-heap-writes-nativememory-and-pipewriter).
- **Polars.NET Exclusive: SQL MERGE / Upsert**:
  - Full ANSI SQL `MERGE` semantics natively integrated into query planning (exclusive to Polars.NET, not in Python).
  - C# Fluent: `targetDf.Merge(sourceDf, "Id").WhenMatchedUpdate(...).Execute()`.
  - C# Strongly-Typed LINQ: `targetQuery.Merge(sourceQuery, t => t.Id, s => s.Id).WhenMatched((t, s) => ...).ToDataFrame()`.
  - F# Pipeline Functions: `target.Merge(source, pl.col "id") |> Merge.whenMatchedUpdateAll |> Merge.executeEager`.
  - Rows inserted/updated/deleted (`MergeCounts`): frame merges `ToDataFrame(out MergeCounts counts)` / `ToList(out ..)` / `Execute(out ..)`, F# `Merge.executeEagerCounted` (a pair); Delta and Iceberg merges return them from `Execute()` / `ExecuteAsync()`.

---

## 3. Detailed Reference Files
Load these on demand depending on your task:
- **Ecosystem Interoperability (Native Runtimes, Spans, Arrow, ADBC, ADO.NET, ML.NET DataView, Tensors, NativeMemory, PipeWriter)**: [references/interop.md](./references/interop.md)
- **C# DSL, Indexers, IO, Arrow, and UDFs**: [references/csharp-idioms.md](./references/csharp-idioms.md)
- **F# Modules, Operators, and Hybrid OOP/FP Patterns**: [references/fsharp-idioms.md](./references/fsharp-idioms.md)
- **LINQ Provider & F# Query CE Deep Dive (UDF rules, mapped BCL table, semantics, settings, optimizer)**: [references/linq-and-query-ce.md](./references/linq-and-query-ce.md)
- **Normative LINQ semantics**: `kernel/Samidare/IR/SEMANTICS.md`
- **Full Generated API Markdown Reference**:
  - C# API Pages: `docs/api/csharp_generated/` (index in [toc.yml](../../docs/api/csharp_generated/toc.yml))
  - F# API Pages: `docs/api/fsharp_generated/` (index in [toc.yml](../../docs/api/fsharp_generated/toc.yml))

