# Kaminari

The facade of the managed engine: LINQ and SQL queries compiled by the query compiler (`Samidare`) and run by the engine
(`Inazuma`), in .NET alone. In development: not packed, used by tests alone.

```csharp
using Kaminari.Linq;

Order[] orders = [new(1, "north", 12.50m, true), new(2, "south", 7.25m, false), new(3, "north", 3.00m, true)];

List<Total> totals = orders.AsQuery()
    .Where(o => o.Paid)
    .GroupBy(o => o.Region)
    .Select(g => new Total(g.Key, g.Sum(o => o.Amount)))
    .ToList();

record Order(int Id, string Region, decimal Amount, bool Paid);
record Total(string Region, decimal Amount);
```

Over files, of which a query reads the columns and rows it needs:

```csharp
using Kaminari;

List<Total> totals = Query.ScanParquet<Sale>("sales/**/*.parquet")
    .Where(s => s.Paid && s.Day >= new DateOnly(2024, 1, 1))
    .GroupBy(s => s.Region)
    .Select(g => new Total(g.Key, g.Sum(s => s.Amount)))
    .ToList();

record Sale(string Region, decimal Amount, DateOnly Day, bool Paid);
record Total(string Region, decimal Amount);
```

Rows go from a query to files without an object made of one:

```csharp
using Kaminari;
using Kaminari.Linq;

long written = Query.ScanCsv<Sale>("incoming/*.csv").Where(s => s.Paid).OrderBy(s => s.Day).WriteParquet("sales.parquet");

record Sale(string Region, decimal Amount, DateOnly Day, bool Paid);
```

In SQL, over a catalog of files, rows in memory and other queries, and on in LINQ where that is handier:

```csharp
using Kaminari;
using Kaminari.Sql;

SqlCatalog catalog = new();
catalog.Add("sales", Query.ScanParquet("sales/**/*.parquet"));
catalog.Add("shops", Query.ScanRows(shops));

Query totals = catalog.Query("""
    SELECT s.city, sum(amount) AS total FROM sales JOIN shops s ON s.id = shop_id
    WHERE day >= @from GROUP BY s.city ORDER BY total DESC
    """, ("from", new DateOnly(2024, 1, 1)));

List<CityTotal> rows = totals.ToList<CityTotal>();
List<string> large = totals.As<CityTotal>().Where(t => t.Total > 1000).Select(t => t.City).ToList();

record CityTotal(string City, decimal Total);
```

Rows kept in memory, to look at, to query again and to hand on:

```csharp
using Kaminari;
using Kaminari.Linq;
using Kaminari.Sql;

using DataFrame<Sale> paid = Query.ScanParquet<Sale>("sales/**/*.parquet").Where(s => s.Paid).ToDataFrame();

paid.Show();                                              // the first and the last rows, as a table
paid.Summarize().Show();                                  // nulls, distinct values, least, greatest and mean of each column
paid.Select(s => s.Region).ValueCounts().Show();          // how often each region comes
paid.Sql("SELECT Region, sum(Amount) FROM self GROUP BY Region").Show();

record Sale(string Region, decimal Amount, DateOnly Day, bool Paid);
```

## Namespaces

| Namespace | What it is for |
|---|---|
| `Kaminari` | What a query is: `Query` and `Query<T>`, and the ways in: `Query.ScanParquet(path)` and its like over files, `Query.ScanRows(rows)` over rows in memory; and rows kept, `DataFrame` and `DataFrame<T>`. LINQ's own steps (`System.Linq`) need no more |
| `Kaminari.Linq` | `rows.AsQuery()`, the same as `Query.ScanRows(rows)`, the joins by the nearest row (`AsOfJoin`, `AsOfLeftJoin`) the awaited forms (`ToListAsync`, ...) and those that write files (`WriteParquet`, ...): extensions of any `IEnumerable<T>` and `IQueryable<T>`, seen only where they are asked for |
| `Kaminari.Linq.Windows` | Window functions on values (`e.Amount.Sum().Over(e.Shop)`) and `Window`. Apart, as they are extensions of every number and text: a file that does not open it is offered none of them |
| `Kaminari.Sql` | `SqlCatalog`: SQL over tables by name |

## Rules

* **A query runs in the engine as a whole, or not at all.** What the engine cannot run is refused with a
  `NotSupportedException` that names every part and the way out, before a row is read. There is no other engine behind
  it, and no step of a query is ever run over the rows in memory unasked: not a filter or a projection the compiler
  cannot write for the engine. Whoever wants a step run in memory ends the query before it with `AsEnumerable()`.
* **Methods of your own** are called by the engine, on the rows as it goes through them: `q.Where(s => s.Paid).Select(s => new { s.Id, Band = Planning.Band(s.Need) })`, in a filter, a key or an aggregate too. What
  it is given of a row is one value each: a number, `bool`, `string`, `char`, `decimal`, a date or time, `Guid`, an enum, or one of them or null. So is its result, or it is an object of such values (a record, a class, a struct), or several of either (below). Of a group it is given the values worked out: `Rate(g.Key, g.Sum(s => s.Need))`,
  or a value of all its rows at once (below).
  * What is the same for every row may be of any type: an argument (`Rate(table, s.Need)`), or the object it is called on (`tariff.Of(s.Weight)`). A method of the row itself (`s.Total()`), and one given rows or a record of a row, is refused with the reason: write a
    static one, and pass it the columns it reads.
  * A parameter of several values (`T[]`, `List<T>`, `IEnumerable<T>`, `IReadOnlyList<T>`, and the other interfaces an array has) is given those of a group, `Planning.AtRank(g.Select(s => s.Need).ToArray(), 0.9)`, of the matches of a `join .. into`, or of a column of lists, `Score(s.Tags)`: in the
    rows' order, or that of an `OrderBy` before the `Select`. The method is called once for each group, on groups side by side; the array is the call's own, to sort or to keep. A group's values are held in memory for that. Of values without room for a null one that is null leaves the call out, and it gives null.
    The values may be objects too, made in the `Select`: `Planning.Unmet(g.Select(s => new Want(s.Step, s.Need)).ToArray(), stock)`.
  * One that gives several values or objects (an array, a `List<T>`, an `IEnumerable<T>` it may `yield`) makes rows of them in a `SelectMany`: `from s in sales group s by s.Item into g from u in Planning.Unmet(g.Select(..).ToArray(), 40) select new { g.Key, u.Step, u.Quantity }`. A sequence is read to its end where the method is called, whatever
    of it is taken; null for one is a failure.
  * A delegate in a variable, a field or a property is called the same way (`Func<double, double> rate; q.Select(s => rate(s.Need))`), also one of a type of your own, and one or a method's name given to a step over a list (`s.Tags.Count(isOurs)`). It is the one held when the query runs. Which
    delegate it is may not differ from row to row.
  * So are methods of .NET's own that the engine has no operator for (`string.Compare(s.Name, "m")`), at the price of a call for each row; the plan shows both as `UDF:Compare(...)`. On a text that is null such a method is not called, and gives null.
  * It is called once for each row that is reached: not on rows a filter before it left out, nor in a branch of `&&`, `||`, `??` or `?:` that is not taken, nor where nothing reads what it gives. (Rows are gone through some thousands at a time: where a filter comes before a `First` or a `Take`, it is also called for rows behind the last one
    taken.) **Several threads call it at the same time**, on one object too: one that changes its own fields must be made for that.
  * Where a parameter without room for a null would be given one (the missing side of an outer join), it is not called and gives null.
  * What it throws is the query's failure, as it is.
  * It runs under the `CultureInfo.CurrentCulture` of whoever runs the query. Values of an `AsyncLocal<T>` do not reach it: hand them over as arguments.
  * For methods, and types of delegates, the project's code can name (`internal` or `public`, their type too) the source generator writes the call into the engine's loop. Any other, and one in a query written in F#, is called through a delegate: some nanoseconds more a row, at
    most eight parameters, and refused under Native AOT.
* **The rows are not held.** `Query.ScanRows(rows)` and `AsQuery()` enumerate nothing. Each run enumerates the rows once for each time the query
  reads them (twice where it joins them with themselves, perhaps at the same time), on the engine's threads, a batch of
  rows as the engine asks for one; the enumerator is disposed when the run ends, also where it ends early. What the
  enumeration throws is the run's failure, as it is. The rows of an array or a `List<T>` are read by several threads at
  once: the getters of a row type are to be free of effects, as they are only called for the members a query needs. A list
  changed during a run fails it, as its enumerator would. The same of a collection a query joins or concatenates, and of a
  queryable of another provider (`list.AsQueryable()`), which is an enumerable here. A collection whose values the plan
  holds (`ids.Contains(x.Id)`), or one read inside a lambda, is read when the query is compiled.
* **More rows than memory holds**: a sort, a grouping (`GROUPING SETS` too), a join, a window and a count of distinct values write what has no room to temporary files, and give the same rows. They begin to once the process holds seven tenths of the memory it may use;
  `QuerySettings.MemoryLimit = 4L << 30` says another limit, `QuerySettings.TemporaryDirectory` where the files go (`/var/tmp`, on Windows the user's directory for temporary files). The files are gone with the query. What cannot be written (the values of one group
  that a median or a list keeps, the rows of one single key in an as-of join) is held all the same, and fails by name before it takes all the memory there is. Rows of a result made objects are the caller's to hold: read them with `foreach`, or write them to a file.
* **Files**: `Query.ScanParquet<T>`, `ScanCsv<T>`, `ScanJson<T>`, `ScanIpc<T>`, `ScanOrc<T>` and `ScanAvro<T>` (each with an `Async` form) take a file, a
  directory or a glob, and the options of the format's dataset (`Seseragi.Files`). A member of `T` is the column of its name, in any case, or of the name its
  `[JsonPropertyName]` gives, or the one column that is either but for underscores (`sale_id` for `SaleId`); columns without a member are not read. No files, a member without a column, or a column whose values its member
  cannot hold (`double` for an `int`) fails the `Scan` call; a number that widens (`int` for a `long`, a `decimal` or a `double`) is widened, a whole number is read into a narrower member (`long` into an
  `int`: one beyond its range fails the query that reads it), and the query computes in the members' types. Of CSV and JSON the values are read as the members' types, none guessed, and one that is not of its type fails the query; a JSON record may lack a field, which is
  null. Times are in microseconds, those of a time zone in UTC for a `DateTime`. The keys of `key=value` directories are columns too. The list of files is that of the call; nothing is held
  open, and there is nothing to dispose. An order a Parquet file declares of its rows is trusted. Of any format, and of rows in memory, the caller may say the order they are
  stored in, as the query that would sort them so (`Query.ScanCsv<Entry>("logs/*.csv", sortedBy: rows => rows.OrderBy(r => r.Time))`): a query then sorts no more by it, reads the last rows from the end where the format
  has one, and groups and joins by it as the rows come. It is believed without a look: where the rows do not come so, results are wrong. Rows in memory and files, of any formats, go together in one query.
  * **Delta tables**: `Query.ScanDelta<T>("lake/sales")` reads the table in a directory of this machine, in SQL `delta_scan('lake/sales')`. Each run reads the newest version there is then, and the log again only where there is a newer one; `new() { Version = 12 }` and
    `new() { AsOf = time }` (`version := 12`, `as_of := '2026-12-31 18:00:00+09:00'`) name one. Files that the log rules out by a filter on a partition column, or by their statistics, are not opened. Deletion vectors, mapped columns (renamed or dropped), widened types and columns added
    since are read as they are meant; a table with a `VARIANT` column, and one in an object store, is refused for now.
  * **Excel**: `Query.ScanExcel<T>("book.xlsx")` reads one sheet of one workbook (`.xlsx`, `.xlsb`, `.xls`, `.ods`), no directory and no glob: the first one, or that of `new() { SheetName = "Sales" }`, or a table of it (`TableName`). `SkipRows = 4` passes over a title above a header in row 5. The values are read as the members'
    types, as those of CSV are, and a cell that is none fails the query by its name (`Cell B7`), or is a null with `IgnoreErrors`. A row is one where any column has a value. Each run reads the sheet from its start: a filter saves nothing, a `Take` ends the read early.
* **Text of full and half width, letters with marks**: `s.Normalize(NormalizationForm.FormKC)` and `s.IsNormalized()` are .NET's own, in SQL `NORMALIZE(s, NFKC)` and
  `s IS [NOT] [NFC | NFD | NFKC | NFKD] NORMALIZED` (NFC where none is named): `ＡＢＣ` and `ABC`, `ｶﾞ` and `ガ` are one key once both are in NFKC. .NET normalizes by ICU: in a program
  without it (`InvariantGlobalization`) such a query is refused.
* **Files written**: `WriteParquet`, `WriteCsv`, `WriteJson`, `WriteIpc`, `WriteAvro` and `WriteExcel` end a query, LINQ's or SQL's, and run it there and then; each takes a path or a stream and the writer's options of
  `Seseragi.Files`, has an `Async` form, and gives how many rows it wrote. What the format has no place for (a list in CSV) and what the engine cannot run is refused before a row is read.
  * **A file is there whole or not at all**: it is written beside its place and renamed into it, so a query may read `a.parquet` and be written to it, and a run that fails or is cancelled leaves what was there. A stream stays open, and holds a part where the run fails.
  * The columns are the members of the rows in their order, by their names or those `[JsonPropertyName]` gives, so that the `Scan` of the same type reads them again; rows of one value each have one column, named as the one they come from, else `value`. A `Guid` is a UUID, or text in CSV,
    JSON and Excel (inside a list or a record of the other formats the 16 bytes .NET keeps); an enum is the names of its members; a row that is null is one of nulls.
  * **A Parquet file says the order of its rows** where the query has one by columns (`OrderBy`, `ORDER BY`, or that of what it reads), for the whole file: a query over it, or over files that follow each other, sorts them no more. The options' `SortingColumns` say another.
  * `WriteParquetDataset` and its like (not Excel) write files under a directory or into a store: `WriteParquetDataset("sales", dataset: new() { PartitionBy = ["Region"], MaxRowsPerFile = 1_000_000 })`. Files there already fail the write unless `ExistingData` says to
    add to them or to replace them. The result lists the files.
* **Files written in SQL**: `catalog.Execute("COPY sales TO 'sales.parquet'")`, or a query's rows, `COPY (SELECT ...) TO 'out.csv' (HEADER, DELIMITER ';', ENCODING 'shift_jis')`; it gives the rows written, and has an
  `ExecuteAsync`. A path and an option may be a value: `catalog.Execute($"COPY sales TO {path}")`. A text given to `Query` never writes.
  * The format is the path's extension, or `FORMAT`: `PARQUET`, `CSV`, `JSON`, `ARROW`, `AVRO`, `XLSX`. The options have DuckDB's names. `COMPRESSION` and `COMPRESSION_LEVEL` of all but Excel; Parquet: `ROW_GROUP_SIZE`; CSV: `HEADER`,
    `DELIMITER`, `QUOTE`, `NULLSTR`, `DATEFORMAT`, `TIMESTAMPFORMAT`, `ENCODING`; JSON: `ARRAY`; Excel: `HEADER`, `SHEET`. One the format does not have is an error that names those it has.
  * `PARTITION_BY (year, month)` writes files under the path as a directory; files there already fail it unless `APPEND` is said, which adds to them, or `OVERWRITE`, which deletes every file under the path once the new ones are written. `WRITE_PARTITION_COLUMNS` keeps those columns in the files too.
  * `COPY (FROM 'a.csv') TO 'a.parquet'` turns one format into another, where a text may name the files it reads (below).
  * Not there: `COPY ... FROM`, for a catalog has no tables that hold rows (a file is a table by `catalog.Add("sales", Query.ScanCsv(path))`), and stores (`WriteParquetDataset` has a `Store`).
* **Window functions in LINQ** (`using Kaminari.Linq.Windows`): a function of a value over other rows, and `Over`, which says over which: `(e.Amount - e.Amount.Average()).Over(e.Shop)`, several keys as `.Over(new { e.Shop, e.Year })`.
  * `Window.PartitionBy(e.Shop).OrderBy(e.Day).ThenBy(e.Id)`, or `Window.OrderBy(e.Day)` over all rows, is a window with an order. It is a value: written in `Over`, or named by a `let` (`let w = Window.PartitionBy(...)`) and used by several columns.
  * On a value: `Sum`, `Average`, `Min`, `Max`, `Median`, `StdDev`, `Variance`, `FirstValue`, `LastValue`, `Lag(n)` and `Lead(n)` (null where there is no such row, or `Lag(n, otherwise)`). Without one: `Window.RowNumber()`, `Rank()`, `DenseRank()`, `PercentRank()`,
    `CumeDist()`, `NTile(n)`, `Count()` and `Count(value)`. They may stand in a `where` as well: `where Window.RowNumber().Over(w) <= 3`.
  * Of a window with an order an aggregate reads the rows up to the row and those tied with it, as in SQL: `e.Amount.Sum().Over(w)` is a running total. `w.Rows(-6, 0)`, `w.Groups(-1, 0)` and `w.Range(TimeSpan.FromDays(-6), TimeSpan.Zero)` say others: negative is before the row, `null` to the
    partition's end.
  * Without `Over` a function reads all rows: `e.Amount / e.Amount.Sum()`. One with nothing to compute in front of it (`e.Amount.Over(e.Shop)`), and a rank without an order, are refused.
* **SQL**: `SqlCatalog` names the tables: files without a row type (`Query.ScanParquet(path)`), LINQ queries and SQL queries, those with steps as views. Names are found in any
  case, those of columns at last but for underscores too (`shop_id` for the member `ShopId`; not quoted ones), and a table's name is taken once. `catalog.Query(text)` reads the text, resolves its names and types over the tables there are then, and tells what is wrong with it at its place (`SqlException`); what
  the engine cannot run is refused as the rows or the `Schema` are asked for. A view and the query that reads it are planned as one; the order of its rows counts for its own limit alone.
  A `TimeOnly` is a `TIME`, a `Guid` a `UUID`, inside lists, records and dictionaries too, and so are 16 fixed bytes of a file.
  A `DateTimeOffset`, and an instant of a file, is a `TIMESTAMPTZ`. Its days, hours and text are those of the catalog's time zone, `new SqlCatalog { TimeZone = "Asia/Tokyo" }`: UTC unless said, **never the machine's**; a `TIMESTAMP` beside one is what
  those clocks show. `ts AT TIME ZONE 'America/New_York'` reads one in another zone, or makes one of a `TIMESTAMP`. A day or a week written out moves what they show (`ts + INTERVAL '1 day'`: noon stays noon where the clocks change), `INTERVAL '24 hours'`, a `TimeSpan` and the time between two instants pass.
  `now()` and `current_date` are of the run, not of when the query was made.
  A list `b` that holds `a` is asked for as `a <@ b`, with the space: `x <@low` is less than a parameter.
  A product of decimals has the places of both, by Spark's rule: where that and the whole digits are more than 38 digits, places are cut, down to 6, and the value is rounded without a word. Declared columns seldom come near
  (`DECIMAL(10, 2) * INTEGER` is a `DECIMAL(21, 2)`); a `decimal` of rows in memory is a `DECIMAL(38, 18)`, and times an `INTEGER` a `DECIMAL(38, 7)`. Where more places count, narrow it first: `CAST(price AS DECIMAL(18, 10)) * quantity`.
  (LINQ keeps 18 places, and fails where the whole digits then have no room.)
  `7 / 2` and `7 // 2` of integers are both 3, truncated toward zero, and NULL by 0; `//` takes nothing but integers (`trunc(x / y)` is for the others).
  Shorter ways to write a query, as DuckDB has them: `FROM t` alone, or before `SELECT`; `TABLE t`; `SELECT * EXCLUDE (a) REPLACE (b + 1 AS b) RENAME (c AS d)`; `UNION [ALL] BY NAME`, where a side without a column has NULLs in it;
  `count(*) FILTER (paid)`; `1_000_000`, `0xFF`. `FETCH FIRST 3 ROWS WITH TIES` gives the rows tied with the third too. `x = ANY (list)` is `x IN` its values, and `> ALL (list)` compares with each; of a list that is NULL either is NULL.
  A window's frame may leave out rows: `sum(x) OVER (ORDER BY day ROWS BETWEEN 3 PRECEDING AND 3 FOLLOWING EXCLUDE CURRENT ROW)`, `EXCLUDE GROUP` (the row and those tied with it) and `EXCLUDE TIES`.
* **Functions of your own in SQL**: `catalog.AddFunction("band", Planning.Band)`, `catalog.AddFunction("rate", (double need) => need * factor)`, then `SELECT band(need), count(*) FROM sales GROUP BY band(need)`: anywhere an expression may stand. `RemoveFunction` takes one away;
  a query keeps those it was made with.
  * A method's name, a lambda with its parameters' types or a delegate, of the types the methods of LINQ queries take and give; an enum is the names of its members in SQL. Of overloads the one meant is said by a cast: `(Func<double, string>)Planning.Band`.
  * A name is found in any case and belongs to one function, whatever its parameters. One that SQL has itself (`upper`, `sum`, `range`) is refused, not hidden.
  * An argument is of the parameter's type, or of one SQL widens to it without loss: an `INTEGER` or a `DECIMAL` for a `double`, a `DATE` for a `DateTime`, `'2024-01-31'` written out for a `DateOnly`. Any other needs a `CAST`, which the error at its place says.
  * Nulls, threads, the culture and what it throws are as for methods in LINQ. **It is taken to give the same for the same values**: two calls alike in a query may be one.
  * The source generator writes the call into the engine's loop, also under Native AOT, where the project's code can name the method and its types; of a lambda, a local function or a method of an object it writes the call of the delegate. In F# a function is given as a `Func`, `Func<float, string>(band)`, and called through it.
  * **A whole group's values** are a list, for a parameter of several (`double[]`, `List<T>`, an interface an array has): `at_rank(list(need ORDER BY step), 0.9)`, for each group of a `GROUP BY` or, with `OVER (PARTITION BY ..)`, each row. A column of lists and `[1, 2, 3]` are given alike.
    A `list(..)` of no rows is NULL, as SQL has it, and the function is given null: `coalesce(list(x), [])` is a list of none.
  * **Objects** are structs: for a parameter `Want[]`, `list({'step': step, 'need': need})`, whose fields go to the members of their names, in any case and order; more than it has are left out. The rows of a table are such objects by its name alone, `list(w ORDER BY step)` of `FROM wants w`, of which only the members' columns are held; the missing side of an outer join is one of NULLs. One given back is a struct too, `halves(id).a`, and several of them, or several values, a list, `unnest(upto(id))`.
  * **In `FROM`** a function that gives several is a table, for each row before it: `FROM (SELECT item, list(w ORDER BY step) AS wants FROM wants w GROUP BY item) s, unmet(s.wants, 40) u`, whose columns are the members of its objects, or one of its own name. `LEFT JOIN unmet(..) u ON TRUE`
    keeps the rows it gives none for, `WITH ORDINALITY` numbers what it gives, and `FROM calendar(2026)` stands alone.
* **From row to row with a state** (`using Kaminari.Linq.Windows`), for a value that hangs on the one before, which no frame can say: `Window.Scan(s.Position, Planning.Order, s.Need, s.Lot).Over(w)` calls
  `static double Order(ref double position, double need, double lot)` on the rows of each partition in the window's order. The first argument is the state its first row is given, read of that row; the method gives the row's value and leaves the state for the next row.
  * As a lambda, from a state to the next one, which is the row's value too: `Window.Scan(s.Demand, level => level + 0.2 * (s.Demand - level)).Over(w)`. It reads the row as the query does.
  * In SQL the same method, added by `AddFunction`, is called with its state first: `plan_order(position, need, lot) OVER (PARTITION BY item ORDER BY week)`. It needs the `ORDER BY`.
  * A state is a single value or a struct of those (a `record struct`): no object, which partitions gone through side by side would share. Several values for a row are an object or a struct: `.Over(w).Left`.
  * A partition is gone through by one thread, several side by side, so the method is static or bears being called by several threads. It runs for every row of the window, whatever a filter behind it leaves. A null for a parameter without room for one: no call, null, and the state stays; a null for the first
    state gives null to the partition.
  * C# asks for the parameters' types as they are: `(double)s.Pieces` for an `int` given to a `double`.
  * Under Native AOT code is generated for methods and delegates of a named type; a lambda needs code made at run time, and is refused there with that reason.
* **Folds by a function of your own**: `g.Aggregate(seed, (state, x) => ...)` over a group, a list of the row's (`x.Tags.Aggregate(..)`) or what `Where`, `OrderBy`, `Take` leave of either, with `Aggregate(f)` and `Aggregate(seed, f, result)`;
  `rows.AggregateBy(x => x.Item, seed, f)`, whose pairs are elements like any other; and `rows.Aggregate(seed, f)` at the end of a query.
  * The step is an expression of the query's: it says what the state becomes, `(left, x) => left < x.Need ? left + x.Lot : left - x.Need`, and is computed as any other expression is, a division of integers by 0 is null. It runs under Native AOT as it stands, lambda or not. A method of yours in it, or in its place, is called as elsewhere.
  * A state is a value, a list, or an object of values made anew by each step: `(a, x) => new { Sum = a.Sum + x.Price, N = a.N + 1 }`, a record, a tuple. One changed in place (`all.Add(x)`) is refused. A `decimal` in it has the places a `decimal` of a method's has, whatever the columns have.
  * The rows are gone through in the order they have: say it (`OrderBy` before the grouping) where it counts.
  * Many groups or lists go side by side, which is what it is fast at. A single long one, and so all rows, goes an item at a time: `AsEnumerable().Aggregate(..)` is quicker there. A fold that is a `Sum`, `Min`, `Max` or `Count` is better written so.
  * In SQL: `list_reduce(list(need ORDER BY week), (left, x) -> greatest(left - x, 0), 40)`, also `(left, x, i) -> ...` with the item's number, and `reduce`. Without a first state it begins with the first item, and a list without items fails the query; of NULL it is NULL.
    The state has the type that the first one and what is made of it meet in.
* **Functions made in SQL**: `catalog.Execute("CREATE FUNCTION band(x DOUBLE) RETURNS VARCHAR RETURN CASE WHEN x > 10 THEN 'high' ELSE 'low' END")`, then `band(need)` anywhere an expression may stand, as one of `AddFunction`, whose names these share.
  `CREATE OR REPLACE FUNCTION` puts it in the place of another, `DROP FUNCTION [IF EXISTS] band` takes one away. It lives as long as the catalog and is kept nowhere: a program that wants the same ones runs their statements first.
  * With types an argument is taken as `AddFunction` takes it, a `DECIMAL` rounded to the digits said, and the body is checked as the function is made; `RETURNS` may be left out. Without (`CREATE FUNCTION twice(x) AS x * 2`, or `MACRO`, as DuckDB writes it) it takes any
    value its body has a meaning for, and one it has none for is told at the call.
  * The body is an expression of the parameters alone, and of values given beside the text (`x * @rate`), which it keeps: no columns, subqueries, aggregates or window functions, which are arguments: `band(sum(x))`. It may call other functions, those there are as it is made, and not itself.
  * An argument is a value, worked out once however often the body reads it: `CREATE FUNCTION gap(x) AS x - x` of `random()` is 0.
* **Tables made in SQL**: `CREATE TABLE t (id INTEGER NOT NULL, qty INTEGER DEFAULT 0)` or `CREATE TABLE t AS SELECT ...`, then `INSERT INTO` (`VALUES`, a query, `BY NAME`), `UPDATE`, `DELETE FROM`, `MERGE INTO`, `TRUNCATE` and
  `ALTER TABLE`, each run by `catalog.Execute(sql)`, which gives how many rows were changed. They are held in memory and go with the catalog, which is disposable for them.
  * A statement is done whole or not at all. A `Query` is a statement, no rows: one made before reads what there is each time it runs, through LINQ and as a table of another catalog too. Rows that are to stay are a frame: `query.ToDataFrame()`. What the program added (`catalog.Add`) is only read: no text changes it or takes it away.
  * A value is cast to its column as `CAST` does; one that does not fit fails the statement, naming the column. `SET` and its conditions read the row as it was: `SET a = b, b = a` swaps.
  * `MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *` goes by the names of the columns, and a row of `t` that meets several of `s` fails where it would be updated, as in Spark (DuckDB goes by
    places, and takes any of them).
  * There are no keys, transactions of several statements, `RETURNING` and `UPDATE ... FROM`: the error says what to write instead.
* **Texts of several statements**: `catalog.ExecuteAll(File.ReadAllText("schema.sql"))` runs them all; `foreach (SqlStatement s in catalog.Statements(text, ("day", day)))` has them one by one, each to read (`s.GivesRows`, `s.Query()`) or to
  run (`s.Execute()`), with its `Text` and `Line`. The whole text is read before anything is run, and places in errors are those of the whole text. The tables are looked up as each is run, so a statement finds what those before it made.
  The first that fails ends `ExecuteAll`, and what ran before it stays; a text with a `SELECT` in it, whose rows nobody would read, is refused before it begins. F# writes values as parameters (`@day`): an interpolated text there puts them into the SQL.
* **What there is, in SQL**: `SHOW TABLES` (`name`, and `kind`: `TABLE` made by SQL, `VIEW`, or `ADDED` by the program and only read), and `DESCRIBE t`, `DESCRIBE SELECT ...`, `DESCRIBE 'a.parquet'` (`column_name`, `column_type`, `null`, `default`, `comment`).
  They give rows, as a query does: `catalog.Query("SHOW TABLES").Show()`.
* **How a query is run**: `query.Explain()`, in LINQ as of SQL, or `EXPLAIN SELECT ...`, a line of it in each row. Nothing is run. It has the joins in their order, and of each table which columns are read and by which filter its files are.

  ```
  Limit 5
  └── Sort by total DESC
      └── Group by city: total = sum(amount)
          └── Inner join on id = shop_id
              ├── Scan shops (memory, 50 rows): id, city
              └── Scan sales (Parquet, 1000000 rows): shop_id, amount
                    filtered as it is read: day >= DATE '2026-06-01'
  ```

  * `EXPLAIN` before `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `COPY` and `CREATE TABLE ... AS` shows how their rows are worked out, and changes nothing. (`MERGE` reads its source once, before the plan shown, which has it where it is used; `UPDATE ... WHERE` has two plans, the second run first: it finds the rows, and the first then writes again only the parts of the table that have one.) There is no `EXPLAIN ANALYZE`.
  * `Count()`, `Sum(..)` and the like run where they are written: explain the query before them.
  * Columns of one name that are read side by side are told apart by their tables (`shops.id`), or by a number where those do not do it: `city#1`, `city#2`, first given on a line `Names: city#1 = city`.
  * It is for people to read; another version may write it otherwise.
* **Views in SQL**: `CREATE VIEW v AS SELECT ...` keeps the text of a query, read anew each time: rows inserted later are seen, and files it names are listed again. A table it reads may be altered or dropped: the view then
  says so when it is read, and works again once there is such a table. `catalog.Add("v", catalog.Query(..))` reads its tables anew each time, too.
* **A query over files** is a statement as well: each run lists them again, and reads those there are then, as they are then. Files that are the same by their size and the time they were written (or the store's tag) are not opened for
  their columns and statistics again. Of a directory of very many files, or in a store far away, the listing is felt: `ToDataFrame()` keeps rows that are queried again and again.
* **Catalogs in a catalog**: `catalog.Add("lake", Lakehouse.Delta("/data/lake"))` names every Delta table of a directory: `FROM lake.sales` is the one in `sales`, `FROM lake.gold.sales` the one in `gold/sales`. Nothing is registered one by one, and no
  `AllowFileReads` is needed, as the program named the directory. `catalog.Add("other", otherCatalog)` does so with the tables and views of another `SqlCatalog`, which keep its functions, time zone and permissions. Tables of all of them go together in one query, planned as one.
  * Each run reads the newest version of each table, one version however often the table is named, and finds tables that were made since.
  * Columns are `sales.id` or `lake.sales.id`, all of them `lake.sales.*`, and those of `lake.gold.sales` `gold.sales.id` too; where a table `sales` of the catalog's own stands beside it, only the longer name is not ambiguous.
  * `SHOW TABLES` has such a one as a `CATALOG`, `SHOW TABLES FROM lake` lists its tables, `DESCRIBE lake.sales` tells their columns, `SHOW TBLPROPERTIES lake.sales` the properties of one (`key`, `value`), its constraints and the features it asks of readers and writers among them. What is in another `SqlCatalog` is changed by statements of its own alone.
  * **Versions of a Delta table**: `FROM lake.sales VERSION AS OF 3`, `FROM lake.sales TIMESTAMP AS OF '2026-12-31 18:00:00+09:00'` (the last one committed by then; without an offset the time is one in UTC), or of a parameter: `VERSION AS OF @v`. An alias comes behind it, and two versions of a table in one query are two tables.
    `DESCRIBE HISTORY lake.sales [LIMIT 10]` lists them, the newest first: `version`, `timestamp`, `operation`, `operationParameters` and `operationMetrics` (maps of texts), `readVersion`, `engineInfo` and what else the writer said, under Spark's names.
  * **Delta tables are made and written** where the program says so: `Lakehouse.Delta("/data/lake", canWrite: true)`. `CREATE TABLE lake.gold.daily (day DATE, total DECIMAL(18, 2) DEFAULT 0) PARTITIONED BY (day) TBLPROPERTIES ('key' = 'value')`, `CREATE TABLE ... AS SELECT`,
    `CREATE OR REPLACE TABLE` (a new version of the same table: the old ones stay readable), `INSERT INTO`, `UPDATE`, `DELETE`, `TRUNCATE`, `MERGE INTO` and `ALTER TABLE`. Each statement is one version, there whole or not at all; where another writer commits first, it runs again over what the table is then.
    A property Delta does not define (`delta.` and a name unknown to it) or a value it does not take is refused, by `CREATE TABLE` as by `ALTER TABLE`.
    `NOT NULL`, `CHECK` constraints, generated columns and defaults of the table are kept, whoever declared them. A `DEFAULT` is a constant, `current_date` or `current_timestamp`, which all engines read alike. Unsigned numbers are held one size up; `UBIGINT`, `UUID`, `TIME` and `INTERVAL`
    have no type there and are refused with the `CAST` to write.
    `UPDATE`, `DELETE` and `MERGE` write the files again that have a row they take, or mark the rows in deletion vectors where the table has those (`'delta.enableDeletionVectors' = 'true'`); a change data feed is written where it is on. A `DELETE` by partition columns alone opens no file. `MERGE` has the clauses and the rules it has for tables in memory. Rows are not added to a table with an identity column,
    nor changed in one that tracks its rows (`delta.enableRowTracking`).
    `ALTER TABLE` writes no file again: `ADD COLUMN` (null in the rows there are), `DROP COLUMN`, `RENAME COLUMN`, `ALTER COLUMN c TYPE` (wider alone), `DROP NOT NULL`, `SET DEFAULT`, `DROP DEFAULT`, `COMMENT 'text'`, `FIRST`, `AFTER b` (of `ADD COLUMN` too), `ADD CONSTRAINT small CHECK (n < 5)` (once every row holds to it; worked out as Spark does, for it is kept for all engines), `DROP CONSTRAINT small`, and `SET TBLPROPERTIES ('key' = 'value')`, `UNSET TBLPROPERTIES ('key')`. To drop or rename a column the table
    needs column mapping, and for a wider type type widening, with which older engines no longer read it: neither is turned on without being asked for, and the error gives the statement that does. `DROP TABLE lake.t` is refused, as it would delete the files of all who read them.
  * **Delta tables are kept** by the same permission. `OPTIMIZE lake.t` puts the small files of each partition together (up to `delta.targetFileSize`, 128 MB unless the table says otherwise) and writes those with deletion vectors without the deleted rows; `WHERE day = DATE '2027-01-01'` chooses partitions, by
    their columns alone. No row changes by it, and rows added meanwhile are no conflict. `RESTORE TABLE lake.t TO VERSION AS OF 3` (or `TIMESTAMP AS OF`) brings a version back, as a new one. `VACUUM lake.t` deletes for good the files that only versions older than `delta.deletedFileRetentionDuration` have
    (a week unless the table says otherwise), and those no version ever had; `RETAIN 720 HOURS` keeps more, and fewer hours than the table's are refused. `VACUUM lake.t DRY RUN` is a query, and gives their paths. `Execute` gives how many files were replaced or deleted.
    `OPTIMIZE lake.t ZORDER BY (shop, customer)` writes every file of the table, or of the partitions `WHERE` chooses, again, its rows laid along a Z-order curve: a filter on any of the columns then reads few of the files. It is for columns that are often filtered by and have many values, and
    each column more makes the others count for less. Strings, numbers, dates, times and booleans are taken, a column the table is partitioned by is not.
    A **clustered table** says itself by what its rows are to lie close to one another: `CREATE TABLE lake.t (...) CLUSTER BY (shop, customer.id)`, up to four columns or fields of records, in the place of partitions; `ALTER TABLE lake.t CLUSTER BY (day)` names others, `CLUSTER BY NONE` none.
    `OPTIMIZE lake.t` then lays out the rows that are new, and leaves those that are clustered; `OPTIMIZE lake.t FULL` takes in what was clustered by other columns before. `ZORDER BY` and `WHERE` are refused there. Tables that track their rows are not optimized yet.
* **Files named in SQL**: `SELECT * FROM 'sales/*.parquet'`, `FROM read_csv('sales.csv', delim := ';', types := {'code': 'VARCHAR'})`. **Off unless the program says `new SqlCatalog { AllowFileReads = true }`**: whoever writes the text
  then reads every file the program may read, and no text can switch it on. `COPY` reads by the same rule; that it writes is up to the program, which calls `Execute` for it.
  * The path is a file, a directory or a glob, in single quotes; its extension says the format (`.parquet`, `.csv`, `.tsv`, `.json`, `.jsonl`, `.arrow`, `.avro`, `.orc`, `.xlsx`, `.xlsb`, `.xls`, `.ods`). Without an alias the table goes by the file's name: `SELECT a.id FROM 'a.csv'`.
  * `read_parquet`, `read_csv`, `read_json`, `read_arrow`, `read_avro` and `read_orc` take a path, a list of them or a parameter (`read_parquet(@paths)`), and options by DuckDB's names, with `:=` or `=`. All: `filename` and `file_row_number` (true, or a name for
    the column), `hive_partitioning`, `union_by_name`. CSV: `header`, `delim`, `quote`, `nullstr`, `comment`, `skip`, `types`, `all_varchar`, `sample_size`, `decimal_separator`, `thousands`, `encoding`, `ignore_errors`; JSON: `format`, `types`, `sample_size`, `ignore_errors`.
  * Files that are no tables are read as they are: `glob('*.log')` gives their paths (`file`), `read_text` and `read_blob` a row for each (`filename`, `content`, `size`, `last_modified`), no row where there is none; a file is one value, of 2 GB at most.
    `read_json_objects` gives each JSON value of them as it is written (`json`): the items of an array, or one value behind another; `format` says which (`newline_delimited`, `array`, `unstructured`), beside `ignore_errors` and `filename`.
  * Unlike DuckDB a CSV file's separator and header are not guessed: a comma (a tab in `.tsv`) and a header unless said. `ignore_errors` makes a null of a value that does not fit, and keeps its row.
  * The files are listed and what tells their columns is read as the query is made, which `QueryAsync` waits for without a thread; their rows are read as it runs.
  * `read_xlsx('book.xlsx', sheet := 'Sales')` reads one sheet of one workbook, the first unless said: no glob, no list. Its options are `sheet`, `table` (a table of the workbook, by its name), `header`, `skip` (rows above the header: 4 where it is in row 5), `types`, `all_varchar`, `sample_size` and `ignore_errors`.
  * Not there: files of a store (`catalog.Add("sales", Query.ScanParquet(path, new() { Store = store }))`).
* **Joins by any condition**: `LEFT`, `RIGHT` and `FULL JOIN` too (`ON b.id = a.id AND b.day < a.day`, `ON a.x BETWEEN b.low AND b.high`). One without an equality compares every pair of rows.
* **The nearest row**: `trades t ASOF JOIN quotes q ON t.symbol = q.symbol AND t.time >= q.time` gives each trade the last quote before it, that one alone. `<=` looks ahead, `<` and `>` leave out an equal time;
  neither table has to be sorted. `USING (symbol, time)` is short for the same, the last column being the one to come nearest by.
  * `ASOF LEFT JOIN` keeps the trades without a quote, `RIGHT` and `FULL` the quotes no trade took, `SEMI` and `ANTI` are the trades with and without one.
  * A condition of one table alone in `ON` is asked before the nearest row is looked for (`AND q.price > 0`: the last quote that has a price), one in `WHERE` of the row found. Of several quotes at one time the last that comes is taken, or the first looking ahead.
  * In LINQ `trades.AsOfLeftJoin(quotes, (t, q) => t.Symbol == q.Symbol && t.Time >= q.Time, (t, q) => new { t.Id, Price = q == null ? (double?)null : q.Price })` and `AsOfJoin` (extensions of `Kaminari.Linq`): one condition, whose
    parts mean what they do in `ON`. Without the last function the rows are pairs. `t.Time - q.Time <= TimeSpan.FromMinutes(5)` in it says how far apart the two may lie at most (the later less the earlier; whole days as
    `t.Day.DayNumber - q.Day.DayNumber <= 5`), and so does a second bound, `t.Day >= r.Day && t.Day <= r.Day.AddDays(7)`. Anything else that reads both rows is refused where the join is written: it goes into a `Where` behind it.
* **Recursive queries**: `WITH RECURSIVE t(id, depth) AS (SELECT id, 0 FROM staff WHERE boss IS NULL UNION ALL SELECT s.id, depth + 1 FROM t JOIN staff s ON s.boss = t.id) SELECT * FROM t` starts from the rows
  of the first part and makes more of those found last, round after round, until a round finds none. `UNION` leaves out rows found before, so it ends also where they go round in a circle.
  * The name stands for the rows of the last round, and may stand anywhere in the step: twice, in a subquery, an outer join, a group, a window. There may be several first parts and several steps, all with the same `UNION`.
  * The rows are found as they are read: `SELECT ... FROM t LIMIT 10` ends a recursion that has no end. There is no most number of rounds, and one that is neither limited nor cancelled runs on while it holds little;
    **one that would hold more than half of the memory fails**, saying how far it got. A `WHERE` behind it filters what it finds, and is not taken into it.
  * What the step reads beside those rows (`staff`) is read once, and held while the recursion runs.
  * The columns have the types both parts meet in (`INTEGER` and `BIGINT`). A step that gives more places than the first part has is refused, not rounded: say the type in the first part, `CAST(0 AS DECIMAL(10, 2))`.
  * Refused: `ORDER BY` and `LIMIT` of the recursive query itself (they go where it is read), queries that read each other, and one that reads a row of the query around it.
* **SQL parameters** are values, never SQL, and constants to the plan, which skips files and row groups by them. By name, `catalog.Query("... WHERE day >= @day AND id IN @ids", ("day", day), ("ids", ids))`, or
  as an interpolated text, `catalog.Query($"... WHERE day >= {day} AND id IN {ids}")`; both ways go together in one text.
  Other libraries' texts run as they are: `$day` is `@day`, `$1` is the parameter named `"1"`, and the n-th `?` the one named `"n"` (`("1", day), ("2", ids)`); a text gives its values in one of these ways.
  **In F# the interpolated form is `catalog.QueryInterpolated($"...")`**: F# takes `$"..."` for a plain text where a method has a form for one, so `Query($"...")` there writes the values into the SQL.
  * A list is any sequence of numbers, texts, booleans, dates, times (`TimeOnly` is a `TIME`), lengths of time or Guids, copied as the query is made (a `byte[]` is no list, but one value: a `BLOB`). `IN @ids`, `IN (@ids)` and `IN (@ids, 5)` are its values, `PIVOT t ON month IN (@months)`
    makes a column of each; elsewhere it is a list of SQL's (`list_contains(@ids, id)`). A long one is read as a table, by itself: a million values take milliseconds. Of an empty list `IN` is false and `NOT IN` true;
    **a null in the list makes `NOT IN` give no row**, as SQL has it.
  * A hole where a table's or a column's name would stand, inside quotes, or alone in `ORDER BY` or `GROUP BY` is refused. `SELECT {name}` cannot be told: it is a column of that text.
  * The `$` makes the parameters, so it must be there where `Query` is called: **a text put together in a `string` first has its values in it as SQL**. So has `$"... {x}" + "..."`, one part of which has no `$`,
    and a text whose holes are all `const`; the analyzer `KSQ001` (in `Kaminari.Sazanami`) makes an error of the first of the two, the second is safe and puts a name kept in a `const` into the text.
* **JSON in SQL** is text. `j -> 'user'` takes a member or an item (`j -> 0`, `-1` the last) as JSON, `j ->> 'name'` as text, and a path goes further at once: `j ->> '$.user.tags[0]'`. A member that is not there is NULL, and
  so is a JSON `null` by `->>`. `json_extract` and `json_extract_string` are the same as functions, `JSON_VALUE`, `JSON_QUERY` and `JSON_EXISTS` the standard's; `json_type`, `json_array_length`, `json_keys` and `json_valid` tell what there is.
  * The arrows come before arithmetic, `||` and comparisons, and after `::`: `'x' || j ->> 'a'` needs no parentheses, a cast of the value does: `(j ->> 'amount')::DECIMAL(12, 2)`.
  * **A text that is no JSON fails the query** and is named. Where some may be none: `CASE WHEN json_valid(j) THEN j ->> 'a' END`.
  * What `->` gives is the part of the text as it stands, white space too. Of members of one name the last counts.
  * `$.items[*].sku` leads to every item and `$.*` to every member: the arrows then give a list, `unnest(j ->> '$.items[*].sku')` rows. `from_json(j, 'STRUCT(id INTEGER, tags VARCHAR[])')` reads a whole object, its type also as
    DuckDB writes it (`{"id": "INTEGER", "tags": ["VARCHAR"]}`): each value is `TRY_CAST` of its text, and what is not there or does not convert is NULL.
  * In `list_transform(l, x -> x ->> 'a')` the first arrow is that of the function.
* **Texts by a format**: `format('{:>10}: {:,.2f}', name, total)` as Python has it, `printf('%-10s %8.2f', name, total)` as C has it. The format is written in the text of the query, and what does not fit its values is told before
  a row is read. A `DECIMAL` is rounded by its digits.
* **Buckets of time**: `time_bucket(INTERVAL '15 minutes', ts)` is the start of the bucket `ts` lies in (`date_bin` is the same). Days, weeks and shorter ones count from Monday 2000-01-03, months, quarters and years from
  2000-01-01. A third argument moves them: an origin (`TIMESTAMP '2024-01-07 00:00:00'`; of months the first day of one) or an offset (`INTERVAL '6 hours'`). A date stays a `DATE` where all is whole days.
  * Buckets of a `TIMESTAMPTZ` are those **the catalog's clocks show**, as those of `date_trunc` are, not UTC's as in DuckDB and TimescaleDB: a day begins at midnight there (the same where the catalog's zone is UTC, as it is unless said). In an hour shown twice, buckets of up to an hour are there twice; a longer one is longer by that hour.
    `time_bucket(INTERVAL '1 day', tz, 'Asia/Tokyo')` takes the clocks of another zone.
* **SQL turns tables round** as DuckDB does: `UNPIVOT t ON jan, feb INTO NAME month VALUE amount` (or `FROM t UNPIVOT (amount FOR month IN (jan, feb AS 'February'))`) gives a row for each
  of the columns that is not NULL (`UNPIVOT INCLUDE NULLS (...)`: for each), and `PIVOT t ON month IN ('jan', 'feb') USING sum(amount) GROUP BY shop` (or
  `FROM t PIVOT (sum(amount) FOR month IN (...) GROUP BY shop)`) a column for each of the values. The values are listed: which columns a query has is known before a row is read. **Without GROUP BY every
  column that is not named in the PIVOT is a key**: one too many, and the rows of a group stay apart. Where there
  should be one row for each value, `single(x)` takes it, and fails, naming the group, where there are several; `any_value(x)` takes any of them without a word.
* **Queries without a row type** (`Query`): `As<T>()` gives the rows as objects, to go on in LINQ, planned as one with what they come from. The members find their columns as those of files do; a type that is one
  value takes the only column, a tuple all of them by their places. `ToList<T>()` is that, run; `ToDataReader()` gives the rows to whatever reads a database. Of CSV and JSON the types are
  then inferred from the first records, codes such as `0001` as text (`SchemaOverrides` says otherwise): `ScanCsv<T>` guesses none. The stored order is said as SQL says it (`sortedBy: "day, id DESC"`).
* **Columns** are the public readable properties of the row type, by `Sazanami/Data`'s rules (`ArrowRowBuilder<T>` in,
  `ArrowRowMapper<T>` out); a type that is a value (a number, a string) is one column named `value`.
* **Native AOT**: plans are made at run time there as elsewhere, so queries put together in pieces work. What must be compiled hangs on the types of the rows: a source generator
  (`QueryRowGenerator`, in `Kaminari.Sazanami`) finds every type a query of the project gives, anonymous types, tuples and records without a mark among them, and writes how it is read and written.
  Results of a type it cannot name (a private one) or does not see (that of a type parameter, in a method of the caller's) are read by reflection, the same rows but several times slower; the
  rows of a table (`Scan...<T>`, `AsQuery`) of such a type are refused, and groups by a value type it does not see fail, saying which code is missing. F# has no generators, and its queries go on by reflection.
  Publishing warns of none of our assemblies (`Kaminari.Aot.Tests` reads what it writes). Two warnings are not ours and can be ignored: `FSharp.Core` (IL2104, IL3053), and IL2026 for `Expression.New` at a query with an
  anonymous type (`Select(x => new { x.Id })`). The C# compiler writes that call, and .NET warns that the type's properties may be trimmed: the generator keeps them. It is not suppressed for you, as that would hide
  an IL2026 of your own code in the same method. `Kaminari` does no reflection of its own, and may not (`BannedSymbols.Kaminari.txt`): what only a type known at run time tells,
  or must be made of one, is asked of `Sazanami/Marshalling` (`QueryCall`, `ClrTypeHelper`, `GenericCode`).
* **Semantics** are the IR's (`kernel/Samidare/IR/SEMANTICS.md`): the rows LINQ to Objects gives of the same rows, in
  its order, is what the tests compare with. Where the IR says otherwise it holds: strings are ordered by their code
  points, not by a culture; a decimal has the 38 digits and 18 places of its column.
* **Terminals**: the rows (`ToList`, `ToArray`, `foreach`), as the type the query makes them, and one value (`Count`, `Any`,
  `First`, `Last`, `ElementAt`, `Sum`, `Average`, `Min`, `MaxBy`, `Contains`, `SequenceEqual`, ...), which the engine works out;
  one known early (`Any`, `First`) ends the enumeration there. What has no value fails as LINQ to Objects does.
  `SequenceEqual` compares the elements of both by their `Equals`, as they come. Elements asked for as a supertype of the rows (`Cast<object>()`, an interface) are the rows, read
  as the type they are.
* **Groups and chunks**: the elements of a query may be groups (`GroupBy(..).ToList()`): the engine gives each key with a
  list of its rows, which is handed on as an `IGrouping`. All the rows are then in memory, as with LINQ to Objects; whoever
  needs their number or a sum selects that in the query. Rows a result holds without a `ToList` (`os` of a `join .. into os`,
  `g.Select(x => x.Id)`) are such lists too. `Chunk(n)` as the last step puts each `n` rows in an array as they are read,
  no more than a chunk at a time; a step after it is refused, but one that takes chunks by their place (`Skip`, `Take`,
  `First`, `ElementAt`).
* **Frames**: a `DataFrame<T>` holds rows in memory, column by column, each read as a `T`; a `DataFrame` those whose columns are known when the program runs, as SQL gives them. `ToDataFrame()` makes one of a query,
  `DataFrame.From(rows)` of objects; `df.As<T>()`, `df.Column<decimal>("price")` and `AsUntyped()` lead from one to another, sharing the memory where the types are alike.
  * **A frame computes nothing itself**: what does is a query over it. `DataFrame<T>` is an `IQueryable<T>` (`df.Where(..)`), `df.Sql("SELECT .. FROM self")` works on both, `catalog.Add("sales", df)` makes it a table, `AsQuery()` a query.
    There are no operations by the names of columns. A column of a `DataFrame<Sale>` is `sales.Select(s => s.Amount)`; `Column<T>(name)` is for a `DataFrame`, whose columns no type names. `foreach`, `df[7]`, `df[^1]`, `ToList` and `ToArray` read the rows as they are; `Schema` tells the columns, `NullCount("city")` the nulls of one.
  * It never changes, and several threads may read it. Its memory is not the garbage collector's, which does not see how much it is: `Dispose` it. Frames made of one another share memory, freed with the last of them; a query that runs reads
    it to its end, one that begins later fails.
  * A `decimal` is held with 18 places, and read without the zeros that adds: `77.5m`. Of a column that declares its places, `DECIMAL(10, 2)`, all are read: `77.50m`.
  * One value a row is a frame of one column, `DataFrame<decimal>`, which keeps the name of the column it comes from; values that are computed are named `value`, computed keys of groups `key`.
  * `Show(rows)` writes a table to the console, as wide as that is: long values are cut, then columns in the middle left out. `ToString()` gives the same, 120 characters wide. Below a column's name stands its type, with a `?` where a member must be nullable to read the column: `int?`, and `int?[]` for a list of such items. Texts, lists, records and maps never have one, as `string` reads a null too (`Schema["city"].IsNullable` tells). It says what may be, not what is: `NullCount` counts them.
    What a query computes has none where it cannot be null: `count(*)`, `max(id)` of each group. The files written of it have columns that may be null all the same. Of a query `Show` reads the first rows alone.
  * `Summarize()` reads all rows once: a `DataFrame<ColumnSummary>`, a row for each column. `Min` and `Max` are texts, by SQL's order, and none for lists, records and maps; `Count` is of the rows that have a value. `ValueCounts()` gives the most
    frequent value first, those as frequent as they first come, a null counted as a value. Both are there for queries too, and awaited.
* **Databases and Arrow**: `DataFrame.FromReader(command.ExecuteReader())` keeps the result set a reader stands at, `ToDataReader()` gives a frame's or a SQL query's rows to `SqlBulkCopy` and the like. `FromArrow(schema, batches)` and `ToArrow()`
  are Apache Arrow's `RecordBatch`es, `FromArrowAsync(stream)` and `ToArrowStream()` its streams, which of a SQL query come as they are worked out. What is given stays the caller's; what is taken is the caller's to dispose, and outlives the frame.
  A name several columns have takes `_1`, `_2`; UUIDs are marked `arrow.uuid`.
  * **ADBC** needs no more than these. (DuckDB gives UUIDs as texts unless told `SET arrow_lossless_conversion = true`.)

    ```csharp
    write.SetOption("adbc.ingest.target_table", "sales");
    write.SetOption("adbc.ingest.mode", "adbc.ingest.mode.create");   // or append, replace
    write.BindStream(sales.ToArrowStream());
    write.ExecuteUpdate();

    read.SqlQuery = "SELECT * FROM sales";
    using IArrowArrayStream rows = read.ExecuteQuery().Stream;
    using DataFrame back = await DataFrame.FromArrowAsync(rows);
    ```
* **Awaited**: each has its form with `Async` (`ToListAsync`, `CountAsync`, `ToDictionaryAsync`, ...), a `Task` with a token to cancel it, and
  `AsAsyncEnumerable()` gives the rows to `await foreach`. The thread is given back where the engine waits for a source to be
  read; it computes on the thread that asked. `Query<T>` is no `IAsyncEnumerable<T>`: .NET's own `Where` over those would then
  be as good a match for a query as the engine's, and neither would compile.

## Structure

| File | What it holds |
|---|---|
| `Query.Scan.cs` | `Query.Scan...`: the entries over rows in memory and files (the tables: `RowsSource.cs`, `kernel/Inazuma.Files`, `kernel/Inazuma.Lakehouse`) |
| `Query.Untyped.cs` | `Query`: a query whose columns are known when it is made (files without a row type, SQL), and the ways its rows are read |
| `DataFrame.cs`, `DataFrameOfT.cs` | The frames; the rows they hold and share: `HeldRows.cs`; a query's columns as the members of a type: `FrameColumns.cs` |
| `TableSchema.cs`, `ColumnInfo.cs`, `ValueNames.cs` | Columns as the caller sees them, and the names of single values |
| `FrameText.cs`, `Summary.cs`, `ForeignRows.cs` | Frames as tables of text (`Sazanami/Display`), what their columns hold, and frames of a database's and Arrow's rows |
| `Linq/FrameExtensions.cs` | `ToDataFrame`, `Show`, `Summarize` and `ValueCounts` of LINQ's queries |
| `Linq/WriteExtensions.cs`, `Query.Write.cs` | The methods that write files, of LINQ's queries and of those without a row type |
| `Files/FileColumns.cs` | A planned query bound with the columns of a file: names, UUIDs, marks, the order it declares |
| `Files/FileFormats.cs`, `Files/FileWrites.cs` | The formats' writers as a run drives them; one file whole or not at all, a stream, a dataset |
| `Sql/SqlCatalog.cs`, `Sql/SqlCatalog.Changes.cs` | `SqlCatalog`: the tables and functions of SQL queries by name; the tables that SQL makes, and the statements that change them (as queries: `Samidare/Sql/SqlChanges.fs`) |
| `Sql/SqlCatalog.Added.cs`, `Sql/Lakehouse.cs`, `Sql/CatalogListing.cs`, `Sql/CatalogTelling.cs` | Catalogs added to a catalog: another one, and a directory of Delta tables (`kernel/Inazuma.Lakehouse/DeltaDirectory.cs`), read and written; their tables listed, and what is told of one (its history) |
| `Sql/SqlStatement.cs` | `SqlStatement`: one of a text of several |
| `Query.cs` | `Query<T>` (an `IQueryable<T>`: compiles, refuses, binds, reads the rows) and its provider |
| `Linq/QueryExtensions.cs` | `AsQuery()` |
| `Linq/Windows/` | `Window`, `Over` and the functions of values: names alone, which the compiler reads (`Samidare/Translators/ValueWindows.fs`) |
| `Linq/AsOfJoinExtensions.cs` | `AsOfJoin` and `AsOfLeftJoin`; their condition is taken apart by the compiler (`Samidare/Pipeline/AsOfConditions.fs`) |
| `Linq/GroupsQuery.cs`, `Linq/ChunksQuery.cs` | Queries whose elements are groups, or chunks: made of the engine's rows as they are read |
| `Linq/Terminals.cs` | The queries that end in one value |
| `Linq/AsyncQueryExtensions.cs` | The awaited forms |
| `Linq/ElementCode.cs` | What is made for a type of elements or groups known only as a query runs |
| `Generated/QueryTypes.cs` | What generated code tells of these types, for an app without dynamic code |
| `PlanRun.cs` | A plan bound for the engine, and what it gives read as rows or as one value; its text (`Inazuma/Binding/PlanReads.cs`, `Samidare/Facade/PlanText.fs`) |
| `EngineBackend.cs` | The engine as the compiler sees it: its capabilities, and collections in memory as tables |
| `StoredOrder.cs` | The order a caller says the rows are stored in, compiled from the query that says it |
| `RowsSource.cs` | An enumerable as a table the engine reads (`IBatchSource`), a batch at a time |
| `Refusals.cs` | The refusals: their kinds and what they say |

## Tests

`tests/Kaminari.Tests` (no Polars in it): `Shapes.cs` is a list of LINQ queries as users write them, each run by the
facade and by LINQ to Objects; one that is refused is listed with its reasons in `refused.tsv`, which so says what is
refused, no more and no less. `QueryTests.cs` has what the shapes cannot tell (when rows are enumerated and let go,
failures, what a refusal says). `ScanShapeTests.cs` runs every shape again from files of each format; `ScanTests.cs` has the rules of columns, types, partitions and options. Every shape
runs over a SQL query over a view too, as rows of a type. `WriteTests.cs` writes the rows of every shape in each format and reads them again, and has the rules of what is written. `DataFrameTests.cs`, `ShowTests.cs`, `SummaryTests.cs` and `ExchangeTests.cs` have the rules of frames.
`SqlCatalogTests.cs` has the rules of catalogs, `As<T>` and data readers, `SqlTableTests.cs` those of tables and views made in SQL, `LakehouseTests.cs` those of catalogs in a catalog, `LakehouseWriteTests.cs` those of Delta tables written by SQL, `SqlParameterTests.cs` those of parameters, `SqlStatementsTests.cs` those of texts of several statements, `ExplainTests.cs` those of plans as text. `tests/Kaminari.Aot.Tests` publishes the
same shapes with Native AOT and compares what they give with the JIT's rows and with LINQ to Objects.
