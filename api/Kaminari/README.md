# Kaminari

The facade of the managed engine: LINQ queries compiled by the query compiler (`Samidare`) and run by the engine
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

## Rules

* **A query runs in the engine as a whole, or not at all.** What the engine cannot run is refused with a
  `NotSupportedException` that names every part and the way out, before a row is read. There is no other engine behind
  it, and no step of a query is ever run over the rows in memory unasked: not a filter or a projection the compiler
  cannot write for the engine, not a function of the caller's. Whoever wants a step run in memory ends the query before
  it with `AsEnumerable()`.
* **The rows are not held.** `AsQuery()` enumerates nothing. Each run enumerates the rows once for each time the query
  reads them (twice where it joins them with themselves, perhaps at the same time), on the engine's threads, a batch of
  rows as the engine asks for one; the enumerator is disposed when the run ends, also where it ends early. What the
  enumeration throws is the run's failure, as it is. The rows of an array or a `List<T>` are read by several threads at
  once: the getters of a row type are to be free of effects, as they are only called for the members a query needs. A list
  changed during a run fails it, as its enumerator would. The same of a collection a query joins or concatenates, and of a
  queryable of another provider (`list.AsQueryable()`), which is an enumerable here. A collection whose values the plan
  holds (`ids.Contains(x.Id)`), or one read inside a lambda, is read when the query is compiled.
* **Columns** are the public readable properties of the row type, by `Sazanami/Data`'s rules (`ArrowRowBuilder<T>` in,
  `ArrowRowMapper<T>` out); a type that is a value (a number, a string) is one column named `value`.
* **Semantics** are the IR's (`kernel/Samidare/IR/SEMANTICS.md`): the rows LINQ to Objects gives of the same rows, in
  its order, is what the tests compare with. Where the IR says otherwise it holds: strings are ordered by their code
  points, not by a culture; a decimal has the 38 digits and 18 places of its column.
* **Terminals**: the rows (`ToList`, `ToArray`, `foreach`), as the type the query makes them, and one value (`Count`, `Any`,
  `First`, `Last`, `ElementAt`, `Sum`, `Average`, `Min`, `MaxBy`, `Contains`, `SequenceEqual`, ...), which the engine works out;
  one known early (`Any`, `First`) ends the enumeration there. What has no value fails as LINQ to Objects does.
  `SequenceEqual` compares the elements of both by their `Equals`, as they come. `Aggregate` is refused: it folds by a
  function of the caller's. Elements asked for as a supertype of the rows (`Cast<object>()`, an interface) are the rows, read
  as the type they are.
* **Groups and chunks**: the elements of a query may be groups (`GroupBy(..).ToList()`): the engine gives each key with a
  list of its rows, which is handed on as an `IGrouping`. All the rows are then in memory, as with LINQ to Objects; whoever
  needs their number or a sum selects that in the query. Rows a result holds without a `ToList` (`os` of a `join .. into os`,
  `g.Select(x => x.Id)`) are such lists too. `Chunk(n)` as the last step puts each `n` rows in an array as they are read,
  no more than a chunk at a time; a step after it is refused, but one that takes chunks by their place (`Skip`, `Take`,
  `First`, `ElementAt`).
* **Awaited**: each has its form with `Async` (`ToListAsync`, `CountAsync`, `ToDictionaryAsync`, ...), a `Task` with a token to cancel it, and
  `AsAsyncEnumerable()` gives the rows to `await foreach`. The thread is given back where the engine waits for a source to be
  read; it computes on the thread that asked. `Query<T>` is no `IAsyncEnumerable<T>`: .NET's own `Where` over those would then
  be as good a match for a query as the engine's, and neither would compile.

## Structure

| File | What it holds |
|---|---|
| `Linq/QueryExtensions.cs` | `AsQuery()`: the entry |
| `Linq/Query.cs` | `Query<T>` (an `IQueryable<T>`: compiles, refuses, binds, reads the rows) and its provider |
| `Linq/GroupsQuery.cs`, `Linq/ChunksQuery.cs` | Queries whose elements are groups, or chunks: made of the engine's rows as they are read |
| `Linq/Terminals.cs` | The queries that end in one value |
| `Linq/AsyncQueryExtensions.cs` | The awaited forms |
| `Linq/PlanRun.cs` | A plan bound for the engine, and what it gives read as rows or as one value |
| `Linq/EngineBackend.cs` | The engine as the compiler sees it: its capabilities, and collections in memory as tables |
| `Linq/RowsSource.cs` | An enumerable as a table the engine reads (`IBatchSource`), a batch at a time |
| `Linq/Refusals.cs` | The refusals: their kinds and what they say |

## Tests

`tests/Kaminari.Tests` (no Polars in it): `Shapes.cs` is a list of LINQ queries as users write them, each run by the
facade and by LINQ to Objects; one that is refused is listed with its reasons in `refused.tsv`, which so says what is
refused, no more and no less. `QueryTests.cs` has what the shapes cannot tell (when rows are enumerated and let go,
failures, what a refusal says).
