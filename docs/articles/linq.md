# LINQ Provider (`IQueryable`) & F# Query CE

Polars.NET contains a production-grade LINQ expression-tree compiler (in `Polars.NET.Core`, which `Polars.CSharp` and `Polars.FSharp` reference) that translates standard C# `IQueryable<T>` queries and F# `query { }` computation expressions into a logical plan, [optimizes it](#_10-how-queries-are-optimized), and runs it as a native Rust `LazyFrame`. All 22 TPC-H and 99 TPC-DS queries are written as LINQ in the test suite and run natively. Results follow .NET semantics, as defined by the [LINQ Semantics Contract](/articles/linq-semantics).

When a query is fully pushed down, Polars executes multithreaded SIMD kernels in Rust and directly yields a `DataFrame` **without allocating a single intermediate .NET row object**.

<div class="pl-pipeline">
  <div class="pl-pipeline-row">
    <div class="pl-step">
      <div class="pl-step-title">1. .NET Query Frontends</div>
      <div class="pl-step-desc">
        • C# LINQ Query Syntax (<code>from ... select ...</code>)<br>
        • C# Method Syntax (<code>.Where().Select()</code>)<br>
        • F# Query CE (<code>query { for ... select ... }</code>)
      </div>
    </div>
    <div class="pl-arrow">→</div>
    <div class="pl-step">
      <div class="pl-step-title">2. Expression Tree Compiler</div>
      <div class="pl-step-desc">
        • <b>Tier 1</b>: 100% Native Pushdown (Rust DAG)<br>
        • <b>Tier 2</b>: Hybrid (Native Pushdown + Arrow Cursor)<br>
        • <b>Tier 3</b>: Strict Policy / Client Evaluation
      </div>
    </div>
    <div class="pl-arrow">→</div>
    <div class="pl-step">
      <div class="pl-step-title">3. Execution & Materialization</div>
      <div class="pl-step-desc">
        • <code>.ToDataFrame()</code>: Zero managed heap allocations<br>
        • <code>.ToLazyFrame()</code>: Escape to raw Polars DSL<br>
        • <code>.ToList() / .ToArray()</code>: Typed object hydration
      </div>
    </div>
  </div>
</div>

---

## 1. Entrypoints & Query Materialization

To query a DataFrame or LazyFrame with LINQ, call `.AsQueryable<T>()`. The query executes lazily—no computation occurs until a terminal method is called:

::: code-group

```csharp [C# (Query Syntax)]
using Polars.CSharp;
using Polars.CSharp.Linq;

public record OrderDto(int OrderId, string Customer, string Region, double Revenue);

// 1. Enter LINQ from DataFrame or LazyFrame:
var query = from o in df.AsQueryable<OrderDto>()
            where o.Revenue >= 500.0 && o.Region != "Test"
            group o by o.Region into g
            select new {
                Region = g.Key,
                TotalRevenue = g.Sum(x => x.Revenue),
                OrderCount = g.Count()
            };

// 2. Materialize directly into a Polars DataFrame (Zero .NET Object Allocation):
using DataFrame resultDf = query.ToDataFrame();

// 3. Or inspect the compiled native plan:
Console.WriteLine(query.Explain());
```

```csharp [C# (Method Syntax)]
using Polars.CSharp;
using Polars.CSharp.Linq;

public record OrderDto(int OrderId, string Customer, string Region, double Revenue);

var query = df.AsQueryable<OrderDto>()
    .Where(o => o.Revenue >= 500.0 && o.Region != "Test")
    .GroupBy(o => o.Region)
    .Select(g => new {
        Region = g.Key,
        TotalRevenue = g.Sum(x => x.Revenue),
        OrderCount = g.Count()
    });

using DataFrame resultDf = query.ToDataFrame();
```

```fsharp [F# (Query CE)]
open System.Linq
open Polars.FSharp
open Polars.FSharp.Query

[<CLIMutable>]
type OrderDto = {
    OrderId: int
    Customer: string
    Region: string
    Revenue: float
}

// 1. Enter F# query { } computation expression:
let q =
    query {
        for o in df.AsQueryable<OrderDto>() do
        where (o.Revenue >= 500.0 && o.Region <> "Test")
        groupValBy o o.Region into g
        select {|
            Region = g.Key
            TotalRevenue = g.Sum(fun x -> x.Revenue)
            OrderCount = g.Count()
        |}
    }

// 2. Materialize to DataFrame:
use resultDf = q.ToDataFrame()

// 3. Or inspect the compiled native plan:
printfn "%s" (q.Explain())
```

:::

> [!TIP] F# query expressions: reference FSharp.Core 11
> FSharp.Core 10 and older (the default of the .NET 8, 9 and 10 SDKs) make the records, anonymous records and tuples a
> `query { }` selects in memory, after the engine's part: the results are the same, but `ToDataFrame()` goes through one
> object per row, and a query over such a query runs in memory whole. FSharp.Core 11 keeps that step in the query, and
> the engine runs all of it. It works with the F# compilers of the .NET 8, 9 and 10 SDKs and on their runtimes:
>
> ```xml
> <PackageReference Update="FSharp.Core" Version="11.0.100" />
> ```
>
> `Explain()` says when a query ends outside the engine for this reason.

### Real Engine Plan & Output

Here is the exact logical execution plan and materialized DataFrame produced by Polars for the query above:

#### A. 100% Native Pushdown Plan (`query.Explain()`)
<!--@include: ../snippets/linq_plan_inspection.html-->

#### B. Materialized Native Output (`query.ToDataFrame()`)
<!--@include: ../snippets/linq_groupby_agg.html-->

---

### Direct Pipeline Entrypoints: Collections & ADO.NET Streams

Instead of manually creating a `DataFrame` or `LazyFrame` first, you can enter the Polars LINQ pipeline directly from in-memory collections or database streams using `AsPolarsQueryable`:

#### 1. In-Memory Collections (`IEnumerable<T>.AsPolarsQueryable()`)
Directly transposes any `List<T>`, array, or in-memory sequence into a native Polars LazyFrame and exposes it as a Polars LINQ queryable:

```csharp
using Polars.CSharp;
using Polars.CSharp.Linq;

List<OrderDto> orders = GetOrders();

// Ingest in-memory list straight into native Polars Rust execution:
using DataFrame topOrders = orders.AsPolarsQueryable()
    .Where(o => o.Revenue >= 500.0)
    .OrderByDescending(o => o.Revenue)
    .Take(100)
    .ToDataFrame();
```

#### 2. ADO.NET Database Streams (`IDataReader.AsPolarsQueryable()`)
Streams an open `IDataReader` directly into a Polars LINQ query with configurable batch size, bypassing intermediate object allocations:

```csharp
using System.Data;
using Microsoft.Data.SqlClient;
using Polars.CSharp;
using Polars.CSharp.Linq;

using var cmd = connection.CreateCommand();
cmd.CommandText = "SELECT OrderId, Customer, Region, Revenue FROM Orders";
using IDataReader reader = cmd.ExecuteReader();

// Streams database rows straight into Polars LINQ engine:
using DataFrame regionalSales = reader.AsPolarsQueryable<OrderDto>(batchSize: 50_000)
    .Where(o => o.Revenue > 100.0)
    .GroupBy(o => o.Region)
    .Select(g => new {
        Region = g.Key,
        TotalRevenue = g.Sum(x => x.Revenue),
        OrderCount = g.Count()
    })
    .ToDataFrame();
```

#### 3. Seamless In-Memory Collection Interop (Join, Concat & Union)

The Polars LINQ provider seamlessly accepts arbitrary in-memory .NET collections (`List<T>`, arrays, `IEnumerable<T>`) as operands inside active queries without manual pre-conversion:

* **In-Memory Join Pushdown**: Join a Polars DataFrame query directly with an in-memory lookup collection (`List<TInner>`). The provider transposes the in-memory sequence into native Arrow batches and executes a Tier-1 100% native pushdown join in Rust:
  ```csharp
  var inMemoryCustomers = new List<Customer>
  {
      new(1, "Alice"),
      new(2, "Bob")
  };

  // query is a Polars queryable over a high-volume DataFrame or LazyFrame:
  var enrichedQuery = ordersQuery.Join(
      inMemoryCustomers, // Arbitrary in-memory List<T>
      o => o.CustomerId,
      c => c.Id,
      (o, c) => new { o.OrderId, c.Name, o.Amount }
  );

  using DataFrame resultDf = enrichedQuery.ToDataFrame();
  ```

* **In-Memory Concat & Union Pushdown**: Append or merge in-memory rows directly into a Polars query:
  ```csharp
  var extraEmployees = new List<Employee>
  {
      new("Charlie", 35, 70000),
      new("David", 40, 80000)
  };

  // Concatenate in-memory collection straight into the native physical plan:
  var combinedQuery = query.Where(e => e.Age >= 25).Concat(extraEmployees);
  using DataFrame combinedDf = combinedQuery.ToDataFrame();
  ```

> [!NOTE] Native Transposition Guarantee
> When an in-memory collection participates in a `Join`, `Concat`, `Union`, or `Merge` operation, Polars.NET automatically transposes the managed objects into Arrow contiguous arrays, pushes execution into native Rust SIMD kernels, and preserves full query optimization.

---

## 2. Terminal Methods: What Can You Materialize?

Polars.NET LINQ queries support diverse terminal materialization pathways depending on your scenario:

| Method | Target | Performance Characteristics |
| :--- | :--- | :--- |
| **`.ToDataFrame()`** / **`.ToDataFrameAsync()`** | `DataFrame` | **Fastest**. 100% native Rust execution; zero .NET object hydration. |
| **`.ToLazyFrame()`** | `LazyFrame` | Compiles the LINQ pipeline to a native `LazyFrame` for continued raw Polars DSL chaining. |
| **`.ToSeries(name)`** | `Series` | Extracts a single column or composite struct series from a projected query. |
| **`.ToList()`** / **`.ToArray()`** | `List<T>` / `T[]` | Materializes typed .NET objects via pre-compiled stack cursors. |
| **`await foreach`** / **`.ToAsyncEnumerable()`** | `IAsyncEnumerable<T>` | Asynchronous non-blocking streaming without thread starvation. |
| **`.First()`** / **`.Single()`** / **`.Count()`** | Scalar | Scalar aggregations pushed down to single-row reduction kernels. |

---

## 3. Supported Native BCL & C# Method Mappings

The LINQ provider automatically translates standard .NET Base Class Library (BCL) calls into vectorized Polars expressions:

<div class="pl-pipeline">
  <div class="pl-pipeline-row">
    <div class="pl-step">
      <div class="pl-step-title">C# BCL Expressions</div>
      <div class="pl-step-desc"><code>s.Name.ToUpper()</code><br><code>s.Created.Year</code><br><code>Math.Round(s.Price, 2)</code><br><code>Regex.IsMatch(s.Email, pattern)</code></div>
    </div>
    <div class="pl-arrow">→ <i>Compiled to</i> →</div>
    <div class="pl-step">
      <div class="pl-step-title">Rust Vectorized Kernels</div>
      <div class="pl-step-desc"><code>col("Name").str.to_uppercase()</code><br><code>col("Created").dt.year()</code><br><code>col("Price").round(2)</code><br><code>col("Email").str.contains(pattern)</code></div>
    </div>
  </div>
</div>

| .NET member | Notes |
| :--- | :--- |
| `s.Length`, `s[i]` | `Length` counts characters |
| `Contains`, `StartsWith`, `EndsWith` (`string` or `char`, optional `StringComparison`) | The comparison must be a constant. `OrdinalIgnoreCase` compares as .NET does (each character's invariant upper case; `ſ` kept; also `Equals`, `IndexOf`, `LastIndexOf`, `string.Compare`). `CurrentCultureIgnoreCase`, `InvariantCultureIgnoreCase` and the `ignoreCase` overloads compare the engine's lower case, not the culture's rules (`"ß"` equals `"ẞ"` there, `"ς"` not `"Σ"`); `Replace` with any comparison ignoring case uses the engine's case-insensitive match |
| `IndexOf(value[, start[, count]][, StringComparison])`, `LastIndexOf(value[, StringComparison])`, `IndexOfAny(chars[, start[, count]])` | Returns -1 when absent. Ordinal: without a `StringComparison`, .NET's `IndexOf` and `LastIndexOf` of a text compare by the current culture (`"a\u00e9".LastIndexOf("e\u0301")` is 1 in .NET under ICU, -1 here) |
| `ToUpper()`, `ToLower()`, `ToUpperInvariant()`, `ToLowerInvariant()` | No culture overloads. A character whose capital is several characters becomes them (`ß` is `SS`, `ﬁ` is `FI`); .NET keeps it |
| `Substring(start[, length])`, `Remove(start[, count])`, `Insert(start, value)`; `Any()` of a text | |
| `Replace(old, new[, StringComparison])` | `string` or `char` operands |
| `Trim`, `TrimStart`, `TrimEnd` (optional `char` or `char[]`), `PadLeft`, `PadRight` (optional constant pad) | |
| `Split(sep[, count][, StringSplitOptions.None])`, `Split(sep)[i]`, `Normalize([form])`, `CompareTo(other)` | The separator must be a constant, and the count a constant up to 32. Other options or larger counts run as a managed UDF |
| `Equals(other[, StringComparison])`, `string.Equals(a, b[, StringComparison])` | |
| `string.CompareOrdinal(a, b)`, `string.Compare(a, b, StringComparison.Ordinal)` | The sign is .NET's; the value is the one .NET 11 gives, of UTF-16 units: the difference of the first units that differ, a text that ends reading as NUL where it has one unit; null before any text. Another runtime may give another value of the same sign. `string.Compare(a, b, StringComparison.OrdinalIgnoreCase)`: .NET 11's value too (the difference of the first characters whose upper cases differ, or of the lengths) |
| `string.IsNullOrEmpty`, `string.IsNullOrWhiteSpace` | |
| `a + b`, `string.Concat(a, b, ...)`, interpolation, `string.Format(constantFormat, ...)`, `string.Join(constantSep, items)` | A null operand reads as `""`; values are written as .NET writes them (see *Strings*). A specifier (`{0:F2}`, `$"{x.Price:N2}"`) is the value's `ToString(specifier)` below, native where that is; an alignment (`{0,8}`) or escaped braces run as a managed UDF |
| `x.ToString("F2")`, `x.ToString("N2")`, `"F"`, `"N"` of a `double`, `float`, `decimal` or integer (a constant format, also with a culture) | As .NET writes them: a `double` or `float` is its exact binary value rounded to the digits, halves to even (`0.125` is `0.12`), its sign kept (`-0.001` is `-0.00`); a `decimal` rounds halves away from zero; `N` groups the digits and places the negative sign as the culture does; `F` or `N` alone has the culture's digits. Up to 18 digits for decimals and integers. `E` and `G` of a `decimal` or integer and custom formats with an exponent (`0.00E+00`) run as a managed UDF |
| `x.ToString("P1")`, `"P"` of a `double`, `float`, `decimal` or integer (a constant format, also with a culture) | As .NET writes them: a `double` or `float` is its exact binary value times 100, halves to even (`0.125` is `12 %` in `P0`), its sign kept; a `decimal` rounds halves away from zero (`13 %`); with the culture's percent symbol, separators, digits and patterns (`12.5 %` invariant, `12.5%` en-US, `%12,5` tr-TR) |
| Custom numeric formats: `x.ToString("0.00")`, `"#,##0.##"`, `"0000"`, `"0.0%"`, `"#,##0,"`, `"0.00;(0.00);'-'"`, also as a specifier (`$"{x:#,##0.00}"`) | As .NET writes them: a `double` is first rounded to 15 significant digits and a `float` to 7, then halves away from zero at the last placeholder (`2.675` is `2.68`, `0.125` is `0.13`); a `decimal` or integer is exact. Grouping, scaling commas, `%` and `‰`, text in quotes or after `\`, and one to three sections as .NET reads them; a `double` keeps the sign of `-0.0` with one section (`-0.00`). Placeholders after text that follows the digits (`"0-0"`) run as a managed UDF |
| `x.ToString("E2")`, `"G3"`, `"R"`, `"E"`, `"G"` of a `double` or `float` (a constant format, also with a culture) | As .NET writes them: the digits of the exact binary value, halves to even (`0.125` is `1.2E-001` in `E1`); `E` has a signed exponent of three digits at least, `G` of two, and is scientific where the exponent is below -4 or not below the precision; `G` alone and `R` are the shortest text that round-trips. A `float` takes a precision up to 9 |
| `x.ToString("D")`, `x.ToString("D8")`, `x.ToString("X")`, `x.ToString("x8")` of an integer (also with a culture) | `D`: the culture's negative sign. `X` / `x`: a negative value is its two's complement in its type's width (`(-1).ToString("X")` is `FFFFFFFF`). `F` and `N` as above; other integer formats (`P`, custom ones) run as a managed UDF |
| `x.ToString()`, `x.ToString(culture)` and `Convert.ToString(x)` of numbers, `bool`, `DateTime`, `DateOnly`, `TimeOnly` | As .NET writes them under the current culture or the one given (see *Strings*) |
| `char.ToUpper(c)`, `char.ToLower(c)` and the invariant forms | |
| `Encoding.UTF8.GetByteCount(s)` | Any other `Encoding` runs as a managed UDF |
| `Math` / `MathF`: `Abs`, `Ceiling`, `Floor`, `Truncate`, `Sign`, `Round` (digits, `MidpointRounding`), `Min`, `Max`, `Clamp`, `Sqrt`, `Cbrt`, `Exp`, `Log`, `Log2`, `Log10`, `Sin`, `Cos`, `Tan`, `Asin`, `Acos`, `Atan`, `Atan2`, `Sinh`, `Cosh`, `Tanh`, `Asinh`, `Acosh`, `Atanh`, `CopySign`, `MaxMagnitude`, `MinMagnitude`, `Pow`, `PI`, `E`, `Tau` | `MathF` results are `Float64` columns. `Math.Log10`, `Log2` and the inverse hyperbolic functions are the C runtime's, as .NET calls them. `Math.IEEERemainder`, `FusedMultiplyAdd`, `ILogB` and `ScaleB` of a `double` are .NET's; `MathF`'s run as a managed UDF |
| `BitOperations.PopCount`, `LeadingZeroCount`, `TrailingZeroCount`, `Log2`, `RotateLeft` and `RotateRight` (a constant count) | |
| The static methods of the number types that `Math` has too (`int.Abs`, `int.Max`, `double.Floor`, `decimal.Max`, ...); `int.PopCount`, `LeadingZeroCount`, `TrailingZeroCount`, `Log2` (`ArgumentOutOfRangeException` for a negative value), `RotateLeft` and `RotateRight` (a constant count) of 32- and 64-bit integers; `int.CopySign` (`OverflowException` for `int.MinValue` with a sign not negative); `IsNegative`, `IsPositive`, `IsEvenInteger`, `IsOddInteger`, `IsPow2` of integers; `decimal.Add`, `Subtract`, `Multiply`, `Divide`, `Remainder`, `Negate`, `Compare`, `IsNegative`, `IsInteger`; `Math.BigMul` of two `int` or two `uint` | As the operators and `Math` compute them. A decimal column holds no negative zero, so `decimal.IsNegative(-0m)` is false |
| `Math.Round(x, digits, MidpointRounding.ToNegativeInfinity)` and `ToPositiveInfinity` of a `double` or a `decimal` | As .NET rounds: a `double` of 16 digits or more is its own rounding |
| `decimal.Round`, `Floor`, `Ceiling`, `Truncate`, `ToDouble` and the other `decimal.ToXxx` conversions; `d.ToString()`, `d.ToString("F2")`, `d.ToString("N2")` | Only `F` and `N` formats are native |
| `int`, `long`, `short`, `byte`, `sbyte`, `uint`, `ulong`, `ushort`, `decimal`, `double`, `bool` `.Parse(s)` | A failed parse gives null |
| `Convert.ToInt16/32/64`, `ToUInt16/32/64`, `ToByte`, `ToSByte`, `ToDecimal`, `ToDouble`, `ToSingle`, `ToBoolean` over a string; `Convert.ToInt32(s, base)`, `Convert.ToInt64(s, base)`; `ToHexString`, `FromHexString`, `ToBase64String`, `FromBase64String` | |
| `Convert.ToXxx` between numbers and `bool` (also of a boxed value, and with an `IFormatProvider`); `Convert.ToString(bool)` | As in .NET: a floating or decimal value converted to an integer is rounded half to even, and a value out of range (or NaN) gives null (see *Where .NET would throw*); `ToBoolean(x)` is `x != 0`; a null string or boxed null converts to 0; `Convert.ToDateTime(s)` is `DateTime.Parse(s)` |
| `double.IsNaN`, `IsInfinity`, `IsPositiveInfinity`, `IsNegativeInfinity`, `IsFinite`, `IsRealNumber`, `IsNormal`, `IsSubnormal`, `IsInteger`, `IsEvenInteger`, `IsOddInteger`, and the same on `float` and `Half` | `IsNegative` and `IsPositive` of a `double` or `float` read the sign bit (`-0.0` is negative); of a `Half` they run as a managed UDF |
| `char.IsDigit`, `IsNumber`, `IsLetter`, `IsLetterOrDigit`, `IsUpper`, `IsLower`, `IsPunctuation`, `IsSymbol`, `IsSeparator`, `IsControl`, `IsWhiteSpace` (also `(s, index)`), `IsAscii`, `IsAsciiDigit`, `IsAsciiLetter` and the other `IsAsciiXxx` | Unicode categories as .NET classifies them, for every char a string can hold |
| `(int)c`, `c - 'a'`, `(char)n`, `(char)(c + 1)` and the other conversions between a `char` and a number; `Convert.ToInt32(c)`, `Convert.ToChar(n)`; `new string(c, n)`, `new string(s.Reverse().ToArray())`; `FirstOrDefault()` and `LastOrDefault()` of a text | A `char` converts as its UTF-16 code; a number converts to a `char` as to a `ushort` (checked: null outside 0 to 65535). A surrogate alone is no text: its `char` is U+FFFD, as .NET writes it to a column |
| Numeric casts `(int)x`, `(double)x`, ... | Follow `Query Semantics` (wrap or saturate). A `decimal` cast to an integer truncates, as in .NET; out of range (where .NET throws, checked or not) it gives null |
| `DateTime`, `DateOnly`, `TimeOnly`, `DateTimeOffset`: `Year`, `Month`, `Day`, `DayOfYear`, `DayOfWeek`, `Hour`, `Minute`, `Second`, `Millisecond`, `Microsecond`, `Nanosecond`, `Date`, `TimeOfDay`, `Ticks`; `DateTimeOffset`: `UtcTicks`, `DateTime`, `UtcDateTime`, `Offset` | `Date` is a `DateTime` at midnight (a `Datetime` column) and `TimeOfDay` a `TimeSpan`; a `DateTimeOffset` reads as UTC (see *Dates and times*); `DateOnly.FromDateTime(x)` and `TimeOnly.FromDateTime(x)` give the engine's `Date` and `Time` |
| `AddDays`, `AddHours`, `AddMinutes`, `AddSeconds`, `AddMilliseconds`, `AddMicroseconds`, `AddTicks` of a `DateTime` or `DateTimeOffset`; `DateTime.DaysInMonth(year, month)`; `ToShortDateString()`, `ToLongDateString()`, `ToShortTimeString()`, `ToLongTimeString()` | The amount may be a column, whole or fractional. An amount or a result out of range gives null, and so does a year or month `DaysInMonth` refuses. The texts are `ToString("d")`, `"D"`, `"t"` and `"T"` |
| `AddMonths`, `AddYears` of a `DateTime`, `DateTimeOffset` or `DateOnly` | The amount may be a column. A day the month lacks becomes its last, as in .NET; a result out of range gives null |
| `new DateOnly(y, m, d)`; `new DateTime(y, m, d[, h, min, s[, ms[, us]]])`, `new DateTime(date, time)`, `new DateTime(ticks)`; `new TimeOnly(h, min[, s[, ms[, us]]])`, `new TimeOnly(ticks)`; `new TimeSpan(h, min, s)`, `new TimeSpan(d, h, min, s[, ms[, us]])`, `new TimeSpan(ticks)` | Numbers that make no date or time (February 30) give null (see *Where .NET would throw*). A constructor with a `DateTimeKind` or a `Calendar` is not translated |
| `new DateTimeOffset(dateTime)`, `new DateTimeOffset(dateTime, offset)`, `new DateTimeOffset(y, m, d, h, min, s, offset)` | The offset must be a constant. Without one the time is taken as UTC, not local, as by `(DateTimeOffset)dateTime` |
| `DateOnly`: `DayNumber`, `FromDayNumber`, `FromDateTime`, `ToDateTime(time)`, `AddDays(days)` (a column too); `TimeOnly.FromDateTime` | |
| `TimeOnly - TimeOnly`, `TimeOnly.Add(span)`, `AddHours`, `AddMinutes`, `ToTimeSpan()`, `IsBetween(start, end)`, `TimeOnly.FromTimeSpan(span)`; `TimeSpan / number`, `TimeSpan / TimeSpan` | Times go around midnight. `FromTimeSpan` of a span outside one day gives null. A `TimeSpan` column keeps microseconds |
| `g.ToString()`, `g.ToString(format)` of a `Guid` (`D`, `N`, `B`, `P`), `g.CompareTo(other)`; `span.ToString()`, `span.ToString("c")`, `"g"`, `"G"` and custom formats of a `TimeSpan` (`@"hh\:mm"`, `@"d\.hh\:mm\:ss\.FFF"`, also with a culture) | As .NET writes and orders them: `g` and `G` with the culture's decimal separator; a custom format writes no sign. A format .NET refuses (`"hh:mm"` unescaped) runs as a managed UDF, which fails with .NET's `FormatException` |
| `TimeSpan.FromDays`, `FromHours`, `FromMinutes`, `FromSeconds`, `FromMilliseconds`, `FromMicroseconds` of a `double` or of integers (the overloads of .NET 9 with several parts too), `TimeSpan.FromTicks`, `span.Ticks` | As .NET computes them, to the microsecond; out of range (or NaN) gives null |
| `TimeSpan`: `TotalDays`, `TotalHours`, `TotalMinutes`, `TotalSeconds`, `TotalMilliseconds`, `TotalMicroseconds`, `TotalNanoseconds`, `Days`, `Hours`, `Minutes`, `Seconds`, `Milliseconds`, `Microseconds`, `Nanoseconds`, also on a date subtraction | |
| `ToString(constantFormat)`, `DateTime.Parse`, `DateTime.ParseExact`, `DateOnly.Parse`, `DateOnly.ParseExact`, `TimeOnly.Parse`, `TimeOnly.ParseExact`, `DateTime.IsLeapYear` | `Parse` reads ISO 8601 text (`2024-01-02`, `2024-01-02 10:00`, `2024-01-02T10:00:00.25`) row by row; other text takes one format inferred from the column's first value, so use `ParseExact` for it. Values keep microseconds. `ToString` takes custom and standard formats (`"M/d/yyyy"`, `"g"`) and a culture. Formats the engine cannot write or read as .NET does run as managed UDFs: parts of a second of other than 3 or 6 digits (so `"o"` of a `DateTime` too), zones, names that are not English; for `ParseExact` also years of two digits and dates without a year, month or day |
| `Regex.IsMatch`, `Regex.Count`, `Regex.Split`, `Regex.Replace`, `Regex.Match(...).Success`, `.Value`, `.Groups[i].Value`, `.Groups["name"].Value`, `Regex.Matches(...).Count`, `Regex.Matches(...).Select(m => m.Value)`, `Regex.Escape` | Static or instance form, with a constant pattern. Any other `Matches` selector runs as a managed UDF. `RegexOptions.IgnoreCase`, `Multiline`, `Singleline` and `IgnorePatternWhitespace` are honored. A pattern the Rust engine rejects, such as one with lookaround, runs as a managed UDF |
| `JsonDocument.Parse(s).RootElement.GetProperty(k)...GetString()/GetInt32()/GetInt64()/GetDouble()/GetSingle()/GetDecimal()/GetBoolean()/GetInt16()/GetByte()`, `JsonNode.Parse(s)["k"]`, `(int)node`, `node.GetValue<T>()`, `JsonSerializer.Deserialize<T>(s).Member`, `JsonSerializer.Serialize(value)` | Paths must be constants; serializer options are not honored |
| List columns: `arr[i]`, `Length`, `Count`, `Count()`, `Contains(x)`, `First()`, `Last()`, `ElementAt(i)`, `Sum()`, `Average()`, `Min()`, `Max()` (also of a selector: `Sum(i => i.Price)`), `Distinct()`, `Reverse()`, `Order()`, `OrderDescending()`, `OrderBy(x => x)`, `OrderByDescending(x => x)`, `Any()`, `Any(pred)`, `All(pred)`, `Count(pred)`, `Where(pred).Count()`, `Select(selector)`, `Take(n)`, `TakeLast(n)`, `Skip(n)`, `string.Join(sep, list)` | `Union`, `Intersect` and `Except` are native between two list columns; with an in-memory operand they run on the client. A list of objects (records, classes, anonymous objects, tuples: a list of structs) is read by its elements' members: `x.Items.Count(i => i.Price > 2)`, `x.Items.Select(i => i.Name)`, `x.Items[0].Price`, `x.Items.First()` (a null element stays null, apart from an object of nulls). A predicate that reads the row beside the element (`x.Tags.Count(t => t == x.Name)`) runs in .NET |
| A list written out of the row's values: `new[] { x.A, x.B }`, `new List<int> { x.A, 1 }`, F#'s `[ x.A; x.B ]` and `[\| x.A; x.B \|]` | Made in the engine, of single values (numbers, text, dates, ...): selected, read by a later step (`Where(p => p.Tags.Contains(2))` after `Select(x => new { Tags = new[] { x.A, x.B } })`, F#'s `let ks = [ .. ] in where (List.contains 2 ks)`) and by the operators of list columns, F#'s `List` and `Array` functions too. Decimals of several scales hold the largest. Lists of objects too (records, anonymous objects, tuples, a row itself: `new[] { new Part(x.A, x.S), new Part(x.B, "k") }`, F#'s `[ { V = x.K }; { V = x.Id } ]`): a list of structs, a null item a null one, decimal members of several scales the largest; a list function where they are written (`new[] { new Part(x.A, ..), new Part(x.B, ..) }.Max(p => p.V)`) reads the values they are made of, and an F# list of records is a key. So are F# lists of options of records (`[ Some { V = x.K }; None ]`), a None a null item. `Where(p)` of a list, F#'s `List.map`, `List.filter` and `List.choose` give lists the engine makes. Lists of lists are built in .NET. An array or a `List<T>` is compared by reference in .NET, by its elements in the engine: as a key (`GroupBy`, `DistinctBy`, a join), in `Distinct`, `Union`, `Intersect`, `Except` or in `==` it is refused; an F# list compares by its elements and is a key |
| The characters of a text: `s.Count(pred)`, `s.Any(pred)`, `s.All(pred)`, `s.Where(pred).Count()`, `s.Distinct().Count()`, `s.ToCharArray().Length`, also with a method group (`s.Count(char.IsDigit)`); F#'s `String.exists`, `String.forall` and `Seq` functions over a text | The engine splits the text into its characters, counted as code points (see *Strings* below: an emoji is one character). A predicate that reads the row beside the character runs in .NET. F#'s `String` functions take a null text as empty |
| `collection.Contains(x.Id)` over an in-memory collection | Compiles to an `IN` predicate |
| `Take(2..5)`, `Take(^3..)`, `Take(1..^1)` | A range of constants or captured values. Over a group or a list column, from its start only (`2..5`, `2..`) |
| `Select((x, i) => ...)`, `Where((x, i) => ...)`, `TakeWhile((x, i) => ...)`, `SkipWhile((x, i) => ...)` | The rows are numbered as they come at that point of the query. |
| `SelectMany(x => x.Tags)`, `SelectMany(x => x.Tags.Where(t => t != x.Name), (x, t) => new { x.Id, t })` | Compiles to `Explode`. An empty list gives no row, as in LINQ. Inside: `Where`, `Select`, and the native operators of list columns. Over a group's elements (`g.SelectMany(x => x.Tags).Sum()`, also after the group's own `Where`, `OrderBy` and `Take`, and followed by `Where`, `Select`, `Distinct`, `OrderBy`, `Skip`, `Take`, an element or an aggregate) the engine flattens the lists of the group's rows in their order; a null list holds no element |
| A `byte[]` member (a binary column: one value of its row): `x.Bytes.Length`, `x.Bytes[0]`, `Contains`, `Count(b => b > 2)`, `Max()`, `SelectMany(x => x.Bytes)`, `x.Bytes.SequenceEqual(other)`, `Convert.ToBase64String`, `Convert.ToHexString`, `ToHexStringLower` | Its bytes, as .NET's array of them: the operators over its elements are those of a list of bytes, which the engine makes of the value where a query reads its elements. `byte?[]` and `List<byte>` are list columns |
| `SelectMany` over another query, which may read the row (`from c in customers from o in orders.Where(o => o.CustomerId == c.Id).OrderByDescending(o => o.Date).Take(3)`) | A join: each row with the rows chosen for it, in LINQ's order. With `DefaultIfEmpty()` at the end, a row without any stays. With `DefaultIfEmpty(value)` it comes with the value, which may read the row too. A count may be read from the row (`Take(c.N)`). The row may be a group, read by its key and aggregates, also in the clauses after it (`orderby g.Key`) |
| `SelectMany` over the elements of each group (`from g in sales.GroupBy(s => s.Region) from x in g.OrderByDescending(s => s.Price).Take(3) select new { g.Key, x.Price }`) | Row numbers within each group. `Where`, `OrderBy`, `ThenBy`, `Take`, `Skip`, `TakeLast`, `SkipLast` and a last `Select` over the group; these, the result and the clauses after it (`where x.Price == g.Max(y => y.Price)`, `let`, `orderby`, `join`, `group .. by`, another `from`) read the element, the group's key and aggregates of the whole group, up to 16 of them in clauses after it. The rows come group by group |
| Pairs within a group (`from g in groups from a in g from b in g where a.Id < b.Id`), and values of a group that read the element (`g.Count(y => y.Price > x.Price)`) | The grouped rows are joined with themselves on the key, so the work grows with the square of the size of a group. Refused where the rows differ each time they are read (`Shuffle()`) |
| Keys that hold an entity or another object (`group x by new { customer, x.Date.Year }`), and objects a selection builds (`Select(g => new { g.Key, Of = new { N = g.Count() } }).OrderBy(p => p.Of.N)`) | Grouped by the single values the key is made of, up to 16; members of the objects are read at any depth. An entity that may be missing (a left join's other side) is null in the key, and so are its members there, where LINQ throws |
| An object a condition chooses or leaves out (`c == null ? null : new CustomerDto(c.Id, c.Name)`, `c ?? new Customer(0, "-")`), as a member of a selection or the whole row, or named by a `let` (`let m = c ?? new Customer(0, "-")`, also after a left join, where it must be there in every row) | Later steps read its members and test it for null. As the whole row it needs a member that cannot be null (an `int`); without one it is built on the client |
| Steps over groups before a `Select`, a join or a `SelectMany` (`sales.GroupBy(s => s.Region).OrderByDescending(g => g.Count()).Take(10).Select(g => new { g.Key, Total = g.Sum(s => s.Price) })`) | The steps run over one row for each group, in their order |
| A group held in the rows of a join or a selection (`groups.Join(shops, g => g.Key, s => s.No, (g, s) => new { g, s }).Where(p => p.g.Count() > 1)`, `Select(g => new { g.Key, G = g })`), and the groups of another query as a join's inner side (`from s in shops join g in sales.GroupBy(x => x.Shop) on s.No equals g.Key select new { s.City, N = g.Count() }`) | The key and the aggregates the steps after it read are made once a group, before the join; its rows taken out after it (`from x in g`), or a value of it that reads the other side, are the rows of the source with its key; a `LeftJoin` of groups reads a group it leaves out as null (`g == null ? 0 : g.Count()`), and refuses a read not guarded by such a test |
| The rows of a left join's groups beside a value of the whole group (`from c in customers join o in orders on c.Id equals o.CustomerId into os from o in os.DefaultIfEmpty() select new { c.Name, N = os.Count(), o }`, F#'s `leftOuterJoin .. into os; for o in os do select (c.Name, Seq.length os)`) | The outer rows with the matches of each; the group is read as a subquery of them, empty where nothing matches (F#'s holds its default) |
| One row of each group (`.Select(g => g.OrderByDescending(s => s.Price).First())`), also `Last`, `MinBy`, `MaxBy` | The members of the row are columns to the steps after it. A row that may be missing (`g.Where(..).FirstOrDefault()`) is null |
| Steps over the elements of a group (`g.Where(..).OrderBy(..).Take(3).Select(s => new { .. }).ToList()`): `Where`, `Select`, `OrderBy`, `ThenBy`, `Take`, `Skip`, `Distinct`, `DistinctBy` before an aggregate, `First`, `Last`, `ElementAt`, `MinBy`, `MaxBy`, `ToList` or `ToArray` | Each runs where it is written |
| The element of another query: `First`, `Last`, `Single`, `ElementAt` and their `OrDefault` forms, whole (`Select(c => new { c.Id, Last = orders.Where(o => o.CustomerId == c.Id).OrderByDescending(o => o.Date).FirstOrDefault() })`) or one member of it | One join, not a query per row. Later steps may test it (`Last != null`) and read its members |
| Group aggregates: `Sum`, `Average`, `Min`, `Max`, `Count`, `LongCount`, `First`, `FirstOrDefault`, `Last`, `LastOrDefault`, `ElementAt`, `MinBy(...).Member`, `MaxBy(...).Member`, `ToList`, `ToArray`, `string.Join(sep, g.Select(...))`, composed with `Where`, `Select`, `OrderBy`, `ThenBy`, `Take`, `Skip`, `Distinct`, `DistinctBy` | |
| Conditions on a group: `Any()`, `Any(predicate)`, `All(predicate)`; F#'s `Seq` functions over a group: `filter`, `map`, `exists`, `forall`, `length`, `isEmpty`, `distinct`, `sum`, `sumBy`, `average`, `averageBy` | `Seq.distinct` of floating values is evaluated by F#, which tells every `NaN` from another |
| `enum.ToString()`, `enum.ToString("G")`, `enum.ToString("D")`, `enum.Equals(other)`, `enum.HasFlag(flag)`, `enum.CompareTo(other)`, `(int)e`, `(Enum)i`, `Enum.GetName`, `Enum.IsDefined`, `Enum.Parse` (with or without `ignoreCase`), `Convert.ToString(e)`, `Convert.ToInt32(e)` and the other `Convert.ToXxx` | See `Enums` under `Query Semantics`. `ToString("X")` and `ToString("F")` run as managed UDFs |
| `a.Equals(b)`, `object.Equals(a, b)` of two values of one type, `a.CompareTo(b)` of numbers and dates | `NaN` equals itself, unlike with `==`. `CompareTo` of a `byte`, an `sbyte`, a `short`, a `ushort` or a `char` is the difference of the two values, as in .NET |
| `Nullable<T>.Value`, `.HasValue`, `GetValueOrDefault([value])`, `Nullable.Compare(a, b)`, `Nullable.Equals(a, b)`, `x == null`, `x != null`, `a ?? b`, `x ? a : b` | `Nullable.Compare` orders null first; `Nullable.Equals` takes NaN as equal to NaN. `GetValueOrDefault()` of an enum without a member for 0 runs as a managed UDF |
| `DateTime.Add(span)`, `Subtract(span)`, `Subtract(date)`, `DateTime.Compare`; `TimeSpan.Add`, `Subtract`, `Negate`, `Duration`, `TimeSpan.Compare` | As the operators `+`, `-` and `CompareTo` |
| `c.ToString()`, `char.ToString(c)`, `Convert.ToString(c)` of a `char` | |
| Operators `+ - * / % && \|\| ! & \| ^`, `<<` and `>>` with a constant count (modulo the width, as in C#), comparisons | Follow `Query Semantics` |

### Not Native: Managed UDF or Client Evaluation

These members are not translated. Those that take row values run as managed UDFs by default, and the others follow the client evaluation policy:

* **Managed UDF**: `double.ToString(format)`, `float.Parse`, `Guid.Parse`, the text of a `Guid` in a format other than `D`, `N`, `B` and `P`, of a `DateTimeOffset`.
* **Groups as the result** (`sales.GroupBy(s => s.Region).OrderByDescending(g => g.Count()).Take(3)`), alone or beside other values (`.Select(g => new { g, N = g.Count() })`): the engine has no column for a group. Steps that choose groups (`Where`, `OrderBy` with `Take` or `Skip`, `TakeWhile`, `DistinctBy`, `First()`) run in the engine, which then gives the rows of the groups chosen, and .NET makes the groups of them. The other steps (an `OrderBy` alone, a `Select` that keeps the group, a join) run over these groups in .NET, under every policy. Where the rows are not needed, select the key and the aggregates instead: no rows are fetched. Under the Strict policy a `Where` that does not translate is refused, and so is a step that would query another table for each group.
* **Objects whose constructor computes their members** (`Select(x => new Dto(x.Name))` with `Name = name.Trim()` in the constructor): the rows of the result are made by the constructor, but a step after the selection cannot read what it makes of its arguments, and is refused. Filter and sort before the selection. The compiler finds out by calling the constructor with sample values, once per type.
* **Sequences made of a group's elements** that the engine has no expression for (`g.SelectMany(..)` of anything but a list column, `g.CountBy(..)`, `g.GroupBy(..)`, `g.Count(x => x.V > g.Average(y => y.V))`): a managed callback computes the value of each group from its elements. The engine gathers each group's elements and calls it once for a batch of groups, which run side by side on as many threads as the engine has (a method must be safe to call from several threads, or the engine limited to one with `POLARS_MAX_THREADS=1`); a group's elements come in LINQ's order, and with no group it is not called. It has no key: an expression that also reads `g.Key` inside such a sequence is refused, and a method of your own that takes the group cannot read it. Beside it (`new { g.Key, N = g.CountBy(..).Count() }`) the key is the engine's.
* **Steps after `Chunk` and `AggregateBy`** (`sales.Chunk(1000).Select(c => c.Length)`): chunks are .NET arrays, and the accumulators are computed in .NET. The query before them runs in the engine, and the steps after them in .NET over what they make, under every policy. `Take` and `Skip` of chunks read the rows of these chunks only, and `Count()` counts in the engine. Under the Strict policy a step that would query a table for each chunk is refused.
* **Client evaluation**: a method that takes the whole row object, and any other expression with no translation and no column inputs. Under the Strict policy it throws `PolarsPushdownException` in `Where`, and runs on the client in a final `Select`.

In F#, a function or a member marked `[<ReflectedDefinition>]` is read by the query and runs in the engine as if its body were written there: a function of a module, an instance member (`policy.PriceOn r.Date`) or a member of the row (`r.Doubled`). One that is recursive, raises (`failwith`) or may be overridden stays a managed UDF.

---

## 4. The 3-Tier Execution Architecture

When you call `query.Explain()`, the first line of the report names one of three execution tiers:

| Report header | Meaning |
| :--- | :--- |
| `[Query Plan - 100% Native Pushdown]` | The whole query runs in Rust |
| `[Query Plan - 100% Native Pushdown (with C# UDF Callback)]` | The whole query runs in the native plan, which calls back into managed UDFs |
| `[Query Plan - Hybrid Execution (Partial Pushdown)]` | A native prefix runs in Rust, and the remaining predicates or the final projection run in .NET |
| `[Query Plan - Full Fallback to In-Memory LINQ]` | The query runs with LINQ to Objects, from the point named in the report |

### Tier 1: Native Pushdown
Filtering, sorting, grouping, joining and projection are translated into native Polars expressions.
* **Heap Impact**: `.ToDataFrame()` allocates no .NET row objects.
* **Throughput**: Maximum SIMD vectorized throughput.

### Managed UDF Pushdown
A custom .NET method or delegate stays inside the native plan when it reads one or more row values and returns one value. Polars calls it with Arrow batches, so the surrounding filters, joins and aggregations keep running in Rust. UDF pushdown is on by default:

```csharp
public record Sale(string Sku, double Price, int Qty, string Region);

public static class Scoring
{
    public static double Discounted(double price) => price * 0.9;                 // one column to one value
    public static double Total(double price, int qty, double taxRate)             // several columns to one value
        => price * qty * (1 + taxRate);
    public static bool IsHot(string sku, int qty) => sku.StartsWith("H") && qty > 2;
}

var query = df.AsQueryable<Sale>()
    .Where(s => Scoring.IsHot(s.Sku, s.Qty))
    .Select(s => new
    {
        s.Sku,
        Net = Scoring.Discounted(s.Price),
        Total = Scoring.Total(s.Price, s.Qty, 0.2)   // constants are captured, only Price and Qty are inputs
    });

Console.WriteLine(query.Explain());  // [Query Plan - 100% Native Pushdown (with C# UDF Callback)]
```

```fsharp
let isHot (sku: string) (qty: int) = sku.StartsWith "H" && qty > 2
let total (price: float) (qty: int) = price * float qty

let q =
    query {
        for s in df.AsQueryable<Sale>() do
        where (isHot s.Sku s.Qty)
        select {| Sku = s.Sku; Total = total s.Price s.Qty |}
    }
```

* An argument can be any translatable expression over the row, such as `Scoring.Discounted(s.Price * s.Qty)`. Delegates (`Func<double, double>`) work the same way as methods.
* UDFs work in `Where`, `Select`, `OrderBy`, group keys and `Merge` conditions and setters. A UDF that takes a whole group's values (`Spread(g.Select(x => x.Price))`) runs once per group.
* A UDF may have any name, also one the engine knows (`Max`, `Rank`): only methods of .NET, F# and Polars.NET are translated.
* A UDF may return a tuple or a record. Its members can be read by the steps after it (`.Select(s => Split(s.Text)).Where(t => t.Item1 != "")`), and it runs once per row however often they are read.
* The return type must map to an Arrow type. A UDF that takes the whole row object (`Check(s)`) cannot be pushed down, because the row is not a column: it follows the client evaluation policy below.
* Polars can invoke a UDF from several threads, so it must be thread safe. A short warning is printed once per UDF site, as a callback is slower than a native expression.
* On the right of `&&`, `||` and `??`, and in a `?:` branch, a UDF runs only on the rows that reach it.

To keep managed code out of the native plan, turn pushdown off with [`SetDisallowUdfPushdown`](#_9-query-settings). UDFs then follow the client evaluation policy.

### Tier 2: Hybrid Execution
Everything up to the client-only step runs in Rust. A projection that the provider cannot translate, such as one that passes the whole row to a method, runs on the client over a fast Arrow cursor:

```csharp
var query = df.AsQueryable<Sale>()
    .Where(s => s.Qty > 1)                              // Native Pushdown (Rust)
    .OrderByDescending(s => s.Price)                    // Native Pushdown (Rust)
    .Select(s => new { s.Sku, Label = Describe(s) });   // Client Evaluation on the final row
```

### Tier 3: Client Evaluation Policy & `PolarsPushdownException`
Polars.NET defaults to a **Strict Policy** (`ClientEvaluationPolicy.Strict`). When an intermediate stage (`Where`, `GroupBy`, `Join`, `OrderBy`) contains something that cannot be translated or pushed down as a UDF, the provider throws `PolarsPushdownException` rather than silently pulling rows into .NET:

```csharp
// [Error] Throws PolarsPushdownException: the whole row cannot be passed to a native callback.
var rows = df.AsQueryable<Sale>().Where(s => IsValid(s)).ToList();
```

#### How to Address Pushdown Exceptions:
1. **Best Practice**: Use a [mapped BCL member](#_3-supported-native-bcl-c-method-mappings), or pass the columns the method needs instead of the whole row.
2. **Hybrid Projection**: Move client-only code into the terminal `.Select(...)` clause.
3. **Explicit Client Evaluation**: Call `.AsEnumerable()` (C#) or `.AsSeq()` (F#) to switch to in-memory LINQ:
   ```csharp
   var result = df.AsQueryable<Sale>()
       .Where(s => s.Qty > 1)                 // Pushed down to Polars
       .AsEnumerable()                        // Explicit client barrier
       .Where(s => IsValid(s));               // Evaluated on the client
   ```
4. **Relax the Policy**: `Pl.Config.SetClientEvaluationPolicy(ClientEvaluationPolicy.Allow)` runs such queries on the client.

---

## 5. Extended Analytics Operators in LINQ

Standard C# LINQ syntax lacks window functions, lag/lead operators, and time-series tools. `Polars.CSharp.Linq` fills this gap by introducing extension methods usable directly inside LINQ `.Select(...)`:

::: code-group

```csharp [C# (Window Functions & Shifts)]
using Polars.CSharp.Linq;

var query = df.AsQueryable<Employee>()
    .Select(e => new
    {
        e.Name,
        e.DepartmentId,
        e.Salary,
        // 1. Window Function: Group Average
        DeptAvg = e.Salary.Average().Over(e.DepartmentId),
        
        // 2. Window Deviation
        DiffFromAvg = e.Salary - e.Salary.Average().Over(e.DepartmentId),
        
        // 3. Dense Ranking within department
        DeptRank = e.Salary.Rank(RankMethod.Dense, descending: true).Over(e.DepartmentId),
        
        // 4. Time-series Lead / Lag Shift
        PrevSalary = e.Salary.Shift(1).Over(e.DepartmentId)
    });
```

```csharp [C# (Time-Series Interpolation)]
using Polars.CSharp.Linq;

var cleanQuery = df.AsQueryable<SensorReading>()
    .Select(r => new
    {
        r.Timestamp,
        r.DeviceId,
        // Linear interpolation over missing sensor readings partitioned by Device
        CleanVal = r.RawValue.Interpolate(InterpolationMethod.Linear).Over(r.DeviceId)
    });
```

```csharp [C# (ROLLUP / CUBE & GROUPING_ID)]
using Polars.CSharp.Linq;

var report = df.AsQueryable<Sale>()
    .GroupBy(s => new { s.Category, s.Class })
    .RollUp((key, g) => new   // also .Cube(...) and .GroupingSets(...)
    {
        key.Category,
        key.Class,
        Total = g.Sum(s => s.Amount),
        // GROUPING(col): 1 when the key is rolled up at this level, else 0
        Level = key.Category.Grouping() + key.Class.Grouping(),
        // GROUPING_ID(): one bit per key, the first key the most significant bit
        Gid = key.GroupingId(),
        ClassFirst = key.GroupingId(k => new { k.Class, k.Category }),
        // Grouping calls mix freely with keys, aggregates and window functions
        Parent = key.Class.Grouping() == 0 ? key.Category : null,
        Share = g.Sum(s => s.Amount) * 100 / g.Sum(s => s.Amount).Sum().Over(key.GroupingId()),
    });
```

:::

`Grouping()` and `GroupingId()` tell a rolled-up key (a subtotal row) apart from a key whose value is null. Both work only inside the result selector of `RollUp`, `Cube` or `GroupingSets`.

Each operator also has a form without a result selector, such as `.Cube().Select(g => new { g.Key.Category, Total = g.Sum(s => s.Amount) })` or `from g in q.Cube() select ...`. That form returns a `GroupingSetsQuery<TKey, TSource>`, whose only operation is `Select`, so the projection has to come right after the operator. Filter, sort or page after that `Select`.

### As-of Joins (`JoinAsOf`)

`JoinAsOf` gives each outer row the nearest inner row by a key such as a time, where an equal key is not to be expected: the last quote before each trade, the next change after a date. The second pair of selectors, if given, limits the match to inner rows of the same group:

```csharp
using Polars.CSharp;
using Polars.CSharp.Linq;

Trade[] trades = [new("A", 10, 100), new("B", 12, 50), new("A", 2, 30)];
Quote[] quotes = [new("A", 9, 1.5), new("A", 5, 1.4), new("B", 20, 2.0)];

var priced = trades.AsPolarsQueryable()
    .JoinAsOf(quotes,
        t => t.Time, q => q.Time,       // the nearest key
        t => t.Symbol, q => q.Symbol,   // of the same group
        (t, q) => new { t.Symbol, t.Time, Price = q == null ? (double?)null : q.Price },
        tolerance: 5,
        strategy: AsofStrategy.Backward);

foreach (var row in priced) Console.WriteLine(row);
// { Symbol = A, Time = 10, Price = 1.5 }
// { Symbol = B, Time = 12, Price =  }
// { Symbol = A, Time = 2, Price =  }

record Trade(string Symbol, long Time, int Quantity);
record Quote(string Symbol, long Time, double Price);
```

* `Backward` (the default) takes the last inner key at or before the outer key, `Forward` the first at or after it, `Nearest` the closest. `tolerance` is the greatest distance allowed (a number, a `TimeSpan`, or text such as `"2h"`).
* Every outer row comes back once, in the outer's order. Where nothing matches, the inner row is null.
* Neither side has to be sorted: the query sorts both by their key. (`DataFrame.JoinAsOf` and `LazyFrame.JoinAsOf` expect sorted input.)
* An equal key matches. For keys strictly before, lower the outer key by its smallest step: `t => t.Time - 1`.

---

## 6. The Bidirectional Escape Hatch

No matter how capable a LINQ provider is, advanced analytics occasionally require specialized engine-specific features (such as regex unnesting, Parquet scan tuning, or Aho-Corasick matching). Polars.NET provides a seamless **Bidirectional Escape Hatch**:

<div class="pl-pipeline">
  <div class="pl-pipeline-row">
    <div class="pl-step" style="text-align: center;">
      <div class="pl-step-title">IQueryable&lt;T&gt; (LINQ Provider)</div>
      <div class="pl-step-desc">Typed C# queries and F# <code>query { }</code> with BCL expressions</div>
    </div>
    <div class="pl-arrow">⇄ <code>query.ToLazyFrame()</code> / <code>lf.AsQueryable&lt;T&gt;()</code> ⇄</div>
    <div class="pl-step" style="text-align: center;">
      <div class="pl-step-title">LazyFrame (Native Polars DSL)</div>
      <div class="pl-step-desc">Raw Rust SIMD kernels, Selectors, and Streaming engine</div>
    </div>
  </div>
</div>

### Pattern 1: LINQ to Native LazyFrame (`.ToLazyFrame()`)
Start with familiar LINQ for relational filtering and joining, then seamlessly switch to native Polars DSL for specialized operations:

```csharp
// 1. Build initial filtering using comfortable LINQ:
var baseQuery = df.AsQueryable<LogEntry>()
    .Where(e => e.Level == "ERROR" && e.Timestamp >= DateTime.UtcNow.AddDays(-7));

// 2. Escape hatch to native LazyFrame:
using LazyFrame lf = baseQuery.ToLazyFrame();

// 3. Apply raw Polars domain operations (Regex extraction, etc.):
using DataFrame finalDf = lf
    .WithColumns(Pl.Col("Message").Str.ExtractAll(@"\[code:(\d+)\]").Alias("ErrorCodes"))
    .Collect();
```

### Pattern 2: Native LazyFrame to LINQ (`.AsQueryable<T>()`)
Conversely, start with specialized file scanning or partition pruning, and switch back to LINQ:

```csharp
// 1. Scan with specialized low-level parquet tuning:
using LazyFrame lf = LazyFrame.ScanParquet("telemetry/*.parquet")
    .Filter(Pl.Col("DeviceType") == "IoT");

// 2. Resume querying with standard LINQ:
var summary = from r in lf.AsQueryable<TelemetryDto>()
              group r by r.Location into g
              select new {
                  Location = g.Key,
                  AvgTemp = g.Average(x => x.Temperature)
              };
```

---

## 7. Polars.NET Exclusive: Strongly-Typed LINQ Merge (`TypedMerge`)

Polars.NET brings full **ANSI SQL `MERGE`** semantics directly into the C# and F# LINQ ecosystem:

::: code-group

```csharp [C# (TypedMerge)]
using Polars.CSharp;
using Polars.CSharp.Linq;

var targetQuery = targetDf.AsQueryable<ProductItem>();
var sourceQuery = sourceDf.AsQueryable<ProductItem>();

// Perform strongly-typed SQL MERGE using C# expression trees
using DataFrame resultDf = targetQuery.Merge(sourceQuery, t => t.Id, s => s.Id)
    // 1. Matched condition -> Delete
    .WhenMatched(
        (t, s) => s.IsDiscontinued,
        then => then.Delete()
    )
    // 2. Matched condition -> Update modified fields
    .WhenMatched(
        (t, s) => s.Price != t.Price,
        then => then.Update(set => set.Set(t => t.Price, (t, s) => s.Price))
    )
    // 3. Not matched in target -> Insert new item from source
    .WhenNotMatchedByTarget(
        s => s.Price > 0.0,
        then => then.Insert()
    )
    // 4. Not matched in source -> Delete obsolete target item
    .WhenNotMatchedBySource(
        t => t.Category == "Seasonal",
        then => then.Delete()
    )
    .ToDataFrame(); // Returns compiled DataFrame directly!
```

```fsharp [F# (Pipeline Merge)]
open Polars.FSharp

// F# functional pipeline merge
let mergedDf =
    targetDf.Merge(sourceDf, pl.col "Id")
    |> Merge.whenMatchedDelete (Some (fun ctx -> ctx.SourceCol "IsDiscontinued" .== pl.lit true))
    |> Merge.whenMatchedUpdateAll
    |> Merge.whenNotMatchedInsertAll
    |> Merge.executeEager Engine.Auto
```

:::

> [!NOTE]
> `then.Update()` without setters copies every property the source has, but passes over its nulls: the target keeps its
> value there, as Polars' `update` does. To write them, as SQL's `UPDATE SET *` does, call `.IncludeNulls()` on the
> builder; a property given a value by `Set` takes it, null included. A merge into a Delta or Iceberg table
> (`Delta.Table<T>(…).Merge(…)`) writes the source's nulls, as Spark does.
>
> ```csharp
> using DataFrame current = table.Merge(latest, t => t.Id, s => s.Id)
>     .WhenMatched((t, s) => t.Price != s.Price || t.Note != s.Note, then => then.Update())
>     .WhenNotMatchedByTarget(then => then.Insert())
>     .IncludeNulls() // a Note that became null is cleared
>     .ToDataFrame();
> ```

The rows the merge's clauses inserted, updated and deleted come with its rows from `ToDataFrame(out MergeCounts counts)`,
`ToList(out ..)` or (for the untyped builder) `Execute(out ..)`, counted as SQL's `MERGE` counts them: a row an update clause
takes is updated whether or not its values change, a row no clause takes is not counted. The join they read runs once.
F#'s `Merge.executeEagerCounted` gives both as a pair; a merge into a Delta or Iceberg table returns them from `Execute()`.

::: code-group

```csharp [C#]
using DataFrame current = table.Merge(latest, t => t.Id, s => s.Id)
    .WhenMatched((t, s) => t.Price != s.Price, then => then.Update()) // only rows whose price changed
    .WhenNotMatchedByTarget(then => then.Insert())
    .ToDataFrame(out MergeCounts counts);

Console.WriteLine($"{counts.Inserted} new, {counts.Updated} changed");
```

```fsharp [F#]
let current, counts =
    targetDf.Merge(sourceDf, pl.col "Id")
    |> Merge.whenMatchedUpdate (Some(fun ctx -> ctx.SourceCol "Price" .!= ctx.TargetCol "Price")) None
    |> Merge.whenNotMatchedInsertAll
    |> Merge.executeEagerCounted Engine.Auto

printfn "%d new, %d changed" counts.Inserted counts.Updated
```

:::

### Direct In-Memory Collection Merge (`List<T>.Merge(...)`)

The strongly-typed `Merge` builder can also be initiated directly on standard in-memory collections (`List<T>`, arrays, `IEnumerable<T>`), merging against another in-memory list or a Polars queryable:

```csharp
List<ProductItem> inMemoryTarget = GetTargetProducts();
List<ProductItem> incomingUpdates = GetSourceProducts();

// 1. Initiate full ANSI SQL MERGE directly from an in-memory List<T>:
using DataFrame mergedDf = inMemoryTarget.Merge(incomingUpdates, t => t.Id, s => s.Id)
    .WhenMatched(
        (t, s) => s.Price > t.Price,
        then => then.Update(set => set.Set(t => t.Price, (t, s) => s.Price))
    )
    .WhenNotMatchedByTarget(then => then.Insert())
    .WhenNotMatchedBySource(t => t.Category == "Seasonal", then => then.Delete())
    .ToDataFrame();

// 2. Or materialize directly back to typed entities:
List<ProductItem> updatedList = inMemoryTarget.Merge(incomingUpdates, t => t.Id, s => s.Id)
    .WhenMatched(then => then.Update(set => set.Set(t => t.Price, (t, s) => s.Price)))
    .WhenNotMatchedByTarget(then => then.Insert())
    .ToList();
```

---

## 8. Query Semantics: Matching LINQ to Objects

A query should return what the same query returns over in-memory collections (LINQ to Objects). Polars, like a
SQL database, follows different rules for nulls, NaN, integer arithmetic and strings. The provider compensates
for these differences when it translates the query. This section lists what it compensates for and the few
places where results knowingly differ.

### Null comparisons follow C#

As with EF Core's default, comparisons use C# semantics, not SQL three-valued logic:

| Expression | C# / Polars.NET | SQL-style engine |
|---|---|---|
| `x.A == x.B` with both null | `true` | null (row dropped) |
| `x.V != 10` with `V` null | `true` (row kept) | null (row dropped) |
| `x.V > 5` with `V` null, in a `Select` | `false` | null |
| `ids.Contains(x.Id)` with `Id` null and null in `ids` | `true` | null |
| `others.Any(y => y.K == x.K)` with both keys null | matches | no match |
| F#: `x.N < Some 2` with `N` `None` | `true` (`None` is the least) | null (row dropped) |

An explicit `join ... on a equals b` never matches null keys, exactly like `Enumerable.Join`. An F#
`ValueNone` is a null key too. A composite key
(`on new { a.X, a.Y } equals new { b.X, b.Y }`) matches only when every component matches, so a null component never
matches, as in EF Core. LINQ to Objects compares the anonymous objects and matches null with null there.

In `LeftJoin`, `RightJoin` and `FullJoin`, an unmatched side follows LINQ to Objects: a class is `null`, and a
struct is `default(T)`, so its `int` members read as `0` and its `string` / `Nullable<T>` members as `null`. The
.NET 11 overloads without a result selector return `(Outer, Inner)` tuples with the same rules.
A side cast to `Nullable<T>` first (`depts.Select(d => (Department?)d)`) is `null` when unmatched, and
`pair.Outer.HasValue` / `pair.Outer.Value.Name` translate natively.

The engine tells a missing entity from a present one exactly wherever the query holds it: in a join's result, a
`let`, a key, a pair a `Zip` or `SelectMany` makes. An entity with a member that cannot be null (an `int`, a
`DateTime`) is missing where that member is null. One whose members may all be null (a record of strings and `int?`s)
is told by the join itself: a join on its members matches only rows that hold them, and any other join that may leave
it out (a computed or constant key, `on x.Code equals (k.Code ?? "-")`, a full join, a lateral `DefaultIfEmpty()`)
marks the rows it keeps, so a matched row whose members are all null is an object with null members, as in LINQ to
Objects. That holds where the entity is the query's element too (`q.LeftJoin(..., (x, k) => k)`, `.Select(r => r.K)`
after the join, `DefaultIfEmpty()` of such rows, a choice such as `t.K ?? new K(..)` or `x.V > 4 ? new K(..) : null`),
through the steps after it (`Where(k => k != null)`, `Distinct()`, `Concat`, `Append`) and in a lookup's groups
(`ToLookup(t => t.Id, t => t.K)`): its frame (`ToDataFrame()`) has the entity's members as its columns, a missing one
a row of nulls there.

A member that cannot hold null read of a missing element (`select k.Id`, `k.Id + 1`, `new { k.Id }`) fails where it is
missing, as LINQ to Objects' NullReferenceException does there: an `InvalidOperationException` that names what the
query reads and its row (`` `k.Id` has no value at row 1 ``) and says how to read it: test the element first
(`k == null ? 0 : k.Id`), or read the member as nullable (`(int?)k.Id`).

Aggregates over `DefaultIfEmpty` inside a group or a correlated subquery
(`g.Select(p => p.Id).DefaultIfEmpty().Max()`, `...DefaultIfEmpty(-1).Min()`, `Average`, `Sum`) run natively
and return the default value for an empty group. `DefaultIfEmpty` on a query gives its default element to all that
follows (`sales.Where(s => s.Year == 1999).Select(s => s.Price).DefaultIfEmpty(0).Max()`), in the engine.

A key that reads no column (`sales.GroupBy(s => 1)`) makes one group of all rows, and none where there are no rows. For a
row in any case, unlike SQL's aggregates without `GROUP BY`, add it:
`sales.GroupBy(s => 1).Select(g => new { N = g.Count() }).DefaultIfEmpty(new { N = 0 })`.

Comparisons against a non-null constant (`x.V == 10`, `x.V > 5`) still reach Polars as plain comparisons inside
a `Where`, so Parquet statistics and predicate pushdown keep working.

Expression trees built by hand (or by VB) can contain comparisons lifted to null (`bool?` results); these are
not translated to Polars and are evaluated in .NET.

To use SQL null semantics instead (as EF Core's `UseRelationalNulls()`), enable the switch (see [Query Settings](#_9-query-settings)):

```csharp
using (Pl.Config.SetUseRelationalNulls(true).BeginScope())
{
    // x.A == x.B is null when either side is null; correlated subqueries never match null keys.
    var rows = df.AsQueryable<Pair>().Where(x => x.A == x.B).ToList();
}
```

### Floating-point values follow .NET

For `double`, `float` and `Half`:

* A comparison involving `NaN` is `false`, and `!=` is `true`. (Polars treats NaN as equal to itself and greater
  than every number.)
* `OrderBy` places `NaN` before every number, and after null, as `Comparer<double>.Default` does.
* `Min` returns `NaN` as soon as one value is `NaN`; `Max` skips `NaN` unless every value is `NaN`.

### Arithmetic

* Integer `/` and `%` truncate toward zero, as in C#: `-7 / 2 == -3` and `-7 % 2 == -1`. `%` keeps the dividend's
  sign for floating-point values too (`-7.5 % 2 == -1.5`).
* A floating value divided by a constant is the quotient .NET gives. Polars itself multiplies by the reciprocal, which
  differs in the last digit for many values (`49.0 / 49.0` is below 1): `Expr` and `LazyFrame` keep its result.
* `Sum` over `int` / `long` and `Average` over `long` are checked, as in .NET: a total outside the type's range
  throws `OverflowException`. The check is on the total, so a sum whose partial sums overflow but whose total
  fits (`[int.MaxValue, 1, -1]`) returns the total. `decimal` sums are not checked.
* F#'s `pown` of an integer (a constant exponent up to 32) is checked, as in F#: `OverflowException` where the type
  does not hold the power, on the rows a `where` or a condition lets through.
* Checked integer arithmetic (`checked(x + 1)`, `-`, `*`, negation) of `int`, `long` and `uint` is checked, as in
  .NET: `OverflowException` where the result leaves the type, on the rows a `Where` or a condition lets through.
  A `ulong` product is computed in .NET.
* Other integer overflow wraps around, as in unchecked C#, and so does a narrowing cast (`(byte)300 == 44`). A
  floating value cast to an integer saturates to the target's range for every integer type, following
  .NET 11: `(int)double.NaN == 0`, `(int)double.PositiveInfinity == int.MaxValue`, `(byte)-2.7 == 0` and
  `(byte)300.5 == 255`. On .NET 10 and earlier, LINQ to Objects wraps for targets narrower than `int`
  (`(byte)-2.7 == 254`); the provider deliberately follows .NET 11 on every runtime.
* `decimal` values are fixed-point in Polars: a column of `decimal` has 18 places and twenty integer digits, one of a
  file or a database its declared precision and scale (`DECIMAL(15, 2)`), and a value carries its column's scale, so
  `ToString()` may print `2.500` for `2.5m`. A product keeps the places of both operands, to 18
  (`price * discount` of two `DECIMAL(15, 2)` columns is exact at 4 places and holds 34 integer digits). A division
  keeps 18 places where the dividend's integer digits leave room for them, fewer where they do not (12 for such a
  product: 26 integer digits), and at least 9; C# keeps up to 28 significant digits. A value with more digits than `System.Decimal`
  holds is read with the places that fit, rounded half to even, as .NET rounds a decimal result. A sum, difference,
  product or quotient past the integer digits its places leave (twenty for 18 places), which `System.Decimal` may
  still hold (up to 7.9e28), throws `OverflowException`: compute it as a `double` (`(double)x.Quantity * x.Price`)
  or scale the operands down. Rows a condition (`?:`) or a `Where` keeps out are not computed.
* Conversions between `decimal` and `double` / `float` follow .NET 11 on every runtime. `(double)m` and `(float)m`
  give the nearest value, rounded once. `(decimal)x` converts the exact binary value of `x` (`(decimal)0.1f` is
  `0.100000001490116119`, where .NET 10 gave `0.1`) and keeps 18 fractional digits, rounded as
  `Math.Round(value, 18)`. `NaN`, an infinity or a value of `1e20` or more in magnitude gives null (.NET throws
  `OverflowException` below 7.9e28 only for `NaN` and infinities: `System.Decimal` holds up to 7.9e28, the
  provider's decimals 20 integer digits). A conversion of a captured
  variable or constant (`(decimal)threshold`) is computed by .NET before the query runs, so it follows the
  runtime the application runs on.

### Strings

* Concatenation (`a + b`, `string.Concat`, `string.Format`, interpolation, `string.Join`) reads null as `""`, as in
  .NET.
* A value's text (concatenation, interpolation, `string.Format`, `ToString()`, `Convert.ToString`) is .NET's under the
  current culture, or the culture a call names (`x.ToString(CultureInfo.InvariantCulture)`): `double` and `float` in
  .NET's shortest round-trip form (`2`, `1E+17`, `1E-05`, `-0`, `∞`), integers and `decimal` with the culture's signs
  and decimal separator, `bool` as `True` / `False`, `DateTime`, `DateOnly` and `TimeOnly` by the culture's general
  patterns (`12/31/2023 10:05:00 AM` in en-US). The culture is the one current when the query is compiled; a query
  compiled under another culture is compiled again. A `decimal` keeps its column's scale (`2.50` in a `decimal(10, 2)`
  column), where .NET keeps each value's own; the text of a date in a culture with another calendar (Thai Buddhist,
  Persian, ...) or non-English month, day or AM/PM names is left to .NET, as a managed UDF. A custom date format writes
  fractions of a second of any length as .NET does: `f` cuts them, `F` drops their trailing zeros and, when all are, the
  `.` before them (`ss.FFF` of a whole second is `30`); `"O"` of a `DateTime` or `TimeOnly` runs in the engine (a
  `DateTime` read from a frame is of no kind: no `Z`).
* **Text is counted in characters (Unicode code points)**: `Length`, `IndexOf`, `LastIndexOf`, `Substring`, `Remove`,
  `Insert`, `PadLeft`, `PadRight`, indexers and predicates over the characters (`s.Count(char.IsLetter)`) count an emoji, or any other character beyond U+FFFF, as one. .NET counts
  UTF-16 units, two for such a character (`"😀a".Length` is 2 here, 3 in .NET). Steps and methods that run in .NET
  (managed UDFs, a `Select` on the client, steps after a `Chunk`) count as .NET does.
* **Strings sort and compare ordinally**, by Unicode code point: `"Banana" < "apple" < "äpfel"`. This applies to
  `OrderBy`, `ThenBy`, `Min` / `Max` over strings, and `CompareTo`. .NET defaults to the current culture, so orderings over mixed-case or
  accented text can differ from LINQ to Objects. `string.Compare(a, b, ...)` is evaluated exactly as in .NET.
* Guids compare and sort as in .NET (`Guid.CompareTo`), not by the bytes their column holds, which other tools sort by.
* An operator overload that takes a comparer (`OrderBy(x => x.Name, StringComparer.CurrentCulture)`,
  `DistinctBy(..., comparer)`, `GroupBy(..., comparer)`) is not translated. The whole query is evaluated in .NET
  under the client evaluation policy: Strict raises `PolarsPushdownException`, Allow runs it with LINQ to Objects.

### Enums

* A .NET enum is read from a Polars `Enum` column (what `DataFrame.From` writes: its member names in the order of their
  values), from an integer column of its values, or from a column of its member names (`String` or `Categorical`, as
  files written elsewhere hold them). A `[Flags]` enum is stored as its integer.
* Comparisons, sorting (`OrderBy`, `ThenBy`) and `Min` / `Max` follow the members' values, as in .NET, in every
  layout: over names, `x.Side > Side.Buy` compares with the names of the members whose values are greater.
* A column of names holds member names exactly, as written: an alias (a second member of the same value) reads as
  its value; any other text (another case, a number) fails materialization with `FormatException`.
* `Enum.GetName` gives null for a value no member has, `ToString()` its number, as in .NET.

### Where .NET would throw

Polars does not raise per-row exceptions, so a few operations that throw in .NET produce null instead (as EF Core
does):

* indexing past the end of a list or array; a negative position, length or width in `Substring`, `Remove`, `PadLeft`,
  `PadRight` and `s[i]` (a `Substring` past the end gives what there is);
* a key a dictionary lacks (`d[k]` on a map column; `GetValueOrDefault` gives the default as in .NET), and any member
  of a null dictionary (`ContainsKey`, `Count`, `Keys`, ...);
* a member or method called on a null value (`x.Name.Length` with `Name` null);
* a failed `Parse` (`int.Parse`, `DateTime.Parse`, `Enum.Parse` of text that is neither a member's name nor a number;
  a comma-separated list of names is not combined);
* integer or decimal division or remainder by zero;
* parts that make no date (`new DateOnly(2025, 2, 30)` over columns);
* a conversion out of range or of `NaN` that .NET checks: `checked((int)x)`, a `decimal` cast to an integer,
  `Convert.ToInt32(x)` and the other `Convert.ToXxx` between numbers, `(decimal)x` of a `double` or `float`.

The engine evaluates every row of an expression, both sides of `&&` and `?:` included, and merges consecutive
`Where` filters, so an operation that failed would fail on rows your query guards against
(`!double.IsNaN(x.D) && (decimal)x.D > 0m`); the null keeps such queries working as in .NET.

If such a null reaches a non-nullable member of your result type, materialization throws
`InvalidOperationException` naming the member and the column, so it never silently becomes `0` or `default`.
Declare the member nullable (`int?`) to receive the null.

F# record fields are strict for reference types too: a plain `string` field rejects a null (F# strings are not
expected to be null), and the error says how to declare the field instead. A field receives nulls when it is an
option (`string option`, `int option`) or, with nullness checking enabled (`<Nullable>enable</Nullable>`), a
reference type declared `| null` (`string | null`).

The LINQ operators that must fail do fail with the exceptions LINQ uses:

* `First`, `Last`, `Single` and `ElementAt` over a subquery raise `InvalidOperationException` ("Sequence contains no
  elements", "Sequence contains more than one element") or `ArgumentOutOfRangeException`. The check runs inside
  the native plan.
* Storing an undefined value into an enum column raises "Value 'x' is not a defined member of enum T".

### Short-circuit evaluation

A custom method (a managed UDF) on the right of `&&` / `||` / `??`, or in a `?:` branch, runs only on the rows
that reach it, so the usual guards protect it:

```csharp
// Parse is never called with null, and 100 / x.N never runs with N == 0.
var rows = df.AsQueryable<Row>()
    .Where(x => x.Text != null && MyParse(x.Text) > 0)
    .Select(x => x.N == 0 ? 0 : MyRatio(x.N))
    .ToList();
```

A condition over captured values alone is decided before the query runs, and the part it leaves out is never evaluated:
`Where(x => range == null || x.N > range.Min)` runs in the engine whether `range` is null or not.

The checks behind `First` / `Last` / `Single` subqueries follow the same rule when the subquery reads the outer row:
`lines.Any(l => l.Id == o.Id) ? lines.First(l => l.Id == o.Id).Item : "none"` does not fail for an order without lines.
A subquery that reads no outer row runs, and is checked, once for the whole query, even when `&&` or an empty outer table
means LINQ to Objects would never reach it.

### Dates and times

A `DateTimeOffset` is stored as a UTC instant. Its members read the UTC value: `Offset` is zero, and `Hour` and
`DateTime` give the UTC hour and time. Keep the offset in its own column if you need it.

A `DateTime` or `DateTimeOffset` column, and a constant of one, keeps microseconds: the ticks below them are dropped,
to the earlier microsecond, as .NET's `Microsecond` and `"ffffff"` read them (1969-12-31T23:59:59.9999999 is
23:59:59.999999). A `TimeSpan` keeps microseconds toward zero, as its `Microseconds` counts them.

---

## 9. Query Settings

The LINQ compiler reads these settings when it compiles a query. In C#, `Pl.Config.SetXxx(...)` applies a setting immediately, and `.BeginScope()` restores the previous values when the scope ends. In F#, `Config.withConfig [ ... ] (fun () -> ...)` applies settings around a function.

| Setting | C# | F# | Environment variable | Default |
| :--- | :--- | :--- | :--- | :--- |
| Client evaluation policy | `SetClientEvaluationPolicy(policy)` | `Config.clientEvaluationPolicy policy` | `POLARS_CLIENT_EVAL` | `Strict` |
| Disallow UDF pushdown | `SetDisallowUdfPushdown(bool)` | `Config.disallowUdfPushdown bool` | `POLARS_DISALLOW_UDF_PUSHDOWN` | `false` |
| Relational (SQL) nulls | `SetUseRelationalNulls(bool)` | `Config.useRelationalNulls bool` | `POLARS_USE_RELATIONAL_NULLS` | `false` |
| Unstable ordering | `SetAllowUnstableOrdering(bool)` | `Config.allowUnstableOrdering bool` | `POLARS_ALLOW_UNSTABLE_ORDERING` | `false` |
| Query plan cache | `SetQueryCacheEnabled(bool?)`, `SetQueryCacheCapacity(int?)` | `Config.queryCacheEnabled`, `Config.queryCacheCapacity` | `POLARS_QUERY_CACHE_ENABLED`, `POLARS_QUERY_CACHE_CAPACITY` | Enabled |
| Column statistics for join ordering | None | None | `POLARS_COLLECT_COLUMN_STATISTICS` | Enabled |

### `UseRelationalNulls`

By default, `==` follows C#: two nulls are equal. With relational nulls, as with EF Core's `UseRelationalNulls()`, a comparison with a null operand is null and the row is filtered out. The plan is also simpler, because no null compensation is needed.

```csharp
using Pl = Polars.CSharp.Polars;

public class Reading
{
    public int Id { get; set; }
    public string? A { get; set; }
    public string? B { get; set; }
    public int? V { get; set; }
}

Reading[] rows =
[
    new() { Id = 1, A = "x",  B = "x",  V = 10 },
    new() { Id = 2, A = "x",  B = "y",  V = null },
    new() { Id = 3, A = null, B = "y",  V = 30 },
    new() { Id = 4, A = null, B = null, V = null },
];
using var df = DataFrame.FromRows(rows);

var csharp = df.AsQueryable<Reading>().Where(x => x.A == x.B).Select(x => x.Id).ToList();   // [1, 4]
var notTen = df.AsQueryable<Reading>().Where(x => x.V != 10).Select(x => x.Id).ToList();    // [2, 3, 4]

using (Pl.Config.SetUseRelationalNulls(true).BeginScope())
{
    var sql = df.AsQueryable<Reading>().Where(x => x.A == x.B).Select(x => x.Id).ToList();         // [1]
    var sqlNotTen = df.AsQueryable<Reading>().Where(x => x.V != 10).Select(x => x.Id).ToList();    // [3]
}
```

```fsharp
let ids () = query { for p in df.AsQueryable<Pair>() do where (p.A = p.B); select p.Id } |> Seq.toList

let csharpStyle = ids ()                                                  // both None compares equal
let sqlStyle = Config.withConfig [ Config.useRelationalNulls true ] ids   // None never matches
```

### `AllowUnstableOrdering`

`OrderBy` is stable by default, as in LINQ to Objects, so the native plan sorts with `maintain_order: true`. If the order of tied rows does not matter, allow unstable sorts. As with SQL `ORDER BY`, tied rows may then come back in any order, and the optimizer may also reorder the joins and groupings beneath the sort. This can be noticeably faster on join-heavy queries, though a specific query can also get slower, so measure yours.

```csharp
public record Sale(string Sku, double Price, int Qty, string Region);

var q = sales.AsQueryable<Sale>().OrderBy(s => s.Region).Select(s => s.Sku);
Console.WriteLine(q.Explain());   // SORT BY [maintain_order: true] [col("Region")]

using (Pl.Config.SetAllowUnstableOrdering().BeginScope())
{
    var fast = sales.AsQueryable<Sale>().OrderBy(s => s.Region).Select(s => s.Sku);
    Console.WriteLine(fast.Explain());   // SORT BY [col("Region")]
    var skus = fast.ToList();            // Sorted by Region; order within a Region is unspecified
}
```

```fsharp
let skus =
    Config.withConfig [ Config.allowUnstableOrdering true ] (fun () ->
        query { for s in df.AsQueryable<Sale>() do sortBy s.Qty; select s.Sku } |> Seq.toList)
```

### `DisallowUdfPushdown`

UDF pushdown is allowed by default. With `DisallowUdfPushdown`, no managed callback enters the native plan, and each UDF follows the client evaluation policy instead:

```csharp
using (Pl.Config.SetDisallowUdfPushdown().BeginScope())
{
    var filter = df.AsQueryable<Sale>().Where(s => Scoring.IsHot(s.Sku, s.Qty));

    // Strict policy: running a UDF in Where now throws PolarsPushdownException.
    try { filter.ToList(); } catch (PolarsPushdownException e) { Console.WriteLine(e.Message); }

    // A UDF in the final projection runs on the client: [Query Plan - Hybrid Execution (Partial Pushdown)]
    var projection = df.AsQueryable<Sale>().Select(s => new { s.Sku, Total = Scoring.Total(s.Price, s.Qty, 0.2) }).ToList();

    using (Pl.Config.SetClientEvaluationPolicy(ClientEvaluationPolicy.Allow).BeginScope())
    {
        var clientSide = filter.ToList();   // The filter runs on the client
    }
}
```

```fsharp
Config.withConfig [ Config.disallowUdfPushdown true ] (fun () ->
    query { for s in df.AsQueryable<Sale>() do select {| Sku = s.Sku; Total = total s.Price s.Qty |} }
    |> Seq.toList)
```

---

## 10. How Queries Are Optimized

The provider compiles a query into a backend-neutral logical plan (IR), optimizes that plan, and only then lowers it to a Polars `LazyFrame`. All 22 TPC-H and 99 TPC-DS queries are written as LINQ in the test suite and run without client-side fallback. `query.ExplainLogicalPlan()` prints the IR plan, and `query.Explain()` prints the native plan Polars runs.

Before the passes run, correlated subqueries (`Any`, `All`, `Count`, aggregates over another queryable) are decorrelated into joins. They may hold subqueries of their own, to any depth, and each may read the row of any query around it. They may sort, limit, group, join and combine the rows they choose (`OrderBy(..).First()`, `Take(3)`, `Distinct()`, `GroupBy(..)`, `Union(..)`): each runs once, for all the outer rows together. The same holds for a query that a `SelectMany` runs per row (`from o in orders from l in lines.Where(..).Take(3)`). Where the choice is by equality (`l.OrderId == o.Id`) the rows are grouped by that key; a choice by a range alone (`l.Day <= o.Day`) pairs the rows with each distinct outer value first, which costs accordingly. A subquery under `Zip`, a full or an as-of join, and a whole element in the result (`q.First()` without a member) are not translated. The compiled plan is kept in a query plan cache, so repeating a query shape skips compilation.

| Pass | Effect |
| :--- | :--- |
| Common subplan sharing | A repeated sub-query, such as a shared `IQueryable` variable, runs once and is cached |
| Filter null simplification | Removes null compensation where a filter already discards null |
| Predicate pushdown | Moves filters beneath projections, sorts, groupings and joins, down to the scan |
| Projection pruning | Reads only the columns the query uses |
| Outer join simplification | Turns a left join into an inner join when an inner join above it rejects the rows the left join would add |
| Anti join recognition | Compiles `left join ... where right == null` into an anti join |
| Sort-slice fusion | Fuses a sort with the `Take` / `Skip` that follows it |
| Group order relaxation | Drops first-appearance ordering of a `GroupBy` or `Distinct` when nothing observes it |
| Eager aggregation | Groups a table on the join key before joining the table that holds the grouping columns |
| Union aggregate flattening | Merges a grouping of a `Concat` of groupings on the same keys into one grouping |
| Grouping sets cascade | Computes coarser `RollUp` / `Cube` levels from finer ones |
| Join reordering | Picks a join order from estimated row counts, only where the query does not observe the join order |
| Semi-join reduction | Filters a large join input by the keys of a highly selective one |

Reordering and semi-join reduction use source statistics. Passes never change a query's result: the rules they rely on are the [LINQ Semantics Contract](/articles/linq-semantics).

---

## Next Steps

* [LINQ Semantics Contract](/articles/linq-semantics) - The normative rules behind every query plan.
* [Ecosystem & Native Interop](/articles/interop) - Connect Polars to Apache Arrow C Data Interface, ADBC, ADO.NET, ML.NET, and Tensors.
* [C# Idioms & Best Practices](/articles/csharp-idioms) - Dive deeper into memory management, collection expressions, and Fast-Path mappers.
* [F# Idioms & Best Practices](/articles/fsharp-idioms) - Explore anonymous records, pipeline composition, and typed projections.
