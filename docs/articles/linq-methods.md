# LINQ: Supported .NET Members

The LINQ provider translates the .NET members on this page into native engine expressions, in C# queries and in F# `query { }`. Each section lists the members first, then the details worth knowing.

| Looking for | Section |
| :--- | :--- |
| `Contains`, `Substring`, `Split`, `Regex`, JSON text | [Strings](#strings) |
| `ToString("F2")`, `Parse`, `Convert` | [Formatting](#formatting-values-as-text), [Parsing and converting](#parsing-and-converting) |
| `Math`, casts, operators, `BitOperations` | [Numbers](#numbers) |
| `DateTime`, `DateOnly`, `TimeOnly`, `TimeSpan` | [Dates and times](#dates-and-times) |
| `??`, `HasValue`, enums, `Guid` | [Nulls, equality and enums](#nulls-equality-and-enums) |
| `x.Tags.Count(...)`, `new[] { x.A, x.B }`, `byte[]` | [Lists and binary values](#lists-and-binary-values) |
| `Take(2..5)`, `Select((x, i) => ...)`, `SelectMany` | [Rows and subqueries](#rows-and-subqueries) |
| `GroupBy`, aggregates, top N of a group | [Groups](#groups) |
| Anything else | [What is not native](#what-is-not-native) |

Three rules hold on the whole page:

* **Results are .NET's.** Where they cannot be, the difference is named here or in [Query Semantics](/articles/linq#_8-query-semantics-matching-linq-to-objects).
* **Where .NET would throw** on a value (a failed parse, an overflowing conversion, February 30), the result is null, see [Where .NET would throw](/articles/linq#where-net-would-throw).
* **"Runs as a managed UDF"** means that the query still works, but the engine calls back into .NET for that expression, see [Managed UDF Pushdown](/articles/linq#managed-udf-pushdown).

---

## Strings

| Member | Notes |
| :--- | :--- |
| `s.Length`, `s[i]` | Counts [characters](#characters-of-a-text) |
| `Contains`, `StartsWith`, `EndsWith` | `string` or `char` |
| `IndexOf`, `LastIndexOf`, `IndexOfAny` | -1 when absent |
| `Equals`, `string.Equals` | |
| `CompareTo`, `string.Compare`, `string.CompareOrdinal` | See [Comparing](#comparing-and-searching) |
| `ToUpper`, `ToLower`, `ToUpperInvariant`, `ToLowerInvariant` | No culture overloads |
| `Substring`, `Remove`, `Insert` | |
| `Replace(old, new)` | `string` or `char` |
| `Trim`, `TrimStart`, `TrimEnd` | Optional `char` or `char[]` |
| `PadLeft`, `PadRight` | The pad character is a constant |
| `Split(sep)`, `Split(sep)[i]` | See [Splitting](#splitting) |
| `Normalize([form])` | |
| `string.IsNullOrEmpty`, `string.IsNullOrWhiteSpace` | |
| `a + b`, `string.Concat`, `string.Join`, `string.Format`, `$"..."` | See [Building text](#building-text) |
| `Encoding.UTF8.GetByteCount(s)` | Any other `Encoding`: managed UDF |

### Comparing and searching

`Contains`, `StartsWith`, `EndsWith`, `IndexOf`, `LastIndexOf`, `Equals` and `Replace` take a `StringComparison`, which must be a constant. `IndexOf` and `IndexOfAny` also take a start and a count.

* **Default**: `IndexOf` and `LastIndexOf` compare ordinally. In .NET they compare by the current culture: `"a\u00e9".LastIndexOf("e\u0301")` is 1 in .NET under ICU, and -1 here.
* **`OrdinalIgnoreCase`** compares as .NET does, by each character's invariant upper case (`ſ` is kept).
* **`CurrentCultureIgnoreCase`, `InvariantCultureIgnoreCase`** and the `ignoreCase` overloads compare the engine's lower case, not the culture's rules: `"ß"` equals `"ẞ"`, and `"ς"` does not equal `"Σ"`.
* **`Replace`** with any comparison that ignores case uses the engine's case-insensitive match.

`string.CompareOrdinal`, and `string.Compare` with `Ordinal` or `OrdinalIgnoreCase`, return the value .NET 11 returns, not only its sign. Another runtime may return another value of the same sign:

* `Ordinal`: the difference of the first UTF-16 units that differ. A text that ends reads as NUL there, and null comes before any text.
* `OrdinalIgnoreCase`: the difference of the first characters whose upper cases differ, or of the lengths.

### Upper and lower case

A character whose capital is several characters becomes them: `ß` becomes `SS`, `ﬁ` becomes `FI`. .NET keeps such a character.

### Splitting

The separator must be a constant, and so must the optional count (32 at most). A larger count, or `StringSplitOptions` other than `None`, runs as a managed UDF.

### Building text

* A null operand reads as `""`.
* Values are written as .NET writes them, see [Strings](/articles/linq#strings) in Query Semantics.
* The format of `string.Format` and the separator of `string.Join` must be constants.
* A specifier (`{0:F2}`, `$"{x.Price:N2}"`) is the value's [`ToString(specifier)`](#formatting-values-as-text), native where that is.
* An alignment (`{0,8}`) or escaped braces run as a managed UDF.

### Characters of a text

| Member | Notes |
| :--- | :--- |
| `s.Any()`, `s.Any(pred)`, `s.All(pred)`, `s.Count(pred)` | Also `s.Count(char.IsDigit)` |
| `s.Where(pred).Count()`, `s.Distinct().Count()` | |
| `s.ToCharArray().Length` | |
| `s.FirstOrDefault()`, `s.LastOrDefault()` | |
| `new string(c, n)`, `new string(s.Reverse().ToArray())` | |
| `String.exists`, `String.forall`, `Seq` functions (F#) | `String` functions take null as empty |

Characters are code points: an emoji is one character (see [Strings](/articles/linq#strings) in Query Semantics). A predicate that reads the row beside the character runs in .NET.

### `char`

| Member | Notes |
| :--- | :--- |
| `IsDigit`, `IsNumber`, `IsLetter`, `IsLetterOrDigit` | Also `(s, index)` |
| `IsUpper`, `IsLower`, `IsPunctuation`, `IsSymbol` | Also `(s, index)` |
| `IsSeparator`, `IsControl`, `IsWhiteSpace` | Also `(s, index)` |
| `IsAscii`, `IsAsciiDigit`, `IsAsciiLetter`, other `IsAsciiXxx` | |
| `char.ToUpper`, `char.ToLower`, their invariant forms | |
| `c.ToString()`, `char.ToString(c)`, `Convert.ToString(c)` | |
| `(int)c`, `c - 'a'`, `Convert.ToInt32(c)` | The UTF-16 code |
| `(char)n`, `(char)(c + 1)`, `Convert.ToChar(n)` | As a conversion to `ushort` |

* The categories are .NET's Unicode categories, for every `char` a string can hold.
* A checked conversion of a number outside 0 to 65535 gives null.
* A surrogate alone is no text: its `char` is U+FFFD, as .NET writes it to a column.

### Regular expressions

| Member | Notes |
| :--- | :--- |
| `Regex.IsMatch`, `Count`, `Split`, `Replace`, `Escape` | |
| `Regex.Match(...).Success`, `.Value` | |
| `Regex.Match(...).Groups[i].Value`, `.Groups["name"].Value` | |
| `Regex.Matches(...).Count` | |
| `Regex.Matches(...).Select(m => m.Value)` | Other selectors: managed UDF |

The static and the instance form both work, with a constant pattern. `IgnoreCase`, `Multiline`, `Singleline` and `IgnorePatternWhitespace` are honored. A pattern the Rust engine rejects, such as one with lookaround, runs as a managed UDF.

### JSON text

| Member | Notes |
| :--- | :--- |
| `JsonDocument.Parse(s).RootElement.GetProperty(k)` | Ends in a getter, see below |
| `JsonNode.Parse(s)["k"]`, `(int)node`, `node.GetValue<T>()` | |
| `JsonSerializer.Deserialize<T>(s).Member` | |
| `JsonSerializer.Serialize(value)` | |

Getters: `GetString`, `GetBoolean`, `GetByte`, `GetInt16`, `GetInt32`, `GetInt64`, `GetSingle`, `GetDouble`, `GetDecimal`. Paths must be constants. Serializer options are not honored.

---

## Formatting Values as Text

`x.ToString()`, `x.ToString(culture)` and `Convert.ToString(x)` of numbers, `bool`, `DateTime`, `DateOnly` and `TimeOnly` write what .NET writes, under the current culture or the one given. A format must be a constant, and may come with a culture. The same formats work as specifiers (`$"{x:N2}"`).

| Format | Native for |
| :--- | :--- |
| `F`, `N`, `P` | `double`, `float`, `decimal`, integers |
| `E`, `G`, `R` | `double`, `float` |
| `D`, `X`, `x` | Integers |
| Custom (`"0.00"`, `"#,##0.##"`) | `double`, `float`, `decimal`, integers |
| Dates and times | See [Reading and writing](#reading-and-writing-dates) |
| `TimeSpan`, `Guid` | See [`TimeSpan`](#timespan), [`Guid`](#guid) |

Other formats run as managed UDFs, for instance `E` and `G` of a `decimal` or an integer, or a custom format with an exponent (`0.00E+00`).

### How digits are rounded

| Value | Standard formats | Custom formats |
| :--- | :--- | :--- |
| `double`, `float` | Exact binary value, halves to even | 15 significant digits (`float`: 7), then halves away from zero |
| `decimal` | Halves away from zero | Exact |

For a `double`:

| Expression | Text |
| :--- | :--- |
| `(0.125).ToString("F2")` | `0.12` |
| `(0.125).ToString("0.00")` | `0.13` |
| `(2.675).ToString("0.00")` | `2.68` |
| `(-0.001).ToString("F2")` | `-0.00` |
| `(0.125).ToString("P0")` | `12 %` (a `decimal`: `13 %`) |
| `(0.125).ToString("E1")` | `1.2E-001` |

### `F`, `N` and `P`

* Up to 18 digits for decimals and integers. `F` or `N` alone has the culture's number of digits.
* `N` groups the digits, and places the negative sign as the culture does.
* `P` uses the culture's percent symbol, separators, digits and patterns: `12.5 %` invariant, `12.5%` in en-US, `%12,5` in tr-TR.

### `E`, `G` and `R`

* `E` has a signed exponent of three digits at least, `G` one of two.
* `G` is scientific where the exponent is below -4 or not below the precision.
* `G` alone and `R` write the shortest text that round-trips.
* A `float` takes a precision up to 9.

### `D` and `X`

* `D` uses the culture's negative sign.
* `X` and `x` write a negative value as its two's complement in the width of its type: `(-1).ToString("X")` is `FFFFFFFF`.

### Custom numeric formats

Examples: `"0.00"`, `"#,##0.##"`, `"0000"`, `"0.0%"`, `"#,##0,"`, `"0.00;(0.00);'-'"`.

* Grouping, scaling commas, `%` and `‰`, text in quotes or after `\`, and one to three sections are read as .NET reads them.
* With one section, a `double` keeps the sign of `-0.0` (`-0.00`).
* Placeholders after text that follows the digits (`"0-0"`) run as a managed UDF.

---

## Parsing and Converting

| Member | Notes |
| :--- | :--- |
| `int`, `long`, `short`, `byte`, `sbyte` `.Parse(s)` | A failed parse gives null |
| `uint`, `ulong`, `ushort` `.Parse(s)` | |
| `decimal.Parse`, `double.Parse`, `bool.Parse` | `float.Parse`: managed UDF |
| `Convert.ToInt16`, `ToInt32`, `ToInt64`, `ToByte`, `ToSByte` | Of a string or a number |
| `Convert.ToUInt16`, `ToUInt32`, `ToUInt64` | Of a string or a number |
| `Convert.ToDecimal`, `ToDouble`, `ToSingle`, `ToBoolean` | Of a string or a number |
| `Convert.ToInt32(s, base)`, `Convert.ToInt64(s, base)` | |
| `Convert.ToDateTime(s)` | As `DateTime.Parse(s)` |
| `Convert.ToHexString`, `Convert.FromHexString` | |
| `Convert.ToBase64String`, `Convert.FromBase64String` | |

`Convert` follows .NET between numbers and `bool`, also of a boxed value and with an `IFormatProvider`:

* A floating or decimal value converted to an integer is rounded half to even. Out of range, or NaN, gives null.
* `Convert.ToBoolean(x)` is `x != 0`.
* A null string, or a boxed null, converts to 0.

---

## Numbers

| Member | Notes |
| :--- | :--- |
| `+ - * / %`, comparisons | See [Arithmetic](/articles/linq#arithmetic) |
| `&& \|\| !`, `& \| ^` | |
| `<<`, `>>` | A constant count, modulo the width as in C# |
| `(int)x`, `(double)x` and other casts | Wrap or saturate, see [Arithmetic](/articles/linq#arithmetic) |

A `decimal` cast to an integer truncates, as in .NET. Out of range, where .NET throws whether checked or not, it gives null.

### `Math` and `MathF`

| Group | Members |
| :--- | :--- |
| Rounding | `Abs`, `Ceiling`, `Floor`, `Truncate`, `Round`, `Sign` |
| Choosing | `Min`, `Max`, `Clamp`, `MaxMagnitude`, `MinMagnitude`, `CopySign` |
| Powers and logs | `Pow`, `Sqrt`, `Cbrt`, `Exp`, `Log`, `Log2`, `Log10` |
| Trigonometry | `Sin`, `Cos`, `Tan`, `Asin`, `Acos`, `Atan`, `Atan2` |
| Hyperbolic | `Sinh`, `Cosh`, `Tanh`, `Asinh`, `Acosh`, `Atanh` |
| Constants | `PI`, `E`, `Tau` |
| `Math` only | `BigMul` of two `int` or two `uint`; of a `double`: `IEEERemainder`, `FusedMultiplyAdd`, `ILogB`, `ScaleB` |

* `Round` takes digits and a `MidpointRounding`, with `ToNegativeInfinity` and `ToPositiveInfinity` too. A `double` of 16 digits or more is its own rounding, as in .NET.
* `MathF` results are `Float64` columns. `MathF.IEEERemainder`, `FusedMultiplyAdd`, `ILogB` and `ScaleB` run as managed UDFs.
* `Log10`, `Log2` and the inverse hyperbolic functions are the C runtime's, as .NET calls them.

### Static members of the number types

| Type | Members |
| :--- | :--- |
| All | Those `Math` has too: `int.Abs`, `int.Max`, `double.Floor`, `decimal.Max` |
| Integers | `IsNegative`, `IsPositive`, `IsEvenInteger`, `IsOddInteger`, `IsPow2` |
| `int` | `CopySign` |
| 32 and 64 bits | `PopCount`, `LeadingZeroCount`, `TrailingZeroCount`, `Log2`, `RotateLeft`, `RotateRight` |
| `BitOperations` | `PopCount`, `LeadingZeroCount`, `TrailingZeroCount`, `Log2`, `RotateLeft`, `RotateRight` |
| `double`, `float`, `Half` | `IsNaN`, `IsFinite`, `IsInfinity`, `IsPositiveInfinity`, `IsNegativeInfinity` |
| `double`, `float`, `Half` | `IsRealNumber`, `IsNormal`, `IsSubnormal`, `IsInteger`, `IsEvenInteger`, `IsOddInteger` |
| `double`, `float` | `IsNegative`, `IsPositive` |
| `decimal` | `Add`, `Subtract`, `Multiply`, `Divide`, `Remainder`, `Negate`, `Compare`, `IsNegative`, `IsInteger` |
| `decimal` | `Round`, `Floor`, `Ceiling`, `Truncate`, `ToDouble` and the other `ToXxx` |

* `RotateLeft` and `RotateRight` take a constant count.
* `int.Log2` of a negative value throws `ArgumentOutOfRangeException`. `int.CopySign` of `int.MinValue` with a sign that is not negative throws `OverflowException`.
* `IsNegative` and `IsPositive` of a `double` or `float` read the sign bit: `-0.0` is negative. Of a `Half` they run as managed UDFs.
* A decimal column holds no negative zero, so `decimal.IsNegative(-0m)` is false.

---

## Dates and Times

### Parts

| Member | Notes |
| :--- | :--- |
| `Year`, `Month`, `Day`, `DayOfYear`, `DayOfWeek` | |
| `Hour`, `Minute`, `Second` | |
| `Millisecond`, `Microsecond`, `Nanosecond`, `Ticks` | |
| `Date` | A `DateTime` at midnight (a `Datetime` column) |
| `TimeOfDay` | A `TimeSpan` |
| `UtcTicks`, `DateTime`, `UtcDateTime`, `Offset` | Of a `DateTimeOffset`, which reads as UTC |
| `DateOnly.FromDateTime(x)`, `TimeOnly.FromDateTime(x)` | The engine's `Date` and `Time` |
| `DateOnly.DayNumber`, `DateOnly.FromDayNumber` | |
| `DateTime.IsLeapYear`, `DateTime.DaysInMonth` | |

See [Dates and times](/articles/linq#dates-and-times) in Query Semantics for time zones and precision.

### Arithmetic on dates

| Member | Notes |
| :--- | :--- |
| `AddDays`, `AddHours`, `AddMinutes`, `AddSeconds` | |
| `AddMilliseconds`, `AddMicroseconds`, `AddTicks` | |
| `AddMonths`, `AddYears` | A day the month lacks becomes its last |
| `date.Add(span)`, `Subtract(span)`, `Subtract(date)` | As `+` and `-` |
| `DateTime.Compare` | As `CompareTo` |
| `DateOnly.AddDays(days)`, `DateOnly.ToDateTime(time)` | |
| `TimeOnly - TimeOnly`, `TimeOnly.Add(span)`, `AddHours`, `AddMinutes` | Go around midnight |
| `TimeOnly.IsBetween(start, end)` | Goes around midnight |
| `TimeOnly.ToTimeSpan()`, `TimeOnly.FromTimeSpan(span)` | A span outside one day gives null |

The amount may be a column. It may be fractional from `AddDays` to `AddMicroseconds` of a `DateTime` or a `DateTimeOffset`. An amount or a result out of range gives null.

### Making dates and times

| Constructor | Arguments |
| :--- | :--- |
| `DateOnly` | `(y, m, d)` |
| `DateTime` | `(y, m, d[, h, min, s[, ms[, us]]])`, `(date, time)`, `(ticks)` |
| `TimeOnly` | `(h, min[, s[, ms[, us]]])`, `(ticks)` |
| `TimeSpan` | `(h, min, s)`, `(d, h, min, s[, ms[, us]])`, `(ticks)` |
| `DateTimeOffset` | `(dateTime[, offset])`, `(y, m, d, h, min, s, offset)` |

* Numbers that make no date or time (February 30) give null.
* A constructor with a `DateTimeKind` or a `Calendar` is not translated.
* The offset of a `DateTimeOffset` must be a constant. Without one the time is taken as UTC, not local, as by `(DateTimeOffset)dateTime`.

### Reading and writing dates

| Member | Notes |
| :--- | :--- |
| `DateTime.Parse`, `DateOnly.Parse`, `TimeOnly.Parse` | ISO 8601 text |
| `DateTime.ParseExact`, `DateOnly.ParseExact`, `TimeOnly.ParseExact` | Any other text |
| `ToString(format)` | Custom and standard formats, and a culture |
| `ToShortDateString()`, `ToLongDateString()` | `"d"`, `"D"` |
| `ToShortTimeString()`, `ToLongTimeString()` | `"t"`, `"T"` |

* `Parse` reads ISO 8601 text row by row: `2024-01-02`, `2024-01-02 10:00`, `2024-01-02T10:00:00.25`. Other text takes one format, inferred from the column's first value: use `ParseExact` for it.
* Values keep microseconds.

Formats the engine cannot read or write as .NET does run as managed UDFs:

* parts of a second of other than 3 or 6 digits (so `"o"` of a `DateTime` too);
* zones, and names that are not English;
* for `ParseExact`, years of two digits, and dates without a year, month or day.

### `TimeSpan`

| Member | Notes |
| :--- | :--- |
| `FromDays`, `FromHours`, `FromMinutes`, `FromSeconds` | Also .NET 9's overloads of several parts |
| `FromMilliseconds`, `FromMicroseconds`, `FromTicks` | |
| `TotalDays`, `TotalHours`, `TotalMinutes`, `TotalSeconds` | Also of `date1 - date2` |
| `TotalMilliseconds`, `TotalMicroseconds`, `TotalNanoseconds` | Also of `date1 - date2` |
| `Days`, `Hours`, `Minutes`, `Seconds`, `Ticks` | Also of `date1 - date2` |
| `Milliseconds`, `Microseconds`, `Nanoseconds` | Also of `date1 - date2` |
| `Add`, `Subtract`, `Negate`, `Duration`, `TimeSpan.Compare` | As the operators and `CompareTo` |
| `span / number`, `span / span` | |
| `ToString()`, `"c"`, `"g"`, `"G"`, custom formats | Also with a culture |

* A `TimeSpan` column keeps microseconds. The `From` methods compute as .NET does, to the microsecond; out of range (or NaN) gives null.
* `g` and `G` use the culture's decimal separator.
* A custom format (`@"hh\:mm"`, `@"d\.hh\:mm\:ss\.FFF"`) writes no sign.
* A format .NET refuses (`"hh:mm"`, unescaped) runs as a managed UDF, which fails with .NET's `FormatException`.

---

## Nulls, Equality and Enums

| Member | Notes |
| :--- | :--- |
| `x == null`, `x != null`, `a ?? b`, `x ? a : b` | |
| `n.Value`, `n.HasValue`, `n.GetValueOrDefault([value])` | |
| `Nullable.Compare(a, b)` | Null comes first |
| `Nullable.Equals(a, b)` | NaN equals NaN |
| `a.Equals(b)`, `object.Equals(a, b)` | Two values of one type. NaN equals itself, unlike with `==` |
| `a.CompareTo(b)` of numbers and dates | |

`CompareTo` of a `byte`, `sbyte`, `short`, `ushort` or `char` is the difference of the two values, as in .NET. `GetValueOrDefault()` of an enum without a member for 0 runs as a managed UDF.

### Enums

| Member | Notes |
| :--- | :--- |
| `e.ToString()`, `"G"`, `"D"` | `"X"` and `"F"`: managed UDF |
| `e.Equals(other)`, `e.CompareTo(other)`, `e.HasFlag(flag)` | |
| `(int)e`, `(Status)i` | |
| `Enum.GetName`, `Enum.IsDefined` | |
| `Enum.Parse` | With or without `ignoreCase` |
| `Convert.ToString(e)`, `Convert.ToInt32(e)`, other `Convert.ToXxx` | |

See [Enums](/articles/linq#enums) in Query Semantics.

### `Guid`

`g.ToString()`, `g.ToString(format)` with `D`, `N`, `B` or `P`, and `g.CompareTo(other)` write and order as .NET does. `Guid.Parse` and other formats run as managed UDFs.

---

## Lists and Binary Values

### List columns

| Group | Members |
| :--- | :--- |
| One element | `list[i]`, `First()`, `Last()`, `ElementAt(i)`, `ElementAtOrDefault(i)`, `FirstOrDefault()` and `LastOrDefault()` (also with a predicate or a default value) |
| Size | `Length`, `Count`, `Count()`, `Count(pred)`, `Where(pred).Count()` |
| Tests | `Contains(x)`, `Any()`, `Any(pred)`, `All(pred)` |
| Aggregates | `Sum`, `Average`, `Min`, `Max`, also of a selector |
| New lists | `Select(selector)`, `Distinct()`, `Reverse()`, `Take(n)`, `TakeLast(n)`, `Skip(n)` |
| Sorting | `Order()`, `OrderDescending()`, `OrderBy(x => x)`, `OrderByDescending(x => x)` |
| Two lists | `Union`, `Intersect`, `Except` |
| Text | `string.Join(sep, list)` |
| Vectors (`float[]`, `double[]`) | `TensorPrimitives.Distance(x.V, q)`, `CosineSimilarity(x.V, q)`, `Dot(x.V, q)` |

* `Union`, `Intersect` and `Except` take two list columns, or a list column and a collection the query captures (an array, a list, a set).
* `TensorPrimitives` is that of `System.Numerics.Tensors`; `q` is another list column or an array the query captures. Two vectors of different lengths fail the query, as they throw in .NET. The last digits may differ from .NET's.
* A predicate that reads the row beside the element (`x.Tags.Count(t => t == x.Name)`) runs in .NET.

A list of objects (records, classes, anonymous objects, tuples) is a list of structs, read by the members of its elements:

```csharp
orders.Select(x => new
{
    Expensive = x.Items.Count(i => i.Price > 2),
    Total = x.Items.Sum(i => i.Price),
    Names = x.Items.Select(i => i.Name),
    First = x.Items[0].Price,
});
```

A null element, as `x.Items.First()` may give, stays null, apart from an object whose members are null.

### Lists written in a query

`new[] { x.A, x.B }`, `new List<int> { x.A, 1 }`, F#'s `[ x.A; x.B ]` and `[| x.A; x.B |]` are made in the engine. Later steps and the operators of list columns read them, F#'s `List` and `Array` functions too:

```csharp
rows.Select(x => new { x.Id, Tags = new[] { x.A, x.B } })
    .Where(p => p.Tags.Contains(2));
```

```fsharp
query {
    for x in rows do
    let ks = [ x.A; x.B ]
    where (List.contains 2 ks)
    select x.Id
}
```

* **Items** are single values (numbers, text, dates, ...) or objects (records, anonymous objects, tuples, the row itself). A null item stays a null item.
* **Decimals** of several scales take the largest, also as members of objects.
* **A function on the list where it is written** (`new[] { new Part(x.A, x.S), new Part(x.B, "k") }.Max(p => p.V)`) reads the values the objects are made of.
* **`Where` of a list**, and F#'s `List.map`, `List.filter` and `List.choose`, give lists the engine makes.
* **F# lists of options of records** (`[ Some { V = x.K }; None ]`) work too: a `None` is a null item.
* **Lists of lists** are built in .NET.

**Lists as keys.** .NET compares an array or a `List<T>` by reference, the engine by its elements. As a key (`GroupBy`, `DistinctBy`, a join), in `Distinct`, `Union`, `Intersect`, `Except` or in `==`, it is therefore refused. An F# list compares by its elements, and is a key, also one of records.

### `byte[]`

A `byte[]` member is a binary column: one value of its row.

| Group | Members |
| :--- | :--- |
| Elements | `Length`, `b[0]`, `Contains`, `Count(b => b > 2)`, `Max()`, `SelectMany(x => x.Bytes)` |
| Whole value | `SequenceEqual(other)` |
| Text | `Convert.ToBase64String`, `ToHexString`, `ToHexStringLower` |

The operators over its elements are those of a list of bytes, which the engine makes of the value where a query reads its elements. `byte?[]` and `List<byte>` are list columns.

---

## Rows and Subqueries

| Member | Notes |
| :--- | :--- |
| `ids.Contains(x.Id)` over an in-memory collection | An `IN` predicate |
| `Take(2..5)`, `Take(^3..)`, `Take(1..^1)` | Constants or captured values |
| `Select((x, i) => ...)`, `Where((x, i) => ...)` | Rows numbered as they come at that point |
| `TakeWhile((x, i) => ...)`, `SkipWhile((x, i) => ...)` | The same |
| `SelectMany(x => x.Tags)` | See [Flattening](#flattening-a-list) |

Over a group or a list column, `Take` takes a range from its start only (`2..5`, `2..`).

### Flattening a list

`SelectMany` over a list column compiles to `Explode`. An empty list gives no row, as in LINQ. Inside it, `Where`, `Select` and the native operators of list columns work:

```csharp
rows.SelectMany(x => x.Tags.Where(t => t != x.Name), (x, t) => new { x.Id, t });
```

Over an array written out, `SelectMany` turns columns into rows (an unpivot): each row gives one for each item, in the items' order. The items may be values or objects, with any number of members:

```csharp
rows.SelectMany(x => new[] { new { x.Id, Month = "January", Sales = x.Jan }, new { x.Id, Month = "February", Sales = x.Feb * 1.1 } });
```

The items may be made of a whole group (`rows.GroupBy(x => x.Region).SelectMany(g => new[] { new { g.Key, What = "count", Value = g.Count() }, new { g.Key, What = "most", Value = g.Max(x => x.Qty) } })`), of the matches of a `GroupJoin`, and of subqueries.

Over the elements of a group (`g.SelectMany(x => x.Tags).Sum()`), the engine flattens the lists of the group's rows in their order. A null list holds no element.

* Before it: the group's own `Where`, `OrderBy` and `Take`.
* After it: `Where`, `Select`, `Distinct`, `OrderBy`, `Skip`, `Take`, an element or an aggregate.

### Rows of another query for each row

`SelectMany` over another query may read the row. It becomes a join: each row with the rows chosen for it, in LINQ's order.

```csharp
from c in customers
from o in orders.Where(o => o.CustomerId == c.Id).OrderByDescending(o => o.Date).Take(3)
select new { c.Name, o.Date };
```

* With `DefaultIfEmpty()` at the end, a row without any stays. With `DefaultIfEmpty(value)` it comes with the value, which may read the row too.
* A count may be read from the row (`Take(c.N)`).
* The row may be a group, read by its key and aggregates, also in the clauses after it (`orderby g.Key`).

### One element of another query

`First`, `Last`, `Single`, `ElementAt` and their `OrDefault` forms, whole or one member of it, become one join, not a query per row:

```csharp
customers.Select(c => new
{
    c.Id,
    Last = orders.Where(o => o.CustomerId == c.Id).OrderByDescending(o => o.Date).FirstOrDefault(),
});
```

Later steps may test it (`Last != null`) and read its members.

### Objects chosen by a condition

An object a condition chooses or leaves out may be a member of a selection, the whole row, or named by a `let`:

```csharp
c == null ? null : new CustomerDto(c.Id, c.Name)
c ?? new Customer(0, "-")
```

* Later steps read its members and test it for null.
* As the whole row it needs a member that cannot be null (an `int`). Without one it is built on the client.
* After a left join, an object named by a `let` must be there in every row (`let m = c ?? new Customer(0, "-")`).

---

## Groups

### Aggregates

| Group | Members |
| :--- | :--- |
| Numbers | `Sum`, `Average`, `Min`, `Max`, `Count`, `LongCount` |
| One element | `First`, `Last`, their `OrDefault` forms, `ElementAt` |
| By a key | `MinBy(...).Member`, `MaxBy(...).Member` |
| Conditions | `Any()`, `Any(pred)`, `All(pred)` |
| Lists and text | `ToList`, `ToArray`, `string.Join(sep, g.Select(...))` |
| Before an aggregate | `Where`, `Select`, `OrderBy`, `ThenBy`, `Take`, `Skip`, `Distinct`, `DistinctBy` |

In F#, `Seq` functions work over a group: `filter`, `map`, `exists`, `forall`, `length`, `isEmpty`, `distinct`, `sum`, `sumBy`, `average` and `averageBy`. `Seq.distinct` of floating values is evaluated by F#, which tells every `NaN` from another.

### Keys that hold objects

A key may hold an entity or another object, and later steps may read objects a selection builds, at any depth:

```csharp
from x in sales
group x by new { x.Customer, x.Date.Year };

sales.GroupBy(s => s.Region)
     .Select(g => new { g.Key, Of = new { N = g.Count() } })
     .OrderBy(p => p.Of.N);
```

Rows are grouped by the single values the key is made of, up to 16. An entity that may be missing (a left join's other side) is null in the key, and so are its members there, where LINQ throws.

### Steps over groups

Steps before a `Select`, a join or a `SelectMany` run over one row for each group, in their order:

```csharp
sales.GroupBy(s => s.Region)
     .OrderByDescending(g => g.Count())
     .Take(10)
     .Select(g => new { g.Key, Total = g.Sum(s => s.Price) });
```

### Steps over the elements of a group

`Where`, `Select`, `OrderBy`, `ThenBy`, `Take`, `Skip`, `Distinct` and `DistinctBy` run where they are written, before an aggregate, `First`, `Last`, `ElementAt`, `MinBy`, `MaxBy`, `ToList` or `ToArray`:

```csharp
g.Where(s => s.Price > 0).OrderBy(s => s.Date).Take(3).Select(s => new { s.Id, s.Price }).ToList()
```

A result that holds the elements without a `ToList` (`new { g.Key, Ids = g.Select(s => s.Id) }`, or the matches `os` of a `join .. into os`) gets a list of them, read with the row.

### One row of each group

```csharp
sales.GroupBy(s => s.Region).Select(g => g.OrderByDescending(s => s.Price).First());
```

Also `Last`, `MinBy` and `MaxBy`. The members of the row are columns to the steps after it. A row that may be missing (`g.Where(...).FirstOrDefault()`) is null.

### The top rows of each group

`SelectMany` over the elements of each group numbers the rows within each group:

```csharp
from g in sales.GroupBy(s => s.Region)
from x in g.OrderByDescending(s => s.Price).Take(3)
select new { g.Key, x.Price };
```

* Over the group: `Where`, `OrderBy`, `ThenBy`, `Take`, `Skip`, `TakeLast`, `SkipLast` and a last `Select`.
* These, the result and the clauses after it (`where x.Price == g.Max(y => y.Price)`, `let`, `orderby`, `join`, `group .. by`, another `from`) read the element, the group's key and aggregates of the whole group, up to 16 of them in the clauses after it.
* The rows come group by group.

### Pairs within a group

```csharp
from g in groups
from a in g
from b in g
where a.Id < b.Id
select new { a, b };
```

This, and a value of a group that reads the element (`g.Count(y => y.Price > x.Price)`), joins the grouped rows with themselves on the key: **the work grows with the square of the size of a group**. It is refused where the rows differ each time they are read (`Shuffle()`).

### Groups in joins

A group may be held in the rows of a join or a selection, and the groups of another query may be a join's inner side:

```csharp
groups.Join(shops, g => g.Key, s => s.No, (g, s) => new { g, s })
      .Where(p => p.g.Count() > 1);

from s in shops
join g in sales.GroupBy(x => x.Shop) on s.No equals g.Key
select new { s.City, N = g.Count() };
```

* The key and the aggregates later steps read are made once a group, before the join.
* The group's rows taken out after it (`from x in g`), or a value of it that reads the other side, are the rows of the source with its key.
* A `LeftJoin` of groups reads a group it leaves out as null (`g == null ? 0 : g.Count()`), and refuses a read not guarded by such a test.

### Rows of a left join beside a value of their group

```csharp
from c in customers
join o in orders on c.Id equals o.CustomerId into os
from o in os.DefaultIfEmpty()
select new { c.Name, N = os.Count(), o };
```

```fsharp
query {
    for c in customers do
    leftOuterJoin o in orders on (c.Id = o.CustomerId) into os
    for o in os do
    select (c.Name, Seq.length os)
}
```

These are the outer rows with the matches of each. The group is read as a subquery of them, empty where nothing matches (F#'s holds its default).

---

## What Is Not Native

These members are not translated. Those that take row values run as [managed UDFs](/articles/linq#managed-udf-pushdown) by default, and the others follow the [client evaluation policy](/articles/linq#tier-3-client-evaluation-policy-polarspushdownexception).

### Managed UDFs

Formats and types not listed above, `float.Parse`, `Guid.Parse`, and the text of a `DateTimeOffset`.

### Client evaluation

A method that takes the whole row object, and any other expression with no translation and no column inputs. Under the Strict policy it throws `PolarsPushdownException` in `Where`, and runs on the client in a final `Select`.

### Groups as the result

```csharp
sales.GroupBy(s => s.Region).OrderByDescending(g => g.Count()).Take(3);
```

The engine has no column for a group, alone or beside other values (`.Select(g => new { g, N = g.Count() })`).

* **Steps that choose groups** (`Where`, `OrderBy` with `Take` or `Skip`, `TakeWhile`, `DistinctBy`, `First()`) run in the engine, which then gives the rows of the groups chosen. .NET makes the groups of them.
* **The other steps** (an `OrderBy` alone, a `Select` that keeps the group, a join) run over these groups in .NET, under every policy.
* Under the Strict policy a `Where` that does not translate is refused, and so is a step that would query another table for each group.

Where the rows are not needed, select the key and the aggregates instead: no rows are fetched.

### Objects whose constructor computes their members

With `Select(x => new Dto(x.Name))` and `Name = name.Trim()` in the constructor, the constructor makes the rows of the result, but a step after the selection cannot read what it makes of its arguments, and is refused. Filter and sort before the selection. The compiler finds out by calling the constructor with sample values, once per type.

### Sequences made of a group's elements

The engine has no expression for some of them:

* `g.SelectMany(...)` of anything but a list column;
* `g.CountBy(...)` and `g.GroupBy(...)`;
* `g.Count(x => x.V > g.Average(y => y.V))`.

A managed callback computes the value of each group from its elements, in LINQ's order. It is called once for a batch of groups, and not at all without a group.

* **Threads**: the groups of a batch run side by side, on as many threads as the engine has. A method of yours must be safe to call from several threads, or the engine limited to one with `POLARS_MAX_THREADS=1`.
* **The key**: the callback has none. An expression that also reads `g.Key` inside such a sequence is refused, and a method of your own that takes the group cannot read it. Beside the sequence (`new { g.Key, N = g.CountBy(...).Count() }`) the key is the engine's.

### Steps after `Chunk` and `AggregateBy`

With `sales.Chunk(1000).Select(c => c.Length)`, chunks are .NET arrays, and the accumulators of `AggregateBy` are computed in .NET. The query before them runs in the engine, the steps after them in .NET, under every policy.

* `Take` and `Skip` of chunks read the rows of these chunks only, and `Count()` counts in the engine.
* Under the Strict policy a step that would query a table for each chunk is refused.

### F# functions the query can read

A function or a member marked `[<ReflectedDefinition>]` runs in the engine as if its body were written in the query: a function of a module, an instance member (`policy.PriceOn r.Date`) or a member of the row (`r.Doubled`). One that is recursive, raises (`failwith`) or may be overridden stays a managed UDF.
