# LINQ IR semantics

The LINQ IR (`LogicalPlan`, `ScalarExpr`) is the contract between the LINQ frontend and every execution
backend, today and later, such as a managed engine. The frontend translates
LINQ into IR that means what the query means. A backend must evaluate each node exactly as this document
says. The optimizer passes may rely only on these rules.

The rules are executable. The conformance test project builds plans by hand and runs each one on
every engine in `Engines.all`, both as written and after `LogicalOptimizer.optimize`. A new backend joins
the suite by implementing `IIrEngine`. When a rule changes, change this file, the doc comments in
`LogicalIR.fs` and the conformance tests together.

## Frontends

A plan means what its frontend's language means. Where languages differ, the IR has a node for each meaning and a
frontend emits its own: LINQ sums with `Sum` (no values: 0), checked by `CheckedNarrow` (see Checked sums), SQL with `SumOrNull` (no values:
null). Backends and passes read the nodes alone and never ask which frontend built a plan. Spark's expressions (Delta
constraints, generated columns, defaults) fail where Spark's ANSI mode fails: they bind integer arithmetic, narrowing
casts and division to `CheckedNarrow`, `CheckedRescale` and `CheckedDivide`.

## Values and logic

**Typed nulls.** Every type has a null. `LiteralValue.Null` carries its type.

**Three-valued (Kleene) logic.** `And`, `Or` and `Not` follow Kleene rules: `false AND null` is false, and
`true OR null` is true. A comparison (`Eq`, `NotEq`, `Lt`, ...) with a null operand is null. So is
arithmetic with a null operand.

**Two-valued equality.** `EqMissing` and `NotEqMissing` treat null as equal to null and as different from
every value. The frontend uses them for C# `==` / `!=` on nullable operands.

**Null tests in other nodes.**

- `Conditional` takes its else branch when the test is null.
- `Coalesce` returns its first non-null argument.

**C# null semantics are compiled, not built in.** A lifted comparison that is false on null in C# becomes
`Coalesce [cmp; false]`. A filter treats null as false, so `FilterNullSimplification` removes that wrapper
where the predicate is positive: at the root, under `And` / `Or`, and in conditional branches. With
`CoreConfig.UseRelationalNulls`, the frontend emits plain SQL comparisons instead.

A comparison lifted to null (a `bool?` result that is null on a null operand) is never emitted by the C#
compiler; it comes only from VB or hand-built expression trees. The frontend does not translate it, so it is
evaluated by .NET.

## Floating-point values

**Engine total order.** IR comparisons over floating values (`Float16`, `Float32`, `Float64`) follow the
engine's total order. NaN equals NaN and is greater than every number. `Unary IsNan` is true for NaN, false
for a number and null for null.

**.NET semantics are compiled, not built in (`NaNSemantics`).** For `double`, `float` and `Half` operands that
may be NaN, the frontend guards comparisons:

- `==` adds `AND NOT isnan(left)`;
- `!=` adds `OR isnan(left)`;
- `<` and `<=` add `AND right <= +inf`;
- `>` and `>=` add `AND left <= +inf`.

`x <= +inf` is false only for NaN. It is one plain comparison, which predicate pushdown and statistics
understand. So a comparison involving NaN is false, and `!=` is true.

A floating sort key sorts by `ScalarFunction.FloatOrderKey`, an Int64 whose order is .NET's order:

- NaN comes before every number;
- -0.0 equals 0.0;
- null stays null, so nulls keep the place the order gives them.

This is a single key, as `Comparer<T>.Default` orders.

**Aggregates.** `Min` and `Max` are .NET's, which orders NaN below every number: `Min` is NaN as soon as one value
is NaN, `Max` skips NaN unless every value is NaN. `MinNanLargest` and `MaxNanLargest` (SQL's `MIN` and `MAX`) follow
the engine's total order, NaN above every number: `MinNanLargest` skips NaN unless every value is NaN,
`MaxNanLargest` is NaN as soon as one value is. A partial Min or Max of either order merges exactly.
`Min` and `Max` of tuples are no aggregate: the frontend takes the first of the tuples sorted by their elements
(`Comparer<T>.Default`'s order, the sort keys' rules above, strings ordinal), skipping null reference tuples.

**The greater of two values.** `Extremum(greatest, rule)` over `[a; b]`, two values of one type in a row, is one of them, by one of three rules:

- `DotNet` (`Math.Max`, `Math.Min`): null as soon as one is null, NaN as soon as one is NaN, 0.0 above -0.0;
- `DotNetMagnitude` (`Math.MaxMagnitude`, `Math.MinMagnitude`): null and NaN likewise; else the one farther from zero (nearer
  to it), of two as far the greater (the lesser), 0.0 above -0.0;
- `Sql` (`greatest`, `least`, one pair after the other): a null is passed over, null of two nulls; NaN above every number, as in
  the engine's order; of equal values the first.

`Clamp` is .NET's `Math.Clamp`: a value neither below the one bound nor above the other is left as it is, also beside a NaN. Bounds
the wrong way around give null, as the `Sign` of a NaN does (.NET raises for both). (The Polars backend has its own for a NaN.)

**Grouping.** Floating grouping keys follow .NET `Equals` (see Grouping keys).

**Literals.** `LiteralValue.Float16` holds a `Half`.

## Arithmetic

**Truncating division and remainder.** `Modulo` is the .NET remainder for every numeric type: it truncates, so
the result carries the dividend's sign (-7 % 2 = -1, -7.5 % 2 = -1.5). `TruncatedDivide` is .NET integer
division, which truncates toward zero (-7 / 2 = -3). `Divide` over integers is the engine's own division, so the
frontend emits `TruncatedDivide` for integer `/`. Over floating values it is the IEEE quotient, rounded once, also by
a constant: a product with the constant's reciprocal is not (49.0 * (1 / 49.0) < 1).

A backend may compute both in one pass.

**Bits.** `BitAnd`, `BitOr` and `Xor` over two integers of one type put their bits together; `BitLeftShift` and `BitRightShift` move them, a
count beyond the width taken modulo it (.NET's `<<` and `>>`, a negative value keeping its sign to the right). SQL's `<<` and `>>` fail instead,
by a check around them: for a count that is not from 0 to the type's width less one, and to the left for a negative number and for one that
leaves its type. `AggKind.BitAnd`, `BitOr` and `BitXor` do the same over a group's values, nulls passed over; null over none.

**Functions of numbers SQL has.** `Gamma` is infinity of its sign at a zero, NaN at a negative whole number and infinity above 171.6; `LogGamma` is the logarithm of its magnitude, infinity at 0
and at a negative whole number. `EvenFromZero` is the nearest even whole number no nearer to zero (2.1 is 4, -0.0 stays). `FloorRemainder` (SQL's `fmod`) has the divisor's sign where
`Modulo` has the dividend's; it is 0.0 where nothing is left, NaN by 0 and of an infinity. `GreatestCommonDivisor`, `LeastCommonMultiple`, `Factorial` and `Combinations` are exact, the last
two a DECIMAL(38, 0), and null where there is none or the type has no room for it: SQL's `gcd`, `lcm`, `factorial` and `binom` fail the query there, naming the numbers. `NumberInBase` and
`BarText` are null for arguments outside of their range, and SQL's `to_base` and `bar` fail so too. `BinaryEncode` writes an integer below 0 by its two's complement. `EquiWidthBins` counts down
from the greatest value, so that it is the last end; nice ones end at the multiple of their width at or above it, and may be up to twice as many as were asked for.

**Decimals.** Decimals are fixed-point. A decimal value has its column's scale, so its string form carries that
scale (2.500, not 2.5), while its value is the same.

- `Add`, `Subtract`, `Multiply` and `Divide` of decimals (or of a decimal and an integer) give a decimal of 38 digits
  with the larger scale of the two; the operands' scales may differ. A product or quotient is rounded to that scale, half
  to even (`CheckedDivide` and `CheckedRescale` round half away from zero). The frontends widen an operand first where
  places would be lost: a product keeps the places of both (.NET's up to 18), a LINQ quotient 9 to 18 (.NET keeps up to
  28 significant digits).
- A result of more than 38 digits fails the query (`QueryErrorKind.Overflow`), never on account of a null operand, of a
  row a filter beneath dropped before the expression was evaluated, or of a `Conditional`'s branch the row does not take.
  It is no raising function (see Exceptional cases): a pass may evaluate it on more rows, those a join or a filter would
  remove, and every operand of `And`, `Or` and `Coalesce` is evaluated on every row.
- A cast to a decimal of fewer places rounds half to even. A value beyond the target's precision, also at the same
  scale, or a decimal beyond an integer type's range, is null in a non-strict cast and fails the query in a strict one.
- The branches of a `Conditional` and the operands of a `Coalesce` of two scales are brought to the larger one. A value
  that then has more than 38 digits fails the query, as a result would: of a `Conditional` the branch taken alone, of a
  `Coalesce` every operand. A comparison of two scales compares the numbers, whatever their digits.
- `Sum` and `SumOrNull` have 38 digits and the values' scale. A total of more than 38 digits fails the query
  (`QueryErrorKind.Overflow`). Only a node's total counts: partial sums beyond 38 digits, which depend on the order of
  the rows, never fail it. It fails for any group, also one the `having` drops or whose `Conditional` takes another
  branch: the total is the node's, not a row's. A pass may split a sum into sums of sums, each of them a node of its own.
- `Round`, `Floor` and `Ceil` keep the scale of a decimal (2.675 to two places is 2.680). Where places are lost the result has
  one digit more than the value, up to 38, unless they are cut: rounding may carry (9.999, of 4 digits, is 10.000). A result of more than 38
  digits fails the query, as one of arithmetic does.

The Polars backend fails with its own error rather than an overflow's, evaluates in its in-memory engine the branches a
row does not take, and there does not check a grouped sum; elsewhere a partial sum beyond 128 bits fails it.

**Division by zero and overflow.** Integer or decimal division and remainder by zero give null (.NET
raises). The frontend guards a decimal divisor, because the engine raises. Integer overflow wraps, as unchecked
.NET arithmetic does: `MinValue / -1` is `MinValue` and `MinValue % -1` is 0 (.NET raises for both). `Abs` is a negation of
what is below zero: that of `MinValue` is `MinValue` (.NET raises), that of -0.0 is 0.0, that of an unsigned number the number.

**Rounding.** `Round` to a number of places is .NET's `Math.Round` with its mode: of a floating value the exact value
rounded, as .NET 11 does (2.675 to two places is 2.67, for the double is below 2.675), of an integer the integer. The Polars
backend scales by a power of ten, rounds and scales back, as .NET did before (2.68).

**Power.** `Power` is the C library's `pow` (IEEE 754, C99 Annex F) for every pair of values, as .NET's `Math.Pow`: a
constant exponent is no special case, so `(-inf) ** 0.5` is +inf and `(-0) ** 0.5` is +0 (a square root gives NaN and
-0), and `x ** 3` is rounded once (repeated products round at every step). Over two `Float32` operands it is computed in
`Float32` (`MathF.Pow`), otherwise in `Float64`. Standard SQL has no infinities: what `POWER` and `SQRT` give for them is
each engine's own.

**Operands of one type.** The two operands of `Add`, `Subtract`, `Multiply`, `Divide`, `TruncatedDivide` and
`Modulo` have one type, which is the result's: the frontend makes C#'s promotions explicit casts (`short * 2` is
`Cast(s, Int32) * 2`, `int * 1.5` is `Cast(i, Float64) * 1.5`). Float32 arithmetic is computed in Float32. Mixed
operand types have no rule here; readers that evaluate filters themselves (Seseragi) leave such expressions to the
engine. A comparison between integers of two widths compares their values (as the narrowest integer type holding
both would), and Float32 against Float64 compares the Float32 value widened; other mixes (Int64 against UInt64,
integers against floating values) are left to the engine.

**Checked sums.** .NET's `Sum` of `int` / `long`, and the `long` sum behind `Average` of `long`, are checked.
Over all the rows and per group (a GroupBy's aggregations, a window) alike, the frontend emits one plain `Sum`
of the values widened so that it cannot overflow, narrowed back to the summed type by `CheckedNarrow`, which fails
with `QueryErrorKind.Overflow` when the total leaves its range: an `int` sum is taken in `Int64`, a `long` sum in
`Decimal(38, 0)` (a `Cast` to `Int64` first marks it as a sum of integers, which a backend may take in a 128-bit
integer type). The sum is the engine's own aggregation, so it runs wherever the engine's aggregations run. The
check is on the total, not on each partial sum, so `[int.MaxValue, 1, -1]` sums to `int.MaxValue` here, where LINQ
to Objects throws. `CheckedNarrow` raises without assertions too, as for a checked conversion.
A decimal sum is checked against the 38 digits a decimal holds (see Decimals).
Checked integer arithmetic (C#'s `checked(a + b)`, `-`, `*`, negation) is built the same way, row by row: the
operation in a type that holds every result (`Int64` for `int`, `Decimal(38, 0)` for `uint` and `long`, and for `ulong`
but its product, which the frontend leaves to .NET), narrowed back by `CheckedNarrow`.

**Casts.** A strict `Cast` is one its frontend knows cannot fail (a widening, a decimal result its type holds, an
enum's name), so passes treat it as any pure expression. One exception: LINQ casts a count (`Count`, `LongCount`) to the
`Int32` or `Int64` its method returns, strictly, and a count past `Int32`'s range (more than 2^31 rows) fails the query,
as .NET's `Count` throws. A count's value is its rows', wherever a pass puts it, so it fails where it would in place. A conversion that may fail is `CheckedCast` (`[value;
guard]`): on a guarded row a value that does not convert (text that is no number or date, a value beyond the target's
range) fails the query with `QueryErrorKind.InvalidCast`, its message naming the value; elsewhere it is null (see
Guards). Text converts to a temporal type by the ISO 8601 forms of that type, after trimming it: a timestamp is a
date, or a date and a time after `T` or a space (seconds and their fraction optional); a date is the date of such
text (`'2001-02-03 04:05'` is 2001-02-03); a time of day is `HH:mm`, seconds and their fraction optional. Months, days, hours,
minutes and seconds may have one digit (`2026-6-3 9:05`), as there is one way to read them; an offset's have two, and a year four. A date in another order or with
other separators (`2026/6/3`, `3-6-2026`) is read by a format alone (`StrPTime`). A fraction has seven
digits at most, .NET's. Other text
does not convert (a non-strict `Cast` gives null; the pass that knows the types makes it `StrIsoTemporal`, which a
backend reads as it can). Text converts to a number where it is exactly a value of the type,
and is never rounded: an integer and a decimal are digits with an optional sign, point and exponent (`12`, `-1.50`,
`1e3`) whose value has no places for an integer (`1.0` is 1, `1.5` does not convert) and no more than the scale and
the precision of a decimal; a floating type takes the nearest value, and `inf`, `infinity` and `nan` in any case; a
boolean is `true` / `false`, `t` / `f`, `yes` / `no`, `y` / `n` or `1` / `0` in any case. The text is read whole: a frontend that allows
space around it trims it first (SQL does). A value cast to text is: an integer's digits behind a `-`; a decimal with
all the places of its scale; a floating value's shortest digits that read back as it, with a point or an exponent
(`2.0`, `0.00001`, `1e+16`, `1.5e-7`; `NaN`, `inf`, `-inf`); `true` / `false`; a date as `yyyy-MM-dd`; a time without
a zone as its date, a space and `HH:mm:ss`, then the fraction of its second without zeros at its end, where it has
one; a time of day as that without the date. A non-strict `Cast` between numeric types other than decimals (see Decimals) wraps on overflow, as .NET's unchecked conversion does:
`(byte)300` is 44, where the engine would give null. A floating value converted to an integer truncates and
saturates to the target's range for every integer type, as .NET 11 does: NaN is 0, and values beyond the
range give MinValue / MaxValue, so `(byte)-2.7` is 0 and `(byte)300.5` is 255. On .NET 10 and earlier,
LINQ to Objects reaches a type narrower than `int` through `int` and wraps (`(byte)-2.7` is 254); the provider
deliberately follows .NET 11. Integer-to-integer narrowing still wraps. The frontend emits this saturation.
A floating value converted to a decimal is .NET 11's `(decimal)x` rounded half to even at the scale (`FloatingToDecimal`; a
non-strict `Cast` is made one), null for NaN and where it does not fit. For the managed engine it is made a `CheckedFloatingToDecimal`
(`[value; guard]`): null where .NET throws, and a number .NET has a decimal for and the type does not hold (1e25) fails the query (`QueryErrorKind.Overflow`). As a `CheckedCast`, SQL's `CAST`, it is the exact
binary value rounded once, half away from zero (0.125 to two places is 0.13), and fails where it does not fit; SQL's
`TRY_CAST` (`RescaleOrNull`, of decimals too) rounds alike and gives null there. (The Polars
backend takes its engine's cast for that one, which multiplies by the power of ten first.)
A date and its days since 1970-01-01, a time and its count in its unit, are cast to each other as they are. A time
cast to a coarser unit is the count at or before it (towards the past, also before 1970), and its date is the day it
is in. Where the target has no value for one (a date whose midnight a count of nanoseconds does not reach, a time in
seconds on a day no date counts), a strict `Cast` fails the query and another gives null: such a value never wraps.

**Text read by .NET's methods.** `ParsedText` is what `T.Parse`, `T.ParseExact` and `Convert.ToT` read of a text by the styles, the formats and the culture the
call names (none: the thread's when the query is compiled): `1,234.5` and ` 12 ` are numbers there, which no `Cast` takes. Null where .NET throws. `ParsedDecimal`
(`[text; guard]`) is the same of a decimal; a number .NET reads and the type does not hold (more than 18 places or 20 digits before them) fails the query (`QueryErrorKind.Overflow`): nothing is
lost without a word. Styles or a format that are none of .NET's fail the query, as they fail every row there. `TextReading.Digits` is `Convert.ToInt32(text, base)`: `FFFFFFFF` in base 16 is -1. An enum's name, several of them
behind commas and its number are read by `TextReading.Member` (`Enum.Parse`), a Guid by `TextReading.Guid`. LINQ emits it for the managed engine alone.

**Enums.** `EnumConvert` is resolved by how the enum is stored (`EnumResolution`): an `Enum`, the names of its members, or
its numbers. An enum the query makes (a constant, a number converted) is an `Enum` where the backend has such a type
(`IBackendCapabilities.HasEnumType`), else its member's name, ordered and compared by the member's value like every column
of names. A number that names no member fails the query (`RequireListed`), where .NET would keep the number.

**Date and time.** A `DateTimeOffset` is stored as a UTC instant, so its members read the UTC value: `Offset`
is zero, and `Hour`, `DateTime` and `Ticks` are the UTC hour, time and ticks. `DtOffsetMonths` moves a date or time by calendar
months, keeping the day unless the month is shorter (then its last day: 2000-01-31 plus one month is 2000-02-29).
SQL's interval of months and of days or times at once (`1 month 2 days`) moves by the months first, then by the rest.
`DtOffsetBy` moves it by a duration. A time of day (`Time`) is a count since midnight, less than a day's: SQL moves it by a
duration round at midnight, whole days and months leave it as it is, and two of them are a duration apart. The frontends move a date by whole days alone.
`DtInZone` reads an instant (a date-time with a time zone) as the wall clock of a time zone: 2021-03-05 04:00 UTC in
`America/Los_Angeles` is 2021-03-04 20:00, a date-time without a zone, whose date and parts are those of that zone. `DtFromZone` is the way back: the
instant the clocks of a zone show a time at, of one they show twice the later one (standard time's), and of one they skip the instant so far behind the
gap (02:30 where they go from 02:00 to 03:00 is when they show 03:30).
`Now` is the instant a run of the query begins, one for all its rows; a backend has it written into the plan before it runs it (`IrOps.AtTime`), and so a filter by it is one by a literal.

**Instants in SQL.** A `TIMESTAMPTZ` is an instant, compared, sorted and grouped as one whatever zone its column names. What clocks show of it, its days, hours and text,
is that of the catalog's time zone (`ISqlCatalog.TimeZone`), UTC unless said, never the machine's; and a `TIMESTAMP`, a `DATE` or a text without an offset that meets one is what
those clocks show. As text it has its offset there (`2024-01-01 23:30:00-05`). Months, and days and weeks written out (`ts + INTERVAL '1 day'`,
`ts - n * INTERVAL '1 week'`), move what the clocks show: noon stays noon where the clocks change between; hours pass (`INTERVAL '24 hours'`). Between two instants lies the time that passed, and an
interval that is a value (such a difference, a `TimeSpan`, the offset of a `RANGE` frame) is a length of time, its days of 24 hours. `date_trunc` to an hour or less keeps the two hours apart that the clocks show alike. (Text is cast to a timestamp type that names a zone by the clocks of that zone, where it says
no offset, and such a value to text likewise; a cast between types with and without a zone takes a time without one for UTC's.)

**Text by a format.** `StrFTime` writes a date-time by chrono's specifiers, with English names; `StrPTime` reads one by those of
`Sazanami/Text/TimeReader`, as DuckDB does: what a format does not say is that of 1900-01-01 00:00, and a text that is not of the format, or names a
day there is not, gives null (the 366th day of a year of 365 among them). SQL's `strptime`, `make_date` and `make_timestamp` fail instead
(`RequirePresent`), naming the text or the numbers. Between two dates there are whole days (a BIGINT in SQL), between two date-times a duration.

## Strings and membership

**Null as the empty string.** `StringConcat`, `ConcatString`, `FormatString` and `ListJoin` follow .NET
`String.Concat`, `String.Format` and `String.Join`. A null operand, argument or element contributes `""`.
The result is never null on account of a null operand.

**Upper and lower case.** `ToUpper` and `ToLower` follow .NET's `ToUpperInvariant` and `ToLowerInvariant`: one character
becomes one character, whatever the culture or its neighbours, so "ß" has no upper case and "Σ" is "σ" at the end of a
word too. The Polars backend maps by Unicode's full rules ("ß" to "SS", "ΑΣ" to "ας").

**Normalization forms.** `Normalize` and `IsNormalized` are .NET's `String.Normalize` and `String.IsNormalized`: Unicode's
forms NFC, NFD, NFKC and NFKD (UAX #15), null for null. `IsNormalized` holds where the text equals itself normalized. Which
characters there are is the version of Unicode the backend knows. A backend that cannot normalize refuses the plan: .NET without ICU
(`InvariantGlobalization`) gives every text back as it is, and must not be asked.

**Accents.** `StripAccents` decomposes a text (NFD), leaves its marks out and composes it again; a letter that Unicode does not take apart (`ø`, `ß`) stays. It goes by a table of
its own, so it gives the same without ICU, where `Normalize` is refused.

**Paths, URLs and sizes as text.** `PathPart`, `PathNames` and `PathJoin` take a path for text and give the same on every system. `PathJoin` writes `/`, leaves `.` out, takes a name away for `..`
(at a root nothing), and is null where a path with a root of its own, or a scheme and host, does not start with what it is joined to. `UrlEncode` keeps ASCII's letters and digits and `-_.~`;
`UrlDecode` leaves a `%` without two digits and a `+` as they are, and is null where the bytes are no UTF-8. `ByteSizeText` counts by 1024 and cuts what is beyond one place;
`ParsedByteSize` wants a unit, counts KB by 1000 and KiB by 1024, and is null for what is no size. `BinaryDecode` is null for a character that is no 0 or 1. SQL fails on these nulls, naming the text.

**Ordinal string order.** Strings compare and sort ordinally, by code point (the UTF-8 byte order), not by
culture: `"Banana" < "apple" < "äpfel"`. This holds for `Sort`, comparisons, `Min` / `Max`, F#'s `max` and `min` of two strings
(null the least, as in F#) and the frontend's `CompareTo` (-1 / 0 / 1). F#'s `compare` of strings stays a callback: it
gives the difference `String.CompareOrdinal` gives (-2 for "a" and "c"), not a sign. .NET defaults to the current culture, so results can differ from LINQ to Objects. A query that
passes a comparer (`StringComparer.CurrentCulture`, for instance) runs as LINQ to Objects under the client
evaluation policy (see Untranslated operators). Code points above U+FFFF sort after U+E000-U+FFFF here, while
.NET's ordinal comparison orders UTF-16 code units.

**Guids.** A Guid is the 16 bytes .NET keeps, in a binary column; equality compares them. Their order is not that of
Guids, so the frontend orders (`Sort`, `<`, `Min` / `Max`, `MinBy` / `MaxBy`) by `GuidOrderKey`, and takes the key of the
least or greatest key to have the Guid back. A backend compares binary values bytewise.

**UUIDs.** A UUID (`LogicalTypes.Uuid`, SQL's `UUID`) is 16 fixed bytes, big end first, as Parquet, Iceberg and Arrow's extension store it: bytewise
order is the order of its text and of .NET's Guids. A column of 16 fixed bytes is taken for one. `UuidOfGuid` and `GuidOfUuid` turn a column of
Guids into one and back: a table of .NET rows gives SQL its Guids so, those inside lists, records and dictionaries too, and rows read back have them as Guids again. Text is a UUID as 32 hexadecimal
digits in any case, 8-4-4-4-12 or without a hyphen, in braces or not; a UUID as text is 8-4-4-4-12 in lower case. `RandomUuid` gives another
one for each row and for each place it is written at; like a callback, no pass writes it at a second place. So does `AscendingUuid`, of version 7: each is greater than all the process made
before, in the order they are made, which over several threads is not that of the rows. `UuidVersion` is the four bits a version has (0 to 15); `UuidTime` is null for any version but 7, and beyond the year 9999.

**Text counts code points.** Lengths, positions and counts of characters (`Length`, `IndexOf`, `Substring`, `Remove`,
padding, indexers) are in code points, neither UTF-8 bytes nor .NET's UTF-16 units: a character beyond U+FFFF
counts once, where .NET counts it twice. Callbacks and client steps see .NET strings, and count as .NET does.
The characters of a text taken by `Take`, `TakeLast` or `Reverse` stay text, and `Count` / `Any` of them count its
code points; other operators over characters (`Skip`, `Where`) make a list of them, and operators read the form they
are given. `StrPosition` (SQL's `strpos` / `POSITION`) counts code points from 1, with 0 for a text that is not there;
`SplitPart` gives the empty text for a part a text does not have, and counts from the last one below 0; `SubstringIndex` is the first or the last
of those parts with the separators between them. A text reversed (`Reverse`) keeps what a reader
sees as one character together (a letter with its accents, an emoji made of several code points): it turns grapheme
clusters around, not code points.
`Slice` takes the characters of a range that the text has: a start below 0 counts from its end, and what of the range lies before the text
is no part of it. What is looked for, replaced or repeated, and where a slice starts and ends, may be the row's own; a null among them makes
the row null. The empty text is found in every text, at its start, and replacing it changes nothing. `CodePoint` and `TextOfCodePoint` are a
character and its number in Unicode; SQL's `chr` fails for a number that is no character's, and SQL's `substr` for a length below 0.
`EditDistance` (SQL's `levenshtein`) and `TextSimilarity` count code points too, as DuckDB 2.0.1 does. Of the latter `DamerauLevenshtein` takes two characters that change places for one edit, with others
between them too (`ca` to `abc` is 2); `Mismatches` (SQL's `hamming`) is null for texts of two lengths and for empty ones, `Jaccard` where either is empty, and SQL fails there; `Jaro` and
`JaroWinkler` are 0 for an empty text, and with a third argument for what is less than it. `Overlay` changes as many characters as it is told, or, without a count and with one below 0, as the
new text has; what of them lies outside the text is no part of it. `GraphemeCount` and `GraphemeSlice` are `LenChars` and `Slice` over the characters a reader sees, those `Reverse`
keeps together: a carriage return and a line feed are one. `ToTitlecase` is .NET's `ToTitleCase` of the invariant culture: a word all in
capitals stays. SQL has no `initcap`: databases disagree on what a word is.

**Formats.** SQL's `format` (Python's and fmt's: `{:>10,.2f}`) and `printf` (C's: `%10.2f`) are read while a query is compiled, so the format is a literal: what is not understood, a value
no place asks for and a place without a value are refused by name. Each value is a `FormattedText`, or its `Cast` to a text where nothing is asked of it. A DECIMAL is written by its digits,
rounded half away from zero (DuckDB makes a DOUBLE of it: 1.255 is 1.25 there), a DOUBLE by its exact value, half to even as C does; an integer has places where they are asked for
(`{:.2f}` of 3 is 3.00). `%s` takes any value. A width counts code points. A null makes the text null.

**Units between two times.** SQL's `date_diff` counts the boundaries of a unit that lie between, `date_sub` the units that have passed whole: a month is full on the day of the month it began
on, or on the last day of a month without such a day (January 31 to February 29 is one). Days and longer units of instants are those of the query's clocks.

**Lengths of time counted.** SQL's `to_days(n)`, `to_hours(n)` and the like, `make_timestamp_ms` and `epoch_ns` fail the query where the product leaves a BIGINT: it never wraps, as a product
of integers does. `ago(i)` is `now() - i`: days and months written out are those of the query's clocks.

**`RandomNumber`** (SQL's `random()`) is from 0 to 1, without 1, another one for each row and each place it is written at. It takes no seed: the order rows are computed in is nobody's
promise. A sample that comes again is `hash(id, 42) % 100 < 10`.

**JSON** is text: stored, compared and read as text, and the IR has no type for it. SQL's type JSON is a mark on a text's type, which a cast sets after it looked (`JsonValid`; a text that is none fails the query, or with TRY_CAST is null), and which its casts, `typeof` and functions of JSON alone ask for. `JsonRead` finds one value in it by a path (`$.a[0]`), and tells of it what is asked: the part of the text as it stands (`->`), a string's text or any other value as it
stands (`->>`; of a JSON null, null), its type, its length, its names, or whether it is there. Of members of one name the last counts (DuckDB: the first). A text that is no JSON (RFC 8259, nothing left out: `NaN` and a comma too many are
none) fails the query wherever the path leads, as other raising functions do on the rows that are reached alone; `JsonValid` does not. Two steps in a row (`j -> 'a' -> 'b'`) are one path.
`JsonReadAll` is the list of all values a path with `*` leads to, empty where there are none. SQL's `from_json` is made of these: a struct of the members (NULL for a missing value or a null), a list of the items (NULL where
there is no array), and `TRY_CAST` of the text of any other value, so `1.7` is no INTEGER (DuckDB: 2).
Of a map it is the names and the values; where a name comes twice, or is no key of its type, the map is NULL. A `CAST` of JSON to a list, a struct or a map, and `from_json_strict`, fail
instead of giving NULL, a null alone is one; a cast to a struct takes an object of its members and no others.

**JSON made.** `JsonMade` writes values of any type as one JSON text, or several as an array or an object. Dates, times and UUIDs are what a cast to text makes of them, in quotes; a DECIMAL of up to
15 digits and a floating number the shortest text of the DOUBLE (`1.5`, `3.0`, `1e-7`), a wider DECIMAL its digits; NaN and the infinities null, as JSON has none (DuckDB writes `NaN`, which
`JsonValid` refuses); bytes the text DuckDB has for them (`\\xAA`). A map is an object of its keys as texts; one of lists or structs has none, nor has an INTERVAL: they are refused. What is JSON already goes in as such.

**JSON changed.** What `JsonChanged` writes has no blanks between its values, no escapes but those a string needs, and numbers in one form: a whole one as it stands, one with a point or an
exponent as the shortest text of the DOUBLE where that has all its digits (up to 15), else as it stands (DuckDB makes a DOUBLE of it). Strings and numbers are equal here where that text is, so `1` is not `1.0`. Of members of one
name the last counts, and it alone stays where it is changed. `MergePatch` is RFC 7396's, of a first value that is no object too (DuckDB leaves the nulls of the second in then). `Put` makes what its path leads through where that is missing: objects, and of an array the
next item; where the path leads into another value nothing changes. `Contains` looks for the second anywhere in the first. A null text gives null, but as the first of a merge or a difference it is nothing: the second is what is made.

`JsonEntries` takes a value apart into rows (SQL's `json_each`, `json_tree`): of each item or member its key (an item's number from 0, as text), its value and what that is, the value again as `atom` where it
holds no others and is no null, and its `id`: how many values and names stand before it in the whole text. `parent` is the id of the value around it, in a tree alone; `fullkey` its own path, which reads it again, `path` that of
the value around it. A value that holds nothing to take apart, or the whole of a tree, is an entry without a key.

**Bytes.** A binary (`LogicalTypes.Binary`, SQL's `BLOB`) is bytes, compared and ordered as such. A `Cast` of a text to it is the text's UTF-8 (SQL's `encode`), one back is null
where the bytes are none (SQL's `decode` fails). SQL casts neither to the other by `CAST`: a text says bytes in more ways than one (`unhex`, `from_base64`). `HexDecode`
and `Base64Decode` are null for a text that says none, on which SQL's functions fail; `unhex` puts a 0 before an odd number of digits. `Digest` is of a binary, and gives one.

**`HashValues`** (SQL's `hash`) is a function of our own, not DuckDB's: users keep what they make with it, so its numbers do not change. Equal integers of all widths are hashed alike, a
decimal as its digits without the point, a REAL as the DOUBLE it is, a text as its bytes; a null has a hash of its own.

**Regular expressions** are .NET's, culture-invariant where case is ignored, and what is taken of a text is of its characters. A search for plain
texts (`abc`, `^abc`, `(a|b)$`, `.*abc.*`) is written as one (`PatternShapes`), over the text in lower case where case is ignored: .NET's `$` stands before a last line feed too. A match
of .NET's may part the two units of a character beyond U+FFFF, which no text here can: it is taken from the character's start. `StrExtract` is null without a match and
for a group that took no part, `StrExtractAll` with a group has a null there. The Inazuma engine gives a pattern ten seconds for the matches of one text and
fails the query then; whether there is a match takes a time linear in the text, but for a pattern with lookaround or a backreference.
SQL's patterns are RE2's, as DuckDB's (`SqlPatterns` writes them in .NET's syntax): `\d`, `\w`, `\s` and the POSIX classes are ASCII, `^` and `$` the ends of the text without `(?m)`,
`.` and a class one code point; lookaround and backreferences are refused by name. Apart from RE2, `\b` goes by Unicode's letters, and an empty match right
behind another is replaced too (`regexp_replace('abc', 'b*', '-', 'g')` is `-a--c-`, as in .NET, Perl and Python). `SIMILAR TO` is of the whole text and takes such a pattern, as in DuckDB;
`~`, `!~`, `~*` and `!~*` are of any part of it, as in PostgreSQL. A `_` of `LIKE` is one code point. `string_split` by a null separator is null.

**Membership of objects.** LINQ's `Contains` compares elements with their type's `Equals`. A class that keeps
`object.Equals` (a plain class, an array) compares references, which the new objects of a query never match: the
frontend refuses such a `Contains` without a comparer, naming the fix (compare members, a record, a comparer).
Records, anonymous types and values compare by value.

**The `nullsEqual` flag.** `InList`, `ListContains` and `IsIn` carry `nullsEqual`.

- When true, a null matches a null element, as in .NET `Contains`.
- When false, a null value gives null, as in SQL `IN`. A null among an `InList`'s literals then is SQL's too: a value
  not found is null. A null in an in-memory collection matches nothing: a value not found is false.
- SQL's `IN` of an empty list (a parameter's; the grammar has none written out) is false, and `NOT IN` true, of a null value too:
  as of a subquery without rows. The frontend writes the constant.

The flag is always explicit. A backend never chooses it.

## Exceptional cases

**Null propagation.** Where .NET would throw, the IR propagates null, as EF Core does. Examples:

- a member or method called on a null string;
- an index out of range (`ListGet`, `SeriesGet`);
- a text searched that is null, or what is searched for in it (`IndexOf`, `LastIndexOf`, `IndexOfAny`: -1 says that a text was searched and has it not);
- a part of a text that starts behind its end, and the character at a place it has none at (`"abc".Substring(7)`, `"abc"[3]`); a part that
  starts within the text and is longer than what is left is what is left, where .NET throws;
- a key a map lacks (`MapGet`), and every map function of a null map (`MapGet`, `MapContainsKey`, `MapLen`, `MapKeys`,
  `MapValues`);
- a failed parse (`StrToDate`, `StrToInteger`: digits behind a sign or none, of the base it is given, without white space;
  a number beyond the type fails too).

**Maps.** A map value holds entries in order; a key is never null and a null key is never found: `MapGet` of a null
key is null, `MapContainsKey` of one is false (null for a null map). `MapGet` finds a
key's first entry (data from Arrow may hold a key twice); a key is found as values inside a value are equal (see
below): NaN finds NaN, -0.0 finds 0.0. `MapOf` builds a map of its `[key; value; ...; guard]` arguments,
a key repeated keeping its first position and its last value. Maps compare, sort, group and join entry by entry, in
entry order: `{a: 1, b: 2}` and `{b: 2, a: 1}` are two values.

`MapOfEntries` (`[entries; guard]`) builds one of a list of structs of two fields, the key and the value, by the same rules: a
null entry fails as a null key does, and of a null list the map is null.

**A null key fails `MapOf`.** A key that is null in a row fails the query, as SQL engines refuse such a map (Spark's
`NULL_MAP_KEY`, DuckDB, Trino): `MapOf` comes from the SQL frontends alone, and the rule of null where .NET would
throw does not reach it. It is a raising expression (`ScalarExprOps.raises`) unless every key is a literal that is
not null: it fails only on rows its plan position reaches (see Rows a raising expression sees), and only where its
guard, the last of its arguments (`[key; value; ...; guard]`), is true (see Guards); elsewhere the map is null and no
key is looked at. (A switch of policies as Spark's `spark.sql.mapKeyDedupPolicy`, for null and repeated keys, may come
later.)

**Lists, structs and maps as values.** One rule orders them and says when two are equal, for comparisons, sorts,
grouping keys, `Distinct` and join keys alike:

- a list compares item by item, in order; where every item of the shorter one is equal, the shorter comes first
  (`[1, 2]` before `[1, 2, 0]`, the empty list before every other);
- a struct compares field by field, in the order of its fields;
- a map compares as the list of its entries, each entry as the struct of its key and its value;
- an item, a field or a value inside one is compared as a grouping key is: null equals null, every NaN is one value and
  the largest, -0.0 equals 0.0, strings by their bytes;
- **a null inside a value is the smallest**, whatever the sort says: `[1, null]` comes before `[1, 0]` ascending and
  after it descending. A sort's nulls-first or nulls-last places only the rows whose whole value is null. (Engines differ
  here: DuckDB and PostgreSQL take a null inside a value as the largest; Spark, Polars and .NET's comparers as the
  smallest.)

A whole value that is null follows the rules of every other value: a comparison with it is null, as a grouping key it
is one key, and a join's `nullsEqual` decides whether it matches. A grouping key of such values comes back as every key
does, as it was compared: a zero without its sign and one NaN, inside the value too.

Two values are compared only where they are of one type: lists of the same items, structs of the same fields in the
same order, maps of the same keys and values. In SQL a comparison of two others is refused, naming both types (two
structs with their fields in another order too: they are not paired by name), and not answered with false. Lists whose
items meet in one type (`INTEGER` and `DECIMAL`) meet in the list of it: the frontend converts their items (`ListEval`).
Structs with the same field names (case aside) in the same order meet likewise, field by field, under the first one's
names; the frontend writes the conversion out (`CASE WHEN s IS NULL THEN null ELSE AsStruct(..) END`). DuckDB pairs
fields by name there and fills what is missing with nulls: a name mistyped would give other rows without a word. SQL's
`CAST` to a struct type, which says what is wanted, does pair by name: a field the struct lacks is null, one the type
lacks is dropped, and two structs with no name in common are refused. Structs are equal or not and are sorted; `<`,
`BETWEEN`, `min` and `max` of them are refused in SQL, engines differing in where a null field stands.

**Structs made and read.** `AsStruct` makes a struct of its arguments, a field each, named by its alias (a column: by
its name): it is never null, whatever its fields are. A field read (`StructFieldByName`, `StructFieldByIndex` counted
from 0) gives the field's value, and null where the struct itself is null. An element that may be missing (the other
side of an outer join) is `CASE WHEN test THEN null ELSE AsStruct(..) END`: a null struct, not a struct of nulls.

**`ListGet`.** The item at an index counted from 0; an index outside the list gives null (see Null propagation). An
indexer of the frontends (`xs[i]`) is this function. An index below 0 names no item: the last item (`xs.Last()`) is the one at
the list's length less one.

**A list's sum, mean, least and greatest item.** `ListSum`, `ListMean`, `ListMin` and `ListMax` of a null list are
null. Null items are passed over. The sum of a list without an item that is not null is 0; its mean, its least and its
greatest are null (.NET raises for an empty sequence). A sum is of the items' type (of integers of fewer than 32 bits:
Int64; of decimals: 38 digits at their scale): integers wrap, as arithmetic does, and the frontend's `Sum` of a list of
`int` or `long` is checked as a group's is (see Checked sums): the items cast to a list of `Int64` or of `Decimal(38, 0)`,
summed there and narrowed back by `CheckedNarrow`, which fails where the total leaves its range. A sum of decimals whose total has more than 38 digits fails
(`QueryErrorKind.Overflow`) for a row whose value is read, as decimal arithmetic does: not on a row of a `Conditional`'s
other branch, and whatever the sums on the way to the total were. The items of a sum of floating values are added in
their order, Float32 ones as doubles. A mean is a Float64; only numbers have a sum or a mean. (.NET's `Average` of a list of decimals is a
decimal: the frontend writes the sum over the count of items that are not null, for a backend that calls nothing back.) The least and the greatest pass a NaN over unless every item is one; strings compare by their bytes, false
comes before true. (.NET's `Min` of floating values is NaN as soon as one is: the frontend says so around `ListMin`.)

**`ListMode`** is the item that comes most often, equal as values inside a value are (every NaN one value), null items passed
over: of several that come as often the least in the order of those values, or with its flag the greatest. It is null
without an item that is not null, and for a null list. The aggregate `Mode` is the same of a group's values (SQL's `mode(x)`).

**`ListContains`** compares as values inside a value do (a NaN is found among NaNs, -0.0 is 0.0). Of a null list it is
null. See the `nullsEqual` flag for a null value: with it, a list with a null item holds it; without, the answer is null.
SQL's `list_contains` is false of a list without items, whatever the value, as `IN` of an empty list is: the frontend writes the test.
`ListPosition` compares so too, and gives the number of the first such item, from 1: a null value is found at a null item.
Where the list has none it is null, as for a null list.

**`ListJoin`** of a null list is null, and with a null separator; a null item is the empty string (see Null as the empty string). The separator is a literal or a value of the row (the Polars backend takes a literal alone). With its
`skipNulls` flag (SQL's `array_to_string` and `string_agg`) a null item is left out, and its separator with it: a list
without an item that is not null joins to the empty string.

**`ListOf`** makes a list of its arguments, an item each, in their order: never null, a null argument a null item.
An argument that is a list is an item too, whole: its items are not taken out of it.
Its items are of one type: decimals of several scales, inside lists too, are widened to the largest (checked, see
Decimals); a null and a list without items take the type of the others.

**Lists of a fixed size.** That each list has `n` items is said by the type (Arrow's `FixedSizeList`, SQL's `FLOAT[3]`), not
by the values, which are lists as others. What only moves values keeps it: a filter, a sort, a key, an aggregate that gives
one of the values, a `Conditional` or a `Coalesce` of two of the same size. Every function of lists takes them as lists of
any number of items, and what it makes is one of those, `ListReverse` and `ListSort` too. Of two sizes, or beside lists
of any, they meet as lists of any: in a `Conditional`, a `Coalesce`, a `Union`, and a comparison, in which lists of two sizes
are not equal. A cast to lists of any changes nothing; one to a fixed size looks at each list: a checked cast fails where a
list that is reached has another number of items (`QueryErrorKind.Overflow`), a cast that is not strict gives null there.

**Lists made of a list's items.** Of a null list each is null.

- `ListHead` and `ListTail` give the first and the last `count` items, `ListSlice` those from `offset` on (counted from
  0), `length` of them at most: a count, an offset or a length below 0 is 0, one past the list reaches its end, a null
  one gives a null list.
- `ListReverse` gives the items from the last to the first.
- `ListSort` puts them in the order of values inside a value (a null item first, NaN the largest; with its flag the
  other way around), equal items in the order they had.
- `ListUnique` gives each item once, in the order of its first place; equal as values inside a value are (a null and
  a null, every NaN and another, -0.0 and 0.0).
- `ListUniqueBy` takes a list and one of keys, a key for each item, and gives the items whose key no item before has, in their
  order; keys are equal as the items of `ListUnique` are.
- `ListGroupBy` takes a list and one of keys likewise, and gives the items of equal keys together: a list of lists, one for each key, in
  the order of its first item, its items in the order they had. A null key is a key. A list without items gives one without lists.
- `ListSelect` takes a list and one of numbers (Int64) and gives the items of these numbers, from 1, in the order of the numbers and as often as
  they are there: a null item for a number that names none (0, one below it, one past the list) and for a null one. Null where either list is null.
- `ListIntersection`, `ListUnion` and `ListDifference` give the items of the first list that the second holds too, those
  of the first and then those of the second it does not hold, and those of the first the second does not hold: each
  once, in the order of its first place. Null where either list is null.
- `ListConcat` gives the items of the first list and behind them those of the second, every one as often as it stands
  there. Null where either list is null.
  Of these four, lists of decimals of two scales are widened to the larger, as the items of a `ListOf` are.
- `ListZip` puts lists side by side: a struct of their first items, one of their second ones and so on, the fields named by
  the arguments' aliases. As many as the longest list has, with nulls for what another lacks, or (`shortest`) as the
  shortest. A null list beside another is one without items; where every one is null the result is.
- `ListNumbers` gives the numbers of the items, from 1. Beside its list (`ListZip`) it numbers the items: what SQL's
  `WITH ORDINALITY` and the second name of a lambda (`(x, i) -> ...`) are made of.
- `ListIndices` makes of a count the list of the whole numbers from 0 up to it. With `SeriesCount`, how many numbers a step apart
  lie between two others, it is SQL's `range` and `generate_series` of a row's values: the numbers are worked out of the indices
  (`first + index * step`, which does not leave Int64), in FROM behind an `Explode`, for which no list needs to be made.
  Dates are made of whole numbers too: by days the days since 1970-01-01, by months or years the months from the start, whose `DtOffsetMonths`
  each date is (January 31, February 29, March 31: worked out from the start, never from the date before it).
- `ListFlatten` gives the items of a list's lists one behind another, one level alone: a null list among them has no items.

SQL's `list_has_any` is whether the `ListIntersection` has an item, `list_has_all(a, b)` whether the `ListDifference` of `b`
and `a` has none: a null item is an item, equal to a null one, in both as in `list_intersect` and `list_distinct`.
`list_where` is the `ListSelect` of the places where the mask is true, `list_resize` one of the numbers up to the size (or the head of the list with
the value behind it, that often); `list_grade_up` numbers the items (`ListZip`) and sorts them with their numbers, in the order of `list_sort`.
`list_append` and `list_prepend` are a `ListConcat` with a list of the one item, null too; of a null list the item alone.

The Polars backend refuses `ListZip`, `ListUniqueBy`, `ListGroupBy`, `ListNumbers`, `ListIndices`, `SeriesCount`, `ListPosition`, `ListSelect` and `MapOfEntries`.

Strict materialization then reports a null that reaches a non-nullable member.

**Vectors.** `VectorDistance` (`[first; second; guard]`) takes two lists of Float32 or two of Float64 items (the frontends cast)
and gives a value of the items' type: the Euclidean distance, the cosine similarity or the inner product. Null where either
list is null. Two lists of different lengths, and a null item in either, fail the query on a row that is reached
(`QueryErrorKind.InvalidOperation`): a vector without one of its numbers has no distance, and leaving the item out would
compare the others with the wrong ones. Without items the distance and the inner product are 0 and the similarity is null
(.NET's `Distance` and `CosineSimilarity` throw there). A NaN item gives NaN, and so does the similarity of a vector of zeros.
The similarity lies in [-1, 1], also where rounding takes the quotient past it, so that `1 - similarity` is never below 0 (.NET's
does not). The order in which the products are added is the engine's: the last digits may differ from one machine to another.

**Functions of a list's items.** `ListEval`, `ListFilter`, `ListAny` and `ListAll` take a list and a body, which is worked
out for each item: it reads the item as the column `""`, and any other column as that of the row the list is of. `ListEval` gives the list of
what the body gives, `ListFilter` that of the items it is true for, `ListAny` whether it is true for one of them, `ListAll`
whether it is for every one (true of a list without items). A null answer of a condition is no true one. Of a null list
each is null. A body inside a body reads the item of its own list as `""` and that of the list around by a name of
its own (`ScalarExprOps.elementName`; the Polars backend refuses that), beside the row. An aggregate in
a body is one of the group's rows, not of the items (the Polars backend refuses it), and a subquery there reads no item.

`ListFold` leads a state through the items of a list, one after another: `[struct; body]`, the struct one of the list (its field `items`) and
the first state (`state`), the body the next state, worked out of a struct (`""`) of the item (`item`), the state so far (`state`) and the item's number (`number`, from 1). A list
without items gives the first state, a null list null. Without a `state` in the struct the first item is the first state (the body begins with the second, whose number is 2), and a list without
items gives null: that it fails the query is an `AssertCount` of the frontend's. A null item is an item, and
a null state goes on as one: what becomes of it is the body's to say. The state keeps the type it begins with, which
the frontends give the body too (a cast): LINQ's `Aggregate(seed, f)`, SQL's `list_reduce`. An item the body fails on fails the query, whatever items come behind it, which are not reached.
The Polars backend refuses it.

A body that may fail fails the query on an item that .NET would get to: `ListEval` and `ListFilter` read every item of a
row's list, `ListAny` and `ListAll` in their order up to the first that settles the answer. A failing item behind that one
does not fail the query, and none does of a row that is not reached (see Rows a raising expression sees). The conditions of the row
are not looked at for each item: where a frontend's language skips such a function (see Guards) the list is made null there.

**`AssertCount`.** The nodes that raise are `ScalarFunction.AssertCount` (`[count; value; guard]`), `RequireListed`,
`CheckedNarrow` (see Checked sums), `CheckedRescale`, `CheckedCast` (see Casts), `CheckedDivide` (see Checked
division), `SeriesCount` and `VectorDistance` (see Vectors). `AssertCount` yields the value when the count (any 64-bit integer: a
row count, an overflow flag) lies in range. Otherwise the query fails with the check's `QueryError`, which the
backend surfaces as the matching .NET exception (`QueryErrorKind`: InvalidOperation, ArgumentOutOfRange, Overflow,
DivideByZero, InvalidCast, and ArgumentNull, whose message is the parameter's name). It has an effect, so it must be
evaluated wherever its value is used, and never constant-folded. Where nothing reads its value it is not evaluated: a
projection that leaves its column out leaves the check out (`CountBy(..).Count()` reads no key, so no key is checked,
where LINQ to Objects, building its dictionary, throws for a null one). A backend that cannot raise answers
`IBackendCapabilities.SupportsAssertions = false`. The frontend then evaluates such subqueries at compile
time and marks the compilation so its plan is not cached.

**No short-circuit.** Expressions are evaluated whole: both sides of `And` / `Or` and both branches of a
`Conditional`, for every row. The raising functions restore short-circuit evaluation row by row with a guard. The count
check of a subquery that reads no outer row is no such row: its one value is computed, and checked, once whenever the
plan runs, even where the logic around it (`false AND ...`, an empty outer relation) would never read it. The check of a
correlated one is made for each outer row under its guard; a row that another condition of the same filter drops
may not be checked, whichever of the two is written first.

**Guards.** `CheckedNarrow`, `CheckedRescale`, `CheckedCast`, `RequireListed` (each `[value; guard]`), `CheckedDivide`
(`[dividend; divisor; guard]`), `MapOf` (`[key; value; ...; guard]`), `MapOfEntries` (`[entries; guard]`), `VectorDistance` (`[first; second; guard]`), `SeriesCount` (`[first; stop; step; guard]`), `JsonRead`, `JsonChanged`, `JsonEntries` and `AssertCount` raise only on rows
where their guard, a Boolean in the operands' context, is true; elsewhere (false or null) they are null and never
raise. The guard is the node's whole precondition, so a backend or a pass may evaluate the node on more rows than
its plan position reaches (split conjuncts, reorder them, push them, merge filters) without raising more. The
frontend owns the guard: it conjoins every condition under which its language does not reach the node:

- the test of a `Conditional` for its then-branch (`Coalesce [test; false]`), its negation for the else branch;
- the left side of `And` for the right (`Coalesce [left; true]`), of `Or` its negation (`Not (Coalesce [left; false])`);
- for each argument of `Coalesce` after the first, that every earlier one `IsNull`.

A guard over aggregates guards a node over aggregates; a node inside an aggregation's or a window's argument is
guarded by the conditions inside that argument only. Literal true guards nothing (a node over all the rows). The frontends run `RaisingGuards`
right after binding (after enum resolution, which emits `RequireListed`), before the optimizer, on plans and on lone
expressions alike.

**A filter's input.** Every conjunct of a `Filter` sees the filter's whole input: one that reads other rows (a window,
an aggregate) is not evaluated on only the rows the other conjuncts keep.

**Rows a raising expression sees.** An expression that may fail the query (`ScalarExprOps.raises`: the raising
functions and user functions, which may throw) is evaluated only on rows its plan position reaches,
never on rows a filter or a join beneath it removes. Passes keep it there: predicate pushdown does not move such a
predicate below a filter or a join (one that reads such a projected value or grouping key stops right beneath the
projection or grouping), join reordering does not move such a
filter between joins, and eager aggregation neither aggregates such an argument early nor moves joins below such a
filter. A backend must not merge such a predicate into the filters beneath it either (the Polars backend computes it
as a column first). It may skip rows that a filter or a join above it, or another conjunct of its own filter, removes: a
predicate that cannot fail may still move below it, and the conjuncts of a filter that cannot fail filter first.
C#'s `&` is therefore not distinguished from `&&` here (LINQ to Objects evaluates both sides of `&`).

**Checked division.** `CheckedDivide` is ANSI SQL's division (Spark's with `spark.sql.ansi.enabled`), where the
arithmetic `Divide`, `TruncatedDivide` and `Modulo` give null (see Arithmetic). Its kind (`DivisionKind`) is the
quotient (`Divide`: floating values, or decimals rounded half away from zero at the result's scale), the truncated
integer quotient (`IntegerDivide`) or the truncated remainder (`Remainder`, the dividend's sign). A null operand gives
null. On a guarded row with a non-null dividend, a zero divisor (0 or -0.0, for floating values too) fails the query
with `QueryErrorKind.DivideByZero`, and a quotient beyond the result type (`MinValue` div -1, a decimal beyond its
precision) with `QueryErrorKind.Overflow`; `MinValue % -1` is 0. It has an effect, as `AssertCount`: never
constant-folded.

**Checked rescale.** `CheckedRescale` is ANSI SQL's `CAST` to a decimal: a decimal as the function's
decimal type, rounded half away from zero at its scale (`2.5` as `DECIMAL(3, 0)` is 3, `-2.5` is -3). On a guarded
row a result beyond the type's precision (`9.995` as `DECIMAL(3, 2)`) fails the query with `QueryErrorKind.Overflow`.
Null stays null.

**Guarded UDFs.** The frontend restores C# short-circuit evaluation for managed UDFs. A UDF on the right of
`&&` / `||` / `??`, or in a `?:` branch, receives the guard (the left side, its negation, the left's null test,
the test or its negation) as one more input. It is invoked only on rows where the guard is true, and yields
null elsewhere, which the guarding operator discards. A guard that aggregates or reads a window is not
applied.

**Untranslated operators.** A query operator the frontend does not translate (an overload with a comparer, an
unknown operator) sends the whole query to LINQ to Objects under the client evaluation policy. It is never
skipped.

## Rows and order

**Order is kept unless a node says otherwise.**

- `Filter`, `Project`, `WithColumns`, `Rename`, `WithRowIndex` and `Explode` keep input order.
- `Reverse` gives the rows from the last to the first, `SkipLast` all but the last `count` (none, where there are no more).
- `HorizontalConcat` puts the first rows of its inputs side by side, then the second ones and so on; the columns of an
  input that has ended are null. No two of its inputs have a column of the same name.
- `Sort` is stable. `NullsLast` places nulls. With `AllowUnstableOrdering`, and in every query of SQL, whose `ORDER BY` leaves ties open, the order of tied rows is unspecified, so the order of a sort's input is not
  observed and the optimizer may reorder the joins and groupings beneath it.
- `Union` lists the left rows, then the right. Its inputs have the same column names, which a backend matches by
  name; only single-column inputs are matched by position. A column of two number types takes one that holds the
  values of both (a count and `-1`, an `Int64`); of two other types, the left one's. When an object element's sides assign different
  members, the frontend completes each side with the other members at their type's default.
- `GroupBy` keeps first-appearance order only with `maintainOrder`. `Distinct` with it gives the rows it keeps in
  input order, each at its own place (the last of equal rows where that row stood; `Any` keeps the first then);
  without it in no order. `GroupOrderRelaxation` clears the flag where nothing observes the order.
- A known order: what the plan itself tells of its rows' order (a `Sort`'s keys, and what the nodes above keep of
  them) is derived by `KnownOrder`. A `Sort` whose rows come in its order already is taken out of a complete plan:
  being stable, it would give them as they are. With `AllowUnstableOrdering` only a `Sort`'s own keys are known of
  its rows, and a `Sort` by keys leading them is taken out all the same: the rows as they are is one of the orders it
  may give.
- An order a source says (`ISourceOrdering`): the rows of a `Scan` come as the source gives them, and a source may say
  what they are sorted by. It is no statistic: a `Sort` is taken out by it, so it is leaned on only for a backend that
  has the source check it as it reads (`IBackendCapabilities.ChecksSourceOrder`). The plan then comes with the slots of
  the sources leaned on, and gives the query's rows only where those come as they say: a source that checks its order
  fails the query, naming the row, where they do not; one that is trusted gives wrong rows. Plans kept for other sources of the same columns (the
  LINQ plan cache) lean on none.
- Joins:
  - `Inner` and `Left` keep left order, then right order among a row's matches.
  - `Semi` and `Anti` keep left order.
  - `Full` keeps the order of an inner join, then lists the right rows without a match, in right order.
  - `Cross` lists, for each left row in order, the right rows in order.

  Each holds with the join's `maintainOrder`; `GroupOrderRelaxation` clears it where nothing observes the order.

  Constant-key left joins rely on this to attach one-row plans without reordering.
- A `Shared` input is computed once, and every node of its id yields those rows in that order. Two runs of an input whose
  order nothing fixes could differ in their row numbers, or in the rows a `Limit` takes.
- `Limit` takes `count` rows after `offset`; a negative offset counts from the end (`-3` starts at the third last row).
  Where there are fewer rows than that, those missing before the first count as taken: `Limit` 1 at `-3` of two rows gives none,
  `Limit` 3 at `-3` gives both.

**Expressions that read other rows.** Window, rank, cumulative and other frame functions
(`ScalarExprOps.dependsOnOtherRows`) are evaluated over the whole input of the `Project` / `WithColumns`
that computes them. A `Filter` above that node never changes their values, so predicate pushdown must not
move a filter below it.

**Windows.** `Window(e, partitionBy, orderBy, frame)` gives each row the value of `e` over the rows of its partition: those
whose `partitionBy` values equal its own, as grouping keys are equal (all rows without `partitionBy`), in the order of
`orderBy`, or in the input's without one. In `e`

- an aggregate reads the rows of the row's frame, and skips nulls as everywhere: SQL's running `SUM` is a `SumOrNull` over
  the rows from the partition's start to the row;
- a function of the rows (a rank, a shift, a cumulative function) reads the whole partition. Its window has the `Partition`
  frame;
- everything else reads the row itself.

An aggregate in a window is none of the node's rows: a `Project` of windows gives a row for each of its input's.

**A partition's rows as a group's.** Without an order and over the whole partition, `e` may be what is made of a group's rows
alone: a list of them (`Implode`, `List`), an aggregate over steps or of the rows a condition holds for, `MinBy` and `MaxBy`. Each row has the
value a `GroupBy` of the partition would, in the order of the rows as they come where it depends on one. (A list for every row
is as many items as the squares of the partitions' rows: a block of rows that holds more than 2^31 fails by name.)

**Order within a window.** Rows tied on `orderBy` come in an order the backend chooses, so a frontend that needs their input
order among ties makes the row number the last key. Rows tied on it are *peers*; without `orderBy` all rows of a partition
are. Whatever treats peers alike (`Groups` and `Range` frames of aggregates that read no order, `Rank` but for `Ordinal`)
does not depend on the input's order: a window of it reads none (`GroupOrderRelaxation` frees the order beneath it).

**Frames.** `Partition` is the whole partition. `Between(unit, start, finish)` holds the rows from `start` to `finish`, both
with it. An end is a distance from the row in the direction of the window's order: negative before it, positive after it,
`None` the partition's end on that side. A frame past the partition's ends holds the rows inside it; one without rows gives
an aggregate over none (`Len` and `Count` 0, `First` null). The distances count

- `Rows`: rows, 0 the row itself;
- `Groups`: groups of peers, 0 the row's;
- `Range`: values of the window's one order key, 0 the row's peers. The units are those of the key's type: an integer's, a
  decimal's in its last place, a date's in days, a timestamp's in its unit. A key plus a distance does not wrap. A
  descending key counts downwards. A null is no distance away from a value: the frame of a null key holds the nulls,
  whatever its distances, and that of a value holds the nulls only where it has no end on their side. Floating keys and
  several keys have peers and no distances but 0.

`Excluding(frame, excluded)` is a frame of the two other kinds without the row itself (`CurrentRow`), the row and its peers (`Group`), or its
peers but not itself (`Ties`), those of them that were in it.

`First` and `Last` over a frame are the values of its first and last rows, whichever of several peers the backend puts there.

`List` over a frame gives each row its frame's values in the window's order, nulls among them. A list, a first and a last value may be of the rows a condition is true for (`Filter`), the latter two in an order of
their own (`SortBy`): of rows tied in it the first, or the last, in the window's. What is made of all the values of a group (`Median`, `Quantile`, `Mode`, `MedianDeviation`, `Counts`, and a distinct aggregate)
comes to what the list of the frame's values would: of a distinct one each value counts once. A distinct sum or mean of floating values is added up in the order of the values.

The engine's time follows the rows, not the frames' sizes, but for what is as large as the frames (a list, a histogram by the different values of each), the distinct values of such a list and the mode of structs.

**Ranks.** `Rank` without arguments is the row's in the window's order, from 1: with `Min`, `Max` and `Average` by the number
of rows before its peers, with `Dense` by the number of groups of peers, with `Ordinal` the row's number (without `orderBy`
in the input's order). Null keys rank where the order puts them, as other keys do. `Rank` with `[value; descending]` ranks
the values that are not null among each other, NaN above every number, and is null for a null; it reads no window order.
`Ordinal` numbers tied rows in an order the backend chooses, and `Random` ranks them at random.

**Shifts.** `Shift [value; n]` is the value `n` rows before the row in the partition's order (after it for a negative `n`),
null outside the partition. `ShiftNonNull [value; n]` counts only the rows whose value is not null: the n-th such value
before the row, null where there are fewer; with `n` 0 it is the row's own value.

**Cumulative functions.** `CumSum`, `CumMin`, `CumMax`, `CumProd` and `CumCount` give each row a value over the rows up to it (from it on
with a second argument of true). They are the public API's functions; a running aggregate of SQL is an aggregate over a frame.

- `CumCount` counts the values that are not null, and is never null.
- The others are null where their input is, and go on after it. `ForwardFill` is the last value that is not null at or
  before the row.
- `CumMin` and `CumMax` pass over NaN once a number was seen: NaN only while every value so far is. Booleans too are
  ordered: false before true.
- `CumSum` has the type of a `Sum`: 38 digits for decimals, `UInt32` for booleans.

**Frames by an index.** `RollingWindow(offset, length)` aggregates, for each row, the rows of its window partition whose index
(an Int64 column ascending in the window's order) lies in `(index + offset, index + offset + length]`: rows with
equal indexes share their frames, and a frame reaching past the partition's ends holds the rows inside it (none: the
aggregate over no values). `WindowFrames` writes frames bounded at both ends with it.

**Engines without frames.** A backend that says so (`IBackendCapabilities.RunsWindowFrames`) runs every window in functions it
has: as it lowers a plan, which the passes read with its windows, `WindowFrames.expand` replaces frames, ranks by the window's order and `ShiftNonNull` by cumulative functions, ranks
of values, `RollingWindow` and groupings of the peers joined back. The values are the same, but for `Range` distances
of keys of 2^62 or more (a decimal's in its last place; a nanosecond timestamp from 2116 on), which these forms do not
hold. What has no such form (a
running `Median`, distinct aggregates and lists over a frame) is refused by name, by the SQL front end as the query is bound.

**Order-reading aggregates.** `First`, `Last`, `FirstNonNull`, `LastNonNull` and `List` read their input's order, so a pass must keep every order
guarantee beneath them. `GroupOrderRelaxation` frees order only under order-free aggregates. `Counts` of `MostFrequent` reads it too: it
decides between values that are as frequent.

**A group's values as a list.** The aggregate `List` gives the values of its argument over the group's rows as one
list, in the rows' order, nulls among them; its type is the list of the argument's type. Among a `GroupBy`'s aggregates
a list of the group's values is written as `List`, not as a bare value of each row (which the Polars backend alone
would read as one). `Implode` over a value is the same list where a function over a sequence is wanted. A group's list is
never null: over no rows (no keys, no rows) it is a list without items.

**An aggregate of the rows a condition holds for.** The argument of an aggregate (or of `Implode`) may be `Filter` of a
value by a condition, each of one row: the aggregate reads the rows the condition is true for, not those it is false or
null for (`g.Where(p).Sum(v)`, SQL's `FILTER (WHERE p)` on a list). A group left without such a row is a group without
rows to that aggregate: a list without items, a sum and a count of 0, no mean, no least and no greatest value, no first
and no last one. `First` and `Last` take the first and the last of those rows, whose value may be a null of its own;
a distinct `Count` counts their values, a null one of them.

**A group's list over steps.** The argument of `Implode` (or of `List`) may be a value under steps over the group's
rows. The steps run in the order they are written, each over the rows the steps before it left, as they left them:

- `Filter` by a condition keeps the rows it is true for (above; one inside another keeps the rows both hold for);
- `Filter` by `IsFirstDistinct` of a value keeps the first row of each value, a null one of them (of the list's own
  value: each value once, at its first place);
- `SortBy` puts the rows in the order of the keys, as `Sort` puts rows: a null key where the order says, rows that tie
  in every key as they were (a `SortBy` right over a `SortBy` orders by its own keys first);
- `Slice` keeps some rows by their number: from `offset` on (below 0: so many before the end), `length` at most; the
  start and the end both stay within the rows (`Slice(-5, 2)` of three rows keeps none, `Slice(-4, 3)` the first two);
- `ReverseRows` turns them around.

A condition, a key and the values taken once are written under the same steps as the value before theirs, step for
step (`g.Where(p).OrderBy(k)` is `SortBy(Filter(v, p), [Filter(k, p)])`), and are computed on the rows the conditions
before them left alone: what would fail on a row a condition leaves out does not fail the query. The value is
computed on the rows all the steps leave, so that `g.Take(3).Select(x => checked((int)x.A))` fails on no other. The Inazuma engine
refuses by name a condition or a key that may fail (a raising function, a checked conversion) behind a `Slice`
or an `IsFirstDistinct`: which rows those leave is known of no row alone. Under `Min` and `Max` the distinct values
(`Unique`, or the aggregate's distinct flag) are all the values.

**The value of one row of a group.** `First` and `Last` (and `FirstNonNull`, `LastNonNull`) over the same steps take
the first and the last of the rows the steps leave, in the order they put them (`g.OrderBy(k).First()` is `First` of
`SortBy(v, [k])`, SQL's `any_value(v ORDER BY k)` is `FirstNonNull` of it); no row left: null. `MinBy(v, k)` and
`MaxBy(v, k)` give the value of the row whose key is the least or the greatest, of the first such row; rows without a
key are passed over, and with no key at all the result is null. (The Inazuma engine takes them as `First` of the rows
with a key in the key's order; it refuses a bare floating key, which the frontends order by `FloatOrderKey`.)

**An aggregate over steps.** Every other aggregate over the same steps (`g.OrderBy(k).Take(3).Sum(v)`) is the aggregate of
the rows the steps leave, as if they were the group: a sum and a count of 0 where none is left, no mean, no least and no
greatest value. A value computed from values under the steps, all under the same ones (a cast of what `Slice` leaves), is
that value of each row left. The Inazuma engine makes it of the list of those values. A distinct sum, mean, `Std`, `Var`, `Median` or `Quantile` is that of a list of each value once.

**Aggregates read a value per row.** The argument of an aggregate, of a shift or cumulative function, or of a function over a sequence (`Filter`,
`Slice`, `SortBy`, `Implode`, `Unique`, ...), has one value for each row of the group, partition or input, also when it
reads no column: `Sum` of the literal 4 over three rows is 12, over no rows 0.

**Aggregates skip nulls.**

- `Sum` over no values is 0; `SumOrNull` (SQL's `SUM`) is null.
- `Mean`, `Min`, `Max`, `First`, `Last` and `Median` over no values are null.
- `Count` counts non-null values, `Len` rows, both as a `UInt32`: the frontends cast to the type they promise (LINQ's
  `Count` is an `Int32`, its `LongCount` an `Int64`, SQL's `COUNT` an `Int64`). A distinct `Count` counts null as one value.
- `Sum` and `SumOrNull` add integers of 8 and 16 bits as `Int64` and booleans as `UInt32`; other values keep their type
  (a decimal's precision aside, see Decimals), and integers wrap in it. The last bits of a floating `Sum` or `Mean` may
  depend on the order of the rows and on how a backend splits them.
- `First` and `Last` take the first and the last row's value, null or not; `FirstNonNull` and `LastNonNull` (SQL's
  `first_value` / `last_value` `IGNORE NULLS`) the first and the last non-null value, null when there is none.
- `Median` and `Quantile` go by the values in order, NaN the largest. `Quantile` with `Linear` lies a fraction p of the way from
  the first to the last of n values, at the place p(n - 1) counted from 0: that value, or between it and the next by what is left
  of the place (between two equal values that value itself, an infinite one too); `Median` is that for p = 0.5, of any numbers, a
  `Float64`. `Quantile` with `Equiprobable` is one of the values, in their type: the first whose share of them reaches p as it is
  written (the value at place ceil(pn) - 1, the first for p = 0), so 0.07 of a hundred values is the seventh.
- `Std` / `Var` with ddof d are null with at most d values. As for a floating `Sum`, the last bits may depend on the order of
  the rows; an infinity or a NaN among the values gives NaN, distances whose squares are beyond a double infinity or NaN.
- `Regression` reads structs of two doubles, y and x, and passes over a row without either; null over no pair. Its last bits
  may depend on the order of the rows. `SquaresX`, `SquaresY` and `Products` add up the squares and the products of the
  distances from the means, `Covariance` is those products by the number of pairs, `SampleCovariance` by one less (null over
  one pair). `Correlation` is NaN where y or x is the same in every pair, and never beyond -1 and 1. Where x is the same in every
  pair (one pair is such), there is no line: `Slope` is NaN, `Intercept` and `Determination` null; where only y is, `Slope` is 0
  and `Determination` 1.
- `Numbers` reads doubles one by one; null over none. `CarefulSum` adds up beside the sum what each addition rounds away, and gives it back at the end: the
  error does not grow with the number of values, and values that cancel each other leave what was added to them (0.1 + 0.2 + 0.3 + 1e16 - 1e16 is 0.6); how the rows are split may
  still decide the last bit. A sum beyond a double stays infinite, infinities of both signs give NaN. `CarefulMean` is that sum by the count, `Product` multiplies the values. `Skewness`
  (corrected for a sample) is null over fewer than three values, `Kurtosis` (the excess over a normal distribution's, corrected so too) over fewer than four, `PopulationKurtosis` (the
  same, not corrected) over one, and each where all values are equal. An infinity or a NaN among the values gives NaN.
- `MedianDeviation` reads doubles: the `Median` of their distances from their `Median`. A distance that is NaN is the largest.
- `Counts` counts each value that is not null, equal as values inside a value are (every NaN one value, -0.0 as 0.0); null over none. `Entropy` is the sum of -p log2(p) over
  the values' shares p of all, `Histogram` a map of each value to its count (`UInt64`) in the order of the values, `MostFrequent n` a list of the n values that come most often, the most frequent first, of those as
  often the one whose first row comes first.
- A `Project` whose projections all aggregate (outside windows) yields exactly one row, even over no input rows. A `GroupBy`
  over no rows yields no rows, and a `GroupingSets` level with an empty key subset still yields its one
  grand-total row.

**A default for no rows.** LINQ's `DefaultIfEmpty` is a `Union` of the rows with a plan of one row, filtered by a count
over the first of the rows (`Limit` 1) being 0. Its nulls are the `First` of a column without rows, which has the column's
type. A `GroupBy` over no rows yields no rows also where no key reads a column.

**Shuffling.** `ShuffleRows` gives a column's rows in a random order, another one each time the plan runs. LINQ's `Shuffle`
sorts by the shuffled row numbers.

**GroupBy `having`.** `having` is an aggregate predicate over a group's rows. It keeps the groups for
which it is true, before anything above the GroupBy runs.

## Reshaping

- **`Explode`** produces one row per list element, rows in input order and elements in list order. Several
  columns explode together and pair their elements, so each row's lists must have equal lengths, or the
  query fails. The frontend explodes one column at a time.
  - An empty list gives one null row with `emptyAsNull`, otherwise no row.
  - A null list gives one null row with `keepNulls`, otherwise no row.
- **`Unpivot`** gives each row as many times as its `cells` have values: the columns of `index`, then a column for each of
  `cells`, holding its first value the first time, its second the second, and so on. Rows come in input order, those made
  of one row one behind the other, as LINQ's `SelectMany` over an array and SQL's `UNPIVOT` give them. The values of a column
  meet in one type as those of a `Coalesce` do. (Polars' own unpivot gives a block of rows for each column: the backend
  takes a list of numbers apart instead.)
- **`JoinAsOf`** gives each left row at most one match: the right row whose `on` key is nearest by the strategy, among
  the right rows with equal `by` keys:
  - Backward: the greatest key <= the left key;
  - Forward: the least key >=;
  - Nearest: the closest key.

  Without `AllowEq`, `<=` / `>=` become `<` / `>`, and Nearest skips a key equal to the left's. A null `on` or `by` key never
  matches, on either side. NaN is greater than every number, as in a sort, and equal to NaN.
  - Of right rows equal in all keys Forward takes the first that came, Backward and Nearest the last. Of two keys at one
    distance, one on each side of the left's, Nearest takes the greater; of two on one side the one next to it, also where both are
    infinitely far from an infinity or a NaN.
  - `Tolerance` is the greatest distance at which a key still matches: a time (`Duration`) for keys that are dates, times or
    durations, the part of it below the keys' unit left off; a whole number of the keys' own values, or of the units a time is
    stored in; a floating number for floating keys. A backend refuses by name what it cannot measure so.
  - `How` says which rows come out. Left: every left row once, the right columns null where it has no match. Inner: the
    left rows with a match. Semi and Anti: the left rows with a match, or without, and the left columns alone. Full: the
    rows of Left, then the right rows that are no left row's match, the left columns null. Right: the rows of Inner, then
    those same right rows. A right row may be the match of many left rows, and is then given with each.
  - With `MaintainOrder` the left rows come in their order, and the right rows given alone behind them in theirs; without
    it in any. The inputs may come in any order: `InputsInOrder` is a hint that both ascend by their `on` keys, nulls first.
- **`GroupingSets`** produces one block per level, in `Levels` order.
  - A level groups by its subset of keys. Groups appear in first-key order where `MaintainOrder` says so, else in
    any, and an empty subset gives one grand-total row. The levels keep their order either way.
  - Keys outside the subset are null.
  - Each level's own literals set their columns, of the type of the first that is not null.

- An object built in place by a `let` (`let key = new { x.A, B = x.B + 1 }`, C# anonymous types of plain values) is an
  entity of the row: its members are the columns they read, or computed columns under names no query can hold.
  - Used whole, it is its members written out: as a group key, a group's element, a join key, or the partition or order
    of a window. `group x by key` and `group x by new { x.A, B = x.B + 1 }` mean the same.
  - It is never null, whatever its members hold (`key == null` is false), also after an outer join and where it is read
    whole in the result.
  - Operators that look columns up by name (`DistinctBy` and the other `By` forms, `Zip`, rollups and grouping sets, as-of
    joins) do not read such a row, and neither is an object nested in another translated: the query
    is refused there, or runs in memory where the client evaluation policy allows it.
- Names carry no meaning of their own. Two lambda parameters may share one (`g => g.Sum(g => g.Price)`, key and result
  selectors of a join), and so may a parameter, a member and a column: renaming any of them, where the language allows
  it, leaves the result as it is.
- A row may hold whole entities beside values (`new { o, Week = 9 }`, a join's `new { a, b }`). A member is always that of
  its path: `x.o.Week` is the entity's, whatever else in the row has the name, also where the rows are a join's other
  side, the second operand of a set operation or a subquery's source. A member whose place in the row is not known is not
  translated; it is never taken for the column that has its name.

## Grouping keys

`GroupBy` and `Distinct` decide which rows share a key with one equality, the one LINQ's `GroupBy`
uses (`EqualityComparer<T>.Default`, anonymous-type keys component by component):

- **Null is one key value.** Rows whose key is null form one group. A composite key matches component by component,
  a null component matching a null component.
- **Floating keys** follow .NET `Equals`: every NaN is one value, whatever its payload or sign, and -0.0 equals 0.0.
- **Strings** are equal when their bytes are (ordinal); **decimals** by value; **date and time values** by the
  instant or count they store.

- **Keys LINQ takes no null for.** `CountBy`, as a dictionary, throws `ArgumentNullException` for a null key: the
  frontend checks a key of text or of a nullable value (`ScalarExprOps.nonNull`, an `AssertCount` of
  `QueryErrorKind.ArgumentNull`). An object the query makes is never null; a missing entity of an outer join stays a
  null key, as its members are null (see Null propagation). `GroupBy` takes a null key as one group.
- **A key's parts are its members the key is made of.** A property the key's type computes from them (`B => A * 2`)
  is no part of it and has no column: a group that reads it (`g.Key.B`) is refused, with the fix (compute it from the
  parts, or read it after the query).

Joins differ: there the join's `nullsEqual` decides whether null keys match (see Joins and keys).

## Joins and keys

A null join key matches a null key exactly when the join's `nullsEqual` is true.

**Equal keys.** Floating keys are equal as grouping keys are: a NaN equals every NaN, and -0.0 equals 0.0. Each side's
column keeps its own bits. Keys of two integer or decimal types are equal when their numbers are. Other pairs of types are
the frontend's to cast; a backend refuses them.

**Columns.** `Semi` and `Anti` give the left's. The other joins give the left's, then the right's in their order, a right
one whose name the left has under it with the suffix; a name taken even so is an error. With `Coalesce`, and with
`Default` in inner and left joins, the right's key columns are left out, and the left's hold the key (in a full join's
unmatched right rows, the right's value). They are when every key on both sides is a column; else none is
(`SchemaInference.coalescedRightKeys`); keys of two integer or decimal types
have the type that holds both there; UInt64 with a signed one has none, and a backend may refuse it. A join other than `Cross` has keys.

**Rows a join drops.** A backend may leave out rows of a join's input that match nothing, where the join drops those (both
sides of `Inner`, `Semi`, the right one of `Left` and `Anti`), before it evaluates what lies between, and need not read
an input at all when the other is empty. An expression that would have failed on such a row then does not fail the query,
as with a row a filter above removes (see Rows a raising expression sees); no other row may reach it. The check on the
number of rows of an uncorrelated subquery is still made (see `Scalar`).

- Explicit LINQ joins use false (`Enumerable.Join`). A composite key is one key column per component, so a null
  component never matches, as in EF Core (LINQ to Objects matches equal anonymous keys, null components included).
- Decorrelated subqueries use true, or false under `UseRelationalNulls`.
- A `GroupJoin` with a result selector is compiled as a projection whose group is a correlated subquery
  (`inner.Where(b => key(b) != null && key(b) == key(a))`): with no null inner key component, a null key matches
  nothing, as in `Enumerable.GroupJoin`.
- Outer joins (`LeftJoin`, `RightJoin`, `FullJoin`): an unmatched side is null when its type is a reference type,
  and `default(T)` when it is a non-nullable struct, as in LINQ to Objects. The frontend marks each such struct
  side with a literal `true` column before the join, and after it rewrites the side's non-nullable value members
  to `marker is null ? default : member`. Reference and `Nullable<T>` members stay null. A matched row's own null
  is not replaced, so strict materialization still reports it.
- .NET 11 tuple joins (no result selector, yielding `(Outer, Inner)`) are compiled with the implied selector
  `(o, i) => (o, i)`, so `pair.Outer` / `pair.Inner` (`Item1` / `Item2` in the tree) resolve to their sides.
- A `Nullable<struct>` side (`Select(x => (T?)x)` before the join) is not folded to `default(T)`: unmatched, it
  is null. `.Value` is a transparent navigation member, and `.HasValue` is the side's presence, the same test as
  `side != null` for a class (a non-nullable value member of the side is not null).
- The same probe serves the row itself in a single-entity lambda (`src.Select(x => (T?)x).Where(x => x.HasValue)`,
  `x != null` on a class row). Accepted deviation: a null in that member's column (data T cannot hold) reads as an
  absent row instead of failing strict materialization. A type with no non-nullable value member is not probed
  (the check runs on the client). Entities are flat columns without a presence bit, so the materializer reads an
  all-null row as a null `Nullable<T>`; a present struct whose members are all null is indistinguishable.
- `side == null` / `side != null` of an entity (a class or record) that a join's side or a row of a join may leave
  out is the column of its first non-nullable value member, which is null only where the entity is missing. An
  entity whose members may all be null has no such column: it is missing where all of its columns are null
  (`ColumnResolver.presenceProbe`), never where one chosen by name or order is, since that one may be null in an
  entity that is there.
- An operand of a `Zip` or of a `SelectMany` over a sequence of its own (a cross join) whose element is an entity that
  may be missing (`lines.Select(r => r.Line)`, a `LeftJoin`'s missing side, a null constant, by `MissingRows`) is
  held whole before the plan is built (`HeldElements.hold`): its last selector returns `ValueTuple.Create(element)`,
  so the entity is one struct column (`Item1`) whose null is the missing element, and the pair's result selector
  reads `held.Item1`. Flat, a missing entity and one whose members are all null would be the same row, and the
  operand's plan, compiled apart (a source slot), cannot tell the pair which it was. A selector reading a holder's
  item builds a row of its own, never a transparent one, and a holder is never a transparent result.
- A side a join may leave out whose entity no member tells (`EntityPacking.isUntold`: every member may be null) gets a
  presence marker, `WithColumns(__sqN_presence = true)` before the join, null exactly where the side is missing: a
  left or right join's missing side unless it is keyed on its own columns (a match needs non-null keys, so a key
  column tells already), both sides of a full join (unmatched rows keep null keys), and a lateral that keeps
  unmatched rows (`DefaultIfEmpty()` without a value). The marker is one of the side's scope members, so it moves
  with the side's columns; it is never a member of the entity: packing leaves it out of the struct and guards the
  struct with it (`marker is null ? null : struct`), and a null test of the entity is the marker. A key holding
  such an entity (`GroupBy(t => t.Y)`) has a part of its own, `t.Y != null`, where it may be missing
  (`EntityKeys`). A projection of the side whole (`(x, k) => k`, `.Select(t => t.K)`, the
  entity read out of a struct column: a marker of its own, null where the struct is) keeps the marker beside the
  members, so rows of such an entity carry their presence through the steps after them: a null test of the row is
  the marker, a struct of the row (`new { k }`, `g.ToList()`, a subquery's element) is null where it is, Concat,
  Union, Append and Prepend give the operand without one a marker of true, `DefaultIfEmpty()` gives the rows a
  marker (true) whose default row is null (true in the row of a given value), as `(T)null` as an element is a row of
  a null marker alone. A choice of objects as the element (`t.Y == null ? null : t.Y`, `x.V > 4 ? new Y(..) : null`,
  `t.Y ?? other`) is one struct, null where none is chosen: its members where the type has a member that is never
  null (`EntityPacking.hasTellingMember`), else its members and a marker of its own (`struct is not null`). At the root the marker is renamed
  `RowPresence.Column`, by which the materializer reads the element (`NullFolding.All`: missing exactly where it is
  null); a plan grafted into another query gets a fresh name of that query's, and a frame (`ToDataFrame`, a lazy
  frame, a sink) drops it, so its columns are the entity's members; a lookup (`ToLookup`) reads its groups from the
  rows with it. Several markers at the root (rows that carry one, joined where they may be missing, get the join's
  too) make one, null where any is.
  A subquery's element that may be missing (`.Select(t => t.d).FirstOrDefault()` after an outer join, told or not)
  is a struct null where the entity's presence probe is (`ColumnResolver.presenceProbe`, or its marker), and
  `FirstOrDefault() == null` is that struct's null test: the rewrite to `!Any()` holds only where no element is
  missing (`MissingRows.mayBeIn`, which a compilation lends its translators as `ElementsMayBeMissing`).

## Subqueries

`ScalarExpr.Subquery(scope, plan, kind)` evaluates `plan` once for each row of the node that holds the expression:
a `Filter`, `Project` or `WithColumns`, or another subquery's plan. Inside `plan`, `ScalarExpr.OuterColumn(scope,
name, type)` reads the column `name` of that row; an OuterColumn of an enclosing subquery's scope reads that
subquery's row (multi-level correlation).

- **`Scalar`.** `plan` has one column. No row gives a null of its type, one row gives its value, more rows fail the
  query (`QueryErrorKind.InvalidOperation`). A frontend that needs another rule composes it in `plan` (an
  aggregate always yields one row; .NET `Single` asserts the count with `AssertCount`).
- **`Exists`.** True when `plan` yields a row, otherwise false; never null.
- **`In(target, nullsEqual)`.** `plan` has one column. True when a value equals `target`. Otherwise, with
  `nullsEqual`, false (a null `target` matches a null value, as .NET `Contains`); without it, as SQL `IN`: null when
  `plan` yields a row and `target` or a value is null, false otherwise.
- **Negation** is `Unary Not` around the subquery: `NOT EXISTS` is two-valued, and `Not(In(.., false))` is SQL
  `NOT IN` (null when the set holds a null and nothing matched).
- **Aggregates over no rows** keep their rules (see Rows and order: `Sum`, `Count` and `Len` 0, the
  rest null, `SumOrNull` too); a `List`
  aggregate over no rows is an empty list (`LiteralValue.EmptyList`), never null.
- **Correlation** is whatever predicate `plan` states over its rows and the OuterColumns: `Eq` does not match a
  null, `EqMissing` does, and a frontend writes its own NaN rule into the predicate as it does in a filter.

No backend evaluates a subquery. `Passes/Decorrelation` replaces each one by joins (semi, anti, or a left join that
attaches its value as a column) before the plan is optimized or lowered, and reports the shapes it cannot replace,
which the frontend then evaluates otherwise. The optimizer passes never see a subquery. Nested subqueries are replaced
from the outermost in. An operator over several rows of a correlated subquery (a limit, a distinct, a grouping, a
window) runs for all the outer rows at once: over the rows of each value of the correlation's inner sides, or of each
combination of outer values. One whose rows read its outer row other than in a filter's plain conditions (in a projection, or
in a subquery inside) is evaluated once per distinct combination of the outer values it reads, and joined back on them
with nulls equal; NaN and -0.0 match as grouping keys do, so where outer rows differ in the sign of a zero alone, the
subquery reads one of the two zeros for both (an expression telling them apart, `1 / x`, sees that one's sign).

## Lateral joins

`Lateral(left, scope, right, keepsUnmatched, suffix)` evaluates `right` for each row of `left`, whose OuterColumns of
`scope` read that row, as a subquery's `plan` is evaluated. It gives the left row with each of those rows: left order,
then right order. With `keepsUnmatched` a left row without any comes once, the right columns null. The columns are those
of a join with that suffix.

- LINQ: a `SelectMany` over a query of its own whose operators read the outer row; a trailing `DefaultIfEmpty()` is
  `keepsUnmatched`, its default being that of an outer join's missing side (see Joins and keys). One that only filters
  and projects is a cross join and filters over the pairs instead.
- SQL: `LATERAL (query)` after a comma or as the right side of a cross, inner or left join, and `CROSS APPLY (query)` /
  `OUTER APPLY (query)`, which are `CROSS JOIN LATERAL` and `LEFT JOIN LATERAL .. ON TRUE`. A left join's condition is a
  filter of `right`: it chooses among the rows, and a left row it leaves none is kept. A query in FROM that reads the
  items to its left without the word is refused.
- SQL's outer joins take any condition. A row of the kept side is there once for each row of the other it meets, and once
  with nulls where it meets none: a condition that is NULL is not met. Equalities are the join's keys, and a condition on
  one side alone filters the side that may go unmatched or makes the kept side's key null. Any other is a filter behind an
  inner join of the numbered kept rows, which are joined back by the number (`metByNumber` in `Sql/SqlQueries.fs`).

`Passes/Decorrelation` replaces it as it does a subquery, by a join of the left rows with the right rows for all of them;
no optimizer pass or backend sees one.

## Aggregates over DefaultIfEmpty

In correlated subqueries (and so in `GroupJoin` groups), `Agg(s.DefaultIfEmpty(d))` is
`s is empty ? Agg([d]) : Agg(s)`:

- For a non-nullable value element type T, `Max` / `Min` / `Average` become `s.Select(x => (T?)x).Agg() ?? (R)d`:
  an aggregate over a nullable sequence is null exactly when the sequence is empty. `Sum` with the default `d`
  is `Sum(s)`.
- For a nullable or reference element type with no `d` (or a null `d`), the call is `Agg(s)`.
- Other shapes (a selector on the aggregate, a non-default `d` for `Sum`, `Count`) are not rewritten.
