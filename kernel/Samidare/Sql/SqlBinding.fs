namespace Kaminari.Samidare.Sql

open System
open System.Collections.Generic
open Kaminari.Samidare.IR

/// The calls of functions that give another value each time, counted: each written is a function of its own.
module internal SqlRandom =
    let mutable places = 0L

/// A bound expression: the IR expression and its SQL type.
type internal SqlValue = { Expr: ScalarExpr; Type: LogicalType }

/// A subquery bound for an expression: the IR scope number its OuterColumns carry, its plan and its columns.
type internal SqlSubquery =
    { Scope: int
      Plan: LogicalPlan
      Columns: (string * LogicalType) list }

/// What expressions were bound to over the rows of a query, and what is known of them, by the object: over groups each expression is bound as one of a row first, to look for it among the keys, and
/// then what it is made of, each again; every part would be bound as often as it is deep.
type internal SqlBoundOnce() =
    let bound = Dictionary<SqlScope, Dictionary<SqlExpr, SqlValue>>(HashIdentity.Reference)

    /// Whether an expression holds an aggregate, and whether a window or a subquery: of those asked for.
    member val Aggregates = Dictionary<SqlExpr, bool>(HashIdentity.Reference)
    member val Others = Dictionary<SqlExpr, bool>(HashIdentity.Reference)

    member _.In(scope: SqlScope) =
        match bound.TryGetValue scope with
        | true, known -> known
        | _ ->
            let known = Dictionary<SqlExpr, SqlValue>(HashIdentity.Reference)
            bound.Add(scope, known)
            known

/// The groups an aggregating query's expressions are bound over.
type internal SqlGrouping =
    { /// Each grouping key bound over the input, and the value that holds it once grouped.
      Keys: (ScalarExpr * SqlValue) list
      /// Adds an aggregate over the input and gives the value that holds it once grouped.
      Aggregate: SqlValue -> SqlValue
      /// `grouping(key)` for the key at this index: the value the grouping sets give it, None without grouping sets.
      GroupingOf: int -> SqlValue option
      Once: SqlBoundOnce }

[<RequireQualifiedAccess>]
type internal SqlAggregates =
    /// Aggregates are refused here; the text names where (`in WHERE`).
    | Refused of where: string
    | Grouped of SqlGrouping

/// What `unnest(list)` is where an expression is bound.
[<RequireQualifiedAccess>]
type internal SqlUnnests =
    /// Refused here; the text names where. (Where window functions are refused UNNEST is too, by the same name.)
    | Refused of where: string
    /// The value that holds the item of a list, given the list: the query repeats its rows for the items.
    | Items of (SqlValue -> SqlValue)

/// What an expression is bound in.
type internal SqlBinder =
    { Text: string
      /// The time zone the clocks of the query show (ISqlCatalog.TimeZone).
      Zone: string
      /// Where the functions that are not SQL's own come from.
      Catalog: ISqlCatalog
      Scope: SqlScope
      /// The columns that are one value written out, by the names of the IR: the parameters of a function given literals.
      Known: Map<string, ScalarExpr>
      Aggregates: SqlAggregates
      /// Where window functions are refused, the text naming where; None where they are allowed (SELECT, ORDER BY).
      WindowsRefused: string option
      Unnests: SqlUnnests
      /// Binds a subquery inside this binder's scope.
      Subquery: SqlBinder -> SqlQuery -> SqlSubquery
      /// A scope number no subquery of the translation has (for one more subquery over a bound subquery's plan).
      NextScope: unit -> int
      /// Why the engine does not run a window, as what follows the function's name, and what to write instead.
      WindowRefusal: ScalarExpr -> (string * string option) option
      /// Where an expression of a query over groups is bound as one of a row: what was already. Else none.
      Once: SqlBoundOnce option }

/// What the items of range or generate_series are, made of its numbers.
[<RequireQualifiedAccess>]
type internal SqlSeriesItem =
    /// The number itself, of this type.
    | Number of LogicalType
    /// The date so many days from 1970-01-01.
    | Day
    /// The date so many months from this one, its day of the month kept, or the month's last (January 31, February 29, March 31: none is worked out of the one before it).
    | MonthsFrom of ScalarExpr

/// The numbers of range or generate_series as expressions over BIGINT: `First`, a `Step` apart, before `Stop` or up to it; and what each is a number of.
type internal SqlSeriesNumbers =
    { IncludesStop: bool; First: ScalarExpr; Stop: ScalarExpr; Step: ScalarExpr; Item: SqlSeriesItem }

    member this.ItemType =
        match this.Item with
        | SqlSeriesItem.Number t -> t
        | SqlSeriesItem.Day
        | SqlSeriesItem.MonthsFrom _ -> LogicalTypes.Date

    /// The type that holds the numbers: of dates they lie between two dates, or are the months between two.
    member this.NumberType =
        match this.Item with
        | SqlSeriesItem.Number t -> t
        | SqlSeriesItem.Day
        | SqlSeriesItem.MonthsFrom _ -> LogicalTypes.Int32

    /// The item of a number of NumberType.
    member this.Of(number: ScalarExpr) =
        match this.Item with
        | SqlSeriesItem.Number _ -> number
        | SqlSeriesItem.Day -> SqlFunctions.dateOfDays number
        | SqlSeriesItem.MonthsFrom start -> ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ start; number ], LogicalTypes.Date)

    /// How many there are.
    member this.Count =
        ScalarExpr.Function(ScalarFunction.SeriesCount this.IncludesStop, [ this.First; this.Stop; this.Step; ScalarExprOps.unguarded ], LogicalTypes.Int64)

    /// The number at an index, from 0.
    member this.At(index: ScalarExpr) =
        let isLiteral n (e: ScalarExpr) = (e = ScalarExpr.Literal(LiteralValue.Int64 n))
        let distance = if isLiteral 1L this.Step then index else ScalarExpr.Binary(BinaryOp.Multiply, index, this.Step)
        if isLiteral 0L this.First then distance else ScalarExpr.Binary(BinaryOp.Add, this.First, distance)

    /// The item at an index, from 0. A number its type does not hold fails.
    member this.ItemAt(index: ScalarExpr) =
        match this.Item with
        | SqlSeriesItem.Number t when t.Display = LogicalTypes.Int64.Display -> this.At index
        | SqlSeriesItem.Number t -> ScalarExprOps.checkedNarrow t ScalarExprOps.unguarded (this.At index)
        | _ -> this.Of(ScalarExpr.Cast(this.At index, this.NumberType, false))

/// What every part of the binder of expressions says: a refusal with its place, and values.
module internal SqlBinding =

    let fail (binder: SqlBinder) (span: SqlSpan) (reason: string) (suggestion: string option) : 'T =
        raise (SqlException(reason, binder.Text, span, suggestion))

    let value expr t = { Expr = expr; Type = t }
    let lit (v: LiteralValue) = ScalarExpr.Literal v
    let nullOf (t: LogicalType) = value (lit (LiteralValue.Null t)) t
    let boolLit b = value (lit (LiteralValue.Bool b)) LogicalTypes.Boolean
