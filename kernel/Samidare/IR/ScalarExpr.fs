namespace Kaminari.Samidare.IR

open System
open System.ComponentModel
open Kaminari.Sazanami.Arrow.TypeSystem
open Kaminari.Sazanami.Marshalling


/// SRTP carrier mechanism for statically resolved scalar literal construction
[<EditorBrowsable(EditorBrowsableState.Never)>]
type ScalarLitMechanism = ScalarLitMechanism
    with
        static member ($)(ScalarLitMechanism, v: bool) = ScalarExpr.Literal(LiteralValue.Bool v)
        static member ($)(ScalarLitMechanism, v: int) = ScalarExpr.Literal(LiteralValue.Int32 v)
        static member ($)(ScalarLitMechanism, v: int64) = ScalarExpr.Literal(LiteralValue.Int64 v)
        static member ($)(ScalarLitMechanism, v: sbyte) = ScalarExpr.Literal(LiteralValue.Int8 v)
        static member ($)(ScalarLitMechanism, v: int16) = ScalarExpr.Literal(LiteralValue.Int16 v)
        static member ($)(ScalarLitMechanism, v: byte) = ScalarExpr.Literal(LiteralValue.UInt8 v)
        static member ($)(ScalarLitMechanism, v: uint16) = ScalarExpr.Literal(LiteralValue.UInt16 v)
        static member ($)(ScalarLitMechanism, v: uint32) = ScalarExpr.Literal(LiteralValue.UInt32 v)
        static member ($)(ScalarLitMechanism, v: uint64) = ScalarExpr.Literal(LiteralValue.UInt64 v)
        static member ($)(ScalarLitMechanism, v: float32) = ScalarExpr.Literal(LiteralValue.Float32 v)
        static member ($)(ScalarLitMechanism, v: double) = ScalarExpr.Literal(LiteralValue.Float64 v)
        static member ($)(ScalarLitMechanism, v: decimal) = ScalarExpr.Literal(LiteralValue.Decimal v)
        static member ($)(ScalarLitMechanism, v: string) = ScalarExpr.Literal(LiteralValue.String v)
        static member ($)(ScalarLitMechanism, v: DateOnly) = ScalarExpr.Literal(LiteralValue.Date v)
        static member ($)(ScalarLitMechanism, v: DateTime) = ScalarExpr.Literal(LiteralValue.DateTime v)
        static member ($)(ScalarLitMechanism, v: DateTimeOffset) = ScalarExpr.Literal(LiteralValue.DateTimeOffset v)
        static member ($)(ScalarLitMechanism, v: TimeSpan) = ScalarExpr.Literal(LiteralValue.TimeSpan v)
        static member ($)(ScalarLitMechanism, v: TimeOnly) = ScalarExpr.Literal(LiteralValue.TimeOnly v)
        static member ($)(ScalarLitMechanism, v: LiteralValue) = ScalarExpr.Literal v

/// Construction helpers and visitors for ScalarExpr
[<AutoOpen>]
[<EditorBrowsable(EditorBrowsableState.Never)>]
module ScalarExprOps =

    // =========================================================================
    // 1. Unified Constructors & Fluent Helpers
    // =========================================================================

    /// Column reference helper
    let col (name: string) : ScalarExpr = ScalarExpr.Column name

    /// The guard of a raising node evaluated on every row it sees (SEMANTICS.md, Guards).
    let unguarded: ScalarExpr = ScalarExpr.Literal(LiteralValue.Bool true)

    /// An Extremum of two values written out as comparisons, for an engine without a function of its own for it: each value
    /// is written several times, so they should be names, or cheap. `floating`: the values may be NaN.
    let extremumWritten (greatest: bool) (rule: ExtremumRule) (floating: bool) (a: ScalarExpr) (b: ScalarExpr) : ScalarExpr =
        let isNull e = ScalarExpr.Unary(UnaryOp.IsNull, e)
        let isNan e = ScalarExpr.Unary(UnaryOp.IsNan, e)
        let picked = ScalarExpr.Conditional(ScalarExpr.Binary((if greatest then BinaryOp.GtEq else BinaryOp.LtEq), a, b), a, b)
        match rule with
        | ExtremumRule.Sql -> ScalarExpr.Conditional(isNull a, b, ScalarExpr.Conditional(isNull b, a, picked))
        | ExtremumRule.DotNetMagnitude ->
            let sizeA, sizeB = ScalarExpr.Unary(UnaryOp.Abs, a), ScalarExpr.Unary(UnaryOp.Abs, b)
            let negative = ScalarExpr.Function(ScalarFunction.SignBit, [ a ], LogicalTypes.Boolean)
            let ofEqual = if greatest then ScalarExpr.Conditional(negative, b, a) else ScalarExpr.Conditional(negative, a, b)
            let beyond = ScalarExpr.Binary((if greatest then BinaryOp.Gt else BinaryOp.Lt), sizeA, sizeB)
            let ofNumbers = ScalarExpr.Conditional(beyond, a, ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, sizeA, sizeB), ofEqual, b))
            ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Or, isNull a, isNan a), a, ScalarExpr.Conditional(isNan b, b, ofNumbers))
        // (Of a null `b` the comparison is null, and `b` the value.)
        | ExtremumRule.DotNet when not floating -> ScalarExpr.Conditional(isNull a, a, picked)
        | ExtremumRule.DotNet ->
            let negative = ScalarExpr.Function(ScalarFunction.SignBit, [ a ], LogicalTypes.Boolean)
            let ofEqual = if greatest then ScalarExpr.Conditional(negative, b, a) else ScalarExpr.Conditional(negative, a, b)
            let ofNumbers = ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, a, b), ofEqual, picked)
            // The engine's order has NaN above every number: the greater is NaN by itself. NaN + x is NaN, and null of a null.
            if greatest then
                ScalarExpr.Conditional(isNull a, a, ofNumbers)
            else
                let eitherNan = ScalarExpr.Binary(BinaryOp.Or, isNan a, isNan b)
                ScalarExpr.Conditional(isNull a, a, ScalarExpr.Conditional(eitherNan, ScalarExpr.Binary(BinaryOp.Add, a, b), ofNumbers))

    /// `value`, a key LINQ takes no null for: the query fails with ArgumentNullException (parameter "key") where it is null.
    let nonNull (value: ScalarExpr) : ScalarExpr =
        let error = { Kind = QueryErrorKind.ArgumentNull; Message = "key" }
        let nulls = ScalarExpr.Cast(ScalarExpr.Unary(UnaryOp.IsNull, value), LogicalTypes.Int64, false)
        ScalarExpr.Function(ScalarFunction.AssertCount { Min = 0L; Max = Some 0L; TooFew = error; TooMany = error }, [ nulls; value; unguarded ], LogicalType.Unknown)

    /// `value`, an integer .NET takes no negative of (int.Log2's): the query fails with ArgumentOutOfRangeException
    /// (parameter "value") where it is negative.
    let nonNegative (value: ScalarExpr) : ScalarExpr =
        let error = { Kind = QueryErrorKind.ArgumentOutOfRange; Message = "value" }
        let negatives = ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Lt, value, ScalarExpr.Literal(LiteralValue.Int32 0)), ScalarExpr.Literal(LiteralValue.Int64 1L), ScalarExpr.Literal(LiteralValue.Int64 0L))
        ScalarExpr.Function(ScalarFunction.AssertCount { Min = 0L; Max = Some 0L; TooFew = error; TooMany = error }, [ negatives; value; unguarded ], LogicalType.Unknown)

    /// ScalarFunction.CheckedNarrow of `value` to the integer type `target`, raising only where `guard` is true.
    let checkedNarrow (target: LogicalType) (guard: ScalarExpr) (value: ScalarExpr) : ScalarExpr =
        ScalarExpr.Function(ScalarFunction.CheckedNarrow, [ value; guard ], target)

    /// ScalarFunction.CheckedDivide of `kind` with result type `resultType`, raising only where `guard` is true.
    let checkedDivide (kind: DivisionKind) (resultType: LogicalType) (guard: ScalarExpr) (dividend: ScalarExpr) (divisor: ScalarExpr) : ScalarExpr =
        ScalarExpr.Function(ScalarFunction.CheckedDivide kind, [ dividend; divisor; guard ], resultType)

    /// ScalarFunction.CheckedRescale of `value` to the decimal type `target`, raising only where `guard` is true.
    let checkedRescale (target: LogicalType) (guard: ScalarExpr) (value: ScalarExpr) : ScalarExpr =
        ScalarExpr.Function(ScalarFunction.CheckedRescale, [ value; guard ], target)

    /// ScalarFunction.CheckedCast of `value` to `target`, raising only where `guard` is true.
    let checkedCast (target: LogicalType) (guard: ScalarExpr) (value: ScalarExpr) : ScalarExpr =
        ScalarExpr.Function(ScalarFunction.CheckedCast, [ value; guard ], target)

    /// ScalarFunction.VectorDistance of two lists of `item` (Float32 or Float64), raising only where `guard` is true.
    let vectorDistance (metric: VectorMetric) (item: LogicalType) (guard: ScalarExpr) (first: ScalarExpr) (second: ScalarExpr) : ScalarExpr =
        ScalarExpr.Function(ScalarFunction.VectorDistance metric, [ first; second; guard ], item)

    /// A count (`Count`, `LongCount`) as the type its method returns, Int32 or Int64, where the engine counts in an unsigned
    /// integer of its own: a strict Cast, so that a count past Int32's range fails the query as .NET's Count throws
    /// (SEMANTICS.md, Casts). A count of another type is left as it is.
    let typedCount (returnType: Type) (count: ScalarExpr) : ScalarExpr =
        match returnType with
        | t when t = typeof<int> -> ScalarExpr.Cast(count, LogicalTypes.Int32, true)
        | t when t = typeof<int64> -> ScalarExpr.Cast(count, LogicalTypes.Int64, true)
        | _ -> count

    /// ISO 8601 date-times as .NET formats: a date, then a time after `T` or a space, seconds and their fraction optional.
    let isoDateTimeFormats =
        [ "yyyy-MM-ddTHH:mm:ss.FFFFFFF"; "yyyy-MM-dd HH:mm:ss.FFFFFFF"; "yyyy-MM-ddTHH:mm"; "yyyy-MM-dd HH:mm"; "yyyy-MM-dd" ]

    /// ISO 8601 dates as .NET formats.
    let isoDateFormats = [ "yyyy-MM-dd" ]

    /// ISO 8601 times of day as .NET formats, seconds and their fraction optional.
    let isoTimeFormats = [ "HH:mm:ss.FFFFFFF"; "HH:mm" ]

    /// Strongly-typed, zero-boxing overloaded literal constructor via SRTP
    let inline lit (v: ^T) : ScalarExpr =
        ((^T or ScalarLitMechanism): (static member ($): ScalarLitMechanism * ^T -> ScalarExpr) (ScalarLitMechanism, v))

    /// The mapping of a .NET enum (or Nullable / F# option of one) stored as an engine Enum, or None for a non-enum
    /// type or a [Flags] enum, which is stored as its underlying integer.
    let tryEnumMapping (t: Type) : EnumMapping option =
        if isNull t then
            None
        else
            let coreType = ClrTypeHelper.UnwrapCoreType t
            if coreType.IsEnum && EnumCategories.UsesEnumDataType coreType then
                let underlyingType = Enum.GetUnderlyingType coreType
                LogicalTypes.tryOfClrType underlyingType
                |> Option.map (fun underlying ->
                    let categories = EnumCategories.GetCategories coreType
                    {
                        Name = coreType.FullName
                        Categories = List.ofArray categories
                        Values = EnumCategories.GetUnderlyingValues coreType |> Array.map LiteralValue.OfObject |> List.ofArray
                        Aliases =
                            EnumCategories.GetMembers coreType
                            |> Array.filter (fun struct (name, _) -> not (Array.contains name categories))
                            |> Array.map (fun struct (name, value) -> name, LiteralValue.OfObject value)
                            |> List.ofArray
                        Underlying = underlying
                    })
            else
                None

    /// The underlying integer type of an enum type (or Nullable / F# option of one), or None for a non-enum type.
    let tryEnumUnderlyingType (t: Type) : Type option =
        if isNull t then
            None
        else
            let coreType = ClrTypeHelper.UnwrapCoreType t
            if coreType.IsEnum then Some(Enum.GetUnderlyingType coreType) else None

    /// Pure symbolic conversion from a constant object and CLR type to a ScalarExpr literal, or None for a
    /// value of a type without a literal form. An enum constant is its underlying value, wrapped in an
    /// EnumConversion.FromValue unless the enum is stored as an integer ([Flags]).
    let rec tryToLiteral (value: obj) (t: Type) : ScalarExpr option =
        let plain (v: obj) =
            match v with
            | :? char as c -> Some(ScalarExpr.Literal(LiteralValue.String(string c)))
            | _ -> LiteralValue.TryOfObject v |> Option.map ScalarExpr.Literal

        let struct (coreType, optionalKind) = ClrTypeHelper.GetOptionalInfo t
        match value with
        | null ->
            let dt =
                (LogicalTypes.tryOfClrTypeWithEnums t)
                |> Option.defaultValue LogicalTypes.Null
            Some(ScalarExpr.Literal(LiteralValue.Null dt))
        // An F# option constant is its payload (Some 3 is 3, None a null), as option columns store it.
        | _ when optionalKind = OptionalKind.FSharpOption || optionalKind = OptionalKind.FSharpValueOption ->
            match ClrTypeHelper.UnwrapOptionalValue(value, optionalKind) with
            | null -> Some(ScalarExpr.Literal(LiteralValue.Null(LogicalTypes.tryOfClrTypeWithEnums coreType |> Option.defaultValue LogicalTypes.Null)))
            | payload -> tryToLiteral payload coreType
        | _ ->
            let coreType = ClrTypeHelper.UnwrapCoreType t
            if coreType.IsEnum then
                let underlyingVal = Convert.ChangeType(value, Enum.GetUnderlyingType coreType)
                match plain underlyingVal, tryEnumMapping coreType with
                | Some literal, Some mapping -> Some(ScalarExpr.EnumConvert(EnumConversion.FromValue, literal, mapping))
                | literal, _ -> literal
            else
                plain value

    /// Pure symbolic conversion from a constant object and CLR type to a ScalarExpr literal.
    let toLiteral (value: obj) (t: Type) : ScalarExpr =
        match tryToLiteral value t with
        | Some literal -> literal
        | None -> failwith $"Unsupported literal value type: {value.GetType().FullName}"

    /// Pure symbolic translation of type casting to ScalarExpr.Cast nodes.
    let tryTranslateCast (targetType: Type) (operand: ScalarExpr) : ScalarExpr option =
        if targetType = typeof<obj> then
            Some operand
        else
            (LogicalTypes.tryOfClrType targetType)
            |> Option.map (fun dt -> ScalarExpr.Cast(operand, dt, isStrict = false))

    /// Pure check whether a CLR type has an Arrow representation usable as a UDF return type.
    let isUdfReturnTypeSupported (t: Type) : bool =
        not (isNull (ArrowTypeResolver.TryGetArrowTypeFromNetType t))

    /// Pure symbolic translation of standard LINQ reduction method names to ScalarExpr.Aggregation nodes.
    let translateReductionOp (methodName: string) (targetColExpr: ScalarExpr) : ScalarExpr option =
        match methodName with
        | "Sum" -> Some(ScalarExpr.Aggregation(AggKind.Sum, Some targetColExpr, false))
        | "Mean"
        | "Average" -> Some(ScalarExpr.Aggregation(AggKind.Mean, Some targetColExpr, false))
        | "Min" -> Some(ScalarExpr.Aggregation(AggKind.Min, Some targetColExpr, false))
        | "Max" -> Some(ScalarExpr.Aggregation(AggKind.Max, Some targetColExpr, false))
        | "Median" -> Some(ScalarExpr.Aggregation(AggKind.Median, Some targetColExpr, false))
        | "First"
        | "FirstOrDefault" -> Some(ScalarExpr.Aggregation(AggKind.First, Some targetColExpr, false))
        | "Last"
        | "LastOrDefault" -> Some(ScalarExpr.Aggregation(AggKind.Last, Some targetColExpr, false))
        | "Std"
        | "StdDev" -> Some(ScalarExpr.Aggregation(AggKind.Std 1uy, Some targetColExpr, false))
        | "Var"
        | "Variance" -> Some(ScalarExpr.Aggregation(AggKind.Var 1uy, Some targetColExpr, false))
        | _ -> None

    let isGuid (t: Type) = t = typeof<Guid> || (not (isNull t) && ClrTypeHelper.UnwrapCoreType t = typeof<Guid>)

    /// Guids as bytes that order as they do in .NET, and such bytes as the Guids (ScalarFunction.GuidOrderKey).
    let guidOrderKey (value: ScalarExpr) : ScalarExpr =
        match value with
        | ScalarExpr.Literal(LiteralValue.Guid g) -> ScalarExpr.Literal(LiteralValue.Guid(Guid(g.ToByteArray(), bigEndian = true)))
        | ScalarExpr.Literal(LiteralValue.Null _) -> value
        | ScalarExpr.Function(ScalarFunction.GuidOrderKey, [ guid ], _) -> guid
        | _ -> ScalarExpr.Function(ScalarFunction.GuidOrderKey, [ value ], LogicalTypes.Binary)

    /// Guids of .NET's bytes as UUIDs, and UUIDs as such Guids.
    let uuidOfGuid (value: ScalarExpr) : ScalarExpr =
        match value with
        | ScalarExpr.Function(ScalarFunction.GuidOfUuid, [ uuid ], _) -> uuid
        | _ -> ScalarExpr.Function(ScalarFunction.UuidOfGuid, [ value ], LogicalTypes.Uuid)

    let guidOfUuid (value: ScalarExpr) : ScalarExpr =
        match value with
        | ScalarExpr.Function(ScalarFunction.UuidOfGuid, [ guid ], _) -> guid
        | _ -> ScalarExpr.Function(ScalarFunction.GuidOfUuid, [ value ], LogicalTypes.Binary)

    /// Whether a missing value of type `t` is the least there is, not one Min and MinBy pass over: F#'s ValueNone, a value
    /// type's value, where a None is a null reference.
    let missingIsLeast (t: Type) = let struct (_, kind) = ClrTypeHelper.GetOptionalInfo t in kind = OptionalKind.FSharpValueOption

    /// The Min or Max (`kind`) of values of type `t`, in .NET's order: Guids by their order keys.
    let extremumOf (t: Type) (kind: AggKind) (operand: ScalarExpr) : ScalarExpr =
        let aggregate values = ScalarExpr.Aggregation(kind, Some values, false)
        let extremum = if isGuid t then guidOrderKey (aggregate (guidOrderKey operand)) else aggregate operand
        if kind = AggKind.Min && missingIsLeast t then
            let values, all = ScalarExpr.Aggregation(AggKind.Count, Some operand, false), ScalarExpr.Aggregation(AggKind.Len, None, false)
            ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, values, all), extremum, ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Null))
        else
            extremum

    /// The operand of the reduction `m`: an enum's, for Min / Max, ordered as its underlying values.
    let reductionOperand (m: System.Reflection.MethodInfo) (operand: ScalarExpr) : ScalarExpr =
        match m.Name, tryEnumMapping m.ReturnType with
        | ("Min" | "Max"), Some mapping -> ScalarExpr.EnumConvert(EnumConversion.Ordered, operand, mapping)
        | _ -> operand

    /// The reduction `m` (Min, Max, Sum, ...) of `targetColExpr`: an enum's Min / Max ordered as its underlying values
    /// (EnumConversion.Ordered).
    let translateReduction (m: System.Reflection.MethodInfo) (targetColExpr: ScalarExpr) : ScalarExpr option =
        match m.Name with
        | "Min" | "Max" when isGuid m.ReturnType || missingIsLeast m.ReturnType ->
            Some(extremumOf m.ReturnType (if m.Name = "Min" then AggKind.Min else AggKind.Max) (reductionOperand m targetColExpr))
        | _ -> translateReductionOp m.Name (reductionOperand m targetColExpr)

    /// Pure symbolic translation of statistical dispersion reduction operations.
    let translateDispersionOp
        (methodName: string)
        (ddof: byte)
        (targetColExpr: ScalarExpr)
        : ScalarExpr option =
        match methodName with
        | "Std"
        | "StdDev" -> Some(ScalarExpr.Aggregation(AggKind.Std ddof, Some targetColExpr, false))
        | "Var"
        | "Variance" -> Some(ScalarExpr.Aggregation(AggKind.Var ddof, Some targetColExpr, false))
        | _ -> None

    // =========================================================================
    // 2. Traversal, Visitors & Transformations
    // =========================================================================

    /// What stands before the number in the name of the element of a list around.
    [<Literal>]
    let private AroundElement = "\000item around "

    /// The name an element goes by in what is worked out for it: "" in the innermost lambda, that of the lambda `out` further out in one within.
    let elementName (out: int) : string = if out = 0 then "" else AroundElement + string out

    /// How many lambdas further out the element is that a column's name is of.
    let (|Element|_|) (column: string) : int option =
        if column = "" then Some 0
        elif column.StartsWith(AroundElement, StringComparison.Ordinal) then Some(int (column.Substring AroundElement.Length))
        else None

    /// How many lambdas further out the element is that a column's name is of; -1: it is a column's.
    let ElementOf (column: string) : int = match column with Element out -> out | _ -> -1

    /// Whether a function's arguments after the first are read in the context of each element of the list that is the first:
    /// `Column ""` is the element (elementName), any other column that of the row the list is of.
    let hasElementLambda (fn: ScalarFunction) =
        match fn with
        | ScalarFunction.ListEval
        | ScalarFunction.ListFilter
        | ScalarFunction.ListFold
        | ScalarFunction.ListAny
        | ScalarFunction.ListAll -> true
        | _ -> false

    /// The fields of what a `ListFold` is given: the list, and the state it begins with.
    [<Literal>]
    let FoldItems = "items"

    [<Literal>]
    let FoldState = "state"

    /// The field of the item in what the body of a `ListFold` reads, beside `FoldState`.
    [<Literal>]
    let FoldItem = "item"

    /// The field of the item's number, from 1 (Int64), there.
    [<Literal>]
    let FoldNumber = "number"

    /// The state, of type `state`, that `body` leads to from `first` (None: from the first item) over the items of `list`.
    let listFold (list: ScalarExpr) (first: ScalarExpr option) (state: LogicalType) (body: ScalarExpr) : ScalarExpr =
        let given = ScalarExpr.Function(ScalarFunction.AsStruct, ScalarExpr.Alias(list, FoldItems) :: [ for first in Option.toList first -> ScalarExpr.Alias(first, FoldState) ], LogicalType.Unknown)
        ScalarExpr.Function(ScalarFunction.ListFold, [ given; body ], state)

    /// The item (`FoldItem`) the state (`FoldState`) or the item's number (`FoldNumber`) as the body of a `ListFold` reads it.
    let foldPart (part: string) (t: LogicalType) : ScalarExpr =
        ScalarExpr.Function(ScalarFunction.StructFieldByName, [ ScalarExpr.Column ""; ScalarExpr.Literal(LiteralValue.String part) ], t)

    /// What `body` makes of a value it reads as `Column ""`, and of nothing else: however often it does, the value is written once.
    let once (value: ScalarExpr) (body: ScalarExpr) : ScalarExpr =
        let only = ScalarExpr.Function(ScalarFunction.ListOf, [ value ], LogicalTypes.ListOfUnknown)
        ScalarExpr.Function(ScalarFunction.ListGet, [ ScalarExpr.Function(ScalarFunction.ListEval, [ only; body ], LogicalTypes.ListOfUnknown); ScalarExpr.Literal(LiteralValue.Int64 0L) ], LogicalType.Unknown)

    /// Recursively collects all physical column names referenced within a scalar expression.
    let rec collectColumns (expr: ScalarExpr) : Set<string> =
        match expr with
        | ScalarExpr.Column name -> Set.singleton name
        | ScalarExpr.Literal _ -> Set.empty
        | ScalarExpr.Binary(_, left, right) -> Set.union (collectColumns left) (collectColumns right)
        | ScalarExpr.Unary(_, inner) -> collectColumns inner
        | ScalarExpr.Cast(inner, _, _) -> collectColumns inner
        // (An element of the list is no column of the row.)
        | ScalarExpr.Function(fn, list :: bodies, _) when hasElementLambda fn ->
            Set.union (collectColumns list) (bodies |> List.map collectColumns |> Set.unionMany |> Set.filter (function Element _ -> false | _ -> true))
        | ScalarExpr.Function(_, args, _) -> args |> List.map collectColumns |> Set.unionMany
        | ScalarExpr.Aggregation(_, innerOpt, _) ->
            innerOpt |> Option.map collectColumns |> Option.defaultValue Set.empty
        | ScalarExpr.Window(inner, partitionBy, orderBy, _) ->
            let innerCols = collectColumns inner
            let partCols = partitionBy |> List.map collectColumns |> Set.unionMany
            let orderCols = orderBy |> List.map (fun o -> collectColumns o.Expr) |> Set.unionMany
            Set.unionMany [ innerCols; partCols; orderCols ]
        | ScalarExpr.SortBy(inner, orderBy) ->
            let innerCols = collectColumns inner
            let orderCols = orderBy |> List.map (fun o -> collectColumns o.Expr) |> Set.unionMany
            Set.union innerCols orderCols
        | ScalarExpr.Conditional(test, ifTrue, ifFalse) ->
            Set.unionMany [ collectColumns test; collectColumns ifTrue; collectColumns ifFalse ]
        | ScalarExpr.Coalesce exprs -> exprs |> List.map collectColumns |> Set.unionMany
        | ScalarExpr.Slice(target, _, _) -> collectColumns target
        // The columns of the holding row a subquery's plan reads are OuterColumns inside the plan
        // (LogicalPlanOps.outerColumns), not collected here; an OuterColumn is not a column of this row.
        | ScalarExpr.Subquery(_, _, kind) ->
            match kind with
            | SubqueryKind.In(target, _) -> collectColumns target
            | SubqueryKind.Scalar
            | SubqueryKind.Exists -> Set.empty
        | ScalarExpr.OuterColumn _ -> Set.empty
        | ScalarExpr.Alias(inner, _) -> collectColumns inner
        | ScalarExpr.Udf(_, args, _, _) -> args |> List.map collectColumns |> Set.unionMany
        | ScalarExpr.InList(target, _, _, _) -> collectColumns target
        | ScalarExpr.EnumConvert(_, inner, _) -> collectColumns inner

    /// The list an expression aggregates the items of (`ListEval [list; Median(Column "")]`): that aggregate is one of each row's own items, none of the rows.
    let (|OverItems|_|) (expr: ScalarExpr) : ScalarExpr option =
        match expr with
        | ScalarExpr.Function(fn, [ list; ScalarExpr.Aggregation(_, Some(ScalarExpr.Column ""), _) ], _) when hasElementLambda fn -> Some list
        | _ -> None

    /// Checks whether an expression contains an aggregate function of the rows.
    let rec containsAggregation (expr: ScalarExpr) : bool =
        match expr with
        | ScalarExpr.Aggregation _ -> true
        | ScalarExpr.Binary(_, left, right) -> containsAggregation left || containsAggregation right
        | ScalarExpr.Unary(_, inner)
        | ScalarExpr.Cast(inner, _, _)
        | ScalarExpr.EnumConvert(_, inner, _) -> containsAggregation inner
        | OverItems list -> containsAggregation list
        | ScalarExpr.Function(_, args, _) -> args |> List.exists containsAggregation
        | ScalarExpr.Window(inner, _, _, _)
        | ScalarExpr.SortBy(inner, _) -> containsAggregation inner
        | ScalarExpr.Conditional(test, ifTrue, ifFalse) ->
            containsAggregation test || containsAggregation ifTrue || containsAggregation ifFalse
        | ScalarExpr.Coalesce exprs -> exprs |> List.exists containsAggregation
        | ScalarExpr.Slice(target, _, _) -> containsAggregation target
        | ScalarExpr.Alias(inner, _) -> containsAggregation inner
        | ScalarExpr.Udf(_, args, _, invoker) ->
            match invoker with
            | UdfInvoker.GroupSingleBatch _
            | UdfInvoker.GroupMultiBatch _ -> true
            | _ -> args |> List.exists containsAggregation
        | ScalarExpr.InList(target, _, _, _) -> containsAggregation target
        | _ -> false

    /// Checks whether an expression embeds a subquery.
    let rec containsSubquery (expr: ScalarExpr) : bool =
        match expr with
        | ScalarExpr.Subquery _ -> true
        | ScalarExpr.Binary(_, left, right) -> containsSubquery left || containsSubquery right
        | ScalarExpr.Unary(_, inner)
        | ScalarExpr.Cast(inner, _, _)
        | ScalarExpr.EnumConvert(_, inner, _) -> containsSubquery inner
        | ScalarExpr.Function(_, args, _) -> args |> List.exists containsSubquery
        | ScalarExpr.Aggregation(_, innerOpt, _) ->
            innerOpt |> Option.map containsSubquery |> Option.defaultValue false
        | ScalarExpr.Window(inner, partitionBy, orderBy, _) ->
            containsSubquery inner
            || partitionBy |> List.exists containsSubquery
            || orderBy |> List.exists (fun o -> containsSubquery o.Expr)
        | ScalarExpr.SortBy(inner, orderBy) ->
            containsSubquery inner
            || orderBy |> List.exists (fun o -> containsSubquery o.Expr)
        | ScalarExpr.Conditional(test, ifTrue, ifFalse) ->
            containsSubquery test || containsSubquery ifTrue || containsSubquery ifFalse
        | ScalarExpr.Coalesce exprs -> exprs |> List.exists containsSubquery
        | ScalarExpr.Slice(target, _, _) -> containsSubquery target
        | ScalarExpr.Alias(inner, _) -> containsSubquery inner
        | ScalarExpr.Udf(_, args, _, _) -> args |> List.exists containsSubquery
        | ScalarExpr.InList(target, _, _, _) -> containsSubquery target
        | _ -> false

    /// The immediate sub-expressions of an expression (a subquery's In target; never a subquery's plan).
    let children (expr: ScalarExpr) : ScalarExpr list =
        Depth.check ()
        match expr with
        | ScalarExpr.Column _
        | ScalarExpr.Literal _
        | ScalarExpr.OuterColumn _ -> []
        | ScalarExpr.Binary(_, left, right) -> [ left; right ]
        | ScalarExpr.Unary(_, inner)
        | ScalarExpr.Cast(inner, _, _)
        | ScalarExpr.EnumConvert(_, inner, _)
        | ScalarExpr.Alias(inner, _)
        | ScalarExpr.Slice(inner, _, _)
        | ScalarExpr.InList(inner, _, _, _) -> [ inner ]
        | ScalarExpr.Function(_, args, _)
        | ScalarExpr.Udf(_, args, _, _)
        | ScalarExpr.Coalesce args -> args
        | ScalarExpr.Aggregation(_, innerOpt, _) -> Option.toList innerOpt
        | ScalarExpr.Window(inner, partitionBy, orderBy, _) -> inner :: partitionBy @ (orderBy |> List.map (fun o -> o.Expr))
        | ScalarExpr.SortBy(inner, orderBy) -> inner :: (orderBy |> List.map (fun o -> o.Expr))
        | ScalarExpr.Conditional(test, ifTrue, ifFalse) -> [ test; ifTrue; ifFalse ]
        | ScalarExpr.Subquery(_, _, kind) ->
            match kind with
            | SubqueryKind.In(target, _) -> [ target ]
            | SubqueryKind.Scalar
            | SubqueryKind.Exists -> []

    let private sizes = System.Runtime.CompilerServices.ConditionalWeakTable<ScalarExpr, System.Runtime.CompilerServices.StrongBox<int64>>()

    /// The nodes of an expression as every pass meets them, an operand that stands at two places twice; each is counted once, however often it is asked. (Subqueries' plans are not looked into.)
    let rec sizeOf (expr: ScalarExpr) : int64 =
        match expr with
        | ScalarExpr.Column _
        | ScalarExpr.Literal _ -> 1L
        | _ ->
            match sizes.TryGetValue expr with
            | true, known -> known.Value
            | _ ->
                let size = 1L + (children expr |> List.sumBy sizeOf)
                sizes.AddOrUpdate(expr, System.Runtime.CompilerServices.StrongBox size)
                size

    /// Whether `exprs` with the columns of `definitions` written into them are so many times as large as both apart that they are better left as they are: queries within
    /// queries that each read a column twice are twice as large a level when put into one. (Never of a few thousand nodes.)
    /// (The definitions are gone through once, however many `exprs` are then asked about.)
    let growsTooLarge (definitions: Map<string, ScalarExpr>) : ScalarExpr list -> bool =
        let defined = definitions |> Map.fold (fun all _ e -> all + sizeOf e) 0L
        let greatest = definitions |> Map.fold (fun most _ e -> max most (sizeOf e)) 0L
        fun exprs ->
            let own = exprs |> List.sumBy sizeOf
            if own * greatest <= 5_000L then false
            else
                let rec written (e: ScalarExpr) : int64 =
                    match e with
                    | ScalarExpr.Column c -> definitions |> Map.tryFind c |> Option.map sizeOf |> Option.defaultValue 1L
                    | _ -> 1L + (children e |> List.sumBy written)
                let together = exprs |> List.sumBy written
                together > 5_000L && together > 3L * (own + defined)

    /// Whether an expression aggregates the rows of its node: it holds an aggregate, not one of a window, which gives each
    /// row a value over the window's rows, nor one of a subquery.
    let rec aggregatesRows (expr: ScalarExpr) : bool =
        match expr with
        | ScalarExpr.Window _
        | ScalarExpr.Subquery _ -> false
        | ScalarExpr.Aggregation _
        | ScalarExpr.Udf(_, _, _, (UdfInvoker.GroupSingleBatch _ | UdfInvoker.GroupMultiBatch _)) -> true
        | ScalarExpr.SortBy(inner, _) -> aggregatesRows inner
        | _ -> children expr |> List.exists aggregatesRows

    /// Whether an expression calls back into .NET, or makes a random value. Each place it is written in is a call of its own.
    let rec containsCallback (expr: ScalarExpr) : bool =
        (match expr with ScalarExpr.Udf _ | ScalarExpr.Function((ScalarFunction.RandomUuid _ | ScalarFunction.AscendingUuid _ | ScalarFunction.RandomNumber _), _, _) -> true | _ -> false) || children expr |> List.exists containsCallback

    let private mapEach (f: ScalarExpr -> ScalarExpr) (expr: ScalarExpr) : ScalarExpr =
        let orders (os: SortOrder list) = os |> List.map (fun o -> { o with Expr = f o.Expr })
        match expr with
        | ScalarExpr.Column _
        | ScalarExpr.Literal _
        | ScalarExpr.OuterColumn _ -> expr
        | ScalarExpr.Binary(op, l, r) -> ScalarExpr.Binary(op, f l, f r)
        | ScalarExpr.Unary(op, e) -> ScalarExpr.Unary(op, f e)
        | ScalarExpr.Cast(e, t, strict) -> ScalarExpr.Cast(f e, t, strict)
        | ScalarExpr.Function(fn, args, t) -> ScalarExpr.Function(fn, List.map f args, t)
        | ScalarExpr.Aggregation(kind, e, distinct) -> ScalarExpr.Aggregation(kind, Option.map f e, distinct)
        | ScalarExpr.Window(e, partitionBy, orderBy, frame) -> ScalarExpr.Window(f e, List.map f partitionBy, orders orderBy, frame)
        | ScalarExpr.SortBy(e, by) -> ScalarExpr.SortBy(f e, orders by)
        | ScalarExpr.Conditional(t, a, b) -> ScalarExpr.Conditional(f t, f a, f b)
        | ScalarExpr.Coalesce es -> ScalarExpr.Coalesce(List.map f es)
        | ScalarExpr.Slice(t, offset, length) -> ScalarExpr.Slice(f t, offset, length)
        | ScalarExpr.Subquery(scope, plan, kind) ->
            match kind with
            | SubqueryKind.In(target, nullsEqual) -> ScalarExpr.Subquery(scope, plan, SubqueryKind.In(f target, nullsEqual))
            | SubqueryKind.Scalar
            | SubqueryKind.Exists -> expr
        | ScalarExpr.Alias(e, name) -> ScalarExpr.Alias(f e, name)
        | ScalarExpr.Udf(name, args, t, invoker) -> ScalarExpr.Udf(name, List.map f args, t, invoker)
        | ScalarExpr.InList(e, source, negated, nullsEqual) -> ScalarExpr.InList(f e, source, negated, nullsEqual)
        | ScalarExpr.EnumConvert(conversion, e, mapping) -> ScalarExpr.EnumConvert(conversion, f e, mapping)

    /// Rebuilds an expression with each immediate sub-expression (those `children` lists) mapped; a subquery's plan is
    /// kept. The expression itself where `f` gives back each as it is.
    let mapChildren (f: ScalarExpr -> ScalarExpr) (expr: ScalarExpr) : ScalarExpr =
        Depth.check ()
        match expr with
        | ScalarExpr.Column _
        | ScalarExpr.Literal _
        | ScalarExpr.OuterColumn _ -> expr
        | _ ->
            let changed = ref false
            let mapped =
                mapEach
                    (fun e ->
                        let made = f e
                        if not (obj.ReferenceEquals(made, e)) then changed.Value <- true
                        made)
                    expr
            if changed.Value then mapped else expr

    /// Whether a key of a `MapOf` can never be null: a literal that is not null, as it is or under strict casts (which
    /// fail themselves where they give no value).
    let rec mapKeyNeverNull (key: ScalarExpr) : bool =
        match key with
        | ScalarExpr.Literal(LiteralValue.Null _) -> false
        | ScalarExpr.Literal _ -> true
        | ScalarExpr.Cast(inner, _, true) -> mapKeyNeverNull inner
        | _ -> false

    /// The keys among the arguments of a `MapOf` (`[key; value; ...; guard]`).
    let mapKeys (args: ScalarExpr list) : ScalarExpr list =
        args |> List.indexed |> List.choose (fun (i, arg) -> if i % 2 = 0 && i < args.Length - 1 then Some arg else None)

    /// Whether no key among the arguments of a `MapOf` can be null (mapKeyNeverNull): it then never fails.
    let mapKeysNeverNull (args: ScalarExpr list) : bool = mapKeys args |> List.forall mapKeyNeverNull

    /// Whether evaluating the expression may fail the query (SEMANTICS.md, Exceptional cases): a raising function
    /// (CheckedNarrow, CheckedRescale, CheckedCast, CheckedDivide, RequireListed, RequirePresent, AssertCount, VectorDistance, SeriesCount, MapOfEntries, JsonRead, JsonChanged, JsonEntries, ParsedDecimal, CheckedFloatingToDecimal), a `MapOf` one of whose
    /// keys may be null, a checked sum, or a user function, which
    /// may throw. Passes never move such an expression to rows its plan position does not reach (below a filter or a join).
    let rec raises (expr: ScalarExpr) : bool =
        match expr with
        | ScalarExpr.Function(ScalarFunction.MapOf, args, _) when not (mapKeysNeverNull args) -> true
        | ScalarExpr.Function((ScalarFunction.CheckedNarrow
                              | ScalarFunction.CheckedRescale
                              | ScalarFunction.CheckedCast
                              | ScalarFunction.CheckedDivide _
                              | ScalarFunction.RequireListed _
                              | ScalarFunction.RequirePresent _
                              | ScalarFunction.VectorDistance _
                              | ScalarFunction.SeriesCount _
                              | ScalarFunction.MapOfEntries
                              | ScalarFunction.JsonRead _
                              | ScalarFunction.JsonReadAll _
                              | ScalarFunction.JsonChanged _
                              | ScalarFunction.JsonEntries _
                              | ScalarFunction.ParsedDecimal _
                              | ScalarFunction.CheckedFloatingToDecimal
                              | ScalarFunction.AssertCount _),
                              _,
                              _)
        | ScalarExpr.Udf _ -> true
        | _ -> children expr |> List.exists raises

    /// Checks whether an expression reads an OuterColumn outside any subquery plan it embeds (the plans are not
    /// searched; see LogicalPlanOps.outerColumns).
    let rec containsOuterColumn (expr: ScalarExpr) : bool =
        match expr with
        | ScalarExpr.OuterColumn _ -> true
        | _ -> children expr |> List.exists containsOuterColumn

    /// The subqueries an expression embeds, outermost first (not those inside their plans), as (scope, plan, kind).
    let rec subqueries (expr: ScalarExpr) : (int * LogicalPlan * SubqueryKind) list =
        match expr with
        | ScalarExpr.Subquery(scope, plan, kind) -> (scope, plan, kind) :: (children expr |> List.collect subqueries)
        | _ -> children expr |> List.collect subqueries

    /// Checks whether an expression embeds a window expression.
    let rec containsWindow (expr: ScalarExpr) : bool =
        match expr with
        | ScalarExpr.Window _ -> true
        | ScalarExpr.Binary(_, left, right) -> containsWindow left || containsWindow right
        | ScalarExpr.Unary(_, inner)
        | ScalarExpr.Cast(inner, _, _)
        | ScalarExpr.EnumConvert(_, inner, _) -> containsWindow inner
        | ScalarExpr.Function(_, args, _) -> args |> List.exists containsWindow
        | ScalarExpr.Aggregation(_, innerOpt, _) ->
            innerOpt |> Option.map containsWindow |> Option.defaultValue false
        | ScalarExpr.SortBy(inner, orderBy) ->
            containsWindow inner || orderBy |> List.exists (fun o -> containsWindow o.Expr)
        | ScalarExpr.Conditional(test, ifTrue, ifFalse) ->
            containsWindow test || containsWindow ifTrue || containsWindow ifFalse
        | ScalarExpr.Coalesce exprs -> exprs |> List.exists containsWindow
        | ScalarExpr.Slice(target, _, _) -> containsWindow target
        | ScalarExpr.Alias(inner, _) -> containsWindow inner
        | ScalarExpr.Udf(_, args, _, _) -> args |> List.exists containsWindow
        | ScalarExpr.InList(target, _, _, _) -> containsWindow target
        | _ -> false

    /// Functions whose value for a row depends on the other rows of the column (series and group modifiers).
    /// An unknown Custom function is assumed to be one.
    let isFrameFunction (fn: ScalarFunction) : bool =
        match fn with
        | ScalarFunction.Shift
        | ScalarFunction.ShiftNonNull
        | ScalarFunction.Diff _
        | ScalarFunction.Rank _
        | ScalarFunction.RollingWindow _
        | ScalarFunction.PctChange
        | ScalarFunction.Interpolate _
        | ScalarFunction.InterpolateBy
        | ScalarFunction.CumSum
        | ScalarFunction.CumMin
        | ScalarFunction.CumMax
        | ScalarFunction.ForwardFill
        | ScalarFunction.CumProd
        | ScalarFunction.CumCount
        | ScalarFunction.Implode
        | ScalarFunction.NUnique
        | ScalarFunction.Unique
        | ScalarFunction.IsFirstDistinct
        | ScalarFunction.ReverseRows
        | ScalarFunction.ListElements
        | ScalarFunction.ShuffleRows
        | ScalarFunction.MinBy
        | ScalarFunction.MaxBy
        | ScalarFunction.Filter
        | ScalarFunction.Quantile _
        | ScalarFunction.SeriesGet
        | ScalarFunction.Custom _ -> true
        | _ -> false

    /// Checks whether an expression's value for a row depends on other rows of its input: aggregations,
    /// windows, series functions (rank, shift, cumulative, ...), group UDFs and subqueries. Filtering the
    /// input before evaluating such an expression changes its result, so a predicate must not be moved
    /// below a projection that computes one.
    let rec dependsOnOtherRows (expr: ScalarExpr) : bool =
        containsAggregation expr
        || containsWindow expr
        || containsSubquery expr
        || dependsViaFunction expr

    and private dependsViaFunction (expr: ScalarExpr) : bool =
        match expr with
        | ScalarExpr.Function(fn, args, _) -> isFrameFunction fn || args |> List.exists dependsViaFunction
        | ScalarExpr.Binary(_, left, right) -> dependsViaFunction left || dependsViaFunction right
        | ScalarExpr.Unary(_, inner)
        | ScalarExpr.Cast(inner, _, _)
        | ScalarExpr.EnumConvert(_, inner, _)
        | ScalarExpr.Alias(inner, _)
        | ScalarExpr.Slice(inner, _, _)
        | ScalarExpr.InList(inner, _, _, _) -> dependsViaFunction inner
        | ScalarExpr.SortBy(inner, orderBy) ->
            dependsViaFunction inner || orderBy |> List.exists (fun o -> dependsViaFunction o.Expr)
        | ScalarExpr.Conditional(test, ifTrue, ifFalse) ->
            dependsViaFunction test || dependsViaFunction ifTrue || dependsViaFunction ifFalse
        | ScalarExpr.Coalesce exprs -> exprs |> List.exists dependsViaFunction
        | ScalarExpr.Udf(_, args, _, _) -> args |> List.exists dependsViaFunction
        | _ -> false

    /// The expression without its count checks: the values they yield, which are null or any of several where a check fails.
    let rec withoutCountChecks (expr: ScalarExpr) : ScalarExpr =
        match expr with
        | ScalarExpr.Function(ScalarFunction.AssertCount _, [ _; value; _ ], _) -> withoutCountChecks value
        | _ -> mapChildren withoutCountChecks expr

    /// The count checks of an expression, outermost first: what each counts, under its guard, and the range it allows.
    let rec countChecks (expr: ScalarExpr) : (ScalarExpr * CountCheck) list =
        match expr with
        | ScalarExpr.Function(ScalarFunction.AssertCount check, [ count; value; guard ], _) ->
            let counted = ScalarExpr.Cast(count, LogicalTypes.Int64, false)
            let reached = if guard = unguarded then counted else ScalarExpr.Conditional(guard, counted, ScalarExpr.Literal(LiteralValue.Int64 check.Min))
            (withoutCountChecks reached, check) :: countChecks value
        | _ ->
            let found = ResizeArray()
            mapChildren (fun child -> found.AddRange(countChecks child); child) expr |> ignore
            List.ofSeq found

    /// Whether an expression reads the list element it is worked out for, or that of a list around: not that of a list within it.
    let readsElement (expr: ScalarExpr) : bool =
        let rec reads (within: int) (e: ScalarExpr) =
            match e with
            | ScalarExpr.Column(Element k) -> k >= within
            | ScalarExpr.Function(fn, list :: bodies, _) when hasElementLambda fn -> reads within list || bodies |> List.exists (reads (within + 1))
            | _ -> children e |> List.exists (reads within)
        reads 0 expr

    /// An expression over an element, as a lambda over the elements of another list within that one's body has it: one lambda further out.
    let elementsFromWithin (expr: ScalarExpr) : ScalarExpr =
        let rec moved (within: int) (e: ScalarExpr) =
            match e with
            | ScalarExpr.Column(Element k) when k >= within -> ScalarExpr.Column(elementName (k + 1))
            | ScalarExpr.Function(fn, list :: bodies, t) when hasElementLambda fn -> ScalarExpr.Function(fn, moved within list :: (bodies |> List.map (moved (within + 1))), t)
            | _ -> mapChildren (moved within) e
        moved 0 expr

    /// The columns of the row that what is worked out for each element of a list in an expression reads.
    let rec elementsReadOfRow (expr: ScalarExpr) : Set<string> =
        match expr with
        | ScalarExpr.Function(fn, list :: bodies, _) when hasElementLambda fn -> Set.unionMany (elementsReadOfRow list :: (bodies |> List.map (collectColumns >> Set.filter (function Element _ -> false | _ -> true))))
        | _ -> children expr |> List.map elementsReadOfRow |> Set.unionMany

    /// Substitutes column references in an expression using a mapping function.
    let rec substitute (subst: string -> ScalarExpr option) (expr: ScalarExpr) : ScalarExpr =
        match expr with
        | ScalarExpr.Column name ->
            match subst name with
            | Some repl -> repl
            | None -> expr
        | ScalarExpr.Literal _ -> expr
        | ScalarExpr.Binary(op, left, right) ->
            ScalarExpr.Binary(op, substitute subst left, substitute subst right)
        | ScalarExpr.Unary(op, inner) -> ScalarExpr.Unary(op, substitute subst inner)
        | ScalarExpr.Cast(inner, dtype, strict) -> ScalarExpr.Cast(substitute subst inner, dtype, strict)
        // (The element a list's function is worked out for is no column of the row.)
        | ScalarExpr.Function(fn, list :: bodies, ret) when hasElementLambda fn ->
            let ofRow (name: string) = match name with Element _ -> None | _ -> subst name
            ScalarExpr.Function(fn, substitute subst list :: (bodies |> List.map (substitute ofRow)), ret)
        | ScalarExpr.Function(fn, args, ret) ->
            ScalarExpr.Function(fn, args |> List.map (substitute subst), ret)
        | ScalarExpr.Aggregation(kind, innerOpt, dist) ->
            ScalarExpr.Aggregation(kind, innerOpt |> Option.map (substitute subst), dist)
        | ScalarExpr.Window(inner, partBy, orderBy, frame) ->
            ScalarExpr.Window(
                substitute subst inner,
                partBy |> List.map (substitute subst),
                orderBy
                |> List.map (fun o ->
                    { o with
                        Expr = substitute subst o.Expr
                    }),
                frame
            )
        | ScalarExpr.SortBy(inner, orderBy) ->
            ScalarExpr.SortBy(
                substitute subst inner,
                orderBy
                |> List.map (fun o ->
                    { o with
                        Expr = substitute subst o.Expr
                    })
            )
        | ScalarExpr.Conditional(test, ifTrue, ifFalse) ->
            ScalarExpr.Conditional(substitute subst test, substitute subst ifTrue, substitute subst ifFalse)
        | ScalarExpr.Coalesce exprs -> ScalarExpr.Coalesce(exprs |> List.map (substitute subst))
        | ScalarExpr.Slice(target, off, len) -> ScalarExpr.Slice(substitute subst target, off, len)
        | ScalarExpr.Subquery(scope, plan, kind) ->
            let newKind =
                match kind with
                | SubqueryKind.In(target, nullsEqual) -> SubqueryKind.In(substitute subst target, nullsEqual)
                | other -> other
            ScalarExpr.Subquery(scope, plan, newKind)
        | ScalarExpr.OuterColumn _ -> expr
        | ScalarExpr.Alias(inner, name) -> ScalarExpr.Alias(substitute subst inner, name)
        | ScalarExpr.Udf(name, args, ret, inv) ->
            ScalarExpr.Udf(name, args |> List.map (substitute subst), ret, inv)
        | ScalarExpr.InList(target, src, neg, nullsEqual) ->
            ScalarExpr.InList(substitute subst target, src, neg, nullsEqual)
        | ScalarExpr.EnumConvert(conversion, inner, mapping) ->
            ScalarExpr.EnumConvert(conversion, substitute subst inner, mapping)

    /// Renames column references in an expression according to a rename dictionary.
    let renameColumns (renameMap: Map<string, string>) (expr: ScalarExpr) : ScalarExpr =
        substitute (fun name -> renameMap |> Map.tryFind name |> Option.map ScalarExpr.Column) expr
