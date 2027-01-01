namespace Kaminari.Samidare.IR

open System
open Kaminari.Sazanami.Marshalling

/// Resolves the expressions whose translation depends on the types of the columns they read: EnumConvert nodes,
/// the mean of decimals (a decimal Sum / Count, as .NET's Average of decimals), the checked sums of integers
/// (OverflowException, as .NET's Sum of int / long and Average of long), and the conversions between decimals and
/// floating values (DecimalToFloating, FloatingToDecimal: .NET 11's, on every runtime), the products of decimals
/// (DecimalProduct: at the scale of both operands), and the non-strict casts of
/// text to a temporal type (read by the ISO 8601 forms: StrIsoTemporal), and the instants (DateTimeOffset
/// constants) beside a column without a time zone, or of another than UTC.
///
/// A .NET enum is stored as an engine Enum column (categories in underlying-value order), as a column of its member
/// names (strings or a dictionary of strings: files, JSON, partition values, categoricals) or as an integer column of
/// its underlying values (data written elsewhere, or a [Flags] enum). The translator does not know which, so it emits
/// EnumConvert nodes; this pass picks the form from the inferred type of each converted expression:
/// - ToValue of an Enum maps categories to values, of names maps names to values; of anything else it is the
///   expression itself.
/// - FromValue gives an Enum: a literal becomes its category, any other expression maps values to categories.
///   An enum literal compared with, or chosen alongside, an expression of names becomes its member name, alongside a
///   value expression it stays its underlying value.
///   For a backend without an Enum type (IBackendCapabilities.HasEnumType) it gives a member's name instead, which
///   further steps read as any column of names.
/// - ToName of an Enum is its string form, of names the canonical name of an alias; of a value it maps values to
///   names, keeping an undefined value's number.
/// - A comparison of a member's value with a constant compares the names: equality with the constant's names, an
///   ordering with the set of names whose values satisfy it, so that readers filter (and prune) by names.
/// A column of names holds member names exactly (EnumCategories): any other text is not a value of the enum.
/// An expression of unknown type is taken to hold underlying values, as before columns carried types.
module internal EnumResolution =

    /// How an expression of an enum is stored.
    [<RequireQualifiedAccess>]
    type private Layout =
        /// An engine Enum.
        | Categories
        /// Member names: strings or a dictionary of strings.
        | Names
        /// Underlying values.
        | Values

    let private isText (t: Apache.Arrow.Types.IArrowType) =
        match t with
        | :? Apache.Arrow.Types.StringType
        | :? Apache.Arrow.Types.LargeStringType
        | :? Apache.Arrow.Types.StringViewType -> true
        | _ -> false

    let private layoutOf (t: LogicalType) =
        match t with
        | LogicalType.Enum _ -> Layout.Categories
        | LogicalType.Arrow text when isText text -> Layout.Names
        | LogicalType.Arrow(:? Apache.Arrow.Types.DictionaryType as d) when isText d.ValueType -> Layout.Names
        | _ -> Layout.Values

    let private isEnumType (t: LogicalType) = layoutOf t = Layout.Categories

    /// The integer of an integer literal.
    let private integerOf (literal: LiteralValue) : decimal option =
        match literal with
        | LiteralValue.Int8 v -> Some(decimal v)
        | LiteralValue.Int16 v -> Some(decimal v)
        | LiteralValue.Int32 v -> Some(decimal v)
        | LiteralValue.Int64 v -> Some(decimal v)
        | LiteralValue.UInt8 v -> Some(decimal v)
        | LiteralValue.UInt16 v -> Some(decimal v)
        | LiteralValue.UInt32 v -> Some(decimal v)
        | LiteralValue.UInt64 v -> Some(decimal v)
        | _ -> None

    /// The range of an integer type.
    let private integerRange (t: LogicalType) : (decimal * decimal) option =
        match t with
        | LogicalType.Arrow(:? Apache.Arrow.Types.Int8Type) -> Some(decimal SByte.MinValue, decimal SByte.MaxValue)
        | LogicalType.Arrow(:? Apache.Arrow.Types.Int16Type) -> Some(decimal Int16.MinValue, decimal Int16.MaxValue)
        | LogicalType.Arrow(:? Apache.Arrow.Types.Int32Type) -> Some(decimal Int32.MinValue, decimal Int32.MaxValue)
        | LogicalType.Arrow(:? Apache.Arrow.Types.Int64Type) -> Some(decimal Int64.MinValue, decimal Int64.MaxValue)
        | LogicalType.Arrow(:? Apache.Arrow.Types.UInt8Type) -> Some(0m, decimal Byte.MaxValue)
        | LogicalType.Arrow(:? Apache.Arrow.Types.UInt16Type) -> Some(0m, decimal UInt16.MaxValue)
        | LogicalType.Arrow(:? Apache.Arrow.Types.UInt32Type) -> Some(0m, decimal UInt32.MaxValue)
        | LogicalType.Arrow(:? Apache.Arrow.Types.UInt64Type) -> Some(0m, decimal UInt64.MaxValue)
        | _ -> None

    /// Every member of the enum (aliases too) with its value.
    let private members (mapping: EnumMapping) : (string * decimal) list =
        List.zip mapping.Categories mapping.Values @ mapping.Aliases
        |> List.choose (fun (name, value) -> integerOf value |> Option.map (fun n -> name, n))

    /// The value of a member: `(int)e` and a C# enum comparison, also widened to a type that holds every member's
    /// value (`(int)b` of a byte enum, which C# compares as int).
    let private (|EnumValue|_|) (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.EnumConvert(EnumConversion.ToValue, enumExpr, mapping) -> Some(enumExpr, mapping)
        | ScalarExpr.Cast(ScalarExpr.EnumConvert(EnumConversion.ToValue, enumExpr, mapping), t, _) ->
            match integerRange t with
            | Some(low, high) when members mapping |> List.forall (fun (_, n) -> low <= n && n <= high) -> Some(enumExpr, mapping)
            | _ -> None
        | _ -> None

    let private categoryLiterals (mapping: EnumMapping) =
        mapping.Categories |> List.map LiteralValue.String

    /// Whether an enum the query makes is its member's name: the backend compiled for has no type for enums.
    let private enumsAreNames () = CompilationScope.TryCurrent |> Option.exists (fun scope -> not scope.Backend.HasEnumType)

    /// `t` with a text for every enum in it.
    let rec private named (t: LogicalType) : LogicalType =
        match t with
        | LogicalType.Enum _ -> LogicalTypes.String
        | LogicalType.ListOf item -> LogicalType.ListOf(named item)
        | LogicalType.StructOf fields -> LogicalType.StructOf [ for name, field in fields -> name, named field ]
        | other -> other

    let private enumType (mapping: EnumMapping) = if enumsAreNames () then LogicalTypes.String else LogicalType.Enum mapping.Categories

    /// The value, failing the query on an undefined member with the message ingestion raises
    /// (EnumCategories), rather than the engine's unmapped-value error.
    let private requireDefined (mapping: EnumMapping) (value: ScalarExpr) : ScalarExpr =
        ScalarExpr.Function(
            ScalarFunction.RequireListed(
                mapping.Values,
                $"Value '{{}}' is not a defined member of enum {mapping.Name}; an Enum column holds only defined members."
            ),
            [ value; ScalarExprOps.unguarded ],
            mapping.Underlying
        )

    /// The Enum holding the underlying value `value` (FromValue in its Enum form).
    let private enumOfValue (mapping: EnumMapping) (value: ScalarExpr) : ScalarExpr =
        match value with
        | ScalarExpr.Literal(LiteralValue.Null _) -> ScalarExpr.Literal(LiteralValue.Null(enumType mapping))
        | ScalarExpr.Literal literal when List.contains literal mapping.Values ->
            let category = mapping.Categories.[List.findIndex ((=) literal) mapping.Values]
            let name = ScalarExpr.Literal(LiteralValue.String category)
            if enumsAreNames () then name else ScalarExpr.Cast(name, enumType mapping, true)
        | _ ->
            ScalarExpr.Function(
                ScalarFunction.ReplaceStrict(mapping.Values, categoryLiterals mapping),
                [ requireDefined mapping value ],
                enumType mapping
            )

    /// The underlying value of an Enum expression (ToValue in its Enum form).
    let private valueOfEnum (mapping: EnumMapping) (enumExpr: ScalarExpr) : ScalarExpr =
        ScalarExpr.Function(
            ScalarFunction.ReplaceStrict(categoryLiterals mapping, mapping.Values),
            [ ScalarExpr.Cast(enumExpr, LogicalTypes.String, true) ],
            mapping.Underlying
        )

    /// An expression of names as strings (a dictionary's values).
    let private asText (t: LogicalType) (namesExpr: ScalarExpr) =
        match t with
        | LogicalType.Arrow text when isText text -> namesExpr
        | _ -> ScalarExpr.Cast(namesExpr, LogicalTypes.String, true)

    /// The underlying value of an expression of names (ToValue in its names form); a text no member names fails.
    let private valueOfNames (mapping: EnumMapping) (t: LogicalType) (namesExpr: ScalarExpr) : ScalarExpr =
        let all = List.zip mapping.Categories mapping.Values @ mapping.Aliases
        ScalarExpr.Function(
            ScalarFunction.ReplaceStrict(all |> List.map (fst >> LiteralValue.String), all |> List.map snd),
            [ asText t namesExpr ],
            mapping.Underlying
        )

    /// The member name of an enum constant beside an expression of names; a value no member names fails the query
    /// as it does in an Enum column.
    let private nameOfValue (mapping: EnumMapping) (literal: ScalarExpr) : ScalarExpr =
        match literal with
        | ScalarExpr.Literal(LiteralValue.Null _) -> ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String)
        | ScalarExpr.Literal value when List.contains value mapping.Values ->
            ScalarExpr.Literal(LiteralValue.String mapping.Categories.[List.findIndex ((=) value) mapping.Values])
        | _ -> ScalarExpr.Cast(enumOfValue mapping literal, LogicalTypes.String, true)

    /// The comparison `value op k` of the value of an expression of names with the integer `k`, as a comparison of
    /// the names (null for a null name, as the comparison of values): equality with the names of `k` (none: a text no
    /// member is named, a number), an ordering as membership in the names whose values satisfy it.
    let private compareNames (op: BinaryOp) (namesExpr: ScalarExpr) (mapping: EnumMapping) (k: decimal) : ScalarExpr =
        let text (s: string) = ScalarExpr.Literal(LiteralValue.String s)
        // No member name is a number: an identifier does not start with a digit or a sign.
        let noName = text (k.ToString(Globalization.CultureInfo.InvariantCulture))
        let all = members mapping
        match op with
        | BinaryOp.Eq
        | BinaryOp.NotEq
        | BinaryOp.EqMissing
        | BinaryOp.NotEqMissing ->
            let joiner =
                match op with
                | BinaryOp.Eq
                | BinaryOp.EqMissing -> BinaryOp.Or
                | _ -> BinaryOp.And
            match all |> List.filter (fun (_, n) -> n = k) |> List.map fst with
            | [] -> ScalarExpr.Binary(op, namesExpr, noName)
            | names -> names |> List.map (fun name -> ScalarExpr.Binary(op, namesExpr, text name)) |> List.reduce (fun a b -> ScalarExpr.Binary(joiner, a, b))
        | _ ->
            let satisfies (n: decimal) =
                match op with
                | BinaryOp.Lt -> n < k
                | BinaryOp.LtEq -> n <= k
                | BinaryOp.Gt -> n > k
                | _ -> n >= k
            let inside, outside = all |> List.partition (snd >> satisfies)
            let names (list: (string * decimal) list) = InListSource.Collection(list |> List.map fst |> Array.ofList, typeof<string>)
            match inside, outside with
            | [], _ -> ScalarExpr.Binary(BinaryOp.Eq, namesExpr, noName)
            | _, [] -> ScalarExpr.Binary(BinaryOp.NotEq, namesExpr, noName)
            | _ when inside.Length <= outside.Length -> ScalarExpr.InList(namesExpr, names inside, false, false)
            | _ -> ScalarExpr.InList(namesExpr, names outside, true, false)

    /// An enum constant awaiting resolution: FromValue of a literal.
    let private (|EnumLiteral|_|) (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.EnumConvert(EnumConversion.FromValue, (ScalarExpr.Literal _ as literal), mapping) ->
            Some(literal, mapping)
        | _ -> None

    /// Whether an Enum-typed expression has exactly the categories of `mapping`, so that its Enum ordering is the
    /// ordering of the mapped values.
    let private hasCategoriesOf (mapping: EnumMapping) (t: LogicalType) =
        match t with
        | LogicalType.Enum categories -> categories = mapping.Categories
        | _ -> false

    let private isComparison (op: BinaryOp) =
        match op with
        | BinaryOp.Eq
        | BinaryOp.NotEq
        | BinaryOp.EqMissing
        | BinaryOp.NotEqMissing
        | BinaryOp.Lt
        | BinaryOp.LtEq
        | BinaryOp.Gt
        | BinaryOp.GtEq -> true
        | _ -> false

    let private mirror (op: BinaryOp) =
        match op with
        | BinaryOp.Lt -> BinaryOp.Gt
        | BinaryOp.LtEq -> BinaryOp.GtEq
        | BinaryOp.Gt -> BinaryOp.Lt
        | BinaryOp.GtEq -> BinaryOp.LtEq
        | other -> other

    /// The checked sum of an integer type .NET sums (Enumerable.Sum of int / long): the type an exact sum is taken
    /// in, and that type's literals of the result type's range.
    let private checkedSumOf (t: LogicalType) : (LogicalType * LiteralValue * LiteralValue) option =
        match t with
        | LogicalType.Arrow(:? Apache.Arrow.Types.Int32Type) ->
            Some(LogicalTypes.Int64, LiteralValue.Int64(int64 Int32.MinValue), LiteralValue.Int64(int64 Int32.MaxValue))
        | LogicalType.Arrow(:? Apache.Arrow.Types.Int64Type) ->
            Some(LogicalTypes.decimalOf 38 0, LiteralValue.Decimal(decimal Int64.MinValue), LiteralValue.Decimal(decimal Int64.MaxValue))
        | _ -> None

    /// Whether a value of type `t` widened to a 64-bit integer cannot overflow a sum of fewer than 2^32 of them.
    let private isNarrowInteger (t: LogicalType) =
        match t with
        | LogicalType.Arrow(:? Apache.Arrow.Types.Int32Type)
        | LogicalType.Arrow(:? Apache.Arrow.Types.Int16Type)
        | LogicalType.Arrow(:? Apache.Arrow.Types.Int8Type)
        | LogicalType.Arrow(:? Apache.Arrow.Types.UInt32Type)
        | LogicalType.Arrow(:? Apache.Arrow.Types.UInt16Type)
        | LogicalType.Arrow(:? Apache.Arrow.Types.UInt8Type) -> true
        | _ -> false

    /// Whether a long expression only takes the values of literals below 2^31 in magnitude (`test ? 1L : 0L`).
    let rec private isSmallLongLiterals (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Literal(LiteralValue.Int64 value) -> -(1L <<< 31) < value && value < (1L <<< 31)
        | ScalarExpr.Conditional(_, whenTrue, whenFalse) -> isSmallLongLiterals whenTrue && isSmallLongLiterals whenFalse
        | ScalarExpr.Alias(inner, _) -> isSmallLongLiterals inner
        | _ -> false

    /// Whether the sum of a column of this type, widened to 64 bits, cannot overflow.
    let private widensWithoutOverflow (t: LogicalType) =
        match t with
        | LogicalType.Arrow(:? Apache.Arrow.Types.BooleanType) -> true
        | other -> isNarrowInteger other

    let private overflow = { Kind = QueryErrorKind.Overflow; Message = "" }

    /// An instant beside an expression of type `t`, as a value of that type: engines compare no date-time with a time
    /// zone to one without, nor to one of another zone. A date-time without one is in UTC, as DateTimeOffset values read it.
    let private instantBeside (t: LogicalType) (literal: ScalarExpr) : ScalarExpr =
        match literal, t with
        | ScalarExpr.Literal(LiteralValue.DateTimeOffset instant), LogicalType.Arrow(:? Apache.Arrow.Types.TimestampType as timestamp) ->
            if String.IsNullOrEmpty timestamp.Timezone then
                ScalarExpr.Literal(LiteralValue.DateTime(DateTime.SpecifyKind(instant.UtcDateTime, DateTimeKind.Unspecified)))
            elif timestamp.Timezone = "UTC" then
                literal
            else
                ScalarExpr.Cast(literal, LogicalType.Arrow(Apache.Arrow.Types.TimestampType(Apache.Arrow.Types.TimeUnit.Microsecond, timestamp.Timezone)), true)
        | _ -> literal

    /// The scale of a decimal type.
    let private scaleOf (t: LogicalType) =
        match t with
        | LogicalType.Arrow(:? Apache.Arrow.Types.Decimal128Type as d) -> Some d.Scale
        | _ -> None

    let private precisionOf (t: LogicalType) : int option =
        match t with
        | LogicalType.Arrow(:? Apache.Arrow.Types.Decimal128Type as d) -> Some d.Precision
        | _ -> None

    /// How many integer digits the values of `expr` have at most, from what reads them: a decimal's declared precision,
    /// an integer type's, a literal's digits, the sum of a product's operands', one more than the larger of a sum's.
    /// `assumed`: a decimal of precision 38 (the IR's own: a column of System.Decimal, a value the engine computed) is
    /// taken as Decimal(38, 18)'s 20, which picks a quotient's places (one that is too low fails the query, never loses
    /// a value); else it is a bound, which decides whether a widening can fail. Looks `depth` levels down.
    /// `typeOf` gives totals the digits of the values they add (SchemaInference.inferDigitsKnown): their own type's 38 say
    /// nothing, and would leave a quotient of totals fewer places than their columns allow.
    let rec private integerDigits (assumed: bool) (typeOf: ScalarExpr -> LogicalType) (depth: int) (expr: ScalarExpr) : int =
        let ofType (t: LogicalType) =
            match t with
            | LogicalType.Arrow(:? Apache.Arrow.Types.Decimal128Type as d) when d.Precision < 38 || not assumed -> d.Precision - d.Scale
            | LogicalType.Arrow(:? Apache.Arrow.Types.Int8Type | :? Apache.Arrow.Types.UInt8Type) -> 3
            | LogicalType.Arrow(:? Apache.Arrow.Types.Int16Type | :? Apache.Arrow.Types.UInt16Type) -> 5
            | LogicalType.Arrow(:? Apache.Arrow.Types.Int32Type | :? Apache.Arrow.Types.UInt32Type) -> 10
            | LogicalType.Arrow(:? Apache.Arrow.Types.Int64Type | :? Apache.Arrow.Types.UInt64Type) -> 20
            | _ -> if assumed then 20 else 38
        let digits = integerDigits assumed typeOf (depth - 1)
        let n =
            match expr with
            | _ when depth <= 0 -> ofType (typeOf expr)
            | ScalarExpr.Literal(LiteralValue.Decimal d) -> (Decimal.Truncate(abs d)).ToString(Globalization.CultureInfo.InvariantCulture).Length
            | ScalarExpr.Function(ScalarFunction.DecimalProduct, [ a; b ], _)
            | ScalarExpr.Binary(BinaryOp.Multiply, a, b) -> digits a + digits b
            | ScalarExpr.Binary((BinaryOp.Add | BinaryOp.Subtract), a, b) -> max (digits a) (digits b) + 1
            // A value cast to a decimal (or checked to it) holds its type's integer digits, and no more than it had.
            | ScalarExpr.Cast(inner, LogicalType.Arrow(:? Apache.Arrow.Types.Decimal128Type as d), _)
            | ScalarExpr.Function(ScalarFunction.CheckedRescale, [ inner; _ ], LogicalType.Arrow(:? Apache.Arrow.Types.Decimal128Type as d)) ->
                min (ofType (LogicalType.Arrow d)) (digits inner)
            | ScalarExpr.Conditional(_, a, b)
            | ScalarExpr.Function(ScalarFunction.Extremum _, [ a; b ], _) -> max (digits a) (digits b)
            | ScalarExpr.Coalesce exprs when not exprs.IsEmpty -> exprs |> List.map digits |> List.max
            | ScalarExpr.Unary((UnaryOp.Negate | UnaryOp.Abs), inner) -> digits inner
            // Rounding gives a digit more: of 37 the 38 of the type are declared ones, not System.Decimal's.
            | ScalarExpr.Function((ScalarFunction.Round _ | ScalarFunction.Floor | ScalarFunction.Ceil), inner :: _, _) when assumed && precisionOf (typeOf inner) = Some 37 ->
                ofType (typeOf inner) + 1
            | _ -> ofType (typeOf expr)
        max 1 (min 38 n)

    /// `value` as Decimal(38, `scale`): a strict cast where its integer digits surely fit (it cannot fail), else checked
    /// (RaisingGuards guards it: a row a condition keeps out does not fail the query).
    let private widened (typeOf: ScalarExpr -> LogicalType) (scale: int) (value: ScalarExpr) =
        let target = LogicalTypes.decimalOf 38 scale
        if integerDigits false typeOf 8 value + scale <= 38 then ScalarExpr.Cast(value, target, true)
        else ScalarExprOps.checkedRescale target ScalarExprOps.unguarded value

    /// How many of the arguments of a function, from the first, are lists whose items it reads.
    let private listsTakenBy (fn: ScalarFunction) : int =
        match fn with
        | ScalarFunction.ListConcat | ScalarFunction.ListIntersection | ScalarFunction.ListUnion | ScalarFunction.ListDifference
        | ScalarFunction.VectorDistance _ -> 2
        | ScalarFunction.ListLen | ScalarFunction.ListSum | ScalarFunction.ListMean | ScalarFunction.ListMin | ScalarFunction.ListMax
        | ScalarFunction.ListContains _ | ScalarFunction.ListJoin _ | ScalarFunction.ListGet | ScalarFunction.ListHead | ScalarFunction.ListTail
        | ScalarFunction.ListSlice | ScalarFunction.ListReverse | ScalarFunction.ListSort | ScalarFunction.ListUnique | ScalarFunction.ListUniqueBy | ScalarFunction.ListGroupBy | ScalarFunction.ListElements
        | ScalarFunction.ListNumbers | ScalarFunction.ListMode _ | ScalarFunction.ListFlatten | ScalarFunction.ListPosition | ScalarFunction.ListSelect | ScalarFunction.ListEval | ScalarFunction.ListFilter | ScalarFunction.ListAny | ScalarFunction.ListAll -> 1
        | _ -> 0

    /// Lists of a fixed size as lists of any number of items; another value as it is.
    let private listOfAnySize (typeOf: ScalarExpr -> LogicalType) (list: ScalarExpr) : ScalarExpr =
        match typeOf list with
        | LogicalType.Arrow(:? Apache.Arrow.Types.FixedSizeListType as even) -> ScalarExpr.Cast(list, LogicalType.ListOf(LogicalType.Arrow even.ValueDataType), true)
        | _ -> list

    /// The scale of the decimals of a type: its own, or those of the lists it is of, at whatever depth.
    let rec private scaleWithin (t: LogicalType) : int option =
        match LogicalTypes.tryItem t with
        | Some item -> scaleWithin item
        | None -> scaleOf t

    /// A list's type, whatever its layout, as a ListOf, those of its items too.
    let rec private asListOf (t: LogicalType) : LogicalType =
        match LogicalTypes.tryItem t with
        | Some item -> LogicalType.ListOf(asListOf item)
        | None -> t

    /// The columns what is worked out for each item of a list reads: the item, and those of around it.
    let private ofElement (item: LogicalType) (schema: LogicalSchema) : LogicalSchema =
        let around = schema.Fields |> List.map (fun f -> match f.Name with ScalarExprOps.Element out -> { f with Name = ScalarExprOps.elementName (out + 1) } | _ -> f)
        { schema with Fields = { Name = ScalarExprOps.elementName 0; DataType = item; Nullable = true } :: around }

    /// The type of a value as its parts have it: a list some items are taken from has that list's, one written out its
    /// items' (what the functions say is unknown, or the scale of System.Decimal, not the columns').
    let rec private typeWithin (schema: LogicalSchema) (typeOf: ScalarExpr -> LogicalType) (value: ScalarExpr) : LogicalType =
        let within = typeWithin schema typeOf
        // (What the functions of LINQ's operators over lists make has no type of its own there. Not for a backend that calls back: its results are as they were.)
        let isUntold = function LogicalType.Unknown | LogicalType.ListOf LogicalType.Unknown -> CompilationScope.TryCurrent |> Option.exists (fun scope -> not scope.Backend.CallsBack) | _ -> false
        let itemOf (list: ScalarExpr) = LogicalTypes.tryItem (within list) |> Option.defaultValue LogicalType.Unknown
        let named (fields: ScalarExpr list) (typeOf: ScalarExpr -> LogicalType) =
            LogicalType.StructOf [ for field in fields do
                                       match field with
                                       | ScalarExpr.Alias(part, name) -> name, typeOf part
                                       | _ -> () ]
        match value with
        | ScalarExpr.Function(taken, list :: _, _) when
            (match taken with
             | ScalarFunction.ListFilter | ScalarFunction.ListHead | ScalarFunction.ListTail | ScalarFunction.ListSlice
             | ScalarFunction.ListReverse | ScalarFunction.ListSort | ScalarFunction.ListUnique | ScalarFunction.ListUniqueBy | ScalarFunction.ListSelect -> true
             | _ -> false)
            ->
            within list
        | ScalarExpr.Function(ScalarFunction.ListOf, items, t) ->
            items
            |> List.choose (function
                | ScalarExpr.Literal(LiteralValue.Null _ | LiteralValue.EmptyList _) -> None
                | item -> Some(within item))
            |> function [] -> t | held -> LogicalType.ListOf(List.reduce SchemaInference.wider held)
        | ScalarExpr.Function(fn, args, returned) when isUntold returned ->
            match fn, args with
            | ScalarFunction.ListEval, [ list; body ] ->
                match itemOf list with
                | LogicalType.Unknown -> LogicalTypes.ListOfUnknown
                | item ->
                    let inner = ofElement item schema
                    LogicalType.ListOf(typeWithin inner (SchemaInference.inferScalarTypeKnown (ref null) inner) body)
            | ScalarFunction.ListGet, list :: _ -> itemOf list
            | ScalarFunction.ListFlatten, [ lists ] -> itemOf lists
            | ScalarFunction.ListConcat, first :: _ -> within first
            | ScalarFunction.ListGroupBy, list :: _ -> LogicalType.ListOf(within list)
            | ScalarFunction.ListNumbers, _ -> LogicalType.ListOf LogicalTypes.Int64
            | ScalarFunction.ListZip _, lists -> LogicalType.ListOf(named lists itemOf)
            | ScalarFunction.AsStruct, fields when fields |> List.forall _.IsAlias -> named fields within
            | ScalarFunction.StructFieldByName, [ whole; ScalarExpr.Literal(LiteralValue.String name) ] ->
                match within whole with
                | LogicalType.StructOf fields -> fields |> List.tryFind (fst >> (=) name) |> Option.map snd |> Option.defaultValue LogicalType.Unknown
                | _ -> asListOf (typeOf value)
            | _ -> asListOf (typeOf value)
        | _ -> asListOf (typeOf value)

    /// The type of what the body of a function of a list's items reads: an item, or that beside the state of a fold.
    let private elementWithin (schema: LogicalSchema) (typeOf: ScalarExpr -> LogicalType) (fn: ScalarFunction) (list: ScalarExpr) : LogicalType option =
        match fn, list with
        | ScalarFunction.ListFold, ScalarExpr.Function(ScalarFunction.AsStruct, ScalarExpr.Alias(items, _) :: first, _) ->
            LogicalTypes.tryItem (typeWithin schema typeOf items)
            |> Option.map (fun item ->
                let state = match first with [ ScalarExpr.Alias(state, _) ] -> typeOf state | _ -> item
                LogicalType.StructOf [ ScalarExprOps.FoldItem, item; ScalarExprOps.FoldState, state; ScalarExprOps.FoldNumber, LogicalTypes.Int64 ])
        | ScalarFunction.ListFold, _ -> None
        | _ -> LogicalTypes.tryItem (typeWithin schema typeOf list)

    /// `value`, of type `t`, as `widened` makes it: the items of a list each, those of a list of lists in turn.
    let rec private widenedWithin (typeOf: ScalarExpr -> LogicalType) (scale: int) (t: LogicalType) (value: ScalarExpr) : ScalarExpr =
        match LogicalTypes.tryItem t with
        | Some item ->
            let ofItem = widenedWithin (fun _ -> item) scale item (ScalarExpr.Column "")
            ScalarExpr.Function(ScalarFunction.ListEval, [ value; ofItem ], LogicalTypes.ListOfUnknown)
        | None -> widened typeOf scale value

    /// `t` with its decimals of 38 digits, `scale` of them places.
    let rec private withScale (scale: int) (t: LogicalType) : LogicalType =
        match LogicalTypes.tryItem t with
        | Some item -> LogicalType.ListOf(withScale scale item)
        | None -> if (scaleOf t).IsSome then LogicalTypes.decimalOf 38 scale else t

    /// The scale a dividend of `typeOf dividend` is widened to: 18 places (System.Decimal's columns), as many as its integer
    /// digits leave room for, never fewer than it has, nor than 9 (38 digits less System.Decimal's 29 integer digits: a
    /// value .NET can hold fits them).
    let private quotientScale (typeOf: ScalarExpr -> LogicalType) (dividend: ScalarExpr) =
        let own = scaleOf (typeOf dividend) |> Option.defaultValue 18
        max own (min 18 (max 9 (38 - integerDigits true typeOf 8 dividend)))

    /// Resolves the EnumConvert nodes of `expr`, whose columns are those of `schema`.
    let rec resolveScalar (schema: LogicalSchema) (expr: ScalarExpr) : ScalarExpr = resolveOver schema (lazy schema) expr

    /// resolveScalar over rows of a plan, whose schema by inferPlanDigits is `digits`.
    and private resolveOver (schema: LogicalSchema) (digits: Lazy<LogicalSchema>) (expr: ScalarExpr) : ScalarExpr =
        let types = SchemaInference.inferScalarTypeKnown (ref null) schema
        let known = ref null
        let digitsOf (e: ScalarExpr) = SchemaInference.inferDigitsKnown known digits.Value e
        resolveShared (System.Collections.Generic.Dictionary<ScalarExpr, ScalarExpr>(HashIdentity.Reference)) types digitsOf schema expr

    /// resolveScalar, each node object resolved once: a subtree in several places (a value read twice) stays one
    /// object, not a copy per path to it. `typeOf` is the type of an expression over `schema`,
    /// `digitsOf` the one integerDigits reads.
    and private resolveShared
        (resolved: System.Collections.Generic.Dictionary<ScalarExpr, ScalarExpr>)
        (typeOf: ScalarExpr -> LogicalType)
        (digitsOf: ScalarExpr -> LogicalType)
        (schema: LogicalSchema)
        (expr: ScalarExpr)
        : ScalarExpr =
        match resolved.TryGetValue expr with
        | true, done' -> done'
        | _ ->
            let result = resolveNode resolved typeOf digitsOf schema expr
            resolved.[expr] <- result
            result

    and private resolveNode
        (resolved: System.Collections.Generic.Dictionary<ScalarExpr, ScalarExpr>)
        (typeOf: ScalarExpr -> LogicalType)
        (digitsOf: ScalarExpr -> LogicalType)
        (schema: LogicalSchema)
        (expr: ScalarExpr)
        : ScalarExpr =
        Depth.check ()
        let resolve = resolveShared resolved typeOf digitsOf schema

        /// Resolves an enum literal next to an already resolved sibling: an Enum literal beside an Enum, a name beside
        /// names, else its value.
        let besides (sibling: ScalarExpr) (literal: ScalarExpr) (mapping: EnumMapping) =
            match layoutOf (typeOf sibling) with
            | Layout.Categories -> enumOfValue mapping literal
            | Layout.Names -> nameOfValue mapping literal
            | Layout.Values -> literal

        let resolvePair (a: ScalarExpr) (b: ScalarExpr) =
            match a, b with
            | EnumLiteral(literal, mapping), EnumLiteral _ -> enumOfValue mapping literal, resolve b
            | EnumLiteral(literal, mapping), other ->
                let other' = resolve other
                besides other' literal mapping, other'
            | other, EnumLiteral(literal, mapping) ->
                let other' = resolve other
                other', besides other' literal mapping
            | _ ->
                let a', b' = resolve a, resolve b
                instantBeside (typeOf b') a', instantBeside (typeOf a') b'

        match expr with
        | ScalarExpr.EnumConvert(EnumConversion.ToValue, ScalarExpr.EnumConvert(EnumConversion.FromValue, value, _), _) ->
            resolve value

        | ScalarExpr.EnumConvert(conversion, inner, mapping) ->
            // The name of (and whether there is a member of) an enum made from a value is the value's: an undefined
            // value has its number (no member), where an Enum could not hold it.
            let inner', layout =
                match conversion, inner with
                | (EnumConversion.ToName | EnumConversion.IsDefined), ScalarExpr.EnumConvert(EnumConversion.FromValue, value, _) ->
                    resolve value, Layout.Values
                | _ ->
                    let inner' = resolve inner
                    inner', layoutOf (typeOf inner')
            let innerType = typeOf inner'

            match conversion, layout with
            | EnumConversion.ToValue, Layout.Categories -> valueOfEnum mapping inner'
            | EnumConversion.ToValue, Layout.Names -> valueOfNames mapping innerType inner'
            | EnumConversion.ToValue, Layout.Values -> inner'
            | EnumConversion.FromValue, Layout.Categories -> inner'
            | EnumConversion.FromValue, _ -> enumOfValue mapping inner'
            | EnumConversion.ToName, Layout.Categories -> ScalarExpr.Cast(inner', LogicalTypes.String, true)
            // An alias reads as its value's member: the name .NET gives that value.
            | EnumConversion.ToName, Layout.Names when mapping.Aliases.IsEmpty -> asText innerType inner'
            | EnumConversion.ToName, Layout.Names ->
                let text = asText innerType inner'
                let canonical =
                    mapping.Aliases
                    |> List.map (fun (_, value) -> LiteralValue.String mapping.Categories.[List.findIndex ((=) value) mapping.Values])
                ScalarExpr.Function(
                    ScalarFunction.ReplaceStrict(mapping.Aliases |> List.map (fst >> LiteralValue.String), canonical),
                    [ text; text ],
                    LogicalTypes.String
                )
            // A member: any value of an Enum of the enum's categories; else a member's name or value.
            | EnumConversion.IsDefined, Layout.Categories when hasCategoriesOf mapping innerType -> ScalarExpr.Unary(UnaryOp.IsNotNull, inner')
            | EnumConversion.IsDefined, (Layout.Categories | Layout.Names) ->
                let names = members mapping |> List.map fst |> Array.ofList
                ScalarExpr.InList(asText innerType inner', InListSource.Collection(names, typeof<string>), false, false)
            | EnumConversion.IsDefined, Layout.Values ->
                let values = mapping.Values |> List.map (fun v -> v.BoxedValue) |> Array.ofList
                let array = Array.CreateInstance((if values.Length = 0 then typeof<int> else values[0].GetType()), values.Length)
                values |> Array.iteri (fun i v -> array.SetValue(v, i))
                ScalarExpr.InList(inner', InListSource.Collection(array, array.GetType().GetElementType()), false, false)
            // Ordered by the underlying values: an Enum of the enum's categories and values are, names are not.
            | EnumConversion.Ordered, Layout.Names -> valueOfNames mapping innerType inner'
            | EnumConversion.Ordered, Layout.Categories when not (hasCategoriesOf mapping innerType) -> valueOfEnum mapping inner'
            | EnumConversion.Ordered, _ -> inner'
            | EnumConversion.ToName, Layout.Values ->
                ScalarExpr.Function(
                    ScalarFunction.ReplaceStrict(mapping.Values, categoryLiterals mapping),
                    [ inner'; ScalarExpr.Cast(inner', LogicalTypes.String, true) ],
                    LogicalTypes.String
                )

        // Comparing the value of an Enum whose categories are the enum's members with a member's value is
        // comparing the Enum with that member, as categories follow value order. Comparing the value of names with
        // a constant compares the names (compareNames).
        // A comparison with null compares the names with null (a value is null where its name is).
        | ScalarExpr.Binary(op, (EnumValue(enumExpr, mapping) as enumValue), ScalarExpr.Literal literal) when
            isComparison op
            && (match literal with
                | LiteralValue.Null _ -> true
                | other -> (integerOf other).IsSome)
            ->
            let enumExpr' = resolve enumExpr
            let enumType = typeOf enumExpr'
            match layoutOf enumType, integerOf literal with
            | Layout.Names, None -> ScalarExpr.Binary(op, enumExpr', ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String))
            | Layout.Names, Some k -> compareNames op enumExpr' mapping k
            | Layout.Categories, Some k when hasCategoriesOf mapping enumType ->
                match mapping.Values |> List.tryFind (fun v -> integerOf v = Some k) with
                | Some value -> ScalarExpr.Binary(op, enumExpr', enumOfValue mapping (ScalarExpr.Literal value))
                | None -> ScalarExpr.Binary(op, resolve enumValue, ScalarExpr.Literal literal)
            | _ -> ScalarExpr.Binary(op, resolve enumValue, ScalarExpr.Literal literal)

        // `k op value` is `value (mirror op) k` (resolved as such: its form may be another comparison, or none).
        | ScalarExpr.Binary(op, (ScalarExpr.Literal _ as literal), (EnumValue _ as enumValue))
            when isComparison op ->
            resolve (ScalarExpr.Binary(mirror op, enumValue, literal))

        // An enum compared with an enum constant (F# compares enums without converting them to their values).
        | ScalarExpr.Binary(op, other, EnumLiteral(ScalarExpr.Literal literal, mapping)) when isComparison op ->
            let other' = resolve other
            match layoutOf (typeOf other'), integerOf literal with
            | Layout.Names, Some k -> compareNames op other' mapping k
            | Layout.Names, None -> ScalarExpr.Binary(op, other', ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String))
            | Layout.Categories, Some k when (mapping.Values |> List.exists (fun v -> integerOf v = Some k)) |> not ->
                // No member has the value: compared as values (an Enum cannot hold it).
                ScalarExpr.Binary(op, valueOfEnum mapping other', ScalarExpr.Literal literal)
            | _ -> ScalarExpr.Binary(op, other', besides other' (ScalarExpr.Literal literal) mapping)
        | ScalarExpr.Binary(op, (EnumLiteral _ as literal), other) when isComparison op ->
            resolve (ScalarExpr.Binary(mirror op, other, literal))

        | ScalarExpr.Binary(op, left, right) ->
            let left', right' = resolvePair left right
            ScalarExpr.Binary(op, left', right')

        | ScalarExpr.Conditional(test, ifTrue, ifFalse) ->
            let ifTrue', ifFalse' = resolvePair ifTrue ifFalse
            ScalarExpr.Conditional(resolve test, ifTrue', ifFalse')

        | ScalarExpr.Function(ScalarFunction.Extremum _ as extremum, [ a; b ], t) ->
            let a', b' = resolvePair a b
            ScalarExpr.Function(extremum, [ a'; b' ], t)

        | ScalarExpr.Coalesce exprs ->
            let resolvedOthers =
                exprs
                |> List.choose (function
                    | EnumLiteral _ -> None
                    | other -> Some(resolve other))
            let layouts = resolvedOthers |> List.map (typeOf >> layoutOf)
            let instants =
                resolvedOthers
                |> List.tryFind (function ScalarExpr.Literal _ -> false | _ -> true)
                |> Option.map typeOf
                |> Option.defaultValue LogicalType.Unknown
            exprs
            |> List.map (function
                | EnumLiteral(literal, mapping) ->
                    if List.contains Layout.Categories layouts || resolvedOthers.IsEmpty then enumOfValue mapping literal
                    elif List.contains Layout.Names layouts then nameOfValue mapping literal
                    else literal
                | other -> instantBeside instants (resolve other))
            |> ScalarExpr.Coalesce

        | ScalarExpr.InList(inner, source, negated, nullsEqual) ->
            let inner' = resolve inner
            let source' =
                match source with
                // Over names, the names of the collection's members (aliases too); a value no member names is in no row.
                | InListSource.Collection(values, elementType) when
                    (tryEnumMapping elementType).IsSome && layoutOf (typeOf inner') = Layout.Names
                    ->
                    let all = members (tryEnumMapping elementType).Value
                    let names =
                        values
                        |> Seq.cast<obj>
                        |> Seq.collect (fun item ->
                            if isNull item then
                                Seq.singleton (null: string)
                            else
                                let n = Convert.ToDecimal item
                                all |> Seq.filter (fun (_, value) -> value = n) |> Seq.map fst)
                        |> Seq.toArray
                    InListSource.Collection(names, typeof<string>)
                | InListSource.Collection(values, elementType) when
                    (tryEnumMapping elementType).IsSome && not (isEnumType (typeOf inner'))
                    ->
                    let underlying = Enum.GetUnderlyingType(ClrTypeHelper.UnwrapCoreType elementType)
                    let items = values |> Seq.cast<obj> |> Seq.toArray
                    let numbers = Array.CreateInstance(typedefof<Nullable<_>>.MakeGenericType underlying, items.Length)
                    items
                    |> Array.iteri (fun i item ->
                        if not (isNull item) then
                            numbers.SetValue(Convert.ChangeType(item, underlying), i))
                    InListSource.Collection(numbers, numbers.GetType().GetElementType())
                | other -> other
            ScalarExpr.InList(inner', source', negated, nullsEqual)

        // A null of an enum, or of what holds one.
        | ScalarExpr.Literal(LiteralValue.Null t) when enumsAreNames () -> ScalarExpr.Literal(LiteralValue.Null(named t))
        | ScalarExpr.Literal(LiteralValue.EmptyList t) when enumsAreNames () -> ScalarExpr.Literal(LiteralValue.EmptyList(named t))
        | ScalarExpr.Column _
        | ScalarExpr.Literal _ -> expr
        // A member's value is null where the member is, whatever its layout.
        | ScalarExpr.Unary((UnaryOp.IsNull | UnaryOp.IsNotNull) as op, EnumValue(enumExpr, _)) -> ScalarExpr.Unary(op, resolve enumExpr)
        | ScalarExpr.Unary(op, inner) -> ScalarExpr.Unary(op, resolve inner)
        // A decimal as a float or double, and a float or double as a decimal, convert as .NET 11 does, which an
        // engine's cast does not: correctly rounded, and from the exact binary value.
        | ScalarExpr.Cast(inner, t, strict) ->
            let inner' = resolve inner
            match typeOf inner', t with
            | LogicalType.Arrow(:? Apache.Arrow.Types.Decimal128Type),
              LogicalType.Arrow(:? Apache.Arrow.Types.FloatType | :? Apache.Arrow.Types.DoubleType) ->
                ScalarExpr.Function(ScalarFunction.DecimalToFloating, [ inner' ], t)
            | LogicalType.Arrow(:? Apache.Arrow.Types.FloatType | :? Apache.Arrow.Types.DoubleType),
              LogicalType.Arrow(:? Apache.Arrow.Types.Decimal128Type) ->
                // (One the type does not hold is told of by the managed engine, which looks at it on the rows that are reached alone.)
                if CompilationScope.TryCurrent |> Option.exists (fun scope -> not scope.Backend.CallsBack) then
                    ScalarExpr.Function(ScalarFunction.CheckedFloatingToDecimal, [ inner'; ScalarExprOps.unguarded ], t)
                else
                    ScalarExpr.Function(ScalarFunction.FloatingToDecimal, [ inner' ], t)
            // Text as a date, a timestamp or a time: read by the ISO 8601 forms, which a backend does as it can.
            | LogicalType.Arrow(:? Apache.Arrow.Types.StringViewType | :? Apache.Arrow.Types.StringType | :? Apache.Arrow.Types.LargeStringType),
              LogicalType.Arrow(:? Apache.Arrow.Types.Date32Type | :? Apache.Arrow.Types.Time64Type | :? Apache.Arrow.Types.TimestampType)
                when not strict ->
                ScalarExpr.Function(ScalarFunction.StrIsoTemporal, [ inner' ], t)
            | _ -> ScalarExpr.Cast(inner', t, strict)
        // .NET's product of decimals keeps the places of both operands, the engine's the larger of their scales: one
        // operand is widened to their sum (to 18, as a column of `decimal` has; never below its own), which the product
        // keeps. TPC-H's `l_extendedprice * l_discount` (two places each) is exact at 4, and holds 34 digits before the
        // point. A scale the IR does not know is taken as 18. The operand of fewer integer digits is widened (the other
        // may not fit the scale), and places come before integer digits: a product too large for them fails the query
        // (OverflowException), one rounded would be silent.
        | ScalarExpr.Function(ScalarFunction.DecimalProduct, [ left; right ], _) ->
            let left', right' = resolve left, resolve right
            let a, b = scaleOf (typeOf left') |> Option.defaultValue 18, scaleOf (typeOf right') |> Option.defaultValue 18
            let product = min (a + b) 18
            if integerDigits false digitsOf 8 left' <= integerDigits false digitsOf 8 right' then
                ScalarExpr.Binary(BinaryOp.Multiply, widened digitsOf (max a product) left', right')
            else
                ScalarExpr.Binary(BinaryOp.Multiply, left', widened digitsOf (max b product) right')
        // A list of decimals of several scales, or of lists of them: each widened to the largest (an engine casts them to
        // one type silently, a value too large for it wrapping), checked where its digits may not fit. A null and an
        // empty list have no digits to keep: they take the others' scale.
        | ScalarExpr.Function(ScalarFunction.ListOf, items, t) ->
            let items' = items |> List.map resolve
            let holdsNone = function ScalarExpr.Literal(LiteralValue.Null _ | LiteralValue.EmptyList _) -> true | _ -> false
            let held = items' |> List.map (fun item -> if holdsNone item then None else scaleWithin (typeWithin schema typeOf item))
            match List.choose id held with
            | [] ->
                // (Beside values of a scale not known here a null says none, not System.Decimal's.)
                let unsaid =
                    if List.forall holdsNone items' then items'
                    else
                        items' |> List.map (function
                            | ScalarExpr.Literal(LiteralValue.Null none) when (scaleOf none).IsSome -> ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Null)
                            | item -> item)
                ScalarExpr.Function(ScalarFunction.ListOf, unsaid, t)
            | scales ->
                let scale = List.max scales
                let widen item own =
                    match item, own with
                    | ScalarExpr.Literal(LiteralValue.Null none), _ -> ScalarExpr.Literal(LiteralValue.Null(withScale scale none))
                    | ScalarExpr.Literal(LiteralValue.EmptyList none), _ -> ScalarExpr.Literal(LiteralValue.EmptyList(withScale scale none))
                    | _, Some s when s = scale -> item
                    | _ -> widenedWithin digitsOf scale (typeWithin schema typeOf item) item
                ScalarExpr.Function(ScalarFunction.ListOf, List.map2 widen items' held, t)
        // Two lists put together whose decimals are of two scales: those of fewer places widened to the others', as above.
        | ScalarExpr.Function((ScalarFunction.ListIntersection | ScalarFunction.ListUnion | ScalarFunction.ListDifference | ScalarFunction.ListConcat) as fn, [ one; other ], t) when
            (match scaleWithin (typeWithin schema typeOf (resolve one)), scaleWithin (typeWithin schema typeOf (resolve other)) with
             | Some a, Some b -> a <> b
             | _ -> false)
            ->
            let lists = [ one; other ] |> List.map (fun list -> let list = listOfAnySize typeOf (resolve list) in list, typeWithin schema typeOf list)
            let scale = lists |> List.choose (snd >> scaleWithin) |> List.max
            ScalarExpr.Function(fn, [ for list, held in lists -> if scaleWithin held = Some scale then list else widenedWithin digitsOf scale held list ], t)
        | ScalarExpr.Function(ScalarFunction.DecimalQuotient, [ dividend; divisor ], _) ->
            let dividend' = resolve dividend
            // The null that stands for a zero divisor has the divisor's type: one of more places would widen it (and fail
            // where its integer digits do not fit them).
            let divisor' =
                match resolve divisor with
                | ScalarExpr.Conditional(zero, ScalarExpr.Literal(LiteralValue.Null _), other) when (scaleOf (typeOf other)).IsSome ->
                    ScalarExpr.Conditional(zero, ScalarExpr.Literal(LiteralValue.Null(typeOf other)), other)
                | other -> other
            ScalarExpr.Binary(BinaryOp.Divide, widened digitsOf (quotientScale digitsOf dividend') dividend', divisor')
        // A checked sum resolved before (a plan resolved again under a scalar terminal).
        | ScalarExpr.Function(ScalarFunction.AssertCount check, _, _) when check.TooMany = overflow -> expr
        // What is worked out for each item of a list reads it by a type of its own.
        | ScalarExpr.Function(fn, list :: bodies, t) when ScalarExprOps.hasElementLambda fn && (elementWithin schema typeOf fn list |> Option.exists ((<>) LogicalType.Unknown)) ->
            let item = (elementWithin schema typeOf fn list).Value
            let within = ofElement item schema
            let typeOf' = SchemaInference.inferScalarTypeKnown (ref null) within
            let digitsOf' (e: ScalarExpr) = if ScalarExprOps.readsElement e then typeOf' e else digitsOf e
            let resolveBody = resolveShared (System.Collections.Generic.Dictionary<ScalarExpr, ScalarExpr>(HashIdentity.Reference)) typeOf' digitsOf' within
            ScalarExpr.Function(fn, listOfAnySize typeOf (resolve list) :: List.map resolveBody bodies, t)
        // .NET's Average of a list of decimals is a decimal (the frontend says so where the engine's results are .NET's own): the sum
        // over the count of the items that are no null, as of a group's below.
        | ScalarExpr.Function(ScalarFunction.ListMean, [ list ], LogicalType.Arrow(:? Apache.Arrow.Types.Decimal128Type)) ->
            let list', items = listOfAnySize typeOf (resolve list), typeWithin schema typeOf list
            // (What a selector makes of the items has no type here: System.Decimal's places then, to which the sum is brought.)
            let sum = ScalarExpr.Function(ScalarFunction.ListSum, [ list' ], LogicalTypes.decimalOf 38 (scaleWithin items |> Option.defaultValue 18))
            let present = ScalarExpr.Function(ScalarFunction.ListFilter, [ list'; ScalarExpr.Unary(UnaryOp.IsNotNull, ScalarExpr.Column "") ], items)
            let count = ScalarExpr.Function(ScalarFunction.ListLen, [ present ], LogicalTypes.UInt32)
            let nullIfZero =
                ScalarExpr.Conditional(
                    ScalarExpr.Binary(BinaryOp.Eq, count, ScalarExpr.Literal(LiteralValue.UInt32 0u)),
                    ScalarExpr.Literal(LiteralValue.Null(LogicalTypes.decimalOf 38 0)),
                    ScalarExpr.Cast(count, LogicalTypes.decimalOf 38 0, false))
            ScalarExpr.Binary(BinaryOp.Divide, widened typeOf (quotientScale typeOf sum) sum, nullIfZero)
        // The functions of lists take lists of any number of items: those of a fixed size are cast to them (a cast that
        // moves nothing), and what is made of them is of any size too.
        | ScalarExpr.Function(fn, args, t) ->
            let lists = listsTakenBy fn
            let args' = args |> List.map resolve
            ScalarExpr.Function(fn, (if lists = 0 then args' else args' |> List.mapi (fun i arg -> if i < lists then listOfAnySize typeOf arg else arg)), t)
        // .NET sums and averages floats in a double, made a float at the end; the engine adds them as floats.
        | ScalarExpr.Aggregation((AggKind.Sum | AggKind.SumOrNull | AggKind.Mean) as kind, Some inner, distinct) when
            (match typeOf inner with
             | LogicalType.Arrow(:? Apache.Arrow.Types.FloatType) -> true
             | _ -> false)
            ->
            let wide = ScalarExpr.Aggregation(kind, Some(ScalarExpr.Cast(resolve inner, LogicalTypes.Float64, false)), distinct)
            ScalarExpr.Cast(wide, LogicalTypes.Float32, false)
        // .NET Average of decimals is a decimal; the engine's mean of decimals is a float. Sum / count keeps it
        // decimal (18 fractional digits, as many as the sum's integer digits leave room for), and no values divide by a
        // null count rather than by zero.
        | ScalarExpr.Aggregation(AggKind.Mean, Some inner, false) when
            (match typeOf inner with
             | LogicalType.Arrow(:? Apache.Arrow.Types.Decimal128Type) -> true
             | _ -> false)
            ->
            let inner' = resolve inner
            let count = ScalarExpr.Aggregation(AggKind.Count, Some inner', false)
            let nullIfZero =
                ScalarExpr.Conditional(
                    ScalarExpr.Binary(BinaryOp.Eq, count, ScalarExpr.Literal(LiteralValue.UInt32 0u)),
                    ScalarExpr.Literal(LiteralValue.Null(LogicalTypes.decimalOf 38 0)),
                    ScalarExpr.Cast(count, LogicalTypes.decimalOf 38 0, false))
            let sum = ScalarExpr.Aggregation(AggKind.Sum, Some inner', false)
            ScalarExpr.Binary(BinaryOp.Divide, widened digitsOf (quotientScale digitsOf inner') sum, nullIfZero)
        // .NET sums integers in checked arithmetic: Sum of int / long, and the long sum behind Average of long,
        // throw OverflowException where the engine wraps. The sum is taken exactly in a wider type and checked
        // against the range of the summed type (a strict cast without assertions: the query still fails; an
        // Average is then the engine's mean).
        // A sum of narrower integers or of booleans (a count) widened to 64 bits cannot overflow, which also leaves the
        // rewritten sum alone. Neither can a long sum whose values are all small literals, below 2^32 rows.
        | ScalarExpr.Aggregation((AggKind.Sum | AggKind.Mean) as kind, Some inner, distinct) when
            (match inner with
             | ScalarExpr.Cast(narrow, LogicalType.Arrow(:? Apache.Arrow.Types.Int64Type), _) ->
                 not (widensWithoutOverflow (typeOf narrow))
             | _ -> true)
            && not (kind = AggKind.Sum && isSmallLongLiterals inner)
            && match kind, typeOf inner with
               | AggKind.Sum, t -> (checkedSumOf t).IsSome
               | _, LogicalType.Arrow(:? Apache.Arrow.Types.Int64Type) -> true
               | _ -> false
            ->
            let inner' = resolve inner
            let summedType = typeOf inner'
            let wide, min, max = (checkedSumOf summedType).Value
            let assertions = CompilationScope.TryCurrent |> Option.forall (fun scope -> scope.Backend.SupportsAssertions)
            // One exact sum in the wider type, narrowed back to the summed type with the overflow check, over all the
            // rows or per group alike: the sum is the engine's own aggregation, which runs wherever its aggregations
            // do (a custom one may not: a streaming engine may run none), and the check reads its one value. One
            // aggregation: an engine evaluates the aggregations of a group-by apart (no common ones), so a check beside
            // the value would sum twice. CheckedNarrow raises without a callback (as for a checked conversion), so it
            // does not wait for assertions. A long operand is cast to Int64 first (its inferred type is the CLR type's,
            // which the engine's may not be: a count, a narrower integer), which also marks the sum as one of integers
            // for a backend that sums them in a native 128-bit type.
            let narrowedSum () =
                let operand =
                    match summedType with
                    | LogicalType.Arrow(:? Apache.Arrow.Types.Int64Type) ->
                        ScalarExpr.Cast(ScalarExpr.Cast(inner', LogicalTypes.Int64, false), wide, false)
                    | _ -> ScalarExpr.Cast(inner', wide, false)
                ScalarExprOps.checkedNarrow summedType ScalarExprOps.unguarded (ScalarExpr.Aggregation(AggKind.Sum, Some operand, distinct))
            match kind with
            | AggKind.Sum -> narrowedSum ()
            | _ when not assertions -> ScalarExpr.Aggregation(kind, Some inner', distinct)
            // Average of long, as .NET: the checked long sum, as a double, over the count of values (no values: null).
            | _ when not distinct ->
                let count = ScalarExpr.Aggregation(AggKind.Count, Some inner', false)
                let nullIfZero =
                    ScalarExpr.Conditional(
                        ScalarExpr.Binary(BinaryOp.Eq, count, ScalarExpr.Literal(LiteralValue.UInt32 0u)),
                        ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Float64),
                        ScalarExpr.Cast(count, LogicalTypes.Float64, false))
                ScalarExpr.Binary(BinaryOp.Divide, ScalarExpr.Cast(narrowedSum (), LogicalTypes.Float64, false), nullIfZero)
            // Average of distinct longs: the engine's mean, its exact sum checked beside it (an engine's count of
            // distinct values counts null as one).
            | _ ->
                let wideSum = ScalarExpr.Aggregation(AggKind.Sum, Some(ScalarExpr.Cast(inner', wide, false)), distinct)
                let overflowed =
                    ScalarExpr.Conditional(
                        ScalarExpr.Binary(
                            BinaryOp.Or,
                            ScalarExpr.Binary(BinaryOp.Lt, wideSum, ScalarExpr.Literal min),
                            ScalarExpr.Binary(BinaryOp.Gt, wideSum, ScalarExpr.Literal max)),
                        ScalarExpr.Literal(LiteralValue.Int64 1L),
                        ScalarExpr.Literal(LiteralValue.Int64 0L))
                let value = ScalarExpr.Aggregation(kind, Some inner', distinct)
                ScalarExpr.Function(
                    ScalarFunction.AssertCount { Min = 0L; Max = Some 0L; TooFew = overflow; TooMany = overflow },
                    [ overflowed; value; ScalarExprOps.unguarded ],
                    typeOf value)
        // The least / greatest of names is the name of the least / greatest value (an engine's min_by / max_by: a
        // function over the rows that gives one value, which an aggregation context keeps as one).
        | ScalarExpr.Aggregation((AggKind.Min | AggKind.Max) as kind, Some(ScalarExpr.EnumConvert(EnumConversion.Ordered, inner, mapping)), distinct) ->
            let inner' = resolve inner
            let innerType = typeOf inner'
            match layoutOf innerType with
            | Layout.Names ->
                let by = if kind = AggKind.Min then ScalarFunction.MinBy else ScalarFunction.MaxBy
                ScalarExpr.Function(by, [ inner'; valueOfNames mapping innerType inner' ], innerType)
            | _ -> ScalarExpr.Aggregation(kind, Some inner', distinct)
        | ScalarExpr.Aggregation(kind, inner, distinct) -> ScalarExpr.Aggregation(kind, inner |> Option.map resolve, distinct)
        | ScalarExpr.Window(inner, partitionBy, orderBy, frame) ->
            ScalarExpr.Window(
                resolve inner,
                partitionBy |> List.map resolve,
                orderBy |> List.map (fun o -> { o with Expr = resolve o.Expr }),
                frame
            )
        | ScalarExpr.SortBy(inner, orderBy) ->
            ScalarExpr.SortBy(resolve inner, orderBy |> List.map (fun o -> { o with Expr = resolve o.Expr }))
        | ScalarExpr.Slice(target, offset, length) -> ScalarExpr.Slice(resolve target, offset, length)
        | ScalarExpr.Subquery(scope, plan, kind) ->
            let kind' =
                match kind with
                | SubqueryKind.In(target, nullsEqual) -> SubqueryKind.In(resolve target, nullsEqual)
                | other -> other
            ScalarExpr.Subquery(scope, resolvePlan plan, kind')
        | ScalarExpr.OuterColumn _ -> expr
        | ScalarExpr.Alias(inner, alias) -> ScalarExpr.Alias(resolve inner, alias)
        | ScalarExpr.Udf(name, args, t, invoker) -> ScalarExpr.Udf(name, args |> List.map resolve, t, invoker)

    /// Resolves `expr`, whose value is stored into a column of `columnType` (an assignment), against `schema`: an
    /// enum constant takes the column's representation, its category for an Enum column, else its value.
    and resolveAssignment (schema: LogicalSchema) (columnType: LogicalType) (expr: ScalarExpr) : ScalarExpr =
        match expr with
        | EnumLiteral(literal, mapping) ->
            match layoutOf columnType with
            | Layout.Categories -> enumOfValue mapping literal
            | Layout.Names -> nameOfValue mapping literal
            | Layout.Values -> literal
        | _ -> resolveScalar schema expr

    /// Resolves the EnumConvert nodes of every expression in `plan`, each against the schema of the rows it reads.
    and resolvePlan (plan: LogicalPlan) : LogicalPlan = LogicalPlanOps.sharedOnce resolveInPlan plan

    and private resolveInPlan (resolvePlan: LogicalPlan -> LogicalPlan) (plan: LogicalPlan) : LogicalPlan =
        let plan' = LogicalPlanOps.mapInputs resolvePlan plan
        let schemaOf = SchemaInference.inferPlanSchema
        let over (input: LogicalPlan) = resolveOver (schemaOf input) (lazy (SchemaInference.inferPlanDigits input))

        match plan' with
        | LogicalPlan.Join(left, right, leftOn, rightOn, how, suffix, coalesce, nullsEqual, joinOrdered) ->
            LogicalPlan.Join(
                left,
                right,
                leftOn |> List.map (over left),
                rightOn |> List.map (over right),
                how,
                suffix,
                coalesce,
                nullsEqual
            , joinOrdered)
        | LogicalPlan.JoinAsOf(left, right, spec) ->
            LogicalPlan.JoinAsOf(
                left,
                right,
                { spec with
                    LeftOn = over left spec.LeftOn
                    RightOn = over right spec.RightOn
                    LeftBy = spec.LeftBy |> List.map (over left)
                    RightBy = spec.RightBy |> List.map (over right)
                }
            )
        | _ ->
            let merged (schemaOf: LogicalPlan -> LogicalSchema) =
                match LogicalPlanOps.getInputs plan' with
                | [] -> LogicalSchema.Empty
                | first :: rest -> rest |> List.fold (fun (acc: LogicalSchema) p -> acc.Merge(schemaOf p)) (schemaOf first)
            LogicalPlanOps.mapExpressions (resolveOver (merged schemaOf) (lazy (merged SchemaInference.inferPlanDigits))) plan'
