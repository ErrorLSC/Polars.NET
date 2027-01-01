namespace Kaminari.Samidare.IR

open System
open Kaminari.Samidare

/// The plan schemas inferred during one compilation, by node. Plans are immutable, so a node's schema never
/// changes; without the cache, every builder step and pass that asks a node for its schema re-infers the whole
/// subtree below it, which is quadratic in the depth of a deep plan (a join of many tables). The outermost
/// compilation opens the scope and nested ones share it; outside a scope schemas are inferred uncached.
/// A plain dictionary rather than a weak table: compilation creates many short-lived nodes, and a weak table's
/// per-entry GC handle and lock cost more than the inference they save.
[<Sealed; AllowNullLiteral>]
type internal PlanSchemaCache private () =
    [<ThreadStatic; DefaultValue>]
    static val mutable private current: System.Collections.Generic.Dictionary<LogicalPlan, LogicalSchema>

    /// The schemas whose totals keep the digits of the values they add (SchemaInference.inferPlanDigits).
    [<ThreadStatic; DefaultValue>]
    static val mutable private digits: System.Collections.Generic.Dictionary<LogicalPlan, LogicalSchema>

    static member Current = PlanSchemaCache.current

    static member Digits = PlanSchemaCache.digits

    /// Opens the cache for the current thread unless a compilation already did; disposing the outermost
    /// scope drops it.
    static member Enter() : IDisposable =
        if isNull PlanSchemaCache.current then
            PlanSchemaCache.current <- System.Collections.Generic.Dictionary<LogicalPlan, LogicalSchema>(HashIdentity.Reference)
            PlanSchemaCache.digits <- System.Collections.Generic.Dictionary<LogicalPlan, LogicalSchema>(HashIdentity.Reference)
            { new IDisposable with
                member _.Dispose() =
                    PlanSchemaCache.current <- null
                    PlanSchemaCache.digits <- null }
        else
            { new IDisposable with
                member _.Dispose() = () }

/// In-memory schema and data type inference for LogicalPlan and ScalarExpr
module internal SchemaInference =

    // =========================================================================
    // 1. Scalar Type Inference
    // =========================================================================

    /// An integer literal's value.
    let private (|IntegerLiteral|_|) (value: LiteralValue) : int64 option =
        match value with
        | LiteralValue.Int8 v -> Some(int64 v)
        | LiteralValue.Int16 v -> Some(int64 v)
        | LiteralValue.Int32 v -> Some(int64 v)
        | LiteralValue.Int64 v -> Some v
        | _ -> None

    /// The bits of an integer type and whether it is signed.
    [<return: Struct>]
    let private (|IntegerType|_|) (t: Apache.Arrow.Types.IArrowType) : struct (int * bool) voption =
        match t with
        | :? Apache.Arrow.Types.Int8Type -> ValueSome(struct (8, true))
        | :? Apache.Arrow.Types.Int16Type -> ValueSome(struct (16, true))
        | :? Apache.Arrow.Types.Int32Type -> ValueSome(struct (32, true))
        | :? Apache.Arrow.Types.Int64Type -> ValueSome(struct (64, true))
        | :? Apache.Arrow.Types.UInt8Type -> ValueSome(struct (8, false))
        | :? Apache.Arrow.Types.UInt16Type -> ValueSome(struct (16, false))
        | :? Apache.Arrow.Types.UInt32Type -> ValueSome(struct (32, false))
        | :? Apache.Arrow.Types.UInt64Type -> ValueSome(struct (64, false))
        | _ -> ValueNone

    /// The right side's key columns a join does not output, as each equals a left one. `Default` merges the keys of an inner
    /// and a left join and keeps both sides' of a full one; keys that are not all columns are never merged (a computed key is
    /// no column of the result).
    let coalescedRightKeys (how: JoinKind) (coalesce: JoinKeyCoalescing) (leftOn: ScalarExpr list) (rightOn: ScalarExpr list) : Set<string> =
        let merges =
            match coalesce, how with
            | JoinKeyCoalescing.KeepBoth, _
            | _, (JoinKind.Cross | JoinKind.Semi | JoinKind.Anti)
            | JoinKeyCoalescing.Default, JoinKind.Full -> false
            | _ -> true
        if merges && leftOn @ rightOn |> List.forall _.IsColumn then
            rightOn |> List.choose (function ScalarExpr.Column name -> Some name | _ -> None) |> Set.ofList
        else
            Set.empty

    /// The type of values that come from either of two expressions of these types (a union's sides, a conditional's
    /// branches): as the engine's supertype, integers of two types take the narrowest that holds both (UInt64 with a
    /// signed one: none does), decimals of two scales the larger scale, also as the elements of lists and the fields of
    /// structs, nulls alone the other's; else the first. A scale the IR reports must never be below one a value has: a product or quotient widened
    /// to it would drop the places the value has beyond it (EnumResolution).
    let rec wider (a: LogicalType) (b: LogicalType) : LogicalType =
        match a, b with
        | LogicalType.Unknown, _ -> b
        | LogicalType.Arrow x, LogicalType.Arrow y -> LogicalType.Arrow(widerArrow x y)
        | LogicalType.ListOf x, LogicalType.ListOf y -> LogicalType.ListOf(wider x y)
        | LogicalType.ListOf x, LogicalType.Arrow(:? Apache.Arrow.Types.ListType as y) -> LogicalType.ListOf(wider x (LogicalType.Arrow y.ValueDataType))
        | LogicalType.ListOf x, LogicalType.Arrow(:? Apache.Arrow.Types.FixedSizeListType as y) -> LogicalType.ListOf(wider x (LogicalType.Arrow y.ValueDataType))
        | LogicalType.Arrow(:? Apache.Arrow.Types.FixedSizeListType as x), LogicalType.ListOf y -> LogicalType.ListOf(wider (LogicalType.Arrow x.ValueDataType) y)
        | LogicalType.StructOf xs, LogicalType.StructOf ys when List.map fst xs = List.map fst ys ->
            LogicalType.StructOf(List.map2 (fun (name, x) (_, y) -> name, wider x y) xs ys)
        | LogicalType.StructOf xs, LogicalType.Arrow(:? Apache.Arrow.Types.StructType as y) when
            List.map fst xs = [ for f in y.Fields -> f.Name ]
            ->
            LogicalType.StructOf(List.map2 (fun (name, x) (f: Apache.Arrow.Field) -> name, wider x (LogicalType.Arrow f.DataType)) xs (List.ofSeq y.Fields))
        | _ -> a

    and private widerArrow (a: Apache.Arrow.Types.IArrowType) (b: Apache.Arrow.Types.IArrowType) : Apache.Arrow.Types.IArrowType =
        match a, b with
        | :? Apache.Arrow.Types.NullType, _ -> b
        | IntegerType(struct (x, xSigned)), IntegerType(struct (y, ySigned)) ->
            if xSigned = ySigned then (if y > x then b else a)
            // The signed one where it is the wider, else the signed one twice as wide as the other.
            elif xSigned && x > y then a
            elif ySigned && y > x then b
            else
                match (if xSigned then y else x) with
                | 8 -> Apache.Arrow.Types.Int16Type.Default
                | 16 -> Apache.Arrow.Types.Int32Type.Default
                | 32 -> Apache.Arrow.Types.Int64Type.Default
                | _ -> a
        | (:? Apache.Arrow.Types.Decimal128Type as x), (:? Apache.Arrow.Types.Decimal128Type as y) when
            x.Scale <> y.Scale || x.Precision <> y.Precision
            ->
            let scale = max x.Scale y.Scale
            Apache.Arrow.Types.Decimal128Type(min 38 (max (x.Precision - x.Scale) (y.Precision - y.Scale) + scale), scale)
        | (:? Apache.Arrow.Types.ListType as x), (:? Apache.Arrow.Types.ListType as y) ->
            let element = widerArrow x.ValueDataType y.ValueDataType
            if obj.ReferenceEquals(element, x.ValueDataType) then a
            else Apache.Arrow.Types.ListType(Apache.Arrow.Field(x.ValueField.Name, element, x.ValueField.IsNullable))
        | (:? Apache.Arrow.Types.LargeListType as x), (:? Apache.Arrow.Types.LargeListType as y) ->
            let element = widerArrow x.ValueDataType y.ValueDataType
            if obj.ReferenceEquals(element, x.ValueDataType) then a
            else Apache.Arrow.Types.LargeListType(Apache.Arrow.Field(x.ValueField.Name, element, x.ValueField.IsNullable))
        // Lists of one fixed size keep it; of two sizes, or beside lists of any, they are lists of any.
        | (:? Apache.Arrow.Types.FixedSizeListType as x), (:? Apache.Arrow.Types.FixedSizeListType as y) when x.ListSize = y.ListSize ->
            let element = widerArrow x.ValueDataType y.ValueDataType
            if obj.ReferenceEquals(element, x.ValueDataType) then a
            else Apache.Arrow.Types.FixedSizeListType(Apache.Arrow.Field(x.ValueField.Name, element, x.ValueField.IsNullable), x.ListSize)
        | (:? Apache.Arrow.Types.FixedSizeListType | :? Apache.Arrow.Types.ListType | :? Apache.Arrow.Types.LargeListType),
          (:? Apache.Arrow.Types.FixedSizeListType | :? Apache.Arrow.Types.ListType | :? Apache.Arrow.Types.LargeListType) when
            (a :? Apache.Arrow.Types.FixedSizeListType || b :? Apache.Arrow.Types.FixedSizeListType)
            ->
            let itemOf (t: Apache.Arrow.Types.IArrowType) = (t :?> Apache.Arrow.Types.NestedType).Fields.[0]
            let element = Apache.Arrow.Field((itemOf a).Name, widerArrow (itemOf a).DataType (itemOf b).DataType, true)
            if a :? Apache.Arrow.Types.LargeListType then Apache.Arrow.Types.LargeListType element else Apache.Arrow.Types.ListType element
        | (:? Apache.Arrow.Types.StructType as x), (:? Apache.Arrow.Types.StructType as y) when
            x.Fields.Count = y.Fields.Count && Seq.forall2 (fun (f: Apache.Arrow.Field) (g: Apache.Arrow.Field) -> f.Name = g.Name) x.Fields y.Fields
            ->
            let fields = [ for f, g in Seq.zip x.Fields y.Fields -> f, widerArrow f.DataType g.DataType ]
            if fields |> List.forall (fun (f, t) -> obj.ReferenceEquals(f.DataType, t)) then a
            else Apache.Arrow.Types.StructType([ for f, t in fields -> Apache.Arrow.Field(f.Name, t, f.IsNullable) ])
        | _ -> a

    /// The type of the one column two keys of a full join are merged into: of a decimal and an integer decimals of 38 digits,
    /// as they are compared; else the wider.
    let mergedKeyType (a: LogicalType) (b: LogicalType) : LogicalType =
        match a, b with
        | LogicalType.Arrow(:? Apache.Arrow.Types.Decimal128Type as d), LogicalType.Arrow(IntegerType _)
        | LogicalType.Arrow(IntegerType _), LogicalType.Arrow(:? Apache.Arrow.Types.Decimal128Type as d) -> LogicalType.Arrow(Apache.Arrow.Types.Decimal128Type(38, d.Scale))
        | _ -> wider a b

    /// The type of a number rounded (not cut) to `digits` places. It keeps its type, a decimal its scale too; where a decimal loses
    /// places, rounding may carry into one more digit (9.999 to 10.000).
    let roundedType (digits: int64) (t: LogicalType) : LogicalType =
        match t with
        | LogicalType.Arrow(:? Apache.Arrow.Types.Decimal128Type as d) when digits < int64 d.Scale -> LogicalTypes.decimalOf (min 38 (d.Precision + 1)) d.Scale
        | _ -> t

    let private isInteger (t: LogicalType) =
        match t with
        | LogicalType.Arrow(IntegerType _) -> true
        | _ -> false

    let private narrowIntegers =
        System.Collections.Frozen.FrozenSet.ToFrozenSet [ LogicalTypes.Int8; LogicalTypes.Int16; LogicalTypes.UInt8; LogicalTypes.UInt16 ]

    let rec inferScalarType (schema: LogicalSchema) (expr: ScalarExpr) : LogicalType = inferShared false (ref null) schema expr

    /// The type of `expr` over `schema`, for a caller asking about many subtrees of one tree over `schema`: `known`
    /// (from `typesOfShared`) keeps what was found for the next question.
    and inferScalarTypeKnown (known: System.Collections.Generic.Dictionary<ScalarExpr, LogicalType> ref) (schema: LogicalSchema) (expr: ScalarExpr) : LogicalType =
        inferShared false known schema expr

    /// As inferScalarTypeKnown, but a total of decimals has the digits of the values it adds: an estimate of how large its
    /// values are, where its type (38 digits, which it may need) says nothing. `schema` is of inferPlanDigits.
    and inferDigitsKnown (known: System.Collections.Generic.Dictionary<ScalarExpr, LogicalType> ref) (schema: LogicalSchema) (expr: ScalarExpr) : LogicalType =
        inferShared true known schema expr

    /// inferScalarType, the types of arithmetic (which reads both operands) found once per node object in `arithmetic`
    /// (made when one is met): a value read twice at each of k levels is one object, but 2^k paths.
    and private inferShared
        (digits: bool)
        (arithmetic: System.Collections.Generic.Dictionary<ScalarExpr, LogicalType> ref)
        (schema: LogicalSchema)
        (expr: ScalarExpr)
        : LogicalType =
        // Integers of 8 and 16 bits are added as Int64, booleans counted; a total of decimals may have any number of digits
        // before the point.
        let totalOf (values: LogicalType) =
            match values with
            | t when narrowIntegers.Contains t -> LogicalTypes.Int64
            | t when t = LogicalTypes.Boolean -> LogicalTypes.UInt32
            | LogicalType.Arrow(:? Apache.Arrow.Types.Decimal128Type as d) when not digits -> LogicalTypes.decimalOf 38 d.Scale
            | t -> t
        let inferScalarType (other: LogicalSchema) (e: ScalarExpr) =
            inferShared digits (if obj.ReferenceEquals(other, schema) then arithmetic else ref null) other e
        let inferPlanSchema = inferPlan digits
        match expr with
        | ScalarExpr.Column name ->
            match schema.TryFindField name with
            | Some field -> field.DataType
            | None -> LogicalType.Unknown

        | ScalarExpr.Literal litVal -> litVal.DataType

        | ScalarExpr.Cast(_, targetType, _) -> targetType

        | ScalarExpr.Unary(op, inner) ->
            match op with
            | UnaryOp.Not
            | UnaryOp.IsNull
            | UnaryOp.IsNotNull
            | UnaryOp.IsNan -> LogicalTypes.Boolean
            | UnaryOp.Negate
            | UnaryOp.Abs -> inferScalarType schema inner

        | ScalarExpr.Binary(op, left, right) ->
            match op with
            | BinaryOp.Eq
            | BinaryOp.NotEq
            | BinaryOp.EqMissing
            | BinaryOp.NotEqMissing
            | BinaryOp.Lt
            | BinaryOp.LtEq
            | BinaryOp.Gt
            | BinaryOp.GtEq
            | BinaryOp.And
            | BinaryOp.Or
            | BinaryOp.Contains
            | BinaryOp.StartsWith
            | BinaryOp.EndsWith
            | BinaryOp.Like
            | BinaryOp.RegexMatch -> LogicalTypes.Boolean

            // Of integers their bits, of booleans a boolean.
            | BinaryOp.Xor ->
                match inferScalarType schema left with
                | LogicalType.Arrow(:? Apache.Arrow.Types.IntegerType) as integer -> integer
                | _ -> LogicalTypes.Boolean

            | BinaryOp.StringConcat -> LogicalTypes.String

            | BinaryOp.Add
            | BinaryOp.Subtract
            | BinaryOp.Multiply
            | BinaryOp.Divide
            | BinaryOp.Modulo
            | BinaryOp.TruncatedDivide
            | BinaryOp.FloorDivide
            | BinaryOp.Power
            | BinaryOp.BitAnd
            | BinaryOp.BitOr ->
                if isNull arithmetic.Value then
                    arithmetic.Value <- System.Collections.Generic.Dictionary<ScalarExpr, LogicalType>(HashIdentity.Reference)
                match arithmetic.Value.TryGetValue expr with
                | true, known -> known
                | _ ->
                    let leftType = inferScalarType schema left
                    let rightType = inferScalarType schema right
                    let scaleOf t =
                        match t with
                        | LogicalType.Arrow(:? Apache.Arrow.Types.Decimal128Type as d) -> ValueSome d.Scale
                        | _ -> ValueNone
                    let t =
                        if leftType = LogicalTypes.Float64 || rightType = LogicalTypes.Float64 then
                            LogicalTypes.Float64
                        elif leftType = LogicalTypes.Float32 || rightType = LogicalTypes.Float32 then
                            LogicalTypes.Float32
                        // The engine's arithmetic of decimals (and of a decimal with an integer) keeps the larger scale, at
                        // the largest precision.
                        elif
                            (match op with
                             | BinaryOp.Add | BinaryOp.Subtract | BinaryOp.Multiply | BinaryOp.Divide | BinaryOp.Modulo
                             | BinaryOp.TruncatedDivide | BinaryOp.FloorDivide -> true
                             | _ -> false)
                            && ((scaleOf leftType).IsSome || (scaleOf rightType).IsSome)
                        then
                            match scaleOf leftType, scaleOf rightType with
                            | ValueSome a, ValueSome b -> LogicalTypes.decimalOf 38 (max a b)
                            | ValueSome a, _ | _, ValueSome a -> LogicalTypes.decimalOf 38 a
                            | ValueNone, ValueNone -> leftType
                        elif leftType = LogicalTypes.Int64 || rightType = LogicalTypes.Int64 then
                            LogicalTypes.Int64
                        // A count (UInt32) beside an Int32: a type that holds both.
                        elif isInteger leftType && isInteger rightType then
                            wider leftType rightType
                        elif leftType = LogicalTypes.Int32 || rightType = LogicalTypes.Int32 then
                            LogicalTypes.Int32
                        elif leftType <> LogicalType.Unknown then
                            leftType
                        else
                            rightType
                    arithmetic.Value.[expr] <- t
                    t

        | ScalarExpr.Function(fn, args, returnType) ->
            if returnType <> LogicalType.Unknown then
                returnType
            else
                match fn with
                | ScalarFunction.BitLeftShift
                | ScalarFunction.BitRightShift
                // A group's distinct values (Distinct in a group chain) are of the values' type: a sum over them is
                // checked as any other.
                | ScalarFunction.Unique
                // The rows in another order, some of them, or one of them.
                | ScalarFunction.ReverseRows
                | ScalarFunction.ShuffleRows
                | ScalarFunction.Shift
                | ScalarFunction.ShiftNonNull
                | ScalarFunction.ForwardFill
                | ScalarFunction.MinBy
                | ScalarFunction.MaxBy
                | ScalarFunction.Filter
                // A number made positive or cut keeps its type: a decimal stays a decimal (its Average too).
                | ScalarFunction.Abs
                | ScalarFunction.Round RoundMode.ToZero
                | ScalarFunction.Truncate ->
                    match args with
                    | left :: _ -> inferScalarType schema left
                    | [] -> LogicalType.Unknown
                | ScalarFunction.Round _
                | ScalarFunction.Floor
                | ScalarFunction.Ceil ->
                    match args with
                    | [ value; ScalarExpr.Literal(IntegerLiteral digits) ] -> roundedType digits (inferScalarType schema value)
                    | value :: _ -> roundedType 0L (inferScalarType schema value)
                    | [] -> LogicalType.Unknown
                // The sum, least or greatest element of a list of decimals is a decimal of their scale (an Average of
                // such values is then a decimal's).
                | ScalarFunction.ListSum
                | ScalarFunction.ListMode _
                | ScalarFunction.ListMin
                | ScalarFunction.ListMax ->
                    let element =
                        match args with
                        | list :: _ -> LogicalTypes.tryItem (inferScalarType schema list) |> Option.defaultValue LogicalType.Unknown
                        | [] -> LogicalType.Unknown
                    match element with
                    | LogicalType.Arrow(:? Apache.Arrow.Types.Decimal128Type as d) -> LogicalTypes.decimalOf 38 d.Scale
                    | _ -> LogicalType.Unknown
                // An object of columns: its fields keep their types, an Enum above all.
                | ScalarFunction.AsStruct ->
                    let fieldOf (field: ScalarExpr) =
                        match field with
                        | ScalarExpr.Alias(_, name) | ScalarExpr.Column name -> Some(name, inferScalarType schema field)
                        | _ -> None
                    let fields = args |> List.map fieldOf
                    if fields |> List.forall Option.isSome then LogicalType.StructOf(fields |> List.map Option.get) else LogicalType.Unknown
                // The first of the arguments that is not null, as a Coalesce of them.
                | ScalarFunction.FillNull -> inferScalarType schema (ScalarExpr.Coalesce args)
                // One of the three, as a Coalesce of them.
                | ScalarFunction.Clamp -> inferScalarType schema (ScalarExpr.Coalesce args)
                // One of the two, as a Conditional of them.
                | ScalarFunction.Extremum _ ->
                    match args with
                    | [ a; b ] -> inferScalarType schema (ScalarExpr.Conditional(ScalarExprOps.unguarded, a, b))
                    | _ -> LogicalType.Unknown
                // A least or greatest value so far, and an aggregate over a frame of rows, are the value's.
                | ScalarFunction.CumMin
                | ScalarFunction.CumMax
                | ScalarFunction.RollingWindow _ ->
                    match args with
                    | value :: _ -> inferScalarType schema value
                    | [] -> LogicalType.Unknown
                // A running total has the type of a total.
                | ScalarFunction.CumSum ->
                    match args with
                    | value :: _ -> totalOf (inferScalarType schema value)
                    | [] -> LogicalType.Unknown
                // A running product: every integer but UInt64 is multiplied as Int64.
                | ScalarFunction.CumProd ->
                    match args with
                    | value :: _ ->
                        match inferScalarType schema value with
                        | t when narrowIntegers.Contains t || t = LogicalTypes.Int32 || t = LogicalTypes.UInt32 -> LogicalTypes.Int64
                        | t -> t
                    | [] -> LogicalType.Unknown
                | ScalarFunction.Rank(RankMethod.Average, _) -> LogicalTypes.Float64
                | ScalarFunction.Rank _
                | ScalarFunction.CumCount
                | ScalarFunction.ListLen
                | ScalarFunction.MapLen -> LogicalTypes.UInt32
                | ScalarFunction.ListContains _
                | ScalarFunction.MapContainsKey
                | ScalarFunction.IsIn _ -> LogicalTypes.Boolean
                | ScalarFunction.ListJoin _
                | ScalarFunction.FormatString
                | ScalarFunction.ConcatString -> LogicalTypes.String
                | ScalarFunction.ListPosition
                | ScalarFunction.FloatOrderKey -> LogicalTypes.Int64
                | ScalarFunction.GuidOrderKey
                | ScalarFunction.GuidOfUuid -> LogicalTypes.Binary
                | ScalarFunction.UuidOfGuid
                | ScalarFunction.RandomUuid _
                | ScalarFunction.AscendingUuid _ -> LogicalTypes.Uuid
                | ScalarFunction.UuidVersion -> LogicalTypes.UInt32
                | ScalarFunction.UuidTime -> LogicalTypes.DatetimeUtc
                | ScalarFunction.RandomNumber _ -> LogicalTypes.Float64
                | ScalarFunction.GuidText _ -> LogicalTypes.String
                | ScalarFunction.Digest _ | ScalarFunction.HexDecode | ScalarFunction.Base64Decode | ScalarFunction.BinaryDecode -> LogicalTypes.Binary
                | ScalarFunction.HexEncode | ScalarFunction.Base64Encode -> LogicalTypes.String
                | ScalarFunction.BinaryEncode | ScalarFunction.NumberInBase | ScalarFunction.BarText -> LogicalTypes.String
                | ScalarFunction.UrlEncode | ScalarFunction.UrlDecode | ScalarFunction.ByteSizeText -> LogicalTypes.String
                | ScalarFunction.ParsedByteSize | ScalarFunction.NumberOfBytes _ -> LogicalTypes.UInt64
                | ScalarFunction.EditDistance
                | ScalarFunction.TextSimilarity(TextMeasure.DamerauLevenshtein | TextMeasure.Mismatches) -> LogicalTypes.Int64
                | ScalarFunction.TextSimilarity _ -> LogicalTypes.Float64
                | ScalarFunction.JsonRead(JsonReading.Length, _) -> LogicalTypes.Int64
                | ScalarFunction.JsonRead(JsonReading.Exists, _) | ScalarFunction.JsonValid | ScalarFunction.JsonChanged JsonChange.Contains -> LogicalTypes.Boolean
                | ScalarFunction.JsonRead(JsonReading.Names, _) | ScalarFunction.JsonReadAll _ -> LogicalType.ListOf LogicalTypes.String
                | ScalarFunction.JsonRead _ | ScalarFunction.JsonMade _ | ScalarFunction.JsonChanged _ -> LogicalTypes.String
                | ScalarFunction.JsonEntries _ ->
                    let text, number = LogicalTypes.String, LogicalTypes.UInt64
                    LogicalType.ListOf(LogicalType.StructOf [ "key", text; "value", text; "type", text; "atom", text; "id", number; "parent", number; "fullkey", text; "path", text ])
                | ScalarFunction.HashValues -> LogicalTypes.UInt64
                | ScalarFunction.IntegerHex _ -> LogicalTypes.String
                | ScalarFunction.FixedText _ | ScalarFunction.FloatScientific _ | ScalarFunction.PercentText _ | ScalarFunction.CustomNumberText _ | ScalarFunction.FormattedText _ -> LogicalTypes.String
                | ScalarFunction.CharCode | ScalarFunction.CompareOrdinal | ScalarFunction.CompareOrdinalIgnoreCase -> LogicalTypes.Int32
                | ScalarFunction.FoldOrdinal
                | ScalarFunction.Normalize _ -> LogicalTypes.String
                | ScalarFunction.IsNormalized _ -> LogicalTypes.Boolean
                | ScalarFunction.StripAccents | ScalarFunction.Overlay | ScalarFunction.GraphemeSlice | ScalarFunction.PathPart _ | ScalarFunction.PathJoin -> LogicalTypes.String
                | ScalarFunction.GraphemeCount -> LogicalTypes.Int64
                | ScalarFunction.PathNames _ -> LogicalType.ListOf LogicalTypes.String
                | ScalarFunction.CharOfCode -> LogicalTypes.String
                | ScalarFunction.SignBit -> LogicalTypes.Boolean
                | ScalarFunction.Log10 | ScalarFunction.Log2 | ScalarFunction.Asinh | ScalarFunction.Acosh | ScalarFunction.Atanh
                | ScalarFunction.IEEERemainder | ScalarFunction.ScaleB | ScalarFunction.FusedMultiplyAdd -> LogicalTypes.Float64
                | ScalarFunction.ILogB -> LogicalTypes.Int32
                | ScalarFunction.Gamma | ScalarFunction.LogGamma | ScalarFunction.EvenFromZero | ScalarFunction.FloorRemainder | ScalarFunction.NextAfter ->
                    match args with
                    | first :: _ -> inferScalarType schema first
                    | [] -> LogicalType.Unknown
                | ScalarFunction.GreatestCommonDivisor | ScalarFunction.LeastCommonMultiple -> LogicalTypes.Int64
                | ScalarFunction.Factorial | ScalarFunction.Combinations -> LogicalTypes.decimalOf 38 0
                | ScalarFunction.EquiWidthBins _ ->
                    match args with
                    | first :: _ -> LogicalType.ListOf(inferScalarType schema first)
                    | [] -> LogicalType.Unknown
                | ScalarFunction.AssertCount _ ->
                    match args with
                    | _ :: value :: _ -> inferScalarType schema value
                    | _ -> LogicalType.Unknown
                | ScalarFunction.VectorDistance _ ->
                    match args with
                    | first :: _ -> LogicalTypes.tryItem (inferScalarType schema first) |> Option.defaultValue LogicalType.Unknown
                    | [] -> LogicalType.Unknown
                // A struct field and a list element take their declared type (an Enum nested in a column).
                | ScalarFunction.StructFieldByName ->
                    match args with
                    | [ parent; ScalarExpr.Literal(LiteralValue.String name) ] ->
                        match inferScalarType schema parent with
                        | LogicalType.StructOf fields ->
                            fields |> List.tryFind (fst >> (=) name) |> Option.map snd |> Option.defaultValue LogicalType.Unknown
                        | LogicalType.Arrow(:? Apache.Arrow.Types.StructType as structs) ->
                            structs.Fields |> Seq.tryFind (fun f -> f.Name = name) |> Option.map (fun f -> LogicalType.Arrow f.DataType) |> Option.defaultValue LogicalType.Unknown
                        | _ -> LogicalType.Unknown
                    | _ -> LogicalType.Unknown
                | ScalarFunction.ListElements ->
                    match args with
                    | [ lists ] -> LogicalTypes.tryItem (inferScalarType schema lists) |> Option.defaultValue LogicalType.Unknown
                    | _ -> LogicalType.Unknown
                | ScalarFunction.ListGet ->
                    match args with
                    | list :: _ -> LogicalTypes.tryItem (inferScalarType schema list) |> Option.defaultValue LogicalType.Unknown
                    | [] -> LogicalType.Unknown
                // A map's value, keys and values take its declared types.
                | ScalarFunction.MapGet
                | ScalarFunction.MapKeys
                | ScalarFunction.MapValues ->
                    match args with
                    | map :: _ ->
                        match inferScalarType schema map with
                        | LogicalType.Arrow(:? Apache.Arrow.Types.MapType as m) ->
                            match fn with
                            | ScalarFunction.MapGet -> LogicalType.Arrow m.ValueField.DataType
                            | ScalarFunction.MapKeys -> LogicalType.ListOf(LogicalType.Arrow m.KeyField.DataType)
                            | _ -> LogicalType.ListOf(LogicalType.Arrow m.ValueField.DataType)
                        | _ -> LogicalType.Unknown
                    | [] -> LogicalType.Unknown
                | _ -> returnType

        | ScalarExpr.Aggregation(kind, innerOpt, _) ->
            match kind with
            | AggKind.Count
            | AggKind.Len -> LogicalTypes.UInt32
            | AggKind.Mean -> LogicalTypes.Float64
            | AggKind.Median -> LogicalTypes.Float64
            | AggKind.Std _
            | AggKind.Var _
            | AggKind.Regression _
            | AggKind.Numbers _
            | AggKind.MedianDeviation
            | AggKind.Counts CountMeasure.Entropy -> LogicalTypes.Float64
            | AggKind.Sum
            | AggKind.SumOrNull ->
                match innerOpt with
                | Some inner -> totalOf (inferScalarType schema inner)
                | None -> LogicalType.Unknown
            | AggKind.Min
            | AggKind.Max
            | AggKind.MinNanLargest
            | AggKind.MaxNanLargest
            | AggKind.First
            | AggKind.Last
            | AggKind.FirstNonNull
            | AggKind.LastNonNull
            | AggKind.Mode _
            | AggKind.BitAnd
            | AggKind.BitOr
            | AggKind.BitXor
            | AggKind.Quantile _ ->
                match innerOpt with
                | Some inner -> inferScalarType schema inner
                | None -> LogicalType.Unknown
            | AggKind.List ->
                match innerOpt with
                | Some inner -> LogicalType.ListOf(inferScalarType schema inner)
                | None -> LogicalType.Unknown
            | AggKind.Counts(CountMeasure.MostFrequent _) ->
                match innerOpt |> Option.map (inferScalarType schema >> LogicalType.ListOf) with
                | Some list -> LogicalTypes.tryArrow list |> Option.map LogicalType.Arrow |> Option.defaultValue list
                | None -> LogicalType.Unknown
            | AggKind.Counts CountMeasure.Histogram ->
                match innerOpt |> Option.bind (inferScalarType schema >> LogicalTypes.tryArrow) with
                | Some key -> LogicalType.Arrow(Apache.Arrow.Types.MapType(Apache.Arrow.Field("key", key, false), Apache.Arrow.Field("value", Apache.Arrow.Types.UInt64Type.Default, true)))
                | None -> LogicalType.Unknown

        | ScalarExpr.Window(inner, _, _, _)
        | ScalarExpr.SortBy(inner, _) -> inferScalarType schema inner

        // The null of one branch has the type of the other.
        | ScalarExpr.Conditional(_, (ScalarExpr.Literal(LiteralValue.Null _) as none), other) ->
            match inferScalarType schema other with
            | LogicalType.Unknown -> inferScalarType schema none
            | known -> known
        // An integer literal beside a value of an integer type it fits takes that type, as the engine's literals do
        // (`g == null ? 0 : count` is the count's u32).
        | ScalarExpr.Conditional(_, ifTrue, ifFalse) ->
            // Each branch is inferred once: conditionals nest by the dozen (a CASE is a chain of them).
            let a = inferScalarType schema ifTrue
            let b = inferScalarType schema ifFalse
            let fits (value: int64) (t: LogicalType) =
                (t = LogicalTypes.Int64) || (t = LogicalTypes.Int32 && value >= int64 Int32.MinValue && value <= int64 Int32.MaxValue)
                || (t = LogicalTypes.UInt64 && value >= 0L) || (t = LogicalTypes.UInt32 && value >= 0L && value <= int64 UInt32.MaxValue)
            match ifTrue, ifFalse with
            | ScalarExpr.Literal(IntegerLiteral value), _ when fits value b -> b
            | _, ScalarExpr.Literal(IntegerLiteral value) when fits value a -> a
            | _ -> wider a b

        | ScalarExpr.Coalesce exprs ->
            match exprs with
            | first :: rest -> rest |> List.fold (fun t e -> wider t (inferScalarType schema e)) (inferScalarType schema first)
            | [] -> LogicalType.Unknown

        | ScalarExpr.Slice(inner, _, _) -> inferScalarType schema inner

        | ScalarExpr.Subquery(_, plan, kind) ->
            match kind with
            | SubqueryKind.Exists
            | SubqueryKind.In _ -> LogicalTypes.Boolean
            | SubqueryKind.Scalar ->
                match (inferPlanSchema plan).Fields with
                | [ field ] -> field.DataType
                | _ -> LogicalType.Unknown
        | ScalarExpr.OuterColumn(_, _, dataType) -> dataType

        | ScalarExpr.Alias(inner, _) -> inferScalarType schema inner
        | ScalarExpr.Udf(_, _, returnType, _) -> returnType
        | ScalarExpr.InList _ -> LogicalTypes.Boolean
        | ScalarExpr.EnumConvert(conversion, inner, mapping) ->
            match conversion with
            | EnumConversion.Ordered -> inferScalarType schema inner
            | EnumConversion.IsDefined -> LogicalTypes.Boolean
            | EnumConversion.ToValue -> mapping.Underlying
            | EnumConversion.FromValue -> LogicalType.Enum mapping.Categories
            | EnumConversion.ToName -> LogicalTypes.String

    // =========================================================================
    // 2. Relational Plan Schema Inference
    // =========================================================================

    /// The schema of a plan's output, inferred once per node within a compilation (see PlanSchemaCache).
    and inferPlanSchema (plan: LogicalPlan) : LogicalSchema = inferPlan false plan

    /// As inferPlanSchema, with the totals of decimals in the digits of the values they add (see inferDigitsKnown).
    and inferPlanDigits (plan: LogicalPlan) : LogicalSchema = inferPlan true plan

    and private inferPlan (digits: bool) (plan: LogicalPlan) : LogicalSchema =
        match (if digits then PlanSchemaCache.Digits else PlanSchemaCache.Current) with
        | null -> computePlanSchema digits plan
        | cache ->
            match cache.TryGetValue plan with
            | true, schema -> schema
            | _ ->
                let schema = computePlanSchema digits plan
                cache.[plan] <- schema
                schema

    and private computePlanSchema (digits: bool) (plan: LogicalPlan) : LogicalSchema =
        let inferPlanSchema = inferPlan digits
        let inferScalarType (schema: LogicalSchema) (expr: ScalarExpr) = inferShared digits (ref null) schema expr
        match plan with
        | LogicalPlan.Scan(_, schema) -> schema

        | LogicalPlan.Empty schema -> schema

        | LogicalPlan.Filter(input, _)
        | LogicalPlan.Sort(input, _)
        | LogicalPlan.Limit(input, _, _)
        | LogicalPlan.Distinct(input, _, _, _)
        | LogicalPlan.Reverse input
        | LogicalPlan.SkipLast(input, _)
        | LogicalPlan.Shared(_, input) -> inferPlanSchema input

        // The exploded columns hold the elements of their lists.
        | LogicalPlan.Explode(input, columns, _, _) ->
            let schema = inferPlanSchema input
            let elementOf (t: LogicalType) = LogicalTypes.tryItem t |> Option.defaultValue LogicalType.Unknown
            { schema with
                Fields = schema.Fields |> List.map (fun f -> if List.contains f.Name columns then { f with DataType = elementOf f.DataType; Nullable = true } else f) }

        | LogicalPlan.Project(input, projs) ->
            let inSchema = inferPlanSchema input

            let fields =
                projs
                |> List.map (fun (name, expr) ->
                    {
                        Name = name
                        DataType = inferScalarType inSchema expr
                        Nullable = true
                    })

            { Fields = fields }

        | LogicalPlan.WithColumns(input, cols) ->
            let inSchema = inferPlanSchema input
            let newColsMap = cols |> Map.ofList

            let updatedFields =
                inSchema.Fields
                |> List.map (fun f ->
                    match Map.tryFind f.Name newColsMap with
                    | Some expr ->
                        { f with
                            DataType = inferScalarType inSchema expr
                        }
                    | None -> f)

            let existingNames = System.Collections.Generic.HashSet<string>(inSchema.ColumnNames, StringComparer.Ordinal)

            let brandNewFields =
                cols
                |> List.filter (fun (n, _) -> not (existingNames.Contains n))
                |> List.map (fun (n, e) ->
                    {
                        Name = n
                        DataType = inferScalarType inSchema e
                        Nullable = true
                    })

            {
                Fields = updatedFields @ brandNewFields
            }

        | LogicalPlan.Join(left, right, leftOn, rightOn, how, suffixOpt, coalesce, _, _) ->
            match how with
            | JoinKind.Semi
            | JoinKind.Anti -> inferPlanSchema left
            | _ ->
                let leftSchema = inferPlanSchema left
                let rightSchema = inferPlanSchema right
                let leftNames = System.Collections.Generic.HashSet<string>(leftSchema.ColumnNames, StringComparer.Ordinal)
                let suffix = defaultArg suffixOpt LinqConstants.DefaultRightSuffix
                let merged = coalescedRightKeys how coalesce leftOn rightOn

                let rightFields =
                    rightSchema.Fields
                    |> List.filter (fun f -> not (merged.Contains f.Name))
                    |> List.map (fun f ->
                        if leftNames.Contains f.Name then
                            { f with
                                Name = f.Name + suffix
                            }
                        else
                            f)

                // The one column of two keys, in rows of either side alone (a full join's), holds the values of both.
                let leftFields =
                    if how <> JoinKind.Full || merged.Count = 0 then leftSchema.Fields
                    else
                        let keys =
                            List.zip leftOn rightOn
                            |> List.choose (function
                                | ScalarExpr.Column l, ScalarExpr.Column r -> Some(l, r)
                                | _ -> None)
                        leftSchema.Fields
                        |> List.map (fun f ->
                            match keys |> List.tryFind (fun (l, _) -> l = f.Name) |> Option.bind (fun (_, r) -> rightSchema.Fields |> List.tryFind (fun g -> g.Name = r)) with
                            | Some key -> { f with DataType = mergedKeyType f.DataType key.DataType }
                            | None -> f)

                {
                    Fields = leftFields @ rightFields
                }

        | LogicalPlan.Lateral(left, _, right, _, suffix) ->
            inferPlanSchema (LogicalPlan.Join(left, right, [], [], JoinKind.Cross, suffix, JoinKeyCoalescing.KeepBoth, false, true))

        | LogicalPlan.JoinAsOf(left, _, { How = AsofKind.Semi | AsofKind.Anti }) -> inferPlanSchema left

        | LogicalPlan.JoinAsOf(left, right, spec) ->
            let leftSchema = inferPlanSchema left
            let rightSchema = inferPlanSchema right
            let leftNames = System.Collections.Generic.HashSet<string>(leftSchema.ColumnNames, StringComparer.Ordinal)
            let suffix = defaultArg spec.Suffix LinqConstants.DefaultRightSuffix

            let rightFields =
                rightSchema.Fields
                |> List.map (fun f ->
                    if leftNames.Contains f.Name then
                        { f with
                            Name = f.Name + suffix
                        }
                    else
                        f)

            {
                Fields = leftSchema.Fields @ rightFields
            }

        | LogicalPlan.GroupBy(input, keys, aggs, _, _) ->
            let inSchema = inferPlanSchema input

            let keyFields =
                keys
                |> List.choose (function
                    | ScalarExpr.Column name ->
                        Some
                            {
                                Name = name
                                DataType = inSchema.TryFindField name |> Option.map (fun f -> f.DataType) |> Option.defaultValue LogicalType.Unknown
                                Nullable = true
                            }
                    | ScalarExpr.Alias(inner, name) ->
                        Some
                            {
                                Name = name
                                DataType = inferScalarType inSchema inner
                                Nullable = true
                            }
                    | other ->
                        Some
                            {
                                Name = $"key_{other.GetHashCode()}"
                                DataType = inferScalarType inSchema other
                                Nullable = true
                            })

            let aggFields =
                aggs
                |> List.map (fun (name, expr) ->
                    {
                        Name = name
                        DataType = inferScalarType inSchema expr
                        Nullable = true
                    })

            {
                Fields = keyFields @ aggFields
            }

        | LogicalPlan.GroupingSets(input, spec) ->
            let inSchema = inferPlanSchema input
            let keyMap = spec.KeyAliases |> Map.ofList
            let aggMap = spec.Aggs |> Map.ofList
            let fields =
                spec.OutputColumns
                |> List.map (fun name ->
                    let dt =
                        match keyMap.TryFind name with
                        | Some e -> inferScalarType inSchema e
                        | None ->
                            match aggMap.TryFind name with
                            | Some e -> inferScalarType inSchema e
                            | None ->
                                // A literal: the first level's that is not null tells the type.
                                let literals = spec.Levels |> List.choose (fun (_, values) -> values.TryFind name)
                                literals
                                |> List.tryFind (function ScalarExpr.Literal(LiteralValue.Null _) -> false | _ -> true)
                                |> Option.orElse (List.tryHead literals)
                                |> Option.map (inferScalarType inSchema)
                                |> Option.defaultValue LogicalTypes.Int32
                    {
                        Name = name
                        DataType = dt
                        Nullable = true
                    })
            { Fields = fields }

        // The left side's columns, of types that hold the right side's values too (matched by name where the sides have
        // the same names, else by position, as the backend aligns them).
        | LogicalPlan.Union(left, right, _) ->
            let l, r = inferPlanSchema left, inferPlanSchema right
            if l.Fields.Length <> r.Fields.Length then
                l
            else
                let byName = Set.ofList l.ColumnNames = Set.ofList r.ColumnNames
                {
                    Fields =
                        l.Fields
                        |> List.mapi (fun i f ->
                            let other = if byName then (r.TryFindField f.Name).Value else r.Fields.[i]
                            { f with DataType = wider f.DataType other.DataType })
                }

        // (The values of a column meet in one type as those of a COALESCE do.)
        | LogicalPlan.Unpivot(input, index, cells) ->
            let schema = inferPlanSchema input
            let kept = index |> List.map (fun name -> schema.TryFindField name |> Option.defaultValue { Name = name; DataType = LogicalType.Unknown; Nullable = true })
            { Fields = kept @ (cells |> List.map (fun (name, values) -> { Name = name; DataType = inferScalarType schema (ScalarExpr.Coalesce values); Nullable = true })) }

        | LogicalPlan.WithRowIndex(input, name, _) ->
            let inSchema = inferPlanSchema input

            let ridField =
                {
                    Name = name
                    DataType = LogicalTypes.UInt32
                    Nullable = false
                }

            {
                Fields = ridField :: inSchema.Fields
            }

        | LogicalPlan.Rename(input, existingNames, newNames) ->
            let inSchema = inferPlanSchema input
            let renameMap = List.zip existingNames newNames |> Map.ofList
            let fields =
                inSchema.Fields
                |> List.map (fun f ->
                    match Map.tryFind f.Name renameMap with
                    | Some newName -> { f with Name = newName }
                    | None -> f)
            { Fields = fields }

        | LogicalPlan.HorizontalConcat inputs ->
            match inputs with
            | head :: tail ->
                let headSchema = inferPlanSchema head
                tail |> List.fold (fun (acc: LogicalSchema) inp -> acc.Merge(inferPlanSchema inp)) headSchema
            | [] -> LogicalSchema.Empty
