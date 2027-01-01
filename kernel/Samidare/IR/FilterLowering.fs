namespace Kaminari.Samidare.IR

open System
open Apache.Arrow
open Apache.Arrow.Types
open Kaminari.Sazanami.Expressions
open Kaminari.Sazanami.Filters

/// A row filter lowered for a reader: the program to evaluate on its columns, and whether it is the whole filter.
type internal LoweredFilter =
    {
        /// The conjuncts that could be lowered, or None when none could.
        Program: FilterProgram option
        /// Whether every conjunct was lowered: the program's rows are then exactly the filter's (else a superset).
        Exact: bool
    }

/// Lowers a row filter of the IR (semantics in SEMANTICS.md) into a FilterProgram over the columns of an Arrow
/// schema, for readers that filter rows themselves (late materialization). Each top-level conjunct is lowered whole or
/// dropped (the rows then a superset: LoweredFilter.Exact is false); inside a conjunct nothing is approximated.
/// Literals are mapped onto the columns' stored values by LiteralConversion; where a literal falls between stored
/// values or outside a column's range, the comparison is rewritten to the same outcome on every row. Comparisons of
/// computed values (arithmetic, casts, a column with another) lower onto the expression kernel (ValueNode): arithmetic
/// only between operands of one type (the frontend casts; SEMANTICS.md, Arithmetic), a literal operand of that type.
[<RequireQualifiedAccess>]
module internal FilterLowering =

    /// A column a leaf reads: its path from a top-level column, its type (a dictionary's), its value type.
    type private Leaf =
        {
            Path: string list
            Type: IArrowType
            Values: IArrowType
        }

    let private valueType (t: IArrowType) : IArrowType =
        match t with
        | :? DictionaryType as d -> d.ValueType
        | t -> t

    /// The columns of the program being built; a conjunct that does not lower takes its columns back.
    type private Columns() =
        let list = ResizeArray<FilterColumn>()

        member _.Count = list.Count

        member _.Index(leaf: Leaf) : int =
            let path = Array.ofList leaf.Path
            match list.FindIndex(fun c -> c.Path = path) with
            | -1 ->
                list.Add(FilterColumn(path, leaf.Type))
                list.Count - 1
            | i -> i

        member _.TrimTo(count: int) = list.RemoveRange(count, list.Count - count)

        member _.All: FilterColumn[] = list.ToArray()

    /// The schema field an expression names: a top-level column, or a struct field reached through StructFieldByName.
    let rec private field (schema: Schema) (expr: ScalarExpr) : (string list * IArrowType) option =
        match expr with
        | ScalarExpr.Column name ->
            match schema.GetFieldByName name with
            | null -> None
            | f -> Some([ name ], f.DataType)
        | ScalarExpr.Function(ScalarFunction.StructFieldByName, [ parent; ScalarExpr.Literal(LiteralValue.String name) ], _) ->
            match field schema parent with
            | Some(path, (:? StructType as s)) ->
                s.Fields
                |> Seq.tryFind (fun f -> f.Name = name)
                |> Option.map (fun f -> path @ [ name ], f.DataType)
            | _ -> None
        | ScalarExpr.Alias(inner, _) -> field schema inner
        | _ -> None

    /// The flat column an operand reads, seeing through casts that keep every value.
    let private leaf (schema: Schema) (expr: ScalarExpr) : Leaf option =
        let direct e =
            match field schema e with
            | Some(path, t) when not (valueType t :? NestedType) -> Some { Path = path; Type = t; Values = valueType t }
            | _ -> None
        match expr with
        | ScalarExpr.Cast(inner, LogicalType.Arrow target, _) ->
            direct inner |> Option.filter (fun l -> FilterShapes.castComparesAlike l.Values target)
        | _ -> direct expr

    // Nodes as FilterNode (F# does not upcast the nested record types by itself).
    let private compareNode (column: int, op: CompareOp, value: StoredScalar) = FilterNode.Compare(column, op, value) :> FilterNode
    let private inListNode (column: int, values: StoredScalar[]) = FilterNode.InList(column, values) :> FilterNode
    let private isNullNode (column: int) = FilterNode.IsNull column :> FilterNode
    let private isNanNode (column: int) = FilterNode.IsNan column :> FilterNode
    let private booleanNode (column: int) = FilterNode.BooleanColumn column :> FilterNode
    let private constantNode (value: Nullable<bool>) = FilterNode.Constant value :> FilterNode
    let private andNode (operands: FilterNode[]) = FilterNode.And operands :> FilterNode
    let private notNode (operand: FilterNode) = FilterNode.Not operand :> FilterNode
    let private coalesceNode (operands: FilterNode[]) = FilterNode.Coalesce operands :> FilterNode

    let private nullConstant () : FilterNode = constantNode (Nullable())

    /// False on every value, null on nulls (a comparison no value satisfies).
    let private never (column: int) : FilterNode =
        andNode [| isNullNode column; nullConstant () |]

    /// True on every value, null on nulls (a comparison every value satisfies).
    let private always (column: int) : FilterNode =
        FilterNode.Or [| notNode (isNullNode column); nullConstant () |] :> FilterNode

    let private i128 (v: int64) : Int128 = Int128.op_Implicit v

    /// The values of a column of integers that a test keeps, from Low to High (the least and the greatest where it has no such end; none
    /// where High is below Low), with the comparisons that say so: their values are ones the column's type holds, which a bound worked out may not be.
    [<Struct; NoComparison; NoEquality>]
    type private Range = { Column: int; Low: Int128; High: Int128; From: FilterNode voption; To: FilterNode voption }

    /// The range a test is, or none for a test of another shape (equal to a value is one: what looks for single values is to see them).
    let rec private rangeOf (node: FilterNode) : Range voption =
        match node with
        | :? FilterNode.Compare as test when test.Value.Kind = StoredScalarKind.Integer && test.Value.IntegerValue > Int128.MinValue && test.Value.IntegerValue < Int128.MaxValue ->
            let value = test.Value.IntegerValue
            let upTo high = ValueSome { Column = test.Column; Low = Int128.MinValue; High = high; From = ValueNone; To = ValueSome node }
            let from low = ValueSome { Column = test.Column; Low = low; High = Int128.MaxValue; From = ValueSome node; To = ValueNone }
            match test.Op with
            | CompareOp.Lt -> upTo (value - Int128.One)
            | CompareOp.LtEq -> upTo value
            | CompareOp.Gt -> from (value + Int128.One)
            | CompareOp.GtEq -> from value
            | _ -> ValueNone
        | :? FilterNode.And as all when all.Operands.Length > 0 ->
            all.Operands
            |> Array.map rangeOf
            |> Array.reduce (fun a b ->
                match a, b with
                | ValueSome x, ValueSome y when x.Column = y.Column ->
                    let struct (low, from) = if x.Low >= y.Low then struct (x.Low, x.From) else struct (y.Low, y.From)
                    let struct (high, upTo) = if x.High <= y.High then struct (x.High, x.To) else struct (y.High, y.To)
                    ValueSome { Column = x.Column; Low = low; High = high; From = from; To = upTo }
                | _ -> ValueNone)
        | _ -> ValueNone

    /// Any of the tests. Ranges of one column that overlap or touch are one range: `x BETWEEN 100 AND 150 OR x BETWEEN 50 AND 100` is
    /// `x BETWEEN 50 AND 150`, two comparisons a row and not four (what a disjunction over several tables leaves for one of them: TPC-DS Q13, Q48).
    let private orNode (operands: FilterNode[]) : FilterNode =
        let ranges = operands |> Array.map rangeOf
        let test (range: Range) =
            match range.From, range.To with
            | ValueNone, ValueNone -> always range.Column
            | ValueSome one, ValueNone
            | ValueNone, ValueSome one -> one
            | ValueSome from, ValueSome upTo -> andNode [| from; upTo |]
        let joined =
            ranges
            |> Array.choose (function ValueSome range -> Some range | ValueNone -> None)
            |> Array.groupBy _.Column
            |> Array.collect (fun (column, own) ->
                // By where they begin; the ones no value is in go, unless they are all there is.
                let filled = own |> Array.filter (fun r -> r.Low <= r.High) |> Array.sortBy _.Low
                if filled.Length = 0 then
                    [| never column |]
                else
                    let apart = ResizeArray [ filled[0] ]
                    for next in filled do
                        let last = apart[apart.Count - 1]
                        if last.High = Int128.MaxValue || next.Low <= last.High + Int128.One then
                            if next.High > last.High then apart[apart.Count - 1] <- { last with High = next.High; To = next.To }
                        else
                            apart.Add next
                    [| for range in apart -> test range |])
        let others = Array.zip operands ranges |> Array.filter (fun (_, range) -> range.IsNone) |> Array.map fst
        // (As they were written where that makes none of them fewer.)
        if joined.Length + others.Length = operands.Length then FilterNode.Or operands :> FilterNode
        elif joined.Length = 1 && others.Length = 0 then joined[0]
        else FilterNode.Or(Array.append joined others) :> FilterNode

    /// The stored values of an integer-like column.
    let private integerRange (t: IArrowType) : (Int128 * Int128) option =
        match t with
        | :? Int8Type -> Some(i128 (int64 SByte.MinValue), i128 (int64 SByte.MaxValue))
        | :? UInt8Type -> Some(Int128.Zero, i128 (int64 Byte.MaxValue))
        | :? Int16Type -> Some(i128 (int64 Int16.MinValue), i128 (int64 Int16.MaxValue))
        | :? UInt16Type -> Some(Int128.Zero, i128 (int64 UInt16.MaxValue))
        | :? Int32Type
        | :? Date32Type
        | :? Time32Type -> Some(i128 (int64 Int32.MinValue), i128 (int64 Int32.MaxValue))
        | :? UInt32Type -> Some(Int128.Zero, i128 (int64 UInt32.MaxValue))
        | :? Int64Type
        | :? Date64Type
        | :? Time64Type
        | :? TimestampType
        | :? DurationType
        | :? Decimal64Type -> Some(i128 Int64.MinValue, i128 Int64.MaxValue)
        | :? UInt64Type -> Some(Int128.Zero, Int128.op_Implicit UInt64.MaxValue)
        | :? Decimal128Type -> Some(Int128.MinValue, Int128.MaxValue)
        | :? BooleanType -> Some(Int128.Zero, Int128.One)
        | _ -> None

    /// `column op value` where the value lies strictly between two stored values `below` and `above`.
    let private between (column: int) (op: CompareOp) (below: StoredScalar) (above: StoredScalar) : FilterNode =
        match op with
        | CompareOp.Eq -> never column
        | CompareOp.NotEq -> always column
        | CompareOp.Lt
        | CompareOp.LtEq -> compareNode(column, CompareOp.LtEq, below)
        | _ -> compareNode(column, CompareOp.GtEq, above)

    /// `column op value` for an integer value, folded where it lies outside the column's values.
    let private compareInteger (column: int) (lo: Int128, hi: Int128) (op: CompareOp) (value: Int128) : FilterNode =
        if value < lo then
            match op with
            | CompareOp.Eq
            | CompareOp.Lt
            | CompareOp.LtEq -> never column
            | _ -> always column
        elif value > hi then
            match op with
            | CompareOp.Eq
            | CompareOp.Gt
            | CompareOp.GtEq -> never column
            | _ -> always column
        else
            compareNode(column, op, StoredScalar.Integer value)

    /// `column op value` for a floating value: as it is where the column's width holds it, else between its neighbours.
    let private compareFloat (column: int) (values: IArrowType) (op: CompareOp) (value: float) : FilterNode option =
        let inline exact () = Some(compareNode(column, op, StoredScalar.Float value))
        let inline neighbours (below: float) (above: float) =
            Some(between column op (StoredScalar.Float below) (StoredScalar.Float above))
        match values with
        | :? DoubleType -> exact ()
        | :? FloatType ->
            let f = float32 value
            if Double.IsNaN value || float f = value then exact ()
            elif float f < value then neighbours (float f) (float (MathF.BitIncrement f))
            else neighbours (float (MathF.BitDecrement f)) (float f)
        | :? HalfFloatType ->
            let h: Half = Half.op_Explicit value
            if Double.IsNaN value || float h = value then exact ()
            elif float h < value then neighbours (float h) (float (Half.BitIncrement h))
            else neighbours (float (Half.BitDecrement h)) (float h)
        | _ -> None

    /// `column op literal` for a literal of the column's domain (not null).
    let private compareLiteral (columns: Columns) (leaf: Leaf) (op: CompareOp) (literal: LiteralValue) : FilterNode option =
        match LiteralConversion.ofArrowType leaf.Values with
        | None -> None
        | Some domain ->
            match LiteralConversion.tryConvert domain literal with
            | None -> None
            | Some(StoredLiteral.Bytes bytes) -> Some(compareNode(columns.Index leaf, op, StoredScalar.Bytes bytes))
            | Some(StoredLiteral.Floating value) -> compareFloat (columns.Index leaf) leaf.Values op value
            | Some(StoredLiteral.Integer(value, half)) ->
                match integerRange leaf.Values with
                | None -> None
                | Some range ->
                    let column = columns.Index leaf
                    if not half then
                        Some(compareInteger column range op value)
                    else
                        // Strictly between value and value + 1.
                        match op with
                        | CompareOp.Eq -> Some(never column)
                        | CompareOp.NotEq -> Some(always column)
                        | CompareOp.Lt
                        | CompareOp.LtEq -> Some(compareInteger column range CompareOp.LtEq value)
                        | _ -> Some(compareInteger column range CompareOp.GtEq (value + Int128.One))

    /// A list member as the column stores it, or ValueNone when no stored value equals it (it then matches nothing).
    let private member' (leaf: Leaf) (stored: StoredLiteral) : StoredScalar voption =
        match stored with
        | StoredLiteral.Bytes bytes -> ValueSome(StoredScalar.Bytes bytes)
        | StoredLiteral.Integer(value, false) ->
            match integerRange leaf.Values with
            | Some(lo, hi) when value >= lo && value <= hi -> ValueSome(StoredScalar.Integer value)
            | _ -> ValueNone
        | StoredLiteral.Integer(_, true) -> ValueNone
        | StoredLiteral.Floating value ->
            let fits =
                Double.IsNaN value
                || match leaf.Values with
                   | :? DoubleType -> true
                   | :? FloatType -> float (float32 value) = value
                   | :? HalfFloatType -> float (Half.op_Explicit value: Half) = value
                   | _ -> false
            if fits then ValueSome(StoredScalar.Float value) else ValueNone

    let private compareOp (op: BinaryOp) : CompareOp voption =
        match op with
        | BinaryOp.Eq -> ValueSome CompareOp.Eq
        | BinaryOp.NotEq -> ValueSome CompareOp.NotEq
        | BinaryOp.Lt -> ValueSome CompareOp.Lt
        | BinaryOp.LtEq -> ValueSome CompareOp.LtEq
        | BinaryOp.Gt -> ValueSome CompareOp.Gt
        | BinaryOp.GtEq -> ValueSome CompareOp.GtEq
        | _ -> ValueNone

    let private flip (op: CompareOp) : CompareOp =
        match op with
        | CompareOp.Lt -> CompareOp.Gt
        | CompareOp.LtEq -> CompareOp.GtEq
        | CompareOp.Gt -> CompareOp.Lt
        | CompareOp.GtEq -> CompareOp.LtEq
        | op -> op

    /// The type a value expression is computed in: a column's value type, arithmetic's operands' (one type, or a
    /// literal beside a typed operand), a cast's target; Untyped for a literal (it takes the type it meets); No where
    /// the expression does not lower.
    [<RequireQualifiedAccess>]
    type private Typing =
        | Of of IArrowType
        | Untyped
        | No

    let private arithmeticOp (op: BinaryOp) : ArithmeticOp voption =
        match op with
        | BinaryOp.Add -> ValueSome ArithmeticOp.Add
        | BinaryOp.Subtract -> ValueSome ArithmeticOp.Subtract
        | BinaryOp.Multiply -> ValueSome ArithmeticOp.Multiply
        | BinaryOp.Modulo -> ValueSome ArithmeticOp.Remainder
        // .NET integer division (truncated) and floating division; the engine's integer Divide is not lowered.
        | BinaryOp.TruncatedDivide
        | BinaryOp.Divide -> ValueSome ArithmeticOp.Divide
        | BinaryOp.BitAnd -> ValueSome ArithmeticOp.And
        | BinaryOp.BitOr -> ValueSome ArithmeticOp.Or
        | BinaryOp.Xor -> ValueSome ArithmeticOp.Xor
        | _ -> ValueNone

    /// Whether an operation is of integers alone.
    let private isOfBits (op: BinaryOp) = op = BinaryOp.BitAnd || op = BinaryOp.BitOr || op = BinaryOp.Xor

    /// Whether a cast gives the same strings, or binaries, in another layout: they are read in either.
    let private isLayout (source: IArrowType) (target: IArrowType) = ValueTypes.IsBytes source && FilterShapes.castComparesAlike source target

    /// Whether a cast from `source` to `target` lowers: one type to itself (a decimal to no less precision: beyond a
    /// smaller one the value is null, or fails the query), integers and Float32 / Float64 among
    /// themselves but floating to integer (a non-strict cast wraps or rounds as .NET's unchecked conversion; a strict
    /// one only where it keeps every value, or to a floating type, which never fails: the nearest value of it, an
    /// infinity beyond its range).
    let private castLowers (source: IArrowType) (target: IArrowType) (strict: bool) : bool =
        (match source, target with
         | (:? Decimal128Type | :? Decimal64Type), (:? Decimal128Type | :? Decimal64Type) -> FilterShapes.castKeepsValues source target
         | _ -> ValueTypes.Same(source, target) || isLayout source target)
        || ValueTypes.IsArithmetic source
           && ValueTypes.IsArithmetic target
           && not (ValueTypes.IsFloating source && not (ValueTypes.IsFloating target))
           && (not strict || FilterShapes.castKeepsValues source target || ValueTypes.IsFloating target)

    /// The count of `t`'s stored units in a duration, where a date or time of type `t` may be moved by it: whole units, and a
    /// type whose units are of one length (a wall clock with summer time has days of 23 hours).
    let private movedBy (t: IArrowType) (offset: TimeSpan) : int64 option =
        let whole (ticks: int64) = if offset.Ticks % ticks = 0L then Some(offset.Ticks / ticks) else None
        match t with
        | :? Date32Type -> whole TimeSpan.TicksPerDay
        | :? TimestampType as s when String.IsNullOrEmpty s.Timezone || s.Timezone = "UTC" ->
            match s.Unit with
            | TimeUnit.Second -> whole TimeSpan.TicksPerSecond
            | TimeUnit.Millisecond -> whole TimeSpan.TicksPerMillisecond
            | TimeUnit.Microsecond -> whole TimeSpan.TicksPerMicrosecond
            | _ -> if abs offset.Ticks <= Int64.MaxValue / TimeSpan.NanosecondsPerTick then Some(offset.Ticks * TimeSpan.NanosecondsPerTick) else None
        | _ -> None

    let rec private typing (schema: Schema) (expr: ScalarExpr) : Typing =
        match expr with
        | ScalarExpr.Alias(inner, _) -> typing schema inner
        | ScalarExpr.Literal(LiteralValue.Null _) -> Typing.No
        | ScalarExpr.Literal _ -> Typing.Untyped
        | ScalarExpr.Column _
        | ScalarExpr.Function(ScalarFunction.StructFieldByName, _, _) ->
            match field schema expr with
            | Some(_, t) when not (valueType t :? NestedType) -> Typing.Of(valueType t)
            | _ -> Typing.No
        | ScalarExpr.Binary(op, left, right) when (arithmeticOp op).IsSome ->
            match typing schema left, typing schema right with
            | Typing.Of a, _
            | _, Typing.Of a when isOfBits op && ValueTypes.IsFloating a -> Typing.No
            | Typing.Of a, Typing.Of b when ValueTypes.Same(a, b) && ValueTypes.IsArithmetic a -> Typing.Of a
            | Typing.Of a, Typing.Untyped
            | Typing.Untyped, Typing.Of a when ValueTypes.IsArithmetic a -> Typing.Of a
            | _ -> Typing.No
        | ScalarExpr.Unary(UnaryOp.Negate, operand) ->
            match typing schema operand with
            | Typing.Of t when ValueTypes.IsSigned t -> Typing.Of t
            | _ -> Typing.No
        | ScalarExpr.Unary(UnaryOp.Abs, operand) ->
            match typing schema operand with
            | Typing.Of t when ValueTypes.IsArithmetic t -> Typing.Of t
            | _ -> Typing.No
        | ScalarExpr.Function(ScalarFunction.DtOffsetBy, [ operand; ScalarExpr.Literal(LiteralValue.TimeSpan offset) ], _) ->
            match typing schema operand with
            | Typing.Of t when (movedBy t offset).IsSome -> Typing.Of t
            | _ -> Typing.No
        | ScalarExpr.Cast(operand, LogicalType.Arrow target, strict) ->
            match typing schema operand with
            | Typing.Of source when castLowers source target strict -> Typing.Of(valueType target)
            | _ -> Typing.No
        | _ -> Typing.No

    /// A literal as a value of `t` exactly (the integer in range, the floating value held by the width), or None.
    let private exactScalar (t: IArrowType) (literal: LiteralValue) : StoredScalar option =
        match LiteralConversion.ofArrowType t with
        | None -> None
        | Some domain ->
            match LiteralConversion.tryConvert domain literal with
            | Some(StoredLiteral.Integer(value, false)) ->
                match integerRange t with
                | Some(lo, hi) when value >= lo && value <= hi -> Some(StoredScalar.Integer value)
                | _ -> None
            | Some(StoredLiteral.Floating value) ->
                let fits =
                    Double.IsNaN value
                    || match t with
                       | :? DoubleType -> true
                       | :? FloatType -> float (float32 value) = value
                       | _ -> false
                if fits then Some(StoredScalar.Float value) else None
            | _ -> None

    /// A value expression computed in type `t` (its typing): columns, literals of `t` (beside an operand of `t`),
    /// arithmetic, negation, casts, and dates and times moved by a duration.
    let rec private lowerValue (columns: Columns) (schema: Schema) (t: IArrowType) (expr: ScalarExpr) : ValueNode option =
        match expr with
        | ScalarExpr.Alias(inner, _) -> lowerValue columns schema t inner
        | ScalarExpr.Literal literal ->
            // An operand of arithmetic is of the arithmetic's type (no promotion: the frontend casts).
            if literal.DataType = LogicalType.Arrow t then exactScalar t literal |> Option.map (fun s -> ValueNode.Scalar s :> ValueNode) else None
        | ScalarExpr.Column _
        | ScalarExpr.Function(ScalarFunction.StructFieldByName, _, _) ->
            match field schema expr with
            | Some(path, ft) when ValueTypes.Same(ft, t) ->
                Some(ValueNode.Column(columns.Index { Path = path; Type = ft; Values = valueType ft }) :> ValueNode)
            | _ -> None
        | ScalarExpr.Binary(op, left, right) ->
            match arithmeticOp op with
            | ValueNone -> None
            | ValueSome arithmetic ->
                let fits =
                    match op with
                    | BinaryOp.TruncatedDivide -> not (ValueTypes.IsFloating t)
                    | BinaryOp.Divide -> ValueTypes.IsFloating t
                    | _ when isOfBits op -> not (ValueTypes.IsFloating t)
                    | _ -> true
                match fits, lowerValue columns schema t left, lowerValue columns schema t right with
                | true, Some l, Some r -> Some(ValueNode.Arithmetic(arithmetic, l, r) :> ValueNode)
                | _ -> None
        | ScalarExpr.Unary(UnaryOp.Negate, operand) when ValueTypes.IsSigned t ->
            lowerValue columns schema t operand |> Option.map (fun v -> ValueNode.Negate v :> ValueNode)
        | ScalarExpr.Unary(UnaryOp.Abs, operand) when ValueTypes.IsArithmetic t ->
            lowerValue columns schema t operand |> Option.map (fun v -> ValueNode.Abs v :> ValueNode)
        | ScalarExpr.Function(ScalarFunction.DtOffsetBy, [ operand; ScalarExpr.Literal(LiteralValue.TimeSpan offset) ], _) ->
            match movedBy t offset, lowerValue columns schema t operand with
            | Some by, Some v -> Some(ValueNode.Moved(v, by) :> ValueNode)
            | _ -> None
        | ScalarExpr.Cast(operand, LogicalType.Arrow target, strict) when ValueTypes.Same(target, t) ->
            match typing schema operand with
            | Typing.Of source when castLowers source target strict ->
                lowerValue columns schema source operand
                |> Option.map (fun v -> if ValueTypes.Same(source, target) || isLayout source target then v else ValueNode.Cast(v, valueType target) :> ValueNode)
            | _ -> None
        | _ -> None

    /// The type two typed values of different types are compared in, holding every value of both: the narrowest
    /// integer type holding both integer types (none for Int64 against UInt64), Float64 for Float32 against Float64,
    /// decimals of 128 bits for two of one scale and two widths.
    let private commonType (a: IArrowType) (b: IArrowType) : IArrowType option =
        match a, b with
        | _ when ValueTypes.Same(a, b) -> Some a
        | (:? Decimal64Type as d), (:? Decimal128Type as t)
        | (:? Decimal128Type as t), (:? Decimal64Type as d) when d.Scale = t.Scale -> Some(Decimal128Type(38, t.Scale))
        | _ ->
            [ Int8Type.Default :> IArrowType; UInt8Type.Default; Int16Type.Default; UInt16Type.Default; Int32Type.Default; UInt32Type.Default
              Int64Type.Default; UInt64Type.Default; FloatType.Default; DoubleType.Default ]
            |> List.tryFind (fun c -> FilterShapes.castKeepsValues a c && FilterShapes.castKeepsValues b c)

    /// Whether two byte types compare by their bytes: strings with strings, binaries with binaries (any layout).
    let private bytesAlike (a: IArrowType) (b: IArrowType) : bool =
        let stringy (t: IArrowType) = t :? StringType || t :? StringViewType
        let binary (t: IArrowType) = t :? BinaryType || t :? BinaryViewType || (t :? FixedSizeBinaryType && ValueTypes.IsBytes t)
        stringy a && stringy b || binary a && binary b

    /// The places of a decimal type of 64 or 128 bits.
    let private decimalScale (t: IArrowType) : int voption =
        match t with
        | :? Decimal64Type as d -> ValueSome d.Scale
        | :? Decimal128Type as d -> ValueSome d.Scale
        | _ -> ValueNone

    /// `left op right` over computed values (CompareOp; `nullsEqual` with Eq), or None.
    let private compareValues (columns: Columns) (schema: Schema) (c: CompareOp) (nullsEqual: bool) (left: ScalarExpr) (right: ScalarExpr) : FilterNode option =
        let node (l: ValueNode) (r: ValueNode) = FilterNode.CompareValues(l, c, r, nullsEqual) :> FilterNode
        let decimals =
            match leaf schema left, leaf schema right with
            | Some l, Some r when (decimalScale l.Values).IsSome && decimalScale l.Values = decimalScale r.Values -> Some(l, r)
            | _ -> None
        match typing schema left, typing schema right with
        // Two columns of decimals of one scale, whatever number of digits they are cast to, as they are stored.
        | _ when decimals.IsSome ->
            let l, r = decimals.Value
            commonType l.Values r.Values
            |> Option.map (fun t ->
                let side (column: Leaf) =
                    let own = ValueNode.Column(columns.Index column) :> ValueNode
                    if ValueTypes.Same(column.Values, t) then own else ValueNode.Cast(own, t) :> ValueNode
                node (side l) (side r))
        | Typing.Of a, Typing.Of b when (a :? BooleanType && b :? BooleanType) || ValueTypes.IsBytes a && ValueTypes.IsBytes b ->
            // Booleans and bytes: column with column.
            if (a :? BooleanType) || bytesAlike a b then
                match lowerValue columns schema a left, lowerValue columns schema b right with
                | Some(:? ValueNode.Column as l), Some(:? ValueNode.Column as r) -> Some(node l r)
                | _ -> None
            else None
        | Typing.Of a, Typing.Of b when ValueTypes.IsNumeric a && ValueTypes.IsNumeric b ->
            match commonType a b with
            | None -> None
            | Some t ->
                let side (own: IArrowType) (e: ScalarExpr) =
                    lowerValue columns schema own e
                    |> Option.map (fun v -> if ValueTypes.Same(own, t) then v else ValueNode.Cast(v, t) :> ValueNode)
                match side a left, side b right with
                | Some l, Some r -> Some(node l r)
                | _ -> None
        | Typing.Of t, Typing.Untyped when ValueTypes.IsNumeric t ->
            match right with
            | ScalarExpr.Literal literal ->
                match lowerValue columns schema t left, exactScalar t literal with
                | Some l, Some s -> Some(node l (ValueNode.Scalar s))
                | _ -> None
            | _ -> None
        | Typing.Untyped, Typing.Of t when ValueTypes.IsNumeric t ->
            match left with
            | ScalarExpr.Literal literal ->
                match exactScalar t literal, lowerValue columns schema t right with
                | Some s, Some r -> Some(node (ValueNode.Scalar s) r)
                | _ -> None
            | _ -> None
        | _ -> None

    /// The literal pieces of a regular expression that is made of nothing else but `.*` between them, whether it is
    /// anchored at both ends, and whether `.` stops at a line feed; None for any other. SQL's LIKE is
    /// `^(?s:special.*requests.*)$`, a pattern searched for anywhere `special.*requests`.
    let private pieces (pattern: string) : struct (string list * bool * bool) option =
        let whole = pattern.StartsWith("^(?s:", StringComparison.Ordinal) && pattern.EndsWith(")$", StringComparison.Ordinal)
        let text = if whole then pattern.Substring(5, pattern.Length - 7) else pattern
        let piece = Text.StringBuilder()
        let rec go (at: int) (before: string list) =
            if at = text.Length then
                Some(List.rev (piece.ToString() :: before))
            else
                match text[at] with
                | '.' when at + 1 < text.Length && text[at + 1] = '*' ->
                    let ended = piece.ToString()
                    piece.Clear() |> ignore
                    go (at + 2) (ended :: before)
                | '\\' when at + 1 < text.Length ->
                    let escaped =
                        match text[at + 1] with
                        | 'n' -> ValueSome '\n'
                        | 'r' -> ValueSome '\r'
                        | 't' -> ValueSome '\t'
                        | 'f' -> ValueSome '\012'
                        | c when c = ' ' || Char.IsAsciiLetterOrDigit c |> not && Char.IsAscii c && not (Char.IsControl c) && c <> '<' && c <> '>' -> ValueSome c
                        | _ -> ValueNone
                    match escaped with
                    | ValueSome c ->
                        piece.Append c |> ignore
                        go (at + 2) before
                    | ValueNone -> None
                // (A bracket that closes nothing is itself: Regex.Escape leaves it as it is.)
                | '\\' | '.' | '*' | '+' | '?' | '|' | '(' | ')' | '[' | '{' | '^' | '$' -> None
                | c ->
                    piece.Append c |> ignore
                    go (at + 1) before
        match go 0 [] with
        // Within a line a piece that ends one is no such pattern.
        | Some found when whole || found.Length = 1 || found |> List.forall (fun p -> not (p.Contains '\n')) -> Some(struct (found, whole, not whole))
        | _ -> None

    /// A LIKE pattern as its front end writes it, `^(?s:a.*b.c)$`, where any one character stands somewhere: what lies between the `.*`, each the texts it
    /// is made of and None for any one character. None for any other pattern, and for one of texts alone (`pieces`).
    let likeRuns (pattern: string) : string option list list option =
        if not (pattern.StartsWith("^(?s:", StringComparison.Ordinal) && pattern.EndsWith(")$", StringComparison.Ordinal)) then None
        else
            let text = pattern.Substring(5, pattern.Length - 7)
            let runs = ResizeArray [ ResizeArray<string option>() ]
            let piece = Text.StringBuilder()
            let ended () =
                if piece.Length > 0 then runs[runs.Count - 1].Add(Some(piece.ToString()))
                piece.Clear() |> ignore
            let rec go (at: int) =
                if at = text.Length then
                    ended ()
                    true
                else
                    match text[at] with
                    | '.' when at + 1 < text.Length && text[at + 1] = '*' ->
                        ended ()
                        runs.Add(ResizeArray())
                        go (at + 2)
                    | '.' ->
                        ended ()
                        runs[runs.Count - 1].Add None
                        go (at + 1)
                    | '\\' when at + 1 < text.Length && not (Char.IsAsciiLetterOrDigit text[at + 1]) ->
                        piece.Append text[at + 1] |> ignore
                        go (at + 2)
                    | '\\' when at + 1 < text.Length && (match text[at + 1] with 'n' | 'r' | 't' | 'f' -> true | _ -> false) ->
                        piece.Append(match text[at + 1] with 'n' -> '\n' | 'r' -> '\r' | 't' -> '\t' | _ -> '\012') |> ignore
                        go (at + 2)
                    | '\\' | '*' | '+' | '?' | '|' | '(' | ')' | '[' | '{' | '^' | '$' -> false
                    | c ->
                        piece.Append c |> ignore
                        go (at + 1)
            if go 0 && runs.Exists(fun run -> run.Exists _.IsNone) then Some [ for run in runs -> List.ofSeq run ] else None

    let rec private lowerNode (columns: Columns) (schema: Schema) (expr: ScalarExpr) : FilterNode option =
        let all (exprs: ScalarExpr list) =
            let nodes = exprs |> List.map (lowerNode columns schema)
            if nodes |> List.forall Option.isSome then Some(nodes |> List.map Option.get |> Array.ofList) else None
        match expr with
        | ScalarExpr.Alias(inner, _) -> lowerNode columns schema inner
        | ScalarExpr.Literal(LiteralValue.Bool b) -> Some(constantNode (Nullable b))
        | ScalarExpr.Literal(LiteralValue.Null _) -> Some(nullConstant ())
        | ScalarExpr.Binary(BinaryOp.And, _, _) -> all (FilterShapes.conjuncts expr) |> Option.map andNode
        | ScalarExpr.Binary(BinaryOp.Or, _, _) -> all (FilterShapes.disjuncts expr) |> Option.map orNode
        | ScalarExpr.Coalesce exprs when not exprs.IsEmpty -> all exprs |> Option.map coalesceNode
        | ScalarExpr.Unary(UnaryOp.Not, inner) -> lowerNode columns schema inner |> Option.map notNode
        | ScalarExpr.Unary((UnaryOp.IsNull | UnaryOp.IsNotNull) as op, operand) ->
            let test =
                match leaf schema operand with
                | Some l -> Some(isNullNode (columns.Index l))
                | None ->
                    // A computed number: null where an operand is, or an integer division by zero.
                    match typing schema operand with
                    | Typing.Of t when ValueTypes.IsNumeric t ->
                        lowerValue columns schema t operand |> Option.map (fun v -> FilterNode.ValueIsNull v :> FilterNode)
                    | _ ->
                        // A predicate (Kleene): p OR NOT p is null exactly where p is, true elsewhere.
                        lowerNode columns schema operand
                        |> Option.map (fun p -> notNode (coalesceNode [| orNode [| p; notNode p |]; constantNode (Nullable false) |]))
            if op = UnaryOp.IsNull then test else test |> Option.map notNode
        | ScalarExpr.Unary(UnaryOp.IsNan, operand) ->
            match leaf schema operand with
            | Some l when LiteralConversion.ofArrowType l.Values = Some ValueDomain.Floating -> Some(isNanNode(columns.Index l))
            | Some _ -> None
            | None ->
                // A computed floating value: NaN is the value equal to NaN in the IR's order (null stays null).
                match typing schema operand with
                | Typing.Of t when ValueTypes.IsFloating t ->
                    lowerValue columns schema t operand
                    |> Option.map (fun v -> FilterNode.CompareValues(v, CompareOp.Eq, ValueNode.Scalar(StoredScalar.Float nan), false) :> FilterNode)
                | _ -> None
        | ScalarExpr.Column _
        | ScalarExpr.Function(ScalarFunction.StructFieldByName, _, _) ->
            match leaf schema expr with
            | Some l when (l.Values :? BooleanType) -> Some(booleanNode(columns.Index l))
            | _ -> None
        | ScalarExpr.Binary(BinaryOp.StartsWith, operand, ScalarExpr.Literal prefix) ->
            stringTest columns schema operand prefix FilterNode.StartsWith
        | ScalarExpr.Binary(BinaryOp.EndsWith, operand, ScalarExpr.Literal suffix) ->
            stringTest columns schema operand suffix FilterNode.EndsWith
        // .NET Contains (the translator's literal search; BinaryOp.Contains is a pattern for the engine).
        | ScalarExpr.Function(ScalarFunction.StrContains, [ operand; ScalarExpr.Literal pattern; ScalarExpr.Literal(LiteralValue.Bool true) ], _) ->
            stringTest columns schema operand pattern FilterNode.Contains
        // The IR's Like is a literal substring test.
        | ScalarExpr.Binary(BinaryOp.Like, operand, ScalarExpr.Literal pattern) -> stringTest columns schema operand pattern FilterNode.Contains
        | ScalarExpr.Binary(BinaryOp.RegexMatch, operand, ScalarExpr.Literal(LiteralValue.String pattern))
        | ScalarExpr.Function(ScalarFunction.StrContains, [ operand; ScalarExpr.Literal(LiteralValue.String pattern); ScalarExpr.Literal(LiteralValue.Bool false) ], _) ->
            match pieces pattern, leaf schema operand with
            | Some(struct ([ piece ], false, _)), _ -> stringTest columns schema operand (LiteralValue.String piece) FilterNode.Contains
            | Some(struct (found, whole, inLine)), Some l when LiteralConversion.ofArrowType l.Values = Some ValueDomain.String ->
                let parts = [| for piece in found -> Text.Encoding.UTF8.GetBytes piece |]
                Some(FilterNode.Pieces(columns.Index l, parts, whole, whole, inLine) :> FilterNode)
            | _ -> None
        | ScalarExpr.Binary(op, left, right) -> comparison columns schema op left right
        | ScalarExpr.InList(target, InListSource.Literals values, negated, nullsEqual) ->
            inList columns schema target values negated nullsEqual
        | _ -> None

    /// A test of a string column's bytes against a literal's UTF-8 bytes (ordinal, as the engine's string functions;
    /// valid UTF-8 matches by bytes exactly where it matches by characters); null against a null literal.
    /// `node` makes the test (a node constructor), widened to a FilterNode here.
    and private stringTest<'Node when 'Node :> FilterNode>
        (columns: Columns) (schema: Schema) (operand: ScalarExpr) (literal: LiteralValue) (node: int * byte[] -> 'Node) : FilterNode option =
        match leaf schema operand, literal with
        | Some l, LiteralValue.Null _ when LiteralConversion.ofArrowType l.Values = Some ValueDomain.String -> Some(nullConstant ())
        | Some l, LiteralValue.String s when LiteralConversion.ofArrowType l.Values = Some ValueDomain.String ->
            Some(node (columns.Index l, Text.Encoding.UTF8.GetBytes s) :> FilterNode)
        | _ -> None

    /// A comparison of a column with a literal (either side).
    and private comparison (columns: Columns) (schema: Schema) (op: BinaryOp) (left: ScalarExpr) (right: ScalarExpr) : FilterNode option =
        let split =
            match left, right with
            | _, ScalarExpr.Literal literal -> leaf schema left |> Option.map (fun l -> l, literal, false)
            | ScalarExpr.Literal literal, _ -> leaf schema right |> Option.map (fun l -> l, literal, true)
            | _ -> None
        match split with
        | None ->
            // Computed values: arithmetic, casts, a column with another.
            let literalSide = (match left, right with ScalarExpr.Literal _, _ | _, ScalarExpr.Literal _ -> true | _ -> false)
            match op with
            | BinaryOp.EqMissing
            | BinaryOp.NotEqMissing ->
                // Two-valued; beside a (non-null) literal a null value is simply unequal.
                let equal =
                    if literalSide then
                        compareValues columns schema CompareOp.Eq false left right
                        |> Option.map (fun eq -> coalesceNode [| eq; constantNode (Nullable false) |])
                    else
                        compareValues columns schema CompareOp.Eq true left right
                if op = BinaryOp.EqMissing then equal else equal |> Option.map notNode
            | _ ->
                match compareOp op with
                | ValueSome c -> compareValues columns schema c false left right
                | ValueNone -> None
        | Some(l, literal, flipped) ->
            match op with
            | BinaryOp.EqMissing
            | BinaryOp.NotEqMissing ->
                // Two-valued: null equals null and differs from every value.
                let equal =
                    match literal with
                    | LiteralValue.Null _ -> Some(isNullNode (columns.Index l))
                    | _ ->
                        compareLiteral columns l CompareOp.Eq literal
                        |> Option.map (fun eq -> coalesceNode [| eq; constantNode (Nullable false) |])
                if op = BinaryOp.EqMissing then equal else equal |> Option.map notNode
            | _ ->
                match compareOp op with
                | ValueNone -> None
                | ValueSome c ->
                    match literal with
                    | LiteralValue.Null _ -> Some(nullConstant ()) // a comparison with null is null
                    | _ -> compareLiteral columns l (if flipped then flip c else c) literal

    /// `x IN (values)`: without nullsEqual (SQL) null on a null x, and on a miss when the list holds null; with it
    /// (.NET Contains) a null x is in a list holding null, and the outcome is never null.
    and private inList (columns: Columns) (schema: Schema) target (values: LiteralValue list) negated nullsEqual : FilterNode option =
        match leaf schema target with
        | None ->
            // A computed number: its members as values of its type (one that is none matches nothing).
            let isNull v = match v with LiteralValue.Null _ -> true | _ -> false
            let hasNull = values |> List.exists isNull
            match typing schema target with
            | Typing.Of t when ValueTypes.IsNumeric t && not (nullsEqual && hasNull) ->
                lowerValue columns schema t target
                |> Option.map (fun v ->
                    let members = values |> List.filter (isNull >> not) |> List.choose (exactScalar t) |> Array.ofList
                    let any = FilterNode.ValueInList(v, members) :> FilterNode
                    let node =
                        match nullsEqual, hasNull with
                        | false, false -> any
                        | false, true -> orNode [| any; nullConstant () |]
                        | _ -> coalesceNode [| any; constantNode (Nullable false) |]
                    if negated then notNode node else node)
            | _ -> None
        | Some l ->
            match LiteralConversion.ofArrowType l.Values with
            | None -> None
            | Some domain ->
                let isNull v = match v with LiteralValue.Null _ -> true | _ -> false
                let hasNull = values |> List.exists isNull
                let stored = values |> List.filter (isNull >> not) |> List.map (LiteralConversion.tryConvert domain)
                if stored |> List.exists Option.isNone then
                    None
                else
                    let column = columns.Index l
                    let members = stored |> List.choose (fun s -> match member' l s.Value with ValueSome m -> Some m | ValueNone -> None)
                    let any = if members.IsEmpty then never column else inListNode(column, Array.ofList members)
                    let falseNode = constantNode (Nullable false)
                    let node =
                        match nullsEqual, hasNull with
                        | false, false -> any
                        | false, true -> orNode [| any; nullConstant () |]
                        | true, false -> coalesceNode [| any; falseNode |]
                        | true, true -> orNode [| coalesceNode [| any; falseNode |]; isNullNode column |]
                    Some(if negated then notNode node else node)

    /// Lowers a filter over the columns of `schema` (top-level names; struct fields by StructFieldByName).
    let lower (schema: Schema) (filter: ScalarExpr) : LoweredFilter =
        let columns = Columns()
        let kept = ResizeArray<FilterNode>()
        let mutable exact = true
        for conjunct in FilterShapes.conjuncts (FilterShapes.normalize filter) do
            let mark = columns.Count
            let lowered =
                match lowerNode columns schema conjunct with
                | Some node ->
                    try
                        FilterProgram.Create(columns.All, node) |> ignore
                        Some node
                    with :? ArgumentException ->
                        None
                | None -> None
            match lowered with
            | Some node -> kept.Add node
            | None ->
                columns.TrimTo mark
                exact <- false
        let program =
            match kept.Count with
            | 0 -> None
            | 1 -> Some(FilterProgram.Create(columns.All, kept[0]))
            | _ -> Some(FilterProgram.Create(columns.All, andNode (kept.ToArray())))
        { Program = program; Exact = exact }

    /// A whole predicate over the columns of `schema` as a program of its three-valued outcomes, or null where a part
    /// does not lower: for an engine, which needs every row's outcome (a projected comparison's nulls too) and lowers
    /// the parts itself (`lower` is for readers, which may keep more rows).
    let tryPredicate (schema: Schema) (predicate: ScalarExpr) : FilterProgram =
        let columns = Columns()
        match lowerNode columns schema predicate with
        | None -> null
        | Some node ->
            try
                FilterProgram.Create(columns.All, node)
            with :? ArgumentException ->
                null

    /// A computed number over the columns of `schema` (arithmetic, negation, casts) as a program, with the columns it is
    /// over, or nulls where a part does not lower.
    let tryValue (schema: Schema) (value: ScalarExpr) : struct (ValueProgram * FilterColumn[]) =
        match typing schema value with
        | Typing.Of t ->
            let columns = Columns()
            match lowerValue columns schema t value with
            | None -> struct (null, null)
            | Some node ->
                try
                    struct (ValueProgram.Create(columns.All |> Array.map _.Type, node), columns.All)
                with :? ArgumentException ->
                    struct (null, null)
        | _ -> struct (null, null)
