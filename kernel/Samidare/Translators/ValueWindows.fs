namespace Kaminari.Samidare

open System
open System.Collections.Generic
open System.Linq.Expressions
open System.Reflection
open Apache.Arrow.Types
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Marshalling

/// The window functions of a query's values (Kaminari.Linq.Windows): `e.Salary.Average().Over(e.Department)`, `Window.Rank().Over(w)`.
module internal ValueWindows =

    /// Whether a method is one of these: it says what the engine computes, and is never called.
    let isMarker (m: MethodInfo) : bool = PartialEvaluator.isOfWindows m.DeclaringType

    /// Whether values of a type are windows.
    let isWindow (t: Type) : bool = PartialEvaluator.isOfWindows t

    let private refuse (message: string) : 'T = raise (InvalidQueryArgumentException("window", message))

    // ----------------------------------------------------------------------------------------------------------
    // Windows named by a `let`
    // ----------------------------------------------------------------------------------------------------------

    /// A window that rows of an anonymous type carry: what it was written as, over the parameter `Row` of its lambda, and the members beside it.
    [<NoEquality; NoComparison>]
    type private Definition =
        { Row: ParameterExpression list
          Window: Expression
          Beside: (string * Expression) list }

    let private replaced (choose: Expression -> Expression option) (expr: Expression) : Expression =
        { new ExpressionVisitor() with
            override _.Visit node =
                if isNull node then null
                else
                    match choose node with
                    | Some other -> other
                    | None -> base.Visit node }.Visit expr

    /// Windows named in a query (`let w = Window.PartitionBy(e.Shop)`) written out where they are read, as no row can hold one: `t.w` is the window over what `t` holds of the row it was made of.
    /// A rank without an Over is refused here.
    let inlined (query: Expression) : Expression =
        let mutable holdsWindows, isOver = false, false
        { new ExpressionVisitor() with
            override this.VisitMethodCall call =
                if not (isMarker call.Method) then base.VisitMethodCall call
                else
                    holdsWindows <- holdsWindows || isWindow call.Method.ReturnType
                    let around = isOver
                    match call.Method.Name with
                    | "Over" ->
                        isOver <- true
                        this.Visit call.Arguments.[0] |> ignore
                        isOver <- around
                        this.Visit call.Arguments.[1] |> ignore
                    | "Rank" | "DenseRank" | "PercentRank" | "CumeDist" when not isOver ->
                        refuse $"{call.Method.Name} tells a row's place in an order, which Over gives it: Window.{call.Method.Name}().Over(Window.OrderBy(...))."
                    | _ -> base.VisitMethodCall call |> ignore
                    call }.Visit query
        |> ignore
        if not holdsWindows then query
        else
            match ClrTypeHelper.TryGetEnumerableElementType query.Type with
            | null -> ()
            | element when isTupleOrAnonType element ->
                match element.GetProperties() |> Array.tryFind (fun p -> isWindow p.PropertyType) with
                | Some held -> refuse $"The rows of the query hold the window {held.Name}, which is no value. Select what is computed over it: Window.RowNumber().Over({held.Name})."
                | None -> ()
            | _ -> ()
            let definitions = Dictionary<struct (Type * string), Definition>()

            /// The text of a definition whatever its lambda calls the row: two of one type and name must be one.
            let textOf (d: Definition) =
                let rows = d.Row |> List.mapi (fun i p -> p, Expression.Parameter(p.Type, $"row{i}") :> Expression)
                (d.Window |> replaced (function
                    | :? ParameterExpression as p -> rows |> List.tryPick (fun (own, other) -> if obj.ReferenceEquals(own, p) then Some other else None)
                    | _ -> None)).ToString()

            let readFrom (holder: Expression) (name: string) (d: Definition) : Expression =
                let readable = d.Beside |> List.filter (fun (_, value) -> not (value :? ConstantExpression))
                let written =
                    d.Window |> replaced (fun node ->
                        readable
                        |> List.tryFind (fun (_, value) -> value.Type = node.Type && (obj.ReferenceEquals(value, node) || value.ToString() = node.ToString()))
                        |> Option.map (fun (memberName, _) -> Expression.PropertyOrField(holder, memberName) :> Expression))
                let isLeft = ExpressionPatterns.freeParameters written |> Seq.exists (fun p -> d.Row |> List.exists (fun row -> row.Name = p))
                if isLeft then
                    refuse $"The window {name} reads a row that the elements do not hold beside it. Keep the row (select new {{ e, {name} = ... }}, or 'let {name} = ...' in query syntax), or write the window out in Over."
                written

            { new ExpressionVisitor() with
                override this.VisitLambda(lambda: Expression<'D>) =
                    let visited = base.VisitLambda lambda :?> LambdaExpression
                    match visited.Body with
                    | :? NewExpression as made when made.Arguments |> Seq.exists (fun a -> isWindow a.Type) ->
                        let members = tryExtractMemberBindings made |> Option.defaultValue []
                        for name, value in members do
                            if isWindow value.Type && not (value :? ConstantExpression) then
                                let own = { Row = List.ofSeq visited.Parameters; Window = value; Beside = members |> List.filter (fun (_, other) -> not (isWindow other.Type)) }
                                let key = struct (made.Type, name)
                                match definitions.TryGetValue key with
                                | true, known when textOf known <> textOf own -> refuse $"Two windows of the query are both named {name}, beside members of the same names and types. Give one of them another name."
                                | _ -> definitions.[key] <- own
                        let arguments = made.Arguments |> Seq.map (fun a -> if isWindow a.Type then Expression.Constant(null, a.Type) :> Expression else a)
                        Expression.Lambda(lambda.Type, made.Update arguments, visited.Parameters)
                    | _ -> visited

                override this.VisitMember node =
                    if isWindow node.Type && not (isNull node.Expression) then
                        let holder = this.Visit node.Expression
                        match definitions.TryGetValue(struct (holder.Type, node.Member.Name)) with
                        | true, definition -> readFrom holder node.Member.Name definition
                        | _ -> refuse $"The window {node} is not one named within the query. Name it there ('let w = Window.PartitionBy(...)'), or write it out in Over."
                    else base.VisitMember node }.Visit query

    // ----------------------------------------------------------------------------------------------------------
    // Windows and the functions over them
    // ----------------------------------------------------------------------------------------------------------

    /// A window as written: its keys and orders over the row.
    type private Written =
        { Partition: Expression list
          Orders: (Expression * bool) list
          Frame: (FrameUnit * Expression * Expression) option }

    let rec private written (window: Expression) : Written =
        match ExpressionPatterns.unwrap window with
        | :? MethodCallExpression as call when isMarker call.Method ->
            let before = if isNull call.Object then { Partition = []; Orders = []; Frame = None } else written call.Object
            let args = call.Arguments
            match call.Method.Name with
            | "PartitionBy" -> { before with Partition = [ args.[0] ] }
            | "OrderBy" -> { before with Orders = [ args.[0], false ] }
            | "OrderByDescending" -> { before with Orders = [ args.[0], true ] }
            | "ThenBy" -> { before with Orders = before.Orders @ [ args.[0], false ] }
            | "ThenByDescending" -> { before with Orders = before.Orders @ [ args.[0], true ] }
            | "Rows" -> { before with Frame = Some(FrameUnit.Rows, args.[0], args.[1]) }
            | "Groups" -> { before with Frame = Some(FrameUnit.Groups, args.[0], args.[1]) }
            | "Range" -> { before with Frame = Some(FrameUnit.Range, args.[0], args.[1]) }
            | name -> refuse $"{name} makes no window."
        | other -> refuse $"The window {other} is not written out in the query: Over takes Window.PartitionBy(...) or Window.OrderBy(...) with what follows them, or a name a 'let' gives such a one."

    /// The values a key is made of: the members of an object made in place, or the key itself.
    let private keyParts (key: Expression) : Expression list =
        if ClrTypeHelper.IsStructType key.Type && not (ClrTypeHelper.IsScalarType key.Type) && (tryExtractMemberBindings (ExpressionPatterns.unwrap key)).IsNone && not (isTupleOrAnonType key.Type) then
            refuse $"The key {key} of a window is a whole {key.Type.Name}: name the members it goes by, as in new {{ e.Shop, e.Year }}."
        match tryExtractMemberBindings (ExpressionPatterns.unwrap key) with
        | Some members when not (ClrTypeHelper.IsScalarType key.Type) -> members |> List.map snd
        | _ when isTupleOrAnonType key.Type ->
            [ for p in ClrTypeHelper.GetModelProperties key.Type -> Expression.MakeMemberAccess(key, p) ]
        | _ -> [ key ]

    /// The plan of the rows a translation reads, where its stage told of it (StageContext.makeCtx).
    let private rowsOf (ctx: TranslationContext) : LogicalPlan option =
        let named (p: string) =
            match CompilationScope.Current.RowPlans.TryGetValue p with
            | true, plan -> Some plan
            | _ -> None
        match ctx with
        | TranslationContext.Entity p | TranslationContext.EntityWithCols(p, _) | TranslationContext.Scalar(p, _) -> named p
        | TranslationContext.ScopedEntity(names, _, _) -> List.tryPick named names
        | _ -> None

    /// The distance a frame reaches on one side, in the units of its order's one key.
    let private distance (unit: FrameUnit) (keyType: Lazy<LogicalType>) (keys: int) (from: Expression) : int64 option =
        let most = 1L <<< 40
        let shown = lazy (ExpressionPatterns.unwrap from).ToString()
        let value =
            match PartialEvaluator.tryEvaluate from with
            | Some value -> value
            | None -> refuse $"The distance {shown.Value} of a window's frame reads the row: it must be the same for all of them."
        let oneKey () = if keys <> 1 then refuse "Range measures how far the key of a window's order lies from the row's: the window needs exactly one OrderBy key. Rows and Groups count rows."
        match value with
        | null -> None
        | :? int64 as n when abs n > most -> refuse $"The distance {n} of a window's frame is too large: {most} at most."
        | :? int64 as n when unit <> FrameUnit.Range || n = 0L -> Some n
        | :? TimeSpan as t when t = TimeSpan.Zero -> Some 0L
        | :? int64 as n ->
            oneKey ()
            match keyType.Value with
            | LogicalType.Arrow(:? Int8Type | :? Int16Type | :? Int32Type | :? Int64Type | :? UInt8Type | :? UInt16Type | :? UInt32Type | :? UInt64Type) -> Some n
            | LogicalType.Arrow(:? Decimal128Type as d) ->
                try Some(Checked.(*) n (int64 (pown 10I d.Scale)))
                with :? OverflowException -> refuse $"The distance {n} of a window's frame is too large for a key with {d.Scale} decimals."
            | LogicalType.Arrow(:? Date32Type | :? Date64Type | :? TimestampType) -> refuse $"The window is ordered by a date or a time stamp: its Range takes TimeSpans, as in Range(TimeSpan.FromDays({n}), TimeSpan.Zero)."
            | _ -> refuse "Range measures distances of a key that is a whole number, a decimal, a date or a time stamp. Rows and Groups count rows, whatever the key."
        | :? TimeSpan as t ->
            oneKey ()
            let ticks =
                match keyType.Value with
                | LogicalType.Arrow(:? Date32Type) -> TimeSpan.TicksPerDay
                | LogicalType.Arrow(:? Date64Type) -> TimeSpan.TicksPerMillisecond
                | LogicalType.Arrow(:? TimestampType as stamp) ->
                    match stamp.Unit with
                    | TimeUnit.Second -> TimeSpan.TicksPerSecond
                    | TimeUnit.Millisecond -> TimeSpan.TicksPerMillisecond
                    | TimeUnit.Microsecond -> TimeSpan.TicksPerMicrosecond
                    | _ -> 0L
                | _ -> refuse $"A Range of TimeSpans ({t}) needs a date or a time stamp to order by."
            if ticks = 0L then
                if abs t.Ticks > Int64.MaxValue / 100L then refuse $"The distance {t} of a window's frame is too large for a key in nanoseconds."
                Some(t.Ticks * 100L)
            elif t.Ticks % ticks <> 0L then
                refuse $"The distance {t} of a window's frame is no whole number of the units the key counts in ({TimeSpan ticks})."
            else Some(t.Ticks / ticks)
        | other -> refuse $"The distance {other} of a window's frame is neither a number nor a TimeSpan."

    let private wide (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Int64, false)
    let private binary op a b = ScalarExpr.Binary(op, a, b)
    let private int64Of (n: int64) = ScalarExpr.Literal(LiteralValue.Int64 n)
        /// A function as it is written: over all rows, in the order the query has them. An `Over` around it gives it a window instead.
    let private ofAll (e: ScalarExpr) = ScalarExpr.Window(e, [], [], WindowFrame.Partition)

    let private wholePartition = ScalarExpr.Literal(LiteralValue.String "the whole partition")

    /// How many rows the partition has, whatever the frame of the window an `Over` gives it: told from other functions by a key that is the same for all rows.
    let private rowsInAll = ScalarExpr.Window(wide (ScalarExpr.Aggregation(AggKind.Len, None, false)), [ wholePartition ], [], WindowFrame.Partition)

    let private rank (tied: RankMethod) = wide (ofAll (ScalarExpr.Function(ScalarFunction.Rank(tied, None), [], LogicalType.Unknown)))

    let private percentRank =
        let double e = ScalarExpr.Cast(e, LogicalTypes.Float64, false)
        ScalarExpr.Conditional(
            binary BinaryOp.Eq rowsInAll (int64Of 1L),
            ScalarExpr.Literal(LiteralValue.Float64 0.0),
            binary BinaryOp.Divide (double (binary BinaryOp.Subtract (rank RankMethod.Min) (int64Of 1L))) (double (binary BinaryOp.Subtract rowsInAll (int64Of 1L))))

    let private cumeDist =
        let double e = ScalarExpr.Cast(e, LogicalTypes.Float64, false)
        binary BinaryOp.Divide (double (rank RankMethod.Max)) (double rowsInAll)

    /// The functions of an expression each over the rows of a window; those of an `Over` within it keep theirs.
    let private over (partition: ScalarExpr list) (orders: SortOrder list) (frame: WindowFrame) (hasFrame: bool) (expr: ScalarExpr) : ScalarExpr =
        let mutable found = false
        let windowed orders frame e =
            found <- true
            ScalarExpr.Window(e, partition, orders, frame)
        let rec placed (e: ScalarExpr) : ScalarExpr =
            match e with
            | ScalarExpr.Window(rows, [ key ], [], WindowFrame.Partition) when key = wholePartition -> windowed [] WindowFrame.Partition rows
            | ScalarExpr.Window(own, [], [], WindowFrame.Partition) -> placed own
            | ScalarExpr.Window _ -> e
            | ScalarExpr.Function(fn, list :: bodies, t) when ScalarExprOps.hasElementLambda fn -> ScalarExpr.Function(fn, placed list :: bodies, t)
            | ScalarExpr.Aggregation((AggKind.First | AggKind.Last), _, _) -> windowed orders frame (ScalarExprOps.mapChildren placed e)
            // Over the whole partition an aggregate reads no order.
            | ScalarExpr.Aggregation _ -> windowed (if frame = WindowFrame.Partition then [] else orders) frame (ScalarExprOps.mapChildren placed e)
            | ScalarExpr.Function(ScalarFunction.Rank((RankMethod.Min | RankMethod.Max | RankMethod.Dense), _), [], _) when orders.IsEmpty ->
                refuse "Rank, DenseRank, PercentRank and CumeDist tell a row's place by the window's order, and this one has none: every row would be tied. Write Window.OrderBy(...) or Window.PartitionBy(...).OrderBy(...)."
            | ScalarExpr.Function((ScalarFunction.Rank _ | ScalarFunction.Shift), _, _) -> windowed orders WindowFrame.Partition (ScalarExprOps.mapChildren placed e)
            | ScalarExpr.Udf(_, _, _, UdfInvoker.Scan _) when hasFrame ->
                refuse "Scan goes through the whole partition, from its first row to its last: its window has no Rows, Groups or Range."
            | ScalarExpr.Udf(_, _, _, UdfInvoker.Scan _) -> windowed orders WindowFrame.Partition (ScalarExprOps.mapChildren placed e)
            | _ -> ScalarExprOps.mapChildren placed e
        let result = placed expr
        if found then result else expr

    let private translateOver (eval: Expression -> ScalarExpr option) (ctx: TranslationContext) (value: Expression) (key: Expression) : ScalarExpr option =
        let window = if isWindow key.Type then written key else { Partition = [ key ]; Orders = []; Frame = None }
        let all (items: Expression list) =
            let translated = items |> List.map eval
            if List.forall Option.isSome translated then Some(List.map Option.get translated) else None
        let orders = window.Orders |> List.collect (fun (key, isDescending) -> keyParts key |> List.map (fun part -> part, isDescending))
        match eval value, all (List.collect keyParts window.Partition), all (List.map fst orders) with
        | Some computed, Some partition, Some keys ->
            // As a query's own OrderBy: the nulls the least, enums by their values, NaN the least number.
            let sorts =
                List.map2 (fun (part: Expression, isDescending) key ->
                    let key =
                        match ScalarExprOps.tryEnumMapping part.Type with
                        | Some mapping -> ScalarExpr.EnumConvert(EnumConversion.Ordered, key, mapping)
                        | None -> key
                    NaNSemantics.sortOrders part.Type { Expr = key; Descending = isDescending; NullsLast = isDescending }) orders keys
                |> List.concat
            let keyType =
                lazy
                    (match keys, rowsOf ctx with
                     | key :: _, Some rows -> SchemaInference.inferScalarType (SchemaInference.inferPlanSchema rows) key
                     | _ -> LogicalType.Unknown)
            let frame =
                match window.Frame with
                | None when sorts.IsEmpty -> WindowFrame.Partition
                | None -> WindowFrame.Between(FrameUnit.Range, None, Some 0L)
                | Some(unit, start, finish) ->
                    match distance unit keyType keys.Length start, distance unit keyType keys.Length finish with
                    | None, None -> WindowFrame.Partition
                    | Some from, Some last when from > last -> refuse $"The frame from {ExpressionPatterns.unwrap start} to {ExpressionPatterns.unwrap finish} ends before it starts, so it never holds a row. The nearer end comes last: Rows(-6, 0)."
                    | from, last -> WindowFrame.Between(unit, from, last)
            let placed = over partition sorts frame window.Frame.IsSome computed
            if obj.ReferenceEquals(placed, computed) then
                refuse $"{value}.Over(...) computes nothing over its window: there is no function of other rows in front of Over. Write it first, as in {value}.Average().Over(...); one written behind Over reads all rows."
            Some placed
        | _ -> None

    /// The value `rows` rows before the row, behind it for a negative number.
    let private translateShift (eval: Expression -> ScalarExpr option) (name: string) (args: Expression list) : ScalarExpr option =
        let rows =
            match PartialEvaluator.tryEvaluate args.[1] with
            | Some(:? int as n) when n >= 0 -> int64 n
            | Some n ->
                let other = if name = "Lag" then "Lead" else "Lag"
                refuse $"{name}({n}) counts rows backwards. {other}({(string n).TrimStart '-'}) reads the other way."
            | None -> refuse $"How many rows {name} goes must be the same for every row, and {args.[1]} reads the row."
        let shifted e = ofAll (ScalarExpr.Function(ScalarFunction.Shift, [ e; int64Of (if name = "Lag" then rows else -rows) ], LogicalType.Unknown))
        match args with
        | [ value; _ ] -> eval value |> Option.map shifted
        | [ value; _; otherwise ] ->
            match eval value, eval otherwise with
            // Outside the partition a test that is never null is null, a null of the value within it is not.
            | Some value, Some otherwise ->
                Some(ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, shifted (ScalarExpr.Unary(UnaryOp.IsNull, value))), otherwise, shifted value))
            | _ -> None
        | _ -> None

    /// NTile as SQL has it: the partition's rows in n parts as even as they go, with r rows over the first r parts one row longer.
    let private ntile (parts: Expression) : ScalarExpr =
        let n =
            match PartialEvaluator.tryEvaluate parts with
            | Some(:? int as n) when n > 0 -> int64Of (int64 n)
            | Some n -> refuse $"NTile({n}) cuts the rows into no parts: their number must be above 0."
            | None -> refuse $"NTile takes one number of parts for all rows, and {parts} reads the row."
        let position = binary BinaryOp.Subtract (rank RankMethod.Ordinal) (int64Of 1L)
        let small, larger = binary BinaryOp.TruncatedDivide rowsInAll n, binary BinaryOp.Modulo rowsInAll n
        let inLarger = binary BinaryOp.Multiply larger (binary BinaryOp.Add small (int64Of 1L))
        // (More parts than rows: every row is in a larger part, and the size divided by is not 0.)
        let divisor = ScalarExpr.Conditional(binary BinaryOp.Eq small (int64Of 0L), int64Of 1L, small)
        let part =
            ScalarExpr.Conditional(
                binary BinaryOp.Lt position inLarger,
                binary BinaryOp.TruncatedDivide position (binary BinaryOp.Add small (int64Of 1L)),
                binary BinaryOp.Add larger (binary BinaryOp.TruncatedDivide (binary BinaryOp.Subtract position inLarger) divisor))
        binary BinaryOp.Add part (int64Of 1L)

    /// The aggregates a reduction is made of (one, or one of Guids' keys turned back into a Guid), each over all rows.
    let rec private aggregatesOfAll (e: ScalarExpr) : ScalarExpr =
        match e with
        | ScalarExpr.Aggregation _ -> ofAll e
        | ScalarExpr.Window _ -> e
        | _ -> ScalarExprOps.mapChildren aggregatesOfAll e

    /// A call of one of the functions (isMarker), or None where a part of it does not translate.
    let translate (evaluator: ScalarExprEvaluator) (ctx: TranslationContext) (m: MethodInfo) (args: Expression list) : ScalarExpr option =
        let eval = evaluator ctx
        let aggregate kind = eval args.Head |> Option.map (fun value -> ofAll (ScalarExpr.Aggregation(kind, Some value, false)))
        match m.Name, args with
        | "Over", [ value; key ] -> translateOver eval ctx value key
        | "RowNumber", _ -> Some(rank RankMethod.Ordinal)
        | "Rank", _ -> Some(rank RankMethod.Min)
        | "DenseRank", _ -> Some(rank RankMethod.Dense)
        | "PercentRank", _ -> Some percentRank
        | "CumeDist", _ -> Some cumeDist
        | "NTile", [ parts ] -> Some(ntile parts)
        | "Count", [] -> Some(wide (ofAll (ScalarExpr.Aggregation(AggKind.Len, None, false))))
        | "Count", [ _ ] -> aggregate AggKind.Count |> Option.map wide
        | ("Lag" | "Lead"), _ -> translateShift eval m.Name args
        | ("FirstValue" | "LastValue"), [ value ] when ClrTypeHelper.IsStructType value.Type && not (ClrTypeHelper.IsScalarType value.Type) && (value :? ParameterExpression) ->
            refuse $"{m.Name} reads one value of a row, not the row itself: {value}.{(Seq.head (ClrTypeHelper.GetModelProperties value.Type)).Name}.{m.Name}(), and one more for each other member."
        | "FirstValue", _ -> aggregate AggKind.First
        | "LastValue", _ -> aggregate AggKind.Last
        | ("StdDev" | "Variance"), _ -> eval args.Head |> Option.bind (ScalarExprOps.translateDispersionOp m.Name 1uy) |> Option.map aggregatesOfAll
        | _, value :: _ when isWindow m.ReturnType -> refuse $"The window {m.Name}(...) stands in Over alone, not where a value is wanted: {value}."
        | _ -> eval args.Head |> Option.bind (ScalarExprOps.translateReduction m) |> Option.map aggregatesOfAll
