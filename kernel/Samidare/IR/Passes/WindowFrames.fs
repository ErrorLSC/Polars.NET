namespace Kaminari.Samidare.IR.Passes

open System
open System.Collections.Generic
open Apache.Arrow.Types
open Kaminari.Samidare.IR

/// Windows for an engine without frames of its own (`IBackendCapabilities.RunsWindowFrames`): aggregates over a frame,
/// ranks by the window's order and shifts over nulls, written in cumulative functions, ranks of values, frames by an index
/// (`RollingWindow`), and groupings joined back. The values are those SEMANTICS.md gives the windows; a few windows have no
/// such form (`refusal`).
module internal WindowFrames =

    let private col = ScalarExpr.Column
    let private lit (v: LiteralValue) = ScalarExpr.Literal v
    let private long (v: int64) = lit (LiteralValue.Int64 v)
    let private bool (v: bool) = lit (LiteralValue.Bool v)
    let private fn (f: ScalarFunction) (args: ScalarExpr list) = ScalarExpr.Function(f, args, LogicalType.Unknown)
    let private aggregate (kind: AggKind) (argument: ScalarExpr) = ScalarExpr.Aggregation(kind, Some argument, false)
    let private asLong (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Int64, false)
    let private isNull (e: ScalarExpr) = ScalarExpr.Unary(UnaryOp.IsNull, e)
    let private ascending (e: ScalarExpr) = { Expr = e; Descending = false; NullsLast = false }
    let private reversed (orders: SortOrder list) = orders |> List.map (fun o -> { o with Descending = not o.Descending; NullsLast = not o.NullsLast })
    let private over (partition: ScalarExpr list) (orders: SortOrder list) (e: ScalarExpr) = ScalarExpr.Window(e, partition, orders, WindowFrame.Partition)
    /// The value of `e` `by` rows after the row (before it for a negative `by`).
    let private moved (by: int64) (e: ScalarExpr) = fn ScalarFunction.Shift [ e; long -by ]
    let private counted (e: ScalarExpr) = fn ScalarFunction.CumCount [ e; bool false ]
    /// A count that is 0 where it is null: over no rows.
    let private orZero (count: ScalarExpr) = fn ScalarFunction.FillNull [ count; lit (LiteralValue.UInt32 0u) ]

    /// The frame in its simplest form: without an order all rows are peers, and the distance 0 counts groups of peers.
    let private simplest (orders: SortOrder list) (frame: WindowFrame) =
        match frame with
        | WindowFrame.Between(_, None, None) -> WindowFrame.Partition
        | WindowFrame.Between((FrameUnit.Groups | FrameUnit.Range), start, finish) when orders.IsEmpty ->
            if defaultArg start 0L <= 0L && defaultArg finish 0L >= 0L then WindowFrame.Partition
            else WindowFrame.Between(FrameUnit.Groups, Some 1L, Some 1L)
        | WindowFrame.Between(FrameUnit.Range, Some 0L, Some 0L) -> WindowFrame.Between(FrameUnit.Groups, Some 0L, Some 0L)
        | _ -> frame

    /// Whether an aggregate takes the value of one row.
    let private picks (kind: AggKind) =
        match kind with
        | AggKind.First
        | AggKind.Last
        | AggKind.FirstNonNull
        | AggKind.LastNonNull -> true
        | _ -> false

    /// Whether an aggregate has a running value here.
    let private runs (kind: AggKind) =
        match kind with
        | AggKind.Len
        | AggKind.Count
        | AggKind.Sum
        | AggKind.SumOrNull
        | AggKind.Mean
        | AggKind.Min
        | AggKind.Max
        | AggKind.MinNanLargest
        | AggKind.MaxNanLargest -> true
        | _ -> false

    /// A function of a window's order, which stands for no function of an engine without it.
    let private readsWindowOrder (e: ScalarExpr) =
        match e with
        | ScalarExpr.Function(ScalarFunction.Rank _, [], _)
        | ScalarExpr.Function(ScalarFunction.ShiftNonNull, _, _) -> true
        | _ -> false

    /// Why a window has no form here, as what follows the function's name, and what to write instead.
    let refusal (window: ScalarExpr) : (string * string option) option =
        let rec first (choose: ScalarExpr -> (string * string option) option) (e: ScalarExpr) =
            match choose e with
            | Some found -> Some found
            | None ->
                match e with
                | ScalarExpr.Aggregation _
                | ScalarExpr.Window _ -> None
                | _ -> ScalarExprOps.children e |> List.tryPick (first choose)
        match window with
        | ScalarExpr.Window(e, _, orders, frame) ->
            match simplest orders frame with
            | WindowFrame.Partition ->
                e |> first (function
                    | ScalarExpr.Function(ScalarFunction.Rank(RankMethod.Random, _), [], _) -> Some("() at random over a window's order is not supported", None)
                    | ScalarExpr.Function(f, args, _) as e when
                        ScalarExprOps.isFrameFunction f && args |> List.exists (fun a -> (first (fun x -> if readsWindowOrder x then Some("", None) else None) a).IsSome) ->
                        Some("() inside another function that reads other rows is not supported", None)
                    | _ -> None)
            | WindowFrame.Excluding _ -> Some("() over a frame with EXCLUDE is not supported", None)
            | WindowFrame.Between(unit, start, finish) ->
                e |> first (function
                    | ScalarExpr.Function(f, _, _) when ScalarExprOps.isFrameFunction f -> Some("() reads the whole partition: its window has no frame", None)
                    | ScalarExpr.Window _
                    | ScalarExpr.SortBy _ -> Some("() over a frame, beside a window of its own, is not supported", None)
                    | ScalarExpr.Aggregation((AggKind.List | AggKind.Mode _ | AggKind.Numbers _ | AggKind.MedianDeviation | AggKind.Counts _), _, _)
                    | ScalarExpr.Aggregation(_, Some(ScalarExpr.SortBy _ | ScalarExpr.Function(ScalarFunction.Filter, _, _)), _) ->
                        Some("() over the rows up to each row, or over a frame, is not supported", Some "Leave ORDER BY out of OVER: the value is that of the whole partition.")
                    | ScalarExpr.Aggregation(kind, _, distinct) ->
                        match unit, start, finish with
                        | _, Some _, Some _ when distinct -> Some("(DISTINCT ...) over a frame is not supported", None)
                        | _, Some _, Some _ -> None
                        | FrameUnit.Rows, _, _ when distinct -> Some("(DISTINCT ...) over this frame is not supported", None)
                        | _ when distinct -> Some("(DISTINCT ...) OVER (ORDER BY ...) is not supported", None)
                        | _ when runs kind -> None
                        | FrameUnit.Rows, _, _ when picks kind -> None
                        | _, Some 0L, _
                        | _, _, Some 0L when picks kind -> None
                        | _ when picks kind ->
                            Some("() over a RANGE or GROUPS frame unbounded at one end and with an offset at the other is not supported",
                                 Some "Use ROWS, bound it at both ends, or end it at the current row.")
                        | FrameUnit.Rows, _, _ ->
                            Some("() over a frame unbounded at one end is not supported", Some "Over a frame bounded at both ends (n PRECEDING / FOLLOWING) it is.")
                        | _ ->
                            Some("() OVER (ORDER BY ...) is not supported: its running value is not computed yet",
                                 Some "Over the whole partition, or a frame bounded at both ends (n PRECEDING / FOLLOWING), it is.")
                    | _ -> None)
        | _ -> None

    /// A window aggregate over a RANGE or GROUPS frame from the partition's start, computed by peers (`joinPeers`).
    type private PeerWindow =
        { Partition: ScalarExpr list
          Orders: SortOrder list
          /// The expression over aggregates; those, running over the peers, give the value.
          Value: ScalarExpr
          /// GROUPS: the frame ends this many groups of peers after the row's (before it when negative).
          Shift: int64
          /// RANGE with a distance: the frame ends at the last peers whose order key, the one ascending index in Orders
          /// (nulls at ±2^62), is at most the row's plus this; a null key's frame ends at its own peers.
          Reach: int64 option }

    /// A null key's place in an index of a RANGE frame's key, beyond its values.
    let private beyondValues = 1L <<< 62

    let private isFloating (t: LogicalType) = t = LogicalTypes.Float64 || t = LogicalTypes.Float32 || t = LogicalTypes.Float16

    /// The running value of an aggregate of `input`, of type `t`, skipping nulls; `window` puts a cumulative value in its
    /// window. The cumulative functions are null where their input is: the last value before stands for it. The running
    /// extremes pass over NaN while there is a number: NaN is set aside and counted, and put where the aggregate has it.
    let private running (kind: AggKind) (t: LogicalType) (input: ScalarExpr) (window: ScalarExpr -> ScalarExpr) : ScalarExpr =
        let cumulated (f: ScalarFunction) (e: ScalarExpr) = window (fn ScalarFunction.ForwardFill [ fn f [ e; bool false ] ])
        let extreme (f: ScalarFunction) (nanWins: bool) =
            if not (isFloating t) then cumulated f input
            else
                let isNan = ScalarExpr.Function(ScalarFunction.FillNull, [ ScalarExpr.Unary(UnaryOp.IsNan, input); bool false ], LogicalTypes.Boolean)
                let none = lit (LiteralValue.Null t)
                let ofNumbers = cumulated f (ScalarExpr.Conditional(isNan, none, input))
                let nanSeen = ScalarExpr.Binary(BinaryOp.Gt, window (fn ScalarFunction.CumSum [ asLong isNan; bool false ]), long 0L)
                let nan = ScalarExpr.Cast(lit (LiteralValue.Float64 Double.NaN), t, false)
                if nanWins then ScalarExpr.Conditional(nanSeen, nan, ofNumbers)
                else ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNotNull, ofNumbers), ofNumbers, ScalarExpr.Conditional(nanSeen, nan, none))
        match kind with
        | AggKind.SumOrNull -> cumulated ScalarFunction.CumSum input
        | AggKind.Min -> extreme ScalarFunction.CumMin true
        | AggKind.MinNanLargest -> extreme ScalarFunction.CumMin false
        | AggKind.Max -> extreme ScalarFunction.CumMax false
        | AggKind.MaxNanLargest -> extreme ScalarFunction.CumMax true
        | _ -> invalidOp "an aggregate without a running value"

    /// An aggregate as those with a running value of their own: a Sum as a SumOrNull that is 0 without values, a Mean as a
    /// sum by a count.
    let private inRunning (schema: LogicalSchema) (e: ScalarExpr) =
        match e with
        | ScalarExpr.Aggregation(AggKind.Sum, Some argument, false) ->
            let zero = ScalarExpr.Cast(long 0L, SchemaInference.inferScalarType schema e, false)
            fn ScalarFunction.FillNull [ aggregate AggKind.SumOrNull argument; zero ]
        | ScalarExpr.Aggregation(AggKind.Mean, Some argument, false) ->
            let values = if SchemaInference.inferScalarType schema argument = LogicalTypes.Float64 then argument else ScalarExpr.Cast(argument, LogicalTypes.Float64, false)
            ScalarExpr.Binary(BinaryOp.Divide, aggregate AggKind.SumOrNull values, ScalarExpr.Cast(aggregate AggKind.Count argument, LogicalTypes.Float64, false))
        | _ -> e

    /// `plan` with the values of peer windows as columns: `source`, the rows they read, grouped by partition and order
    /// keys, one row per group of peers with the aggregates' values over it; each aggregate's running value over those rows
    /// in the window's order (the keys are unique within a partition, so a row's running value is its peers' as well); for
    /// GROUPS distances moved by groups, for RANGE distances taken at the last group of peers in reach (an as-of join of the
    /// groups with themselves); joined back by the keys, nulls matching. A window's value is its expression over the running
    /// aggregates.
    let private joinPeers (fresh: string -> string) (nextShared: unit -> int) (source: LogicalPlan) (windows: (string * PeerWindow) list) : LogicalPlan =
        let shared = LogicalPlan.Shared(nextShared (), source)
        let schema = SchemaInference.inferPlanSchema source
        windows
        |> List.fold
            (fun plan (name, w) ->
                let partition = w.Partition |> List.map (fun p -> fresh "part", p)
                let orders = w.Orders |> List.map (fun o -> fresh "peer", o)
                let keys = (partition |> List.map fst) @ (orders |> List.map fst)
                let keyColumns = keys |> List.map (fun k -> k, col k)
                let window = over (partition |> List.map (fst >> col)) (orders |> List.map (fun (n, o) -> { o with Expr = col n }))
                let partials = ResizeArray<string * ScalarExpr>()
                // Each running aggregate over the groups of peers: its column, its value and whether it counts (0 over no
                // rows, where the others are null).
                let runs = ResizeArray<string * ScalarExpr * bool>()
                let run (partial: ScalarExpr) (counts: bool) (value: ScalarExpr -> ScalarExpr) =
                    let column = fresh "peers"
                    partials.Add((column, partial))
                    let name = fresh "run"
                    runs.Add((name, value (col column), counts))
                    col name
                let rec overPeers (e: ScalarExpr) =
                    match e with
                    | ScalarExpr.Aggregation((AggKind.Sum | AggKind.Mean), _, _) -> inRunning schema e |> ScalarExprOps.mapChildren overPeers
                    | ScalarExpr.Aggregation((AggKind.Len | AggKind.Count), _, _) -> run e true (fun c -> window (fn ScalarFunction.CumSum [ c; bool false ]))
                    // The row's last peer; with nulls left out the last value of the peers so far.
                    | ScalarExpr.Aggregation(AggKind.Last, _, _) -> run e false id
                    | ScalarExpr.Aggregation(AggKind.LastNonNull, _, _) -> run e false (fun c -> window (fn ScalarFunction.ForwardFill [ c ]))
                    | ScalarExpr.Aggregation(kind, Some argument, _) -> run e false (fun c -> running kind (SchemaInference.inferScalarType schema argument) c window)
                    | _ -> ScalarExprOps.mapChildren overPeers e
                let value = overPeers w.Value
                let peers =
                    LogicalPlan.GroupBy(
                        shared,
                        (partition |> List.map (fun (n, p) -> ScalarExpr.Alias(p, n))) @ (orders |> List.map (fun (n, o) -> ScalarExpr.Alias(o.Expr, n))),
                        List.ofSeq partials,
                        None,
                        false)
                let runningPeers = LogicalPlan.Project(peers, keyColumns @ (runs |> Seq.map (fun (n, v, _) -> n, v) |> List.ofSeq))
                let countsZero (counts: bool) (e: ScalarExpr) = if counts then orZero e else e
                let framed =
                    match w.Shift, w.Reach with
                    | 0L, None -> runningPeers
                    // GROUPS: the running values `shift` groups later (past the end the last one) or earlier.
                    | shift, None ->
                        // Past the partition's end (where a test that is never null, moved alike, is null) the last group's
                        // value: a partition of few groups may lie past its end on every group.
                        let outside = isNull (window (moved shift (isNull (col keys.Head))))
                        let value (n: string, _, counts) =
                            let shifted = window (moved shift (col n))
                            n, countsZero counts (if shift > 0L then ScalarExpr.Conditional(outside, window (aggregate AggKind.Last (col n)), shifted) else shifted)
                        LogicalPlan.Project(runningPeers, keyColumns @ (runs |> Seq.map value |> List.ofSeq))
                    // RANGE: the running values of the last group whose index is at most the row's plus `reach` (a null
                    // key's own: nulls sit beyond every reach), in its partition: an as-of join of the groups, sorted by the
                    // index, with themselves. That join matches no null partition key, so partitions are matched by their
                    // dense rank.
                    | _, Some reach ->
                        let index = col (fst orders.Head)
                        let partitionId = fresh "partition"
                        let identified =
                            let id =
                                match partition with
                                | [] -> long 0L
                                | parts ->
                                    let key =
                                        match parts with
                                        | [ (n, _) ] -> col n
                                        | several -> fn ScalarFunction.AsStruct (several |> List.map (fst >> col))
                                    fn ScalarFunction.FillNull [ asLong (fn (ScalarFunction.Rank(RankMethod.Dense, None)) [ key; bool false ]); long 0L ]
                            let withId = LogicalPlan.WithColumns(runningPeers, [ partitionId, id ])
                            LogicalPlan.Shared(nextShared (), LogicalPlan.Sort(withId, [ ascending index ]))
                        let probe = fresh "probe"
                        let isNullKey = ScalarExpr.Binary(BinaryOp.GtEq, ScalarExpr.Unary(UnaryOp.Abs, index), long beyondValues)
                        let reached = ScalarExpr.Conditional(isNullKey, index, ScalarExpr.Binary(BinaryOp.Add, index, long reach))
                        let left = LogicalPlan.Project(identified, keyColumns @ [ partitionId, col partitionId; probe, reached ])
                        let renamed = runs |> Seq.map (fun (n, _, counts) -> n, fresh "reached", counts) |> List.ofSeq
                        let rightId = fresh "partition"
                        let rightIndex = fresh "index"
                        let right =
                            LogicalPlan.Project(identified, [ rightId, col partitionId; rightIndex, index ] @ (renamed |> List.map (fun (n, r, _) -> r, col n)))
                        let joined =
                            LogicalPlan.JoinAsOf(
                                left,
                                right,
                                { How = AsofKind.Left
                                  LeftOn = col probe
                                  RightOn = col rightIndex
                                  LeftBy = [ col partitionId ]
                                  RightBy = [ col rightId ]
                                  Strategy = AsofStrategy.Backward
                                  Tolerance = None
                                  AllowEq = true
                                  InputsInOrder = true
                                  MaintainOrder = true
                                  Suffix = None })
                        LogicalPlan.Project(joined, keyColumns @ (renamed |> List.map (fun (n, r, counts) -> n, countsZero counts (col r))))
                let values = LogicalPlan.Project(framed, keyColumns @ [ name, value ])
                LogicalPlan.Join(
                    plan,
                    values,
                    w.Partition @ (w.Orders |> List.map (fun o -> o.Expr)),
                    keys |> List.map col,
                    JoinKind.Left,
                    None,
                    JoinKeyCoalescing.KeepBoth,
                    true,
                    true))
            shared

    /// What the windows of one node need beside its input's columns: columns computed beneath the node, and the windows as
    /// they read them.
    type private Beneath(input: LogicalPlan, fresh: string -> string, nextShared: unit -> int) =
        let schema = lazy SchemaInference.inferPlanSchema input
        let staged = ResizeArray<string * ScalarExpr>()
        let peers = ResizeArray<string * PeerWindow>()
        let mutable rowNumber: string option = None
        let known = Dictionary<ScalarExpr, ScalarExpr>()

        /// The input with the columns, once the windows are known.
        member _.Plan() =
            let numbered =
                match rowNumber with
                | Some name -> LogicalPlan.WithRowIndex(input, name, Some 0u)
                | None -> input
            let joined = if peers.Count = 0 then numbered else joinPeers fresh nextShared numbered (List.ofSeq peers)
            if staged.Count = 0 then joined else LogicalPlan.WithColumns(joined, List.ofSeq staged)

        member private _.TypeOf(e: ScalarExpr) = SchemaInference.inferScalarType schema.Value e

        /// A computed value as a column.
        member private _.Staged(e: ScalarExpr) =
            match staged |> Seq.tryFind (fun (_, held) -> held = e) with
            | Some(name, _) -> col name
            | None ->
                let name = fresh "frame"
                staged.Add((name, e))
                col name

        member private _.ByPeers(w: PeerWindow) =
            let name = fresh "range"
            peers.Add((name, w))
            col name

        /// An order of rows: the window's, or the input's where it has none.
        member private _.RowOrder(orders: SortOrder list) =
            if not orders.IsEmpty then orders
            else
                if rowNumber.IsNone then rowNumber <- Some(fresh "row")
                [ ascending (col rowNumber.Value) ]

        /// The rows' rank in the window's order: that of a key that holds the order, each order key as its dense rank over
        /// all rows in its own direction with nulls at their end (a null's rank is null), several of them as one struct.
        member private this.Ranked(method: RankMethod, partition: ScalarExpr list, orders: SortOrder list) =
            let dense (order: SortOrder) =
                let rank = asLong (fn (ScalarFunction.Rank(RankMethod.Dense, None)) [ order.Expr; bool order.Descending ])
                ScalarExpr.Function(ScalarFunction.FillNull, [ rank; long (if order.NullsLast then Int64.MaxValue else 0L) ], LogicalTypes.Int64)
            let key =
                match (if method = RankMethod.Ordinal then this.RowOrder orders else orders) with
                | [] -> this.Staged(long 0L)
                | [ single ] -> dense single
                | several -> fn ScalarFunction.AsStruct (several |> List.mapi (fun i o -> ScalarExpr.Alias(dense o, $"k{i}")))
            let rank = fn (ScalarFunction.Rank(method, None)) [ key; bool false ]
            if partition.IsEmpty then rank else over partition [] rank

        /// The order key of a RANGE frame as an ascending index in the units of its distances, nulls at the end `nullsLast`
        /// puts them.
        member private this.KeyIndex(order: SortOrder, nullsLast: bool) =
            let units =
                match this.TypeOf order.Expr with
                | LogicalType.Arrow(:? Decimal128Type as d) as t ->
                    asLong (ScalarExpr.Binary(BinaryOp.Multiply, order.Expr, ScalarExpr.Cast(lit (LiteralValue.Decimal(pown 10m d.Scale)), t, false)))
                // An integer as itself, a date as its days, a timestamp as its units.
                | _ -> asLong order.Expr
            let signed = if order.Descending then ScalarExpr.Unary(UnaryOp.Negate, units) else units
            ScalarExpr.Function(ScalarFunction.FillNull, [ signed; long (if nullsLast then beyondValues else -beyondValues) ], LogicalTypes.Int64)

        /// `e` over the rows whose `index` (ascending in the window's order) lies from `start` to `finish` after the row's.
        /// The rows are ordered by the index, so where the nulls go is the index's affair alone.
        member private this.Rolling(partition: ScalarExpr list, index: ScalarExpr, start: int64, finish: int64, e: ScalarExpr) =
            let index = this.Staged index
            over partition [ ascending index ] (fn (ScalarFunction.RollingWindow(start - 1L, finish - start + 1L)) [ e; index ])

        /// `e` over a frame bounded at both ends.
        member private this.Bounded(partition: ScalarExpr list, orders: SortOrder list, unit: FrameUnit, start: int64, finish: int64, e: ScalarExpr) =
            match unit with
            | FrameUnit.Rows -> this.Rolling(partition, asLong (this.Ranked(RankMethod.Ordinal, partition, orders)), start, finish, e)
            // All rows are peers: a frame without them (`simplest`).
            | FrameUnit.Groups when orders.IsEmpty -> this.Rolling(partition, long 0L, start, finish, e)
            | FrameUnit.Groups -> this.Rolling(partition, asLong (this.Ranked(RankMethod.Dense, partition, orders)), start, finish, e)
            | FrameUnit.Range ->
                let frame = this.Rolling(partition, this.KeyIndex(orders.Head, true), start, finish, e)
                if start <= 0L && finish >= 0L then frame
                // A null's frame is its peers whatever the distances, which leave its own place out here.
                else ScalarExpr.Conditional(isNull orders.Head.Expr, over (partition @ [ orders.Head.Expr ]) [] e, frame)

        /// An aggregate over the rows from the partition's start to `shift` rows after the row: its running value, moved
        /// (past the end the last one, before the start none, a count 0).
        member private this.RowsUpTo(partition: ScalarExpr list, orders: SortOrder list, shift: int64, e: ScalarExpr) : ScalarExpr =
            let window = over partition orders
            // A test that is never null, moved, is null where the frame ends outside the partition.
            let outside = lazy isNull (window (moved shift (isNull orders.Head.Expr)))
            let upTo (inner: ScalarExpr) =
                if shift = 0L then window inner
                elif shift > 0L then ScalarExpr.Conditional(outside.Value, window (aggregate AggKind.Last inner), window (moved shift inner))
                else window (moved shift inner)
            let count (x: ScalarExpr) = if shift < 0L then orZero (upTo (counted x)) else upTo (counted x)
            match e with
            | ScalarExpr.Aggregation((AggKind.Sum | AggKind.Mean), _, _) ->
                inRunning schema.Value e |> ScalarExprOps.mapChildren (fun part -> this.OverAggregates(part, fun a -> this.RowsUpTo(partition, orders, shift, a)))
            | ScalarExpr.Aggregation(AggKind.Len, _, _) -> count (isNull orders.Head.Expr)
            | ScalarExpr.Aggregation(AggKind.Count, Some x, _) -> count x
            // The partition's first row, unless the frame ends before it.
            | ScalarExpr.Aggregation(AggKind.First, Some x, _) ->
                if shift >= 0L then window e else ScalarExpr.Conditional(outside.Value, lit (LiteralValue.Null(this.TypeOf x)), window e)
            // The partition's first value that is not null, once the frame holds one.
            | ScalarExpr.Aggregation(AggKind.FirstNonNull, Some x, _) ->
                ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Gt, asLong (count x), long 0L), window e, lit (LiteralValue.Null(this.TypeOf x)))
            | ScalarExpr.Aggregation(AggKind.Last, Some x, _) -> if shift = 0L then x else upTo x
            | ScalarExpr.Aggregation(AggKind.LastNonNull, Some x, _) -> upTo (fn ScalarFunction.ForwardFill [ x ])
            | ScalarExpr.Aggregation(kind, Some x, _) -> running kind (this.TypeOf x) x upTo
            | _ -> invalidOp "an aggregate without a running value"

        /// `e` over the peers from the partition's start on: an expression over aggregates.
        member private this.PeersUpTo(partition: ScalarExpr list, orders: SortOrder list, shift: int64, reach: int64 option, e: ScalarExpr) : ScalarExpr =
            let byPeers value = this.ByPeers { Partition = partition; Orders = orders; Value = value; Shift = shift; Reach = reach }
            let rec picksFirst (e: ScalarExpr) =
                match e with
                | ScalarExpr.Aggregation((AggKind.First | AggKind.FirstNonNull), _, _) -> true
                | ScalarExpr.Aggregation _ -> false
                | _ -> ScalarExprOps.children e |> List.exists picksFirst
            match e with
            | ScalarExpr.Aggregation(AggKind.First, _, _) -> over partition orders e
            | ScalarExpr.Aggregation(AggKind.FirstNonNull, Some x, _) ->
                let any = ScalarExpr.Binary(BinaryOp.Gt, asLong (byPeers (aggregate AggKind.Count x)), long 0L)
                ScalarExpr.Conditional(any, over partition orders e, lit (LiteralValue.Null(this.TypeOf x)))
            | _ when picksFirst e -> ScalarExprOps.mapChildren (fun part -> this.OverAggregates(part, fun a -> this.PeersUpTo(partition, orders, shift, reach, a))) e
            | _ -> byPeers e

        /// `e` with `replace` in place of its aggregates.
        member private this.OverAggregates(e: ScalarExpr, replace: ScalarExpr -> ScalarExpr) : ScalarExpr =
            match e with
            | ScalarExpr.Aggregation _ -> replace e
            | _ -> ScalarExprOps.mapChildren (fun part -> this.OverAggregates(part, replace)) e

        /// The value of the n-th row before this one (after it for a negative n) whose value is not null.
        member private this.NonNullShift(partition: ScalarExpr list, orders: SortOrder list, x: ScalarExpr, n: int64) =
            let forwards = this.RowOrder orders
            let orders = if n > 0L then forwards else reversed forwards
            if n = 0L then x
            elif abs n = 1L then over partition orders (fn ScalarFunction.ForwardFill [ moved -1L x ])
            else
                // Indexed by the count of values before it, the rows of one index hold one value, the next after them: the
                // rows of index i - n hold the n-th before row i.
                let index = over partition orders (fn ScalarFunction.FillNull [ moved -1L (asLong (counted x)); long 0L ])
                this.Rolling(partition, index, -(abs n), -(abs n), aggregate AggKind.LastNonNull x)

        /// A window's functions of the order, each in its form here, and the rest in a window as it was.
        member private this.InPartition(partition: ScalarExpr list, orders: SortOrder list, e: ScalarExpr) : ScalarExpr =
            let rec holds (e: ScalarExpr) = readsWindowOrder e || (match e with ScalarExpr.Window _ -> false | _ -> ScalarExprOps.children e |> List.exists holds)
            match e with
            | ScalarExpr.Function(ScalarFunction.Rank(method, _), [], _) -> this.Ranked(method, partition, orders)
            | ScalarExpr.Function(ScalarFunction.ShiftNonNull, [ x; ScalarExpr.Literal(LiteralValue.Int64 n) ], _) -> this.NonNullShift(partition, orders, x, n)
            | _ when holds e -> ScalarExprOps.mapChildren (fun part -> this.InPartition(partition, orders, part)) e
            | _ when ScalarExprOps.dependsOnOtherRows e -> over partition orders e
            | _ -> e

        member private this.Expand(e: ScalarExpr, partition: ScalarExpr list, orders: SortOrder list, frame: WindowFrame) : ScalarExpr =
            // The last rows of the frame first: from the row to the end is from the start to the row, backwards.
            let backwards (e: ScalarExpr) =
                this.OverAggregates(e, function
                    | ScalarExpr.Aggregation(kind, x, distinct) ->
                        let kind =
                            match kind with
                            | AggKind.First -> AggKind.Last
                            | AggKind.Last -> AggKind.First
                            | AggKind.FirstNonNull -> AggKind.LastNonNull
                            | AggKind.LastNonNull -> AggKind.FirstNonNull
                            | other -> other
                        ScalarExpr.Aggregation(kind, x, distinct)
                    | other -> other)
            /// Whether the expression reads the row beside its aggregates, which stand alone then; or has none.
            let rec readsRow (e: ScalarExpr) =
                match e with
                | ScalarExpr.Column _ -> true
                | ScalarExpr.Aggregation _ -> false
                | _ -> ScalarExprOps.children e |> List.exists readsRow
            match simplest orders frame with
            | WindowFrame.Between _ when readsRow e || not (ScalarExprOps.containsAggregation e) ->
                this.OverAggregates(e, fun a -> this.Expand(a, partition, orders, frame))
            | WindowFrame.Partition -> this.InPartition(partition, orders, e)
            | WindowFrame.Between(unit, Some start, Some finish) -> this.Bounded(partition, orders, unit, start, finish, e)
            | WindowFrame.Between(unit, None, Some finish) ->
                match unit with
                | FrameUnit.Rows ->
                    let orders = this.RowOrder orders
                    this.OverAggregates(e, fun a -> this.RowsUpTo(partition, orders, finish, a))
                | FrameUnit.Groups -> this.PeersUpTo(partition, orders, finish, None, e)
                | FrameUnit.Range when finish = 0L -> this.PeersUpTo(partition, orders, 0L, None, e)
                | FrameUnit.Range -> this.PeersUpTo(partition, [ ascending (this.KeyIndex(orders.Head, orders.Head.NullsLast)) ], 0L, Some finish, e)
            | WindowFrame.Between(unit, Some start, None) ->
                let orders = match unit with FrameUnit.Rows -> this.RowOrder orders | _ -> orders
                this.Expand(backwards e, partition, reversed orders, WindowFrame.Between(unit, None, Some -start))
            | WindowFrame.Between(_, None, None) -> invalidOp "a frame without an end is the partition"
            | WindowFrame.Excluding _ -> invalidOp "a frame that leaves rows out has no other form"

        /// A window as the node reads it.
        member this.Window(window: ScalarExpr) : ScalarExpr =
            match known.TryGetValue window with
            | true, found -> found
            | _ ->
                match refusal window with
                | Some(reason, _) -> raise (NotSupportedException $"The engine has no window frames, and nothing in place of {LogicalPlanOps.formatScalar window}: f{reason}.")
                | None -> ()
                match window with
                | ScalarExpr.Window(e, partition, orders, frame) ->
                    let expanded = this.Expand(e, partition, orders, frame)
                    known.[window] <- expanded
                    expanded
                | other -> other

    /// Whether a window has another form here than its own.
    let private hasForm (e: ScalarExpr) =
        let rec inOrder (e: ScalarExpr) =
            readsWindowOrder e
            || match e with
               | ScalarExpr.Window _ -> false
               | _ -> ScalarExprOps.children e |> List.exists inOrder
        match e with
        | ScalarExpr.Window(_, _, _, (WindowFrame.Between _ | WindowFrame.Excluding _)) -> true
        | ScalarExpr.Window(inner, _, _, WindowFrame.Partition) -> inOrder inner
        | _ -> false

    /// The plan with every window in a form an engine without frames runs; the same object where it has none to change.
    let expand (plan: LogicalPlan) : LogicalPlan =
        // Each object is looked at once: a value or a subplan in several places has as many paths.
        let holding = Dictionary<ScalarExpr, bool>(HashIdentity.Reference)
        let rec holds (e: ScalarExpr) =
            match holding.TryGetValue e with
            | true, answer -> answer
            | _ ->
                let answer = hasForm e || ScalarExprOps.children e |> List.exists holds
                holding.[e] <- answer
                answer
        let names = ref 0
        let fresh (hint: string) =
            names.Value <- names.Value + 1
            $"{hint}#w{names.Value}"
        let shared =
            lazy
                (let seen = HashSet<LogicalPlan>(HashIdentity.Reference)
                 let rec last (p: LogicalPlan) =
                     if not (seen.Add p) then 0
                     else (match p with LogicalPlan.Shared(id, _) -> id | _ -> 0) :: (LogicalPlanOps.getInputs p |> List.map last) |> List.max
                 ref (last plan))
        let nextShared () =
            let last = shared.Value
            last.Value <- last.Value + 1
            last.Value
        let rec node (plan: LogicalPlan) : LogicalPlan =
            if not (LogicalPlanOps.expressionsOf plan |> List.exists holds) then plan
            else
                match LogicalPlanOps.getInputs plan with
                | [ input ] ->
                    // A window inside another is a column beneath it.
                    let nested = ResizeArray<string * ScalarExpr>()
                    let rec outermost (inside: bool) (e: ScalarExpr) =
                        if not (holds e) then e
                        elif hasForm e && inside then
                            match nested |> Seq.tryFind (fun (_, held) -> held = e) with
                            | Some(name, _) -> col name
                            | None ->
                                let name = fresh "window"
                                nested.Add((name, e))
                                col name
                        else ScalarExprOps.mapChildren (outermost (inside || hasForm e)) e
                    let flat = plan |> LogicalPlanOps.mapExpressions (outermost false)
                    let input' = if nested.Count = 0 then input else node (LogicalPlan.WithColumns(input, List.ofSeq nested))
                    let beneath = Beneath(input', fresh, nextShared)
                    let rec onExpr (e: ScalarExpr) =
                        if not (holds e) then e
                        elif hasForm e then beneath.Window e
                        else ScalarExprOps.mapChildren onExpr e
                    let over = flat |> LogicalPlanOps.mapExpressions onExpr
                    let source = beneath.Plan()
                    if obj.ReferenceEquals(source, input) then over
                    else
                        let over = over |> LogicalPlanOps.mapInputs (fun _ -> source)
                        match plan with
                        | LogicalPlan.Project _
                        | LogicalPlan.GroupBy _
                        | LogicalPlan.GroupingSets _ -> over
                        // The other nodes give their input's columns on.
                        | _ -> LogicalPlan.Project(over, (SchemaInference.inferPlanSchema plan).ColumnNames |> Seq.map (fun c -> c, col c) |> List.ofSeq)
                | _ -> raise (NotSupportedException "A window with a frame, or of the window's order, in a join's condition is not supported.")
        let rewritten = Dictionary<LogicalPlan, LogicalPlan>(HashIdentity.Reference)
        let rec go (p: LogicalPlan) =
            match rewritten.TryGetValue p with
            | true, found -> found
            | _ ->
                let result = p |> LogicalPlanOps.mapInputs go |> node
                rewritten.[p] <- result
                result
        go plan
