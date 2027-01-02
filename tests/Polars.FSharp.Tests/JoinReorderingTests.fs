namespace Polars.FSharp.Tests

open Xunit
open Kaminari.Samidare.IR
open Kaminari.Samidare.IR.Passes

/// Join reordering over hand-built plans, through the complete optimizer (it reorders only what the order analysis frees).
module JoinReorderingTests =

    type private Table(rows: int64 option, schema: LogicalSchema) =
        interface ILogicalTableSource with
            member _.Name = "t"
            member _.Schema = schema
        interface ISourceStatistics with
            member _.EstimatedRows = rows

    let private ints (names: string list) = LogicalSchema.OfFields(names |> List.map (fun n -> n, LogicalTypes.Int32))
    let private factSchema = ints [ "a_key"; "b_key"; "c_key"; "v" ]
    let private aSchema = ints [ "a"; "a_v" ]
    let private bSchema = ints [ "b"; "b_v" ]
    let private cSchema = ints [ "c"; "c_v" ]
    let private scan slot schema = LogicalPlan.Scan(LogicalPlanSource.Slot slot, schema)
    let private fact = scan 0 factSchema
    let private a = scan 1 aSchema
    let private b = scan 2 bSchema
    let private c = scan 3 cSchema

    let private sources (rows: int64 option list) (schemas: LogicalSchema list) =
        List.zip rows schemas
        |> List.map (fun (r, s) -> SourceBinding.Table(Table(r, s)))
        |> Array.ofList

    let private star rows = sources rows [ factSchema; aSchema; bSchema; cSchema ]
    let private withStats = star [ Some 5_000_000L; Some 10_000L; Some 10_000L; Some 10_000L ]

    let private eq name (value: int) = ScalarExpr.Binary(BinaryOp.Eq, col name, ScalarExpr.Literal(LiteralValue.Int32 value))
    let private join l r lk rk = LogicalPlan.Join(l, r, [ col lk ], [ col rk ], JoinKind.Inner, None, JoinKeyCoalescing.Default, false, true)
    let private sum name = ScalarExpr.Aggregation(AggKind.Sum, Some(col name), false)
    /// One row of order-free aggregates: nothing observes its input's order.
    let private total name input = LogicalPlan.Project(input, [ ("total", sum name) ])

    /// Slots in left-to-right leaf order: the order of a left-deep join tree.
    let rec private slots (plan: LogicalPlan) : int list =
        match plan with
        | LogicalPlan.Scan(LogicalPlanSource.Slot i, _) -> [ i ]
        | other -> LogicalPlanOps.getInputs other |> List.collect slots

    /// fact ⋈ a ⋈ b ⋈ c, as written, with b filtered.
    let private written =
        let filteredB = LogicalPlan.Filter(b, eq "b_v" 1)
        join (join (join fact a "a_key" "a") filteredB "b_key" "b") c "c_key" "c"

    [<Fact>]
    let ``The filtered dimension joins the fact table first`` () =
        let result = LogicalOptimizer.optimizeComplete false false withStats (total "v" written)
        Assert.Equal<int list>([ 0; 2; 1; 3 ], slots result)

    type private MeasuredTable(rows: int64, schema: LogicalSchema, columns: Map<string, ColumnStatistics>, ranges: Map<string, float * float>) =
        interface ILogicalTableSource with
            member _.Name = "t"
            member _.Schema = schema
        interface ISourceStatistics with
            member _.EstimatedRows = Some rows
        interface IColumnStatisticsSource with
            member _.TryGetColumnStatistics column = columns.TryFind column
            member _.TryGetColumnRange column =
                ranges.TryFind column |> Option.map (fun (low, high) -> LiteralValue.Float64 low, LiteralValue.Float64 high)

    let private distinct count: ColumnStatistics =
        { NullFraction = Some 0.0; DistinctCount = Some count; Min = None; Max = None; FrequentValues = []; Histogram = None; Origin = StatisticsOrigin.Exact }

    /// fact ⋈ σ(a) ⋈ σ(b) ⋈ c: a's filter keeps 0.1% of a, b's keeps 5% of b.
    let private measuredSources (factKeyHigh: float option) =
        let wide = Map.ofList [ ("a", (0.0, 100_000.0)) ]
        let factRanges =
            match factKeyHigh with
            | Some high -> Map.ofList [ ("a_key", (0.0, high)) ]
            | None -> Map.empty
        [|
            SourceBinding.Table(MeasuredTable(5_000_000L, factSchema, Map.empty, factRanges))
            SourceBinding.Table(MeasuredTable(10_000L, aSchema, Map.ofList [ ("a_v", distinct 1000.0) ], wide))
            SourceBinding.Table(MeasuredTable(10_000L, bSchema, Map.ofList [ ("b_v", distinct 20.0) ], Map.empty))
            SourceBinding.Table(Table(Some 10_000L, cSchema))
        |]

    let private measuredStar =
        join (join (join fact (LogicalPlan.Filter(a, eq "a_v" 1)) "a_key" "a") (LogicalPlan.Filter(b, eq "b_v" 1)) "b_key" "b") c "c_key" "c"

    [<Fact>]
    let ``Column statistics decide which filtered dimension joins first`` () =
        let result = LogicalOptimizer.optimizeComplete false false (measuredSources None) (total "v" measuredStar)
        Assert.Equal<int list>([ 0; 1; 2; 3 ], slots result)

    [<Fact>]
    let ``A dimension the fact table barely uses keeps more of the fact table than its filter suggests`` () =
        let result = LogicalOptimizer.optimizeComplete false false (measuredSources (Some 1000.0)) (total "v" measuredStar)
        Assert.Equal<int list>([ 0; 2; 1; 3 ], slots result)

    [<Fact>]
    let ``An unfiltered dimension wider than the fact table's keys does not count as fanning out`` () =
        let plan = join (join (join fact a "a_key" "a") (LogicalPlan.Filter(b, eq "b_v" 1)) "b_key" "b") c "c_key" "c"
        let result = LogicalOptimizer.optimizeComplete false false (measuredSources (Some 1000.0)) (total "v" plan)
        Assert.Equal<int list>([ 0; 2; 1; 3 ], slots result)

    [<Fact>]
    let ``The rows of a join count only what of a dimension the fact table's keys can reach`` () =
        let rows (high: float option) plan = fst (JoinReordering.estimate (JoinReordering.sourceEstimates (measuredSources high)) plan)
        let filtered = LogicalPlan.Filter(a, eq "a_v" 1) // 10 rows of 10 000
        Assert.Equal(5_000.0, rows None (join fact filtered "a_key" "a"), 3)
        // The fact table's keys span a hundredth of the dimension's: of 100 dimension rows it can meet, 10 are kept.
        Assert.Equal(500_000.0, rows (Some 1000.0) (join fact filtered "a_key" "a"), 3)
        Assert.Equal(500_000.0, rows (Some 1000.0) (join filtered fact "a" "a_key"), 3)
        // Also above another join, and never more rows than the fact table has.
        Assert.Equal(500_000.0, rows (Some 1000.0) (join (join fact c "c_key" "c") filtered "a_key" "a"), 3)
        Assert.Equal(5_000_000.0, rows (Some 1000.0) (join fact a "a_key" "a"), 3)

    [<Fact>]
    let ``Without statistics the filters still decide`` () =
        let result = LogicalOptimizer.optimizeComplete false false (star [ None; None; None; None ]) (total "v" written)
        Assert.Equal(2, (slots result).[1])

    [<Fact>]
    let ``A join whose order is observed keeps its written order`` () =
        Assert.Equal(written, LogicalOptimizer.optimizeComplete false false withStats written)

    [<Fact>]
    let ``Beneath a sort that can tie, joins are reordered only when ties are unspecified`` () =
        let sorted = LogicalPlan.Sort(written, [ { SortOrder.Expr = col "v"; Descending = false; NullsLast = false } ])
        Assert.Equal<int list>([ 0; 1; 2; 3 ], slots (LogicalOptimizer.optimizeComplete false false withStats sorted))
        Assert.Equal<int list>([ 0; 2; 1; 3 ], slots (LogicalOptimizer.optimizeComplete true false withStats sorted))

    [<Fact>]
    let ``Unspecified ties do not free a limit without a sort`` () =
        let limited = LogicalPlan.Limit(written, 0L, 5u)
        Assert.Equal<int list>([ 0; 1; 2; 3 ], slots (LogicalOptimizer.optimizeComplete true false withStats limited))

    [<Fact>]
    let ``A shared subplan is freed only when every consumer leaves its order unobserved`` () =
        let body = LogicalPlan.Shared(0, written)
        let sorted = LogicalPlan.Sort(body, [ { SortOrder.Expr = col "v"; Descending = false; NullsLast = false } ])
        let bothFree = LogicalPlan.Union(sorted, sorted, true)
        Assert.Equal<int list>([ 0; 2; 1; 3; 0; 2; 1; 3 ], slots (LogicalOptimizer.optimizeComplete true false withStats bothFree))

        let oneLimited = LogicalPlan.Union(sorted, LogicalPlan.Limit(body, 0L, 5u), true)
        Assert.Equal<int list>([ 0; 1; 2; 3; 0; 1; 2; 3 ], slots (LogicalOptimizer.optimizeComplete true false withStats oneLimited))

    [<Fact>]
    let ``A filter above an unordered join keeps every column it reads`` () =
        let both = ScalarExpr.Binary(BinaryOp.Gt, col "b_v", col "c_v")
        let result = LogicalOptimizer.optimizeComplete false false withStats (total "v" (LogicalPlan.Filter(written, both)))
        let rec filterAboveBothSides (plan: LogicalPlan) =
            match plan with
            | LogicalPlan.Filter(input, p) when p = both ->
                let leaves = slots input
                List.contains 2 leaves && List.contains 3 leaves
            | other -> LogicalPlanOps.getInputs other |> List.exists filterAboveBothSides
        Assert.True(filterAboveBothSides result, LogicalPlanOps.formatPlan result)

    [<Fact>]
    let ``Columns of the written joins are restored, including a suffixed self-join column`` () =
        let dim2 = scan 2 aSchema
        let selfJoin =
            let first = join fact (LogicalPlan.Filter(a, eq "a_v" 1)) "a_key" "a"
            LogicalPlan.Join(first, dim2, [ col "b_key" ], [ col "a" ], JoinKind.Inner, Some "_right", JoinKeyCoalescing.Default, false, true)
        let withC = join selfJoin c "c_key" "c"
        let plan = total "a_v_right" withC
        let schemas = sources [ Some 5_000_000L; Some 10_000L; Some 10_000L; Some 100L ] [ factSchema; aSchema; aSchema; cSchema ]

        let result = LogicalOptimizer.optimizeComplete false false schemas plan

        let rec reordered (node: LogicalPlan) =
            match node with
            | LogicalPlan.Project(LogicalPlan.Join _, projections) -> Some projections
            | other -> LogicalPlanOps.getInputs other |> List.tryPick reordered
        match reordered result with
        | Some projections ->
            let right = projections |> List.find (fun (name, _) -> name = "a_v_right") |> snd
            Assert.Equal(col "__jr2_a_v", right)
        | None -> failwithf "not reordered: %s" (LogicalPlanOps.formatPlan result)

    [<Fact>]
    let ``Outer joins are opaque, and two relations are left alone`` () =
        let leftJoin = LogicalPlan.Join(join fact a "a_key" "a", b, [ col "b_key" ], [ col "b" ], JoinKind.Left, None, JoinKeyCoalescing.Default, false, true)
        let plan = total "v" leftJoin
        Assert.Equal<int list>([ 0; 1; 2 ], slots (LogicalOptimizer.optimizeComplete false false withStats plan))

    [<Fact>]
    let ``A disconnected join graph keeps its written order`` () =
        // The last join's key belongs to no relation joined before it through an edge between the first two groups.
        let cross = LogicalPlan.Join(join fact a "a_key" "a", b, [], [], JoinKind.Cross, None, JoinKeyCoalescing.Default, false, true)
        let plan = total "v" (join cross c "c_key" "c")
        Assert.Equal<int list>([ 0; 1; 2; 3 ], slots (LogicalOptimizer.optimizeComplete false false withStats plan))

    /// TPC-H's Q5: customers and suppliers of one nation, their orders and lines. Written as `s ⋈ c` on the nation, the
    /// 10,000 suppliers and 150,000 customers would pair up within 25 nations.
    let private nationSources (range: (float * float) option) =
        let ranged name = range |> Option.map (fun r -> Map.ofList [ (name, r) ]) |> Option.defaultValue Map.empty
        [|
            SourceBinding.Table(MeasuredTable(10_000L, ints [ "s_key"; "s_nation" ], Map.empty, ranged "s_nation"))
            SourceBinding.Table(MeasuredTable(150_000L, ints [ "c_key"; "c_nation" ], Map.empty, ranged "c_nation"))
            SourceBinding.Table(MeasuredTable(1_500_000L, ints [ "o_key"; "o_customer" ], Map.empty, Map.empty))
            SourceBinding.Table(MeasuredTable(6_000_000L, ints [ "l_order"; "l_supplier"; "l_v" ], Map.empty, Map.empty))
            SourceBinding.Table(MeasuredTable(25L, ints [ "n_key"; "n_region" ], Map.empty, ranged "n_key"))
        |]

    /// The keys of every join, by its right input's slot.
    let rec private keysBySlot (plan: LogicalPlan) : (int * int) list =
        let own =
            match plan with
            | LogicalPlan.Join(_, right, keys, _, _, _, _, _, _) -> [ List.head (slots right), keys.Length ]
            | _ -> []
        own @ (LogicalPlanOps.getInputs plan |> List.collect keysBySlot)

    [<Fact>]
    let ``Tables that share few key values are not joined on them first`` () =
        let slot i =
            match (nationSources None).[i] with
            | SourceBinding.Table table -> scan i table.Schema
            | SourceBinding.InMemory _ -> failwith "the sources are tables"
        let nation = LogicalPlan.Filter(slot 4, eq "n_region" 2)
        let both =
            LogicalPlan.Join(
                join (join (join (slot 0) nation "s_nation" "n_key") (slot 1) "s_nation" "c_nation") (slot 2) "c_key" "o_customer",
                slot 3, [ col "o_key"; col "s_key" ], [ col "l_order"; col "l_supplier" ], JoinKind.Inner, None, JoinKeyCoalescing.Default, false, true)
        let optimized range = LogicalOptimizer.optimizeComplete false true (nationSources range) (total "l_v" both)
        // The nations' customers, though the query joins them by the suppliers' nation alone, then their orders and lines.
        let result = optimized (Some(0.0, 24.0))
        Assert.Equal<int list>([ 1; 4; 2; 3; 0 ], List.take 5 (slots result))
        // The suppliers last, on their key and on one of the two columns their nation equals.
        Assert.Contains((0, 2), keysBySlot result)

    [<Fact>]
    let ``A short list of keys does not make its key a small domain for other tables`` () =
        let lists =
            [|
                SourceBinding.Table(MeasuredTable(6_000_000L, ints [ "l_order"; "l_part"; "l_v" ], Map.empty, Map.ofList [ ("l_order", (1.0, 6e6)) ]))
                SourceBinding.Table(MeasuredTable(1_500_000L, ints [ "o_key"; "o_v" ], Map.empty, Map.ofList [ ("o_key", (1.0, 6e6)) ]))
                SourceBinding.Table(MeasuredTable(200_000L, ints [ "p_key"; "p_v" ], Map.empty, Map.empty))
                SourceBinding.Table(MeasuredTable(10L, ints [ "w_order" ], Map.empty, Map.ofList [ ("w_order", (5.0, 5e6)) ]))
            |]
        let slot i names = scan i (ints names)
        let plan =
            join (join (join (slot 0 [ "l_order"; "l_part"; "l_v" ]) (slot 2 [ "p_key"; "p_v" ]) "l_part" "p_key") (slot 1 [ "o_key"; "o_v" ]) "l_order" "o_key")
                (slot 3 [ "w_order" ]) "l_order" "w_order"
        // The ten orders in the first join, whichever table they meet: every other table's rows would be read whole.
        let order = slots (LogicalOptimizer.optimizeComplete false true lists (total "l_v" plan))
        Assert.True(List.findIndex ((=) 3) order < 2, $"{order}")

    let private keyed (rows: int64) names ranges =
        SourceBinding.Table(MeasuredTable(rows, LogicalSchema.OfFields(names |> List.map (fun name -> name, LogicalTypes.Int64)), Map.empty, Map.ofList ranges))
    let private read (tables: SourceBinding array) slot =
        match tables.[slot] with
        | SourceBinding.Table table -> scan slot table.Schema
        | SourceBinding.InMemory _ -> failwith "the sources are tables"

    [<Fact>]
    let ``Two fact tables are not joined on their dimension's key without its range`` () =
        // Sales and returns of 18,000 items: joined directly, each sale would meet every return of its item.
        let tables = [| keyed 3_000_000L [ "s_item"; "s_date"; "s_v" ] []; keyed 1_800L [ "d_date"; "d_y" ] []; keyed 18_000L [ "i_item"; "i_v" ] []; keyed 3_000_000L [ "r_item"; "r_flag" ] [] |]
        let returned = LogicalPlan.Filter(LogicalPlan.Filter(read tables 3, eq "r_flag" 1), ScalarExpr.Binary(BinaryOp.Lt, col "r_item", ScalarExpr.Literal(LiteralValue.Int64 900_000L)))
        let plan =
            let both left right leftKey rightKey = LogicalPlan.Join(left, right, [ col leftKey ], [ col rightKey ], JoinKind.Inner, None, JoinKeyCoalescing.KeepBoth, false, true)
            LogicalPlan.Join(
                both (both (read tables 0) (LogicalPlan.Filter(read tables 1, eq "d_y" 1)) "s_date" "d_date") (read tables 2) "s_item" "i_item",
                returned, [ col "i_item" ], [ col "r_item" ], JoinKind.Inner, None, JoinKeyCoalescing.Default, false, true)
        let result = LogicalOptimizer.optimizeComplete false true tables (total "s_v" plan)
        /// The right inputs' tables of the inner joins, the first join first.
        let rec joined (plan: LogicalPlan) : int list =
            match plan with
            | LogicalPlan.Join(left, right, _, _, JoinKind.Inner, _, _, _, _) -> joined left @ [ List.head (slots right) ]
            | LogicalPlan.Join _ -> []
            | other -> LogicalPlanOps.getInputs other |> List.collect joined
        Assert.Equal<int list>([ 1; 2; 3 ], joined result)

    /// Sales of one day, their returns (by customer, item and ticket) in some months, and the catalog's sales of the same item to the same customer: TPC-DS Q17, Q25, Q29.
    let private salesReturnsCatalog () =
        let customers, items = (1.0, 500_000.0), (1.0, 100_000.0)
        let tables =
            [| keyed 28_000_000L [ "s_c"; "s_i"; "s_t"; "s_d"; "s_v" ] [ "s_c", customers; "s_i", items; "s_t", (1.0, 2_400_000.0) ]
               keyed 2_800_000L [ "r_c"; "r_i"; "r_t"; "r_d" ] [ "r_c", customers; "r_i", items; "r_t", (1.0, 2_400_000.0) ]
               keyed 14_000_000L [ "w_c"; "w_i" ] [ "w_c", customers; "w_i", items ]
               keyed 70_000L [ "d_k"; "d_y" ] []
               keyed 70_000L [ "e_k"; "e_y" ] [] |]
        let on left right leftKeys rightKeys = LogicalPlan.Join(left, right, List.map col leftKeys, List.map col rightKeys, JoinKind.Inner, None, JoinKeyCoalescing.KeepBoth, false, true)
        let sold = on (read tables 0) (LogicalPlan.Filter(read tables 3, eq "d_y" 1)) [ "s_d" ] [ "d_k" ]
        let returned = on sold (read tables 1) [ "s_c"; "s_i"; "s_t" ] [ "r_c"; "r_i"; "r_t" ]
        let plan = on (on returned (LogicalPlan.Filter(read tables 4, eq "e_y" 1)) [ "r_d" ] [ "e_k" ]) (read tables 2) [ "r_c"; "r_i" ] [ "w_c"; "w_i" ]
        slots (LogicalOptimizer.optimizeComplete false true tables (total "s_v" plan))

    [<Fact>]
    let ``Tables that share some of the keys by chance are joined before the one that is named by all`` () =
        let order = salesReturnsCatalog ()
        // The returns meet their days first (which keep a tenth of them, and are fewer to build), then the catalog, and the sales last.
        Assert.True(List.findIndex ((=) 1) order < 2 && List.findIndex ((=) 4) order < 2, $"{order}")
        Assert.True(List.findIndex ((=) 2) order < List.findIndex ((=) 0) order, $"{order}")

    [<Fact>]
    let ``Sparse keys of every table are no short lists`` () =
        // Keys drawn from 2^59 values: every table holds few of them, and a dimension still keeps all of the facts.
        let wide name = name, (5.7e17, 1.1e18)
        let tables = [| keyed 10_000_000L [ "f_o"; "f_p"; "f_v" ] [ wide "f_o"; wide "f_p" ]; keyed 1_000L [ "p"; "p_v" ] [ wide "p" ]; keyed 1_000_000L [ "o"; "o_v" ] [ wide "o" ] |]
        let plan = join (join (read tables 0) (read tables 1) "f_p" "p") (LogicalPlan.Filter(read tables 2, eq "o_v" 1)) "f_o" "o"
        Assert.Equal<int list>([ 0; 2; 1 ], slots (LogicalOptimizer.optimizeComplete false true tables (total "f_v" plan)))

    [<Fact>]
    let ``A key that may fail the query stays above the joins beneath it`` () =
        let cast = ScalarExpr.Function(ScalarFunction.CheckedCast, [ col "a_v"; ScalarExprOps.unguarded ], LogicalTypes.Int32)
        let first = join (join fact a "a_key" "a") b "b_key" "b"
        let raising = LogicalPlan.Join(first, LogicalPlan.Filter(c, eq "c_v" 1), [ cast ], [ col "c" ], JoinKind.Inner, None, JoinKeyCoalescing.KeepBoth, false, true)
        Assert.True(ScalarExprOps.raises cast)
        Assert.Equal<int list>([ 0; 1; 2; 3 ], slots (LogicalOptimizer.optimizeComplete false false withStats (total "v" raising)))

    [<Fact>]
    let ``Many tables on one key are ordered in no time`` () =
        let count = 30
        let tables = [| for i in 0 .. count - 1 -> keyed (1000L * int64 (i + 1)) [ $"k{i}"; $"v{i}" ] [ $"k{i}", (1.0, 1e5) ] |]
        let plan = [ 1 .. count - 1 ] |> List.fold (fun plan i -> LogicalPlan.Join(plan, read tables i, [ col "k0" ], [ col $"k{i}" ], JoinKind.Inner, None, JoinKeyCoalescing.KeepBoth, false, true)) (read tables 0)
        let watch = System.Diagnostics.Stopwatch.StartNew()
        LogicalOptimizer.optimizeComplete false true tables (total "v0" plan) |> ignore
        // About 0.1 s; 0.4 s and growing with the fifth power when each step read every edge's estimate anew.
        Assert.True(watch.Elapsed.TotalSeconds < 5.0, $"{watch.Elapsed}")

    // --- the order analysis that frees joins beneath windows ---

    let private partitioned = ints [ "p"; "y"; "v" ]
    let private groups = LogicalPlan.GroupBy(scan 0 partitioned, [ col "p"; col "y" ], [ ("s", sum "v") ], None, true)
    let private asc name = { SortOrder.Expr = col name; Descending = false; NullsLast = false }

    let rec private groupFlags (plan: LogicalPlan) : bool list =
        let own =
            match plan with
            | LogicalPlan.GroupBy(_, _, _, _, maintain) -> [ maintain ]
            | _ -> []
        own @ (LogicalPlanOps.getInputs plan |> List.collect groupFlags)

    [<Fact>]
    let ``A window reading order inside partitions frees groups covered by its partition and the sort`` () =
        let shift = ScalarExpr.Window(col "s", [ col "p" ], [], WindowFrame.Partition)
        let plan = LogicalPlan.WithColumns(LogicalPlan.Sort(groups, [ asc "y" ]), [ ("prev", shift) ])
        let outer = LogicalPlan.Sort(plan, [ asc "p"; asc "y" ])
        Assert.Equal<bool list>([ false ], groupFlags (Kaminari.Samidare.IR.Passes.GroupOrderRelaxation.apply outer))

    [<Fact>]
    let ``A partition that does not cover the keys keeps the group order`` () =
        let shift = ScalarExpr.Window(col "s", [ col "y" ], [], WindowFrame.Partition)
        let plan = LogicalPlan.WithColumns(LogicalPlan.Sort(groups, [ asc "y" ]), [ ("prev", shift) ])
        let outer = LogicalPlan.Sort(plan, [ asc "y" ])
        Assert.Equal<bool list>([ true ], groupFlags (Kaminari.Samidare.IR.Passes.GroupOrderRelaxation.apply outer))
