namespace Polars.FSharp.Tests

open Xunit
open Kaminari.Samidare.IR
open Kaminari.Samidare.IR.ScalarExprOps
open Kaminari.Samidare.IR.Passes

/// SemiJoinReduction over hand-built plans: which tables get a semi join with the selective table.
module SemiJoinReductionTests =

    type private Table(name: string, schema: LogicalSchema, rows: int64) =
        interface ILogicalTableSource with
            member _.Name = name
            member _.Schema = schema
        interface ISourceStatistics with
            member _.EstimatedRows = Some rows

    let private factSchema = LogicalSchema.OfFields [ ("f_k", LogicalTypes.Int32); ("f_t", LogicalTypes.Int32); ("f_v", LogicalTypes.Int32) ]
    let private returnSchema = LogicalSchema.OfFields [ ("r_k", LogicalTypes.Int32); ("r_t", LogicalTypes.Int32) ]
    let private dimSchema = LogicalSchema.OfFields [ ("d_k", LogicalTypes.Int32); ("d_a", LogicalTypes.Int32); ("d_b", LogicalTypes.Int32) ]

    let private sources =
        [|
            SourceBinding.Table(Table("facts", factSchema, 5_000_000L))
            SourceBinding.Table(Table("returns", returnSchema, 500_000L))
            SourceBinding.Table(Table("dims", dimSchema, 26_000L))
        |]

    let private facts = LogicalPlan.Scan(LogicalPlanSource.Slot 0, factSchema)
    let private returns = LogicalPlan.Scan(LogicalPlanSource.Slot 1, returnSchema)
    let private dims = LogicalPlan.Scan(LogicalPlanSource.Slot 2, dimSchema)

    let private eq name (value: int) = ScalarExpr.Binary(BinaryOp.Eq, col name, ScalarExpr.Literal(LiteralValue.Int32 value))

    /// Keeps about 1% of the table by the fixed selectivities.
    let private selective = LogicalPlan.Filter(LogicalPlan.Filter(dims, eq "d_a" 1), eq "d_b" 2)

    let private inner left right leftKey rightKey =
        LogicalPlan.Join(left, right, [ col leftKey ], [ col rightKey ], JoinKind.Inner, None, JoinKeyCoalescing.Default, false, true)

    let private semi input key =
        LogicalPlan.Join(input, selective, [ col key ], [ col "d_k" ], JoinKind.Semi, None, JoinKeyCoalescing.Default, false, true)

    [<Fact>]
    let ``An expensive join is reduced on both sides through its key equality`` () =
        let plan = inner (inner facts returns "f_k" "r_k") selective "f_k" "d_k"

        let expected = inner (inner (semi facts "f_k") (semi returns "r_k") "f_k" "r_k") selective "f_k" "d_k"
        Assert.Equal(expected, SemiJoinReduction.apply sources plan)

    [<Fact>]
    let ``A key that is not the join key reduces only its own side`` () =
        let plan = inner (inner facts returns "f_t" "r_t") selective "f_k" "d_k"

        let expected = inner (inner (semi facts "f_k") returns "f_t" "r_t") selective "f_k" "d_k"
        Assert.Equal(expected, SemiJoinReduction.apply sources plan)

    [<Fact>]
    let ``A grouping on the key is reduced beneath it`` () =
        let grouped = LogicalPlan.GroupBy(facts, [ ScalarExpr.Alias(col "f_k", "key") ], [ "total", ScalarExpr.Aggregation(AggKind.Sum, Some(col "f_v"), false) ], None, true)
        let plan = inner grouped selective "key" "d_k"

        let reduced = LogicalPlan.GroupBy(semi facts "f_k", [ ScalarExpr.Alias(col "f_k", "key") ], [ "total", ScalarExpr.Aggregation(AggKind.Sum, Some(col "f_v"), false) ], None, true)
        Assert.Equal(inner reduced selective "key" "d_k", SemiJoinReduction.apply sources plan)

    [<Fact>]
    let ``A grouping on another column is left alone`` () =
        let grouped = LogicalPlan.GroupBy(facts, [ col "f_k" ], [ "f_t", ScalarExpr.Aggregation(AggKind.Sum, Some(col "f_t"), false) ], None, true)
        let plan = inner grouped selective "f_t" "d_k"

        Assert.Equal(plan, SemiJoinReduction.apply sources plan)

    /// To know its keys costs more than the rows they would leave out.
    [<Fact>]
    let ``A selective table does not reduce tables of fewer rows than its own`` () =
        let few = LogicalPlan.Filter(LogicalPlan.Filter(facts, eq "f_t" 1), eq "f_v" 2)
        let plan = inner (inner returns dims "r_k" "d_k") few "r_k" "f_k"
        Assert.Equal(plan, SemiJoinReduction.apply sources plan)

    [<Fact>]
    let ``A table directly joined with the selective table is left alone`` () =
        let plan = inner facts selective "f_k" "d_k"

        Assert.Equal(plan, SemiJoinReduction.apply sources plan)

    [<Fact>]
    let ``A table with a weak filter does not reduce`` () =
        let weak = LogicalPlan.Filter(dims, ScalarExpr.Unary(UnaryOp.IsNotNull, col "d_a"))
        let plan = inner (inner facts returns "f_k" "r_k") weak "f_k" "d_k"

        Assert.Equal(plan, SemiJoinReduction.apply sources plan)

    [<Fact>]
    let ``A single equality is too weak to reduce`` () =
        let plan = inner (inner facts returns "f_k" "r_k") (LogicalPlan.Filter(dims, eq "d_a" 1)) "f_k" "d_k"

        Assert.Equal(plan, SemiJoinReduction.apply sources plan)

    let private compare op name (value: int) = ScalarExpr.Binary(op, col name, ScalarExpr.Literal(LiteralValue.Int32 value))

    let private reducedBy (filter: LogicalPlan) =
        let plan = inner (inner facts returns "f_t" "r_t") filter "f_k" "d_k"
        let semiFacts = LogicalPlan.Join(facts, filter, [ col "f_k" ], [ col "d_k" ], JoinKind.Semi, None, JoinKeyCoalescing.Default, false, true)
        Assert.Equal(inner (inner semiFacts returns "f_t" "r_t") filter "f_k" "d_k", SemiJoinReduction.apply sources plan)

    let private notReducedBy (filter: LogicalPlan) =
        let plan = inner (inner facts returns "f_t" "r_t") filter "f_k" "d_k"
        Assert.Equal(plan, SemiJoinReduction.apply sources plan)

    [<Fact>]
    let ``A range bounded on both sides reduces`` () =
        reducedBy (LogicalPlan.Filter(LogicalPlan.Filter(dims, compare BinaryOp.GtEq "d_a" 1), compare BinaryOp.LtEq "d_a" 9))

    [<Fact>]
    let ``A range in one conjunction reduces`` () =
        reducedBy (LogicalPlan.Filter(dims, ScalarExpr.Binary(BinaryOp.And, compare BinaryOp.Gt "d_a" 1, compare BinaryOp.Lt "d_a" 9)))

    [<Fact>]
    let ``A range written with the literal first reduces`` () =
        let literalFirst op = ScalarExpr.Binary(op, ScalarExpr.Literal(LiteralValue.Int32 1), col "d_a")
        reducedBy (LogicalPlan.Filter(LogicalPlan.Filter(dims, literalFirst BinaryOp.LtEq), compare BinaryOp.Lt "d_a" 9))

    [<Fact>]
    let ``A bound on one side only does not reduce`` () =
        notReducedBy (LogicalPlan.Filter(dims, compare BinaryOp.GtEq "d_a" 1))

    [<Fact>]
    let ``Bounds on two columns do not reduce`` () =
        notReducedBy (LogicalPlan.Filter(LogicalPlan.Filter(dims, compare BinaryOp.GtEq "d_a" 1), compare BinaryOp.LtEq "d_b" 9))

    [<Fact>]
    let ``Two lower bounds on one column do not reduce`` () =
        notReducedBy (LogicalPlan.Filter(LogicalPlan.Filter(dims, compare BinaryOp.GtEq "d_a" 1), compare BinaryOp.Gt "d_a" 5))

    [<Fact>]
    let ``A filter reading other rows stops the reduction`` () =
        let ranked = ScalarExpr.Binary(BinaryOp.Eq, ScalarExpr.Window(col "f_v", [ col "f_t" ], [], WindowFrame.Partition), ScalarExpr.Literal(LiteralValue.Int32 1))
        let plan = inner (LogicalPlan.Filter(inner facts returns "f_k" "r_k", ranked)) selective "f_k" "d_k"

        Assert.Equal(plan, SemiJoinReduction.apply sources plan)

    [<Fact>]
    let ``A shared subplan is reduced in a copy of its own for one consumer`` () =
        // The other consumers keep the shared subplan as it is.
        let plan = inner (LogicalPlan.Shared(0, inner facts returns "f_k" "r_k")) selective "f_k" "d_k"

        let expected = inner (inner (semi facts "f_k") (semi returns "r_k") "f_k" "r_k") selective "f_k" "d_k"
        Assert.Equal(expected, SemiJoinReduction.apply sources plan)

    type private MeasuredTable(name: string, schema: LogicalSchema, rows: int64, column: string, statistics: ColumnStatistics, ranges: (string * (LiteralValue * LiteralValue)) list) =
        interface ILogicalTableSource with
            member _.Name = name
            member _.Schema = schema
        interface ISourceStatistics with
            member _.EstimatedRows = Some rows
        interface IColumnStatisticsSource with
            member _.TryGetColumnStatistics requested = if requested = column then Some statistics else None
            member _.TryGetColumnRange requested = ranges |> List.tryFind (fst >> (=) requested) |> Option.map snd

    let private measuredDims =
        let statistics: ColumnStatistics =
            { NullFraction = Some 0.0; DistinctCount = Some 100.0; Min = None; Max = None; FrequentValues = []; Histogram = None; Origin = StatisticsOrigin.Exact }
        SourceBinding.Table(MeasuredTable("dims", dimSchema, 26_000L, "d_a", statistics, []))

    /// One equality, which only its statistics show to be selective.
    let private measured = LogicalPlan.Filter(dims, eq "d_a" 1)

    let private semiByMeasured input key =
        LogicalPlan.Join(input, measured, [ col key ], [ col "d_k" ], JoinKind.Semi, None, JoinKeyCoalescing.Default, false, true)

    [<Fact>]
    let ``A table selective by its statistics reduces past a large join`` () =
        let plan = inner (inner facts returns "f_t" "r_t") measured "f_k" "d_k"

        let expected = inner (inner (semiByMeasured facts "f_k") returns "f_t" "r_t") measured "f_k" "d_k"
        Assert.Equal(expected, SemiJoinReduction.apply [| sources.[0]; sources.[1]; measuredDims |] plan)

    let private dimsWithKeyRange =
        let statistics: ColumnStatistics =
            { NullFraction = Some 0.0; DistinctCount = Some 100.0; Min = None; Max = None; FrequentValues = []; Histogram = None; Origin = StatisticsOrigin.Exact }
        let keys = [ "d_k", (LiteralValue.Float64 0.0, LiteralValue.Float64 1000.0) ]
        SourceBinding.Table(MeasuredTable("dims", dimSchema, 26_000L, "d_a", statistics, keys))

    let private factsWithKeyRange (high: float) =
        let unused: ColumnStatistics =
            { NullFraction = None; DistinctCount = None; Min = None; Max = None; FrequentValues = []; Histogram = None; Origin = StatisticsOrigin.Exact }
        SourceBinding.Table(MeasuredTable("facts", factSchema, 5_000_000L, "", unused, [ "f_k", (LiteralValue.Float64 0.0, LiteralValue.Float64 high) ]))

    /// Keeps one row in 1000, which only its statistics show, on a table of its own.
    let private strongFilter = LogicalPlan.Filter(returns, eq "r_t" 1)

    let private measuredReturns (distinctValues: float) =
        let statistics: ColumnStatistics =
            { NullFraction = Some 0.0; DistinctCount = Some distinctValues; Min = None; Max = None; FrequentValues = []; Histogram = None; Origin = StatisticsOrigin.Exact }
        SourceBinding.Table(MeasuredTable("returns", returnSchema, 500_000L, "r_t", statistics, []))

    let private passingFilter = inner (inner facts strongFilter "f_t" "r_t") measured "f_k" "d_k"

    [<Fact>]
    let ``A reduction does not pass a join that keeps fewer rows`` () =
        Assert.Equal(passingFilter, SemiJoinReduction.apply [| sources.[0]; measuredReturns 1000.0; measuredDims |] passingFilter)

    [<Fact>]
    let ``A reduction passes a join that keeps more rows`` () =
        let expected = inner (inner (semiByMeasured facts "f_k") strongFilter "f_t" "r_t") measured "f_k" "d_k"
        Assert.Equal(expected, SemiJoinReduction.apply [| sources.[0]; measuredReturns 10.0; measuredDims |] passingFilter)

    let private semiByStrong =
        LogicalPlan.Join(facts, strongFilter, [ col "f_t" ], [ col "r_t" ], JoinKind.Semi, None, JoinKeyCoalescing.Default, false, true)

    let private overExistingSemi = inner (inner semiByStrong returns "f_t" "r_t") measured "f_k" "d_k"

    [<Fact>]
    let ``A weaker reduction stays above a stronger one`` () =
        let expected = inner (inner (semiByMeasured semiByStrong "f_k") returns "f_t" "r_t") measured "f_k" "d_k"
        Assert.Equal(expected, SemiJoinReduction.apply [| sources.[0]; measuredReturns 1000.0; measuredDims |] overExistingSemi)

    [<Fact>]
    let ``A stronger reduction goes beneath a weaker one`` () =
        let deeper = LogicalPlan.Join(semiByMeasured facts "f_k", strongFilter, [ col "f_t" ], [ col "r_t" ], JoinKind.Semi, None, JoinKeyCoalescing.Default, false, true)
        let expected = inner (inner deeper returns "f_t" "r_t") measured "f_k" "d_k"
        Assert.Equal(expected, SemiJoinReduction.apply [| sources.[0]; measuredReturns 10.0; measuredDims |] overExistingSemi)

    [<Fact>]
    let ``A fact table using most of the dimension's keys is reduced`` () =
        let plan = inner (inner facts returns "f_t" "r_t") measured "f_k" "d_k"

        let expected = inner (inner (semiByMeasured facts "f_k") returns "f_t" "r_t") measured "f_k" "d_k"
        Assert.Equal(expected, SemiJoinReduction.apply [| factsWithKeyRange 1000.0; sources.[1]; dimsWithKeyRange |] plan)

    [<Fact>]
    let ``A fact table using few of the dimension's keys is not reduced`` () =
        let plan = inner (inner facts returns "f_t" "r_t") measured "f_k" "d_k"
        Assert.Equal(plan, SemiJoinReduction.apply [| factsWithKeyRange 10.0; sources.[1]; dimsWithKeyRange |] plan)

    [<Fact>]
    let ``A table selective by its statistics does not reduce past a small join`` () =
        let small = SourceBinding.Table(Table("returns", returnSchema, 5_000L))
        let plan = inner (inner facts returns "f_t" "r_t") measured "f_k" "d_k"
        Assert.Equal(plan, SemiJoinReduction.apply [| sources.[0]; small; measuredDims |] plan)

    [<Fact>]
    let ``A left join alone is worth reducing`` () =
        let leftJoin input = LogicalPlan.Join(input, returns, [ col "f_k" ], [ col "r_k" ], JoinKind.Left, Some "_right", JoinKeyCoalescing.Default, false, true)

        Assert.Equal(inner (leftJoin (semi facts "f_k")) selective "f_k" "d_k", SemiJoinReduction.apply sources (inner (leftJoin facts) selective "f_k" "d_k"))

    let private distinctKeys input = LogicalPlan.Distinct(LogicalPlan.Project(input, [ "key", col "f_k" ]), None, DistinctKeep.First, false)
    let private joinOnKey left right = inner left right "d_k" "key"

    let private semiByKeys (keys: LogicalPlan) input key =
        LogicalPlan.Join(input, keys, [ col key ], [ col "d_k" ], JoinKind.Semi, None, JoinKeyCoalescing.Default, false, true)

    [<Fact>]
    let ``A small left input filters an expensive right input`` () =
        let plan = joinOnKey selective (distinctKeys (inner facts returns "f_k" "r_k"))

        let shared = LogicalPlan.Shared(0, selective)
        let keys = LogicalPlan.Project(shared, [ "d_k", col "d_k" ])
        let expected = joinOnKey shared (distinctKeys (inner (semiByKeys keys facts "f_k") (semiByKeys keys returns "r_k") "f_k" "r_k"))
        Assert.Equal(expected, SemiJoinReduction.apply sources plan)

    [<Fact>]
    let ``A shared table on the right is filtered above the shared node`` () =
        let sharedFacts = LogicalPlan.Shared(4, facts)
        let plan = joinOnKey selective (distinctKeys (inner sharedFacts returns "f_k" "r_k"))

        let shared = LogicalPlan.Shared(5, selective)
        let keys = LogicalPlan.Project(shared, [ "d_k", col "d_k" ])
        let expected = joinOnKey shared (distinctKeys (inner (semiByKeys keys sharedFacts "f_k") (semiByKeys keys returns "r_k") "f_k" "r_k"))
        Assert.Equal(expected, SemiJoinReduction.apply sources plan)

    [<Fact>]
    let ``A semi join's small left input filters an expensive right input`` () =
        let semiOnKey left right = LogicalPlan.Join(left, right, [ col "d_k" ], [ col "key" ], JoinKind.Semi, None, JoinKeyCoalescing.Default, false, true)
        let plan = semiOnKey selective (distinctKeys (inner facts returns "f_k" "r_k"))

        let shared = LogicalPlan.Shared(0, selective)
        let keys = LogicalPlan.Project(shared, [ "d_k", col "d_k" ])
        let expected = semiOnKey shared (distinctKeys (inner (semiByKeys keys facts "f_k") (semiByKeys keys returns "r_k") "f_k" "r_k"))
        Assert.Equal(expected, SemiJoinReduction.apply sources plan)

    [<Fact>]
    let ``A shared plan on the right joining on the key is copied for the consumer and reduced`` () =
        let sharedJoin = LogicalPlan.Shared(4, inner facts returns "f_k" "r_k")
        let plan = joinOnKey selective (distinctKeys sharedJoin)

        let shared = LogicalPlan.Shared(5, selective)
        let keys = LogicalPlan.Project(shared, [ "d_k", col "d_k" ])
        let expected = joinOnKey shared (distinctKeys (inner (semiByKeys keys facts "f_k") (semiByKeys keys returns "r_k") "f_k" "r_k"))
        Assert.Equal(expected, SemiJoinReduction.apply sources plan)

    [<Fact>]
    let ``A shared plan whose copy would filter a table near the key set's size is left alone`` () =
        // About 5,000 return keys against 26,000 dimension rows: the copy would compute most of the shared plan again.
        let returnKeys = LogicalPlan.Filter(LogicalPlan.Filter(returns, eq "r_t" 1), eq "r_t" 2)
        let plan = inner returnKeys (distinctKeys (LogicalPlan.Shared(4, inner facts dims "f_k" "d_k"))) "r_k" "key"
        Assert.Equal(plan, SemiJoinReduction.apply sources plan)

    [<Fact>]
    let ``A right input with nothing expensive is left alone`` () =
        let plan = joinOnKey selective (distinctKeys facts)
        Assert.Equal(plan, SemiJoinReduction.apply sources plan)

    [<Fact>]
    let ``A left input not much smaller than the table is left alone`` () =
        let plan = inner returns (distinctKeys (inner facts returns "f_k" "r_k")) "r_k" "key"
        Assert.Equal(plan, SemiJoinReduction.apply sources plan)

    [<Fact>]
    let ``A right input with the key on one side of its join only is left alone`` () =
        let plan = joinOnKey selective (distinctKeys (inner facts returns "f_t" "r_t"))
        Assert.Equal(plan, SemiJoinReduction.apply sources plan)

    [<Fact>]
    let ``A left join reduces its left side only`` () =
        let leftJoin = LogicalPlan.Join(inner facts returns "f_t" "r_t", returns, [ col "f_k" ], [ col "r_k" ], JoinKind.Left, Some "_right", JoinKeyCoalescing.Default, false, true)
        let plan = inner leftJoin selective "f_k" "d_k"

        let reducedLeft = inner (semi facts "f_k") returns "f_t" "r_t"
        let expected =
            inner (LogicalPlan.Join(reducedLeft, returns, [ col "f_k" ], [ col "r_k" ], JoinKind.Left, Some "_right", JoinKeyCoalescing.Default, false, true)) selective "f_k" "d_k"
        Assert.Equal(expected, SemiJoinReduction.apply sources plan)

    /// A range of the dimension's column, which counts as selective whatever its fixed selectivities say.
    let private dimRange =
        let bound op (value: int) = ScalarExpr.Binary(op, col "d_a", ScalarExpr.Literal(LiteralValue.Int32 value))
        LogicalPlan.Filter(LogicalPlan.Filter(dims, bound BinaryOp.GtEq 1), bound BinaryOp.LtEq 3)

    let private totalsByKey input = LogicalPlan.GroupBy(input, [ col "f_k" ], [ "t", ScalarExpr.Aggregation(AggKind.Sum, Some(col "f_v"), false) ], None, true)

    [<Fact>]
    let ``A shared plan reached by a selective table's keys is copied for the consumer and reduced`` () =
        let plan = inner (LogicalPlan.Shared(4, totalsByKey facts)) dimRange "f_k" "d_k"

        let reduced = LogicalPlan.Join(facts, dimRange, [ col "f_k" ], [ col "d_k" ], JoinKind.Semi, None, JoinKeyCoalescing.Default, false, true)
        let expected = inner (totalsByKey reduced) dimRange "f_k" "d_k"
        Assert.Equal(expected, SemiJoinReduction.apply [| factsWithKeyRange 1000.0; sources.[1]; dimsWithKeyRange |] plan)

    [<Fact>]
    let ``A shared plan is not copied for a table that keeps most of its facts`` () =
        // The facts use a hundredth of the dimension's keys: the range may keep all of them.
        let plan = inner (LogicalPlan.Shared(4, totalsByKey facts)) dimRange "f_k" "d_k"
        Assert.Equal(plan, SemiJoinReduction.apply [| factsWithKeyRange 10.0; sources.[1]; dimsWithKeyRange |] plan)

    /// The same range, of the next values.
    let private nextRange =
        let bound op (value: int) = ScalarExpr.Binary(op, col "d_a", ScalarExpr.Literal(LiteralValue.Int32 value))
        LogicalPlan.Filter(LogicalPlan.Filter(dims, bound BinaryOp.GtEq 4), bound BinaryOp.LtEq 6)

    [<Fact>]
    let ``A shared plan that each consumer would copy for keys of its own stays shared, reduced by the keys of all`` () =
        let shared = LogicalPlan.Shared(4, totalsByKey facts)
        let plan = inner (inner shared dimRange "f_k" "d_k") (inner shared nextRange "f_k" "d_k") "t" "t"

        let keys range = LogicalPlan.Project(range, [ "__shared_key", col "d_k" ])
        let ofBoth = LogicalPlan.Union(keys dimRange, keys nextRange, true)
        let reduced = LogicalPlan.Join(facts, ofBoth, [ col "f_k" ], [ col "__shared_key" ], JoinKind.Semi, None, JoinKeyCoalescing.Default, false, true)
        let expected = LogicalPlan.Shared(4, totalsByKey reduced)
        Assert.Equal(
            inner (inner expected dimRange "f_k" "d_k") (inner expected nextRange "f_k" "d_k") "t" "t",
            SemiJoinReduction.apply [| factsWithKeyRange 1000.0; sources.[1]; dimsWithKeyRange |] plan)

    [<Fact>]
    let ``A shared plan that one consumer reads whole is not reduced for the others`` () =
        let shared = LogicalPlan.Shared(4, totalsByKey facts)
        let plan = inner (inner (inner shared dimRange "f_k" "d_k") (inner shared nextRange "f_k" "d_k") "t" "t") shared "t" "t"

        let keptWhole = function LogicalPlan.Join(_, right, _, _, _, _, _, _, _) -> right | other -> other
        Assert.Equal(shared, keptWhole (SemiJoinReduction.apply [| factsWithKeyRange 1000.0; sources.[1]; dimsWithKeyRange |] plan))

    // A small left input against rows ranked, sorted or grouped by the join's keys (a correlated subquery's plan).

    let private join how nullsEqual left right leftKeys rightKeys =
        LogicalPlan.Join(left, right, leftKeys, rightKeys |> List.map col, how, None, JoinKeyCoalescing.Default, nullsEqual, true)

    /// 26,000 dimension rows of which 260 are estimated to be kept, read again for its keys.
    let private filteredBy nullsEqual outer outerKeys input keys =
        let names = outerKeys |> List.mapi (fun i _ -> $"__semi_key{i}")
        join JoinKind.Semi nullsEqual input (LogicalPlan.Project(outer, List.zip names outerKeys)) (keys |> List.map col) names

    let private rankOver keys = ScalarExpr.Window(ScalarExpr.Function(ScalarFunction.CumCount, [ col "f_v"; ScalarExpr.Literal(LiteralValue.Bool false) ], LogicalTypes.UInt32), keys |> List.map col, [], WindowFrame.Partition)
    let private byValue : SortOrder list = [ { Expr = col "f_v"; Descending = false; NullsLast = false } ]

    let private firstOfEach keys copies input =
        let ranked = LogicalPlan.WithColumns(LogicalPlan.WithColumns(LogicalPlan.Sort(input, byValue), copies), [ "rank", rankOver keys ])
        LogicalPlan.Filter(ranked, ScalarExpr.Binary(BinaryOp.LtEq, col "rank", ScalarExpr.Literal(LiteralValue.UInt32 3u)))

    let private firstByCopy = firstOfEach [ "apart" ] [ "apart", col "f_k" ]
    let private unchanged plan = Assert.Equal(plan, SemiJoinReduction.apply sources plan)

    [<Theory>]
    [<InlineData(0, false)>]
    [<InlineData(0, true)>]
    [<InlineData(1, false)>]
    [<InlineData(1, true)>]
    [<InlineData(2, false)>]
    let ``Rows ranked by the key are filtered beneath the sort, nulls as the join matches them`` (kind: int) (nullsEqual: bool) =
        let how = [ JoinKind.Inner; JoinKind.Left; JoinKind.Semi ].[kind]
        let expected = join how nullsEqual selective (firstByCopy (filteredBy nullsEqual selective [ col "d_k" ] facts [ "f_k" ])) [ col "d_k" ] [ "apart" ]
        Assert.Equal(expected, SemiJoinReduction.apply sources (join how nullsEqual selective (firstByCopy facts) [ col "d_k" ] [ "apart" ]))

    [<Fact>]
    let ``Rows ranked by every key are filtered by all of them at once`` () =
        let ranked = firstOfEach [ "f_k"; "f_t" ] []
        let keys = [ col "d_k"; col "d_a" ]
        let expected = join JoinKind.Inner true selective (ranked (filteredBy true selective keys facts [ "f_k"; "f_t" ])) keys [ "f_k"; "f_t" ]
        Assert.Equal(expected, SemiJoinReduction.apply sources (join JoinKind.Inner true selective (ranked facts) keys [ "f_k"; "f_t" ]))

    /// A frame holds rows of the partition alone. The engine without frames writes the window as a grouping joined back, which
    /// reads the rows twice: it must see the reduced ones.
    [<Fact>]
    let ``Rows of a window with a frame by the key are filtered beneath it, also in the form without frames`` () =
        let running input =
            LogicalPlan.WithColumns(input, [ "total", ScalarExpr.Window(ScalarExpr.Aggregation(AggKind.SumOrNull, Some(col "f_v"), false), [ col "f_k" ], byValue, WindowFrame.Between(FrameUnit.Range, None, Some 0L)) ])
        let reduced = SemiJoinReduction.apply sources (join JoinKind.Inner false selective (running facts) [ col "d_k" ] [ "f_k" ])
        Assert.Equal(join JoinKind.Inner false selective (running (filteredBy false selective [ col "d_k" ] facts [ "f_k" ])) [ col "d_k" ] [ "f_k" ], reduced)
        let rec scansUnreduced (plan: LogicalPlan) =
            match plan with
            | LogicalPlan.Join(_, _, _, _, JoinKind.Semi, _, _, _, _) -> 0
            | LogicalPlan.Scan _ when plan = facts -> 1
            | _ -> LogicalPlanOps.getInputs plan |> List.sumBy scansUnreduced
        Assert.Equal(0, scansUnreduced (WindowFrames.expand reduced))

    [<Fact>]
    let ``Rows ranked by one key of two are left alone`` () =
        unchanged (join JoinKind.Inner false selective (LogicalPlan.WithColumns(facts, [ "rank", rankOver [ "f_k" ] ])) [ col "d_k"; col "d_a" ] [ "f_k"; "f_t" ])

    [<Fact>]
    let ``Rows ranked by another column are left alone`` () =
        unchanged (join JoinKind.Inner false selective (LogicalPlan.WithColumns(facts, [ "rank", rankOver [ "f_t" ] ])) [ col "d_k" ] [ "f_k" ])

    [<Fact>]
    let ``Rows ranked together are left alone`` () =
        let together = ScalarExpr.Function(ScalarFunction.CumCount, [ col "f_v"; ScalarExpr.Literal(LiteralValue.Bool false) ], LogicalTypes.UInt32)
        unchanged (join JoinKind.Left false selective (LogicalPlan.WithColumns(facts, [ "rank", together ])) [ col "d_k" ] [ "f_k" ])

    [<Fact>]
    let ``Rows limited beneath the ranking are filtered above the limit, where too few are left`` () =
        unchanged (join JoinKind.Left false selective (firstByCopy (LogicalPlan.Limit(facts, 0L, 1000u))) [ col "d_k" ] [ "apart" ])

    [<Fact>]
    let ``Groups by the key are filtered beneath the grouping of a left join`` () =
        let expected = join JoinKind.Left true selective (totalsByKey (filteredBy true selective [ col "d_k" ] facts [ "f_k" ])) [ col "d_k" ] [ "f_k" ]
        Assert.Equal(expected, SemiJoinReduction.apply sources (join JoinKind.Left true selective (totalsByKey facts) [ col "d_k" ] [ "f_k" ]))

    [<Fact>]
    let ``A grouping needs far more rows than a ranking`` () =
        // All 26,000 dimension rows: 5,000,000 facts are 190 times as many, 500,000 returns 19 times.
        let groups input key = LogicalPlan.GroupBy(input, [ col key ], [], None, false)
        let sortedReturns rows = LogicalPlan.Sort(rows, [ { Expr = col "r_t"; Descending = false; NullsLast = false } ])
        let with' rows = [| sources.[0]; SourceBinding.Table(Table("returns", returnSchema, rows)); sources.[2] |]
        let grouped = join JoinKind.Left false dims (groups returns "r_k") [ col "d_k" ] [ "r_k" ]
        let ranked = join JoinKind.Left false dims (groups (sortedReturns returns) "r_k") [ col "d_k" ] [ "r_k" ]
        let fires rows plan = SemiJoinReduction.apply (with' rows) plan <> plan

        Assert.Equal<bool list>([ false; true; false; true ], [ fires 2_500_000L grouped; fires 2_700_000L grouped; fires 500_000L ranked; fires 530_000L ranked ])

    [<Fact>]
    let ``A grouping of rows not that many is filtered where the key set has some of its keys alone`` () =
        // 200,000 facts are 77 times as many as the 2,600 dimension rows kept.
        let factsOf (distinct: float option) (range: (int * int) option) =
            let bound v = Some(LiteralValue.Int32 v)
            let statistics: ColumnStatistics =
                { NullFraction = Some 0.0; DistinctCount = distinct; Min = range |> Option.bind (fst >> bound); Max = range |> Option.bind (snd >> bound); FrequentValues = []; Histogram = None; Origin = StatisticsOrigin.Exact }
            [| SourceBinding.Table(MeasuredTable("facts", factSchema, 200_000L, "f_k", statistics, [])); sources.[1]; sources.[2] |]
        let some = LogicalPlan.Filter(dims, eq "d_a" 1)
        let grouped left = join JoinKind.Left false left (totalsByKey facts) [ col "d_k" ] [ "f_k" ]
        let fires sources plan = SemiJoinReduction.apply sources plan <> plan
        let expected = join JoinKind.Left false some (totalsByKey (filteredBy false some [ col "d_k" ] facts [ "f_k" ])) [ col "d_k" ] [ "f_k" ]
        Assert.Equal(expected, SemiJoinReduction.apply (factsOf (Some 26_000.0) None) (grouped some))
        // As many keys as whole numbers in their range.
        Assert.True(fires (factsOf None (Some(1, 26_000))) (grouped some))
        // Few keys, of which the key set may hold most; as many as the table has, with a range that says no more; and none known.
        Assert.Equal<bool list>(
            [ false; false; false; false ],
            [ fires (factsOf (Some 3_000.0) None) (grouped some)
              fires (factsOf None (Some(1, 3_000))) (grouped some)
              fires (factsOf None (Some(1, 10_000_000))) (grouped dims)
              fires (factsOf None None) (grouped some) ])
        // The rows left out of a table joined with the facts are none the grouping has less.
        let joined = LogicalPlan.GroupBy(inner returns facts "r_t" "f_t", [ col "f_k" ], [], None, false)
        Assert.False(fires (factsOf (Some 26_000.0) None) (join JoinKind.Left false some joined [ col "d_k" ] [ "f_k" ]))

    [<Fact>]
    let ``A left input that is not a plain table is computed once`` () =
        let few = LogicalPlan.Limit(dims, 0L, 10u)
        let shared = LogicalPlan.Shared(0, few)
        let expected = join JoinKind.Left false shared (firstByCopy (filteredBy false shared [ col "d_k" ] facts [ "f_k" ])) [ col "d_k" ] [ "apart" ]
        Assert.Equal(expected, SemiJoinReduction.apply sources (join JoinKind.Left false few (firstByCopy facts) [ col "d_k" ] [ "apart" ]))

    type private UnknownTable(name: string, schema: LogicalSchema) =
        interface ILogicalTableSource with
            member _.Name = name
            member _.Schema = schema

    [<Fact>]
    let ``A left input of unknown size filters nothing`` () =
        let plan = join JoinKind.Left false (LogicalPlan.Limit(dims, 0L, 10u)) (firstByCopy facts) [ col "d_k" ] [ "apart" ]
        Assert.Equal(plan, SemiJoinReduction.apply [| sources.[0]; sources.[1]; SourceBinding.Table(UnknownTable("dims", dimSchema)) |] plan)

    [<Fact>]
    let ``Rows of unknown number are not filtered`` () =
        let plan = join JoinKind.Left false selective (firstByCopy facts) [ col "d_k" ] [ "apart" ]
        Assert.Equal(plan, SemiJoinReduction.apply [| SourceBinding.Table(UnknownTable("facts", factSchema)); sources.[1]; sources.[2] |] plan)

    [<Fact>]
    let ``The key of a join beneath the ranking filters the side that holds it`` () =
        let ranked left right = firstOfEach [ "f_k" ] [] (inner left right "f_t" "r_t")
        let expected = join JoinKind.Left false selective (ranked (filteredBy false selective [ col "d_k" ] facts [ "f_k" ]) returns) [ col "d_k" ] [ "f_k" ]
        Assert.Equal(expected, SemiJoinReduction.apply sources (join JoinKind.Left false selective (ranked facts returns) [ col "d_k" ] [ "f_k" ]))

        let mirrored left right = firstOfEach [ "f_k" ] [] (inner left right "r_t" "f_t")
        let expected = join JoinKind.Left false selective (mirrored returns (filteredBy false selective [ col "d_k" ] facts [ "f_k" ])) [ col "d_k" ] [ "f_k" ]
        Assert.Equal(expected, SemiJoinReduction.apply sources (join JoinKind.Left false selective (mirrored returns facts) [ col "d_k" ] [ "f_k" ]))

    [<Fact>]
    let ``A left input filtered by a user's function is computed once`` () =
        let udf = ScalarExpr.Udf("f", [ col "d_a" ], LogicalTypes.Boolean, UdfInvoker.SingleBatch(obj (), typeof<bool>))
        let few = LogicalPlan.Filter(selective, udf)
        let shared = LogicalPlan.Shared(0, few)
        let expected = join JoinKind.Left false shared (firstByCopy (filteredBy false shared [ col "d_k" ] facts [ "f_k" ])) [ col "d_k" ] [ "apart" ]
        Assert.Equal(expected, SemiJoinReduction.apply sources (join JoinKind.Left false few (firstByCopy facts) [ col "d_k" ] [ "apart" ]))

    [<Fact>]
    let ``Distinct rows are filtered beneath when the key is one of their columns, else above`` () =
        let ranked subset rows = firstOfEach [ "f_k" ] [] (LogicalPlan.Distinct(rows, Some subset, DistinctKeep.First, true))
        let filtered rows = filteredBy false selective [ col "d_k" ] rows [ "f_k" ]
        let reduced subset = SemiJoinReduction.apply sources (join JoinKind.Left false selective (ranked subset facts) [ col "d_k" ] [ "f_k" ])

        Assert.Equal(join JoinKind.Left false selective (ranked [ "f_t"; "f_k" ] (filtered facts)) [ col "d_k" ] [ "f_k" ], reduced [ "f_t"; "f_k" ])
        let above = firstOfEach [ "f_k" ] [] (filtered (LogicalPlan.Distinct(facts, Some [ "f_t" ], DistinctKeep.First, true)))
        Assert.Equal(join JoinKind.Left false selective above [ col "d_k" ] [ "f_k" ], reduced [ "f_t" ])

    [<Fact>]
    let ``A key from the right of a left join is filtered above that join`` () =
        // Beneath it, a row whose match is gone would stay, with a null key.
        let leftJoin = join JoinKind.Left false returns facts [ col "r_t" ] [ "f_t" ]
        let ranked rows = firstOfEach [ "f_k" ] [] rows
        let expected = join JoinKind.Left true selective (ranked (filteredBy true selective [ col "d_k" ] leftJoin [ "f_k" ])) [ col "d_k" ] [ "f_k" ]
        Assert.Equal(expected, SemiJoinReduction.apply sources (join JoinKind.Left true selective (ranked leftJoin) [ col "d_k" ] [ "f_k" ]))

    [<Fact>]
    let ``Reversed rows are filtered beneath the sort they reverse`` () =
        let reversed rows = LogicalPlan.Reverse(LogicalPlan.Sort(rows, byValue))
        let expected = join JoinKind.Left false selective (reversed (filteredBy false selective [ col "d_k" ] facts [ "f_k" ])) [ col "d_k" ] [ "f_k" ]
        Assert.Equal(expected, SemiJoinReduction.apply sources (join JoinKind.Left false selective (reversed facts) [ col "d_k" ] [ "f_k" ]))

    [<Fact>]
    let ``Two left inputs computed once are told apart`` () =
        let few count = LogicalPlan.Limit(dims, 0L, count)
        let one count = join JoinKind.Semi false (few count) (firstByCopy facts) [ col "d_k" ] [ "apart" ]
        let reduced id count =
            let shared = LogicalPlan.Shared(id, few count)
            join JoinKind.Semi false shared (firstByCopy (filteredBy false shared [ col "d_k" ] facts [ "f_k" ])) [ col "d_k" ] [ "apart" ]
        Assert.Equal(LogicalPlan.Union(reduced 0 10u, reduced 1 20u, true), SemiJoinReduction.apply sources (LogicalPlan.Union(one 10u, one 20u, true)))
