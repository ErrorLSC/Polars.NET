namespace Polars.FSharp.Tests

open Xunit
open Apache.Arrow
open Apache.Arrow.Types
open Kaminari.Samidare.IR
open Kaminari.Samidare.IR.ScalarExprOps
open Kaminari.Samidare.IR.Passes

/// StructFieldFolding over hand-built plans: which member reads of packed elements read the packed columns.
module StructFieldFoldingTests =

    let private schema = LogicalSchema.OfFields [ ("a", LogicalTypes.Int32); ("b", LogicalTypes.Int32) ]
    let private scan = LogicalPlan.Scan(LogicalPlanSource.Slot 0, schema)

    let private packed = ScalarExpr.Function(ScalarFunction.AsStruct, [ ScalarExpr.Alias(col "a", "n"); ScalarExpr.Alias(col "b", "m") ], LogicalType.Unknown)
    let private isNull e = ScalarExpr.Unary(UnaryOp.IsNull, e)
    let private missing = ScalarExpr.Binary(BinaryOp.And, isNull (col "a"), isNull (col "b"))
    let private maybe = ScalarExpr.Conditional(missing, ScalarExpr.Literal(LiteralValue.Null LogicalType.Unknown), packed)
    let private field e name = ScalarExpr.Function(ScalarFunction.StructFieldByName, [ e; ScalarExpr.Literal(LiteralValue.String name) ], LogicalType.Unknown)
    let private nullInt = ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Int32)
    let private sum e = ScalarExpr.Aggregation(AggKind.Sum, Some e, false)
    let private grouped input key aggs = LogicalPlan.GroupBy(input, [ ScalarExpr.Alias(key, "Key") ], aggs, None, true)

    [<Fact>]
    let ``A grouping reads the members of a packed element as their columns`` () =
        let plan = grouped (LogicalPlan.Project(scan, [ "K", packed; "B", col "b" ])) (field (col "K") "n") [ "s", sum (col "B") ]

        Assert.Equal(grouped scan (col "a") [ "s", sum (col "b") ], StructFieldFolding.apply plan)

    [<Fact>]
    let ``A member of an element that may be missing keeps the element's test`` () =
        let plan = grouped (LogicalPlan.Project(scan, [ "K", maybe ])) (field (col "K") "m") [ "n", ScalarExpr.Aggregation(AggKind.Len, None, false) ]

        let expected = grouped scan (ScalarExpr.Conditional(missing, nullInt, col "b")) [ "n", ScalarExpr.Aggregation(AggKind.Len, None, false) ]
        Assert.Equal(expected, StructFieldFolding.apply plan)

    [<Fact>]
    let ``A projection reads whether an element is missing from its test`` () =
        let plan = LogicalPlan.Project(LogicalPlan.Project(scan, [ "K", maybe; "J", packed ]), [ "gone", isNull (col "K"); "here", isNull (col "J"); "v", field (col "J") "n" ])

        let expected = LogicalPlan.Project(scan, [ "gone", missing; "here", ScalarExpr.Literal(LiteralValue.Bool false); "v", col "a" ])
        Assert.Equal(expected, StructFieldFolding.apply plan)

    [<Fact>]
    let ``A member of a null element is a null of its type`` () =
        let structType = LogicalType.Arrow(StructType([ Field("n", Int32Type.Default, true) ]))
        let plan = LogicalPlan.Project(LogicalPlan.Project(scan, [ "K", ScalarExpr.Literal(LiteralValue.Null structType) ]), [ "v", field (col "K") "n" ])

        Assert.Equal(LogicalPlan.Project(scan, [ "v", nullInt ]), StructFieldFolding.apply plan)

    [<Fact>]
    let ``An element read whole, a definition that may fail or one computed twice keeps its projection`` () =
        let whole = grouped (LogicalPlan.Project(scan, [ "K", packed ])) (col "K") [ "s", sum (field (col "K") "n") ]
        let failing =
            let narrowed = ScalarExprOps.checkedNarrow LogicalTypes.Int8 ScalarExprOps.unguarded (col "b")
            grouped (LogicalPlan.Project(scan, [ "K", packed; "B", narrowed ])) (field (col "K") "n") [ "s", sum (col "B") ]
        let twice =
            let added = ScalarExpr.Binary(BinaryOp.Add, col "a", col "b")
            grouped (LogicalPlan.Project(scan, [ "K", packed; "B", added ])) (field (col "K") "n") [ "s", sum (col "B"); "t", ScalarExpr.Aggregation(AggKind.Max, Some(col "B"), false) ]
        for plan in [ whole; failing; twice ] do
            Assert.Equal(plan, StructFieldFolding.apply plan)

    [<Fact>]
    let ``A key that was a bare column keeps the column's name`` () =
        let plan = LogicalPlan.GroupBy(LogicalPlan.Project(scan, [ "k", col "b"; "K", packed ]), [ col "k" ], [ "s", sum (field (col "K") "n") ], None, true)

        Assert.Equal(LogicalPlan.GroupBy(scan, [ ScalarExpr.Alias(col "b", "k") ], [ "s", sum (col "a") ], None, true), StructFieldFolding.apply plan)

    [<Fact>]
    let ``Whether an element is missing is not read from a test that may be null`` () =
        let nullable = ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Gt, col "a", lit 1), ScalarExpr.Literal(LiteralValue.Null LogicalType.Unknown), packed)
        let plan = LogicalPlan.Project(LogicalPlan.Project(scan, [ "K", nullable ]), [ "gone", isNull (col "K"); "v", field (col "K") "n" ])
        Assert.Equal(plan, StructFieldFolding.apply plan)

    let private dimSchema = LogicalSchema.OfFields [ ("d_k", LogicalTypes.Int32); ("d_x", LogicalTypes.Int32) ]
    let private dims = LogicalPlan.Scan(LogicalPlanSource.Slot 1, dimSchema)
    let private joinOn how coalescing left leftKey =
        LogicalPlan.Join(left, dims, [ leftKey ], [ col "d_k" ], how, None, coalescing, false, true)

    [<Fact>]
    let ``A packing projection moves above the join it feeds, with the dimension's columns as the join named them`` () =
        let plan = joinOn JoinKind.Inner JoinKeyCoalescing.KeepBoth (LogicalPlan.Project(scan, [ "K", packed ])) (field (col "K") "n")

        let expected = LogicalPlan.Project(joinOn JoinKind.Inner JoinKeyCoalescing.KeepBoth scan (col "a"), [ "K", packed; "d_k", col "d_k"; "d_x", col "d_x" ])
        Assert.Equal(expected, StructFieldFolding.apply plan)

    [<Fact>]
    let ``A right key beside a computed key stays a column when the key becomes one`` () =
        let plan = joinOn JoinKind.Left JoinKeyCoalescing.Default (LogicalPlan.Project(scan, [ "K", packed ])) (field (col "K") "n")

        // A join merges no key when one is computed, as the struct's field is: `d_k` is a column of its result.
        let expected = LogicalPlan.Project(joinOn JoinKind.Left JoinKeyCoalescing.KeepBoth scan (col "a"), [ "K", packed; "d_k", col "d_k"; "d_x", col "d_x" ])
        Assert.Equal(expected, StructFieldFolding.apply plan)

    [<Fact>]
    let ``A right column named as a packed input column takes the join's suffix below and keeps its name above`` () =
        let clashing = LogicalPlan.Scan(LogicalPlanSource.Slot 1, LogicalSchema.OfFields [ ("a", LogicalTypes.Int32); ("d_x", LogicalTypes.Int32) ])
        let plan = LogicalPlan.Join(LogicalPlan.Project(scan, [ "K", packed ]), clashing, [ field (col "K") "n" ], [ col "a" ], JoinKind.Inner, None, JoinKeyCoalescing.KeepBoth, false, true)

        let joined = LogicalPlan.Join(scan, clashing, [ col "a" ], [ col "a" ], JoinKind.Inner, None, JoinKeyCoalescing.KeepBoth, false, true)
        Assert.Equal(LogicalPlan.Project(joined, [ "K", packed; "a", col "a_right"; "d_x", col "d_x" ]), StructFieldFolding.apply plan)

    [<Fact>]
    let ``Stacked packing projections become one`` () =
        let lower = LogicalPlan.Project(scan, [ "K", packed; "b", col "b" ])
        let plan = LogicalPlan.Project(lower, [ "K", col "K"; "J", ScalarExpr.Function(ScalarFunction.AsStruct, [ ScalarExpr.Alias(col "b", "v") ], LogicalType.Unknown) ])

        let expected = LogicalPlan.Project(scan, [ "K", packed; "J", ScalarExpr.Function(ScalarFunction.AsStruct, [ ScalarExpr.Alias(col "b", "v") ], LogicalType.Unknown) ])
        Assert.Equal(expected, StructFieldFolding.apply plan)

    [<Fact>]
    let ``A join whose key stays computed, or whose packing may fail, keeps its projection`` () =
        let computed = joinOn JoinKind.Inner JoinKeyCoalescing.KeepBoth (LogicalPlan.Project(scan, [ "K", packed ])) (ScalarExpr.Binary(BinaryOp.Add, field (col "K") "n", lit 1))
        let failing =
            let narrowed = ScalarExprOps.checkedNarrow LogicalTypes.Int8 ScalarExprOps.unguarded (col "b")
            joinOn JoinKind.Inner JoinKeyCoalescing.KeepBoth (LogicalPlan.Project(scan, [ "K", packed; "B", narrowed ])) (field (col "K") "n")
        for plan in [ computed; failing ] do
            Assert.Equal(plan, StructFieldFolding.apply plan)

    [<Fact>]
    let ``A member of a choice of elements is read from the chosen struct`` () =
        // A non-null struct may hold a null member: the member of the first non-null element is no choice of members.
        let plan = LogicalPlan.Project(LogicalPlan.Project(scan, [ "K", packed; "J", maybe ]), [ "v", field (ScalarExpr.Coalesce [ col "J"; col "K" ]) "n" ])

        Assert.Equal(LogicalPlan.Project(scan, [ "v", field (ScalarExpr.Coalesce [ maybe; packed ]) "n" ]), StructFieldFolding.apply plan)
