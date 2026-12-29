namespace Polars.FSharp.Tests

open Xunit
open Kaminari.Samidare.IR
open Kaminari.Samidare.IR.ScalarExprOps
open Kaminari.Samidare.IR.Passes

/// RedundantDistincts over hand-built plans: which Distincts have nothing to do, and which must stay.
module RedundantDistinctsTests =

    let private scan = LogicalPlan.Scan(LogicalPlanSource.Slot 0, LogicalSchema.OfFields [ ("k", LogicalTypes.Int32); ("v", LogicalTypes.Int32) ])
    let private other = LogicalPlan.Scan(LogicalPlanSource.Slot 1, LogicalSchema.OfFields [ ("k", LogicalTypes.Int32); ("w", LogicalTypes.Int32) ])
    let private select columns input = LogicalPlan.Project(input, columns)
    let private plain names = names |> List.map (fun n -> n, col n)
    let private distinct input = LogicalPlan.Distinct(input, None, DistinctKeep.First, true)
    let private groups = LogicalPlan.GroupBy(scan, [ col "k" ], [ "n", ScalarExpr.Aggregation(AggKind.Len, None, false) ], None, true)
    let private join how left right = LogicalPlan.Join(left, right, [ col "k" ], [ col "k" ], how, Some "_right", JoinKeyCoalescing.Default, false, true)

    let private assertGone input = Assert.Equal(input, RedundantDistincts.apply (distinct input))
    let private assertStays input = Assert.Equal(distinct input, RedundantDistincts.apply (distinct input))

    [<Fact>]
    let ``Rows that are distinct already`` () =
        assertGone (distinct scan)
        assertGone groups
        assertGone (select (plain [ "k" ]) groups)
        assertGone (LogicalPlan.Sort(LogicalPlan.Filter(distinct scan, ScalarExpr.Binary(BinaryOp.Eq, col "v", lit 1)), [ { SortOrder.Expr = col "v"; Descending = false; NullsLast = false } ]))
        assertGone (join JoinKind.Anti (distinct scan) other)
        assertGone (join JoinKind.Semi (distinct scan) other)
        assertGone (LogicalPlan.WithRowIndex(scan, "i", None))
        assertGone (LogicalPlan.Union(scan, scan, false))
        assertGone (LogicalPlan.Rename(select (plain [ "k" ]) groups, [ "k" ], [ "key" ]))
        // Each group meets one row of the others at most.
        assertGone (join JoinKind.Inner groups (select (plain [ "k" ]) (LogicalPlan.GroupBy(other, [ col "k" ], [], None, true))))
        // Except of Except: both of the outer ones.
        let rest = distinct (join JoinKind.Anti (distinct (join JoinKind.Anti (distinct scan) other)) other)
        Assert.Equal(join JoinKind.Anti (join JoinKind.Anti (distinct scan) other) other, RedundantDistincts.apply rest)

    [<Fact>]
    let ``Rows that may be equal`` () =
        assertStays scan
        // Without what tells them apart.
        assertStays (select (plain [ "v" ]) (distinct scan))
        assertStays (select (plain [ "n" ]) groups)
        assertStays (LogicalPlan.Union(distinct scan, distinct scan, true))
        // What tells them apart is replaced by something else of its name.
        assertStays (select [ "k", ScalarExpr.Binary(BinaryOp.Modulo, col "k", lit 2) ] groups)
        assertStays (LogicalPlan.WithColumns(groups, [ "k", lit 1 ]))
        // A group may meet several rows, and is there once for each.
        assertStays (select (plain [ "k" ]) (join JoinKind.Inner groups other))
        assertStays (select (plain [ "k" ]) (join JoinKind.Left groups (LogicalPlan.GroupBy(other, [ col "w" ], [ "k", ScalarExpr.Aggregation(AggKind.Max, Some(col "k"), false) ], None, true))))
        // By some of the columns alone.
        let byValue = LogicalPlan.Distinct(distinct scan, Some [ "v" ], DistinctKeep.First, true)
        Assert.Equal(byValue, RedundantDistincts.apply byValue)
