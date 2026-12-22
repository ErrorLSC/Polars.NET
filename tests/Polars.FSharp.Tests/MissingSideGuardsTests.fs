namespace Polars.FSharp.Tests

open Xunit
open Kaminari.Samidare.IR
open Kaminari.Samidare.IR.ScalarExprOps
open Kaminari.Samidare.IR.Passes

/// MissingSideGuards over hand-built plans: which null checks of a left join's missing side give the column itself.
module MissingSideGuardsTests =

    let private factSchema = LogicalSchema.OfFields [ ("f_k", LogicalTypes.Int32); ("f_t", LogicalTypes.Int32) ]
    let private itemSchema = LogicalSchema.OfFields [ ("i_k", LogicalTypes.Int32); ("i_c", LogicalTypes.Int32) ]
    let private catSchema = LogicalSchema.OfFields [ ("c_k", LogicalTypes.Int32) ]

    let private facts = LogicalPlan.Scan(LogicalPlanSource.Slot 0, factSchema)
    let private items = LogicalPlan.Scan(LogicalPlanSource.Slot 1, itemSchema)
    let private cats = LogicalPlan.Scan(LogicalPlanSource.Slot 2, catSchema)

    let private join how nullsEqual left right leftOn rightKey =
        LogicalPlan.Join(left, right, [ leftOn ], [ col rightKey ], how, None, JoinKeyCoalescing.KeepBoth, nullsEqual, true)

    let private isNull name = ScalarExpr.Unary(UnaryOp.IsNull, col name)
    let private nullInt = ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Int32)
    let private guard test value = ScalarExpr.Conditional(test, nullInt, col value)
    let private both a b = ScalarExpr.Binary(BinaryOp.And, a, b)
    let private left = join JoinKind.Left false facts items (col "f_k") "i_k"

    [<Fact>]
    let ``A right column guarded by the right key of a left join is the column`` () =
        let plan = join JoinKind.Inner false left cats (guard (isNull "i_k") "i_c") "c_k"

        Assert.Equal(join JoinKind.Inner false left cats (col "i_c") "c_k", MissingSideGuards.apply plan)

    [<Fact>]
    let ``A column guarded by its own null test, among others, is the column`` () =
        let plan = LogicalPlan.Project(items, [ "c", guard (both (isNull "i_k") (isNull "i_c")) "i_c" ])

        Assert.Equal(LogicalPlan.Project(items, [ "c", col "i_c" ]), MissingSideGuards.apply plan)

    [<Fact>]
    let ``The facts follow a filter, a renaming projection and an inner join`` () =
        let renamed = LogicalPlan.Project(LogicalPlan.Filter(left, ScalarExpr.Binary(BinaryOp.Gt, col "f_t", lit 1)), [ "t", col "f_t"; "k", col "i_k"; "c", col "i_c" ])
        let above value = LogicalPlan.Project(join JoinKind.Inner false renamed cats (col "t") "c_k", [ "c", value ])

        Assert.Equal(above (col "c"), MissingSideGuards.apply (above (guard (isNull "k") "c")))

    [<Fact>]
    let ``The facts of a left join on the right side of an inner join hold above it`` () =
        let above value = LogicalPlan.Project(join JoinKind.Inner false cats left (col "c_k") "f_t", [ "c", value ])

        Assert.Equal(above (col "i_c"), MissingSideGuards.apply (above (guard (isNull "i_k") "i_c")))

    [<Fact>]
    let ``A right key named as a left column is the witness under its suffixed name`` () =
        let orders = LogicalPlan.Scan(LogicalPlanSource.Slot 0, LogicalSchema.OfFields [ ("Id", LogicalTypes.Int32); ("ItemId", LogicalTypes.Int32) ])
        let named = LogicalPlan.Scan(LogicalPlanSource.Slot 1, LogicalSchema.OfFields [ ("Id", LogicalTypes.Int32); ("Cat", LogicalTypes.Int32) ])
        let joined = join JoinKind.Left false orders named (col "ItemId") "Id"

        Assert.Equal(LogicalPlan.Project(joined, [ "c", col "Cat" ]), MissingSideGuards.apply (LogicalPlan.Project(joined, [ "c", guard (isNull "Id_right") "Cat" ])))
        let byLeftId = LogicalPlan.Project(joined, [ "c", guard (isNull "Id") "Cat" ])
        Assert.Equal(byLeftId, MissingSideGuards.apply byLeftId)

    [<Fact>]
    let ``A guard tested by a left column, a null-safe join or another value is kept`` () =
        let byLeft = LogicalPlan.Project(left, [ "c", guard (isNull "f_t") "i_c" ])
        let nullSafe = LogicalPlan.Project(join JoinKind.Left true facts items (col "f_k") "i_k", [ "c", guard (isNull "i_k") "i_c" ])
        let otherValue = LogicalPlan.Project(left, [ "c", ScalarExpr.Conditional(isNull "i_k", lit 0, col "i_c") ])
        let either = LogicalPlan.Project(left, [ "c", guard (ScalarExpr.Binary(BinaryOp.Or, isNull "i_k", isNull "f_t")) "i_c" ])
        let coalesced =
            let joined = LogicalPlan.Join(facts, items, [ col "f_k" ], [ col "i_k" ], JoinKind.Left, None, JoinKeyCoalescing.Coalesce, false, true)
            LogicalPlan.Project(joined, [ "c", guard (isNull "i_k") "i_c" ])
        for plan in [ byLeft; nullSafe; otherValue; either; coalesced ] do
            Assert.Equal(plan, MissingSideGuards.apply plan)
