namespace Polars.FSharp.Tests

open System
open Microsoft.FSharp.Reflection
open Xunit
open Kaminari.Samidare.IR
open Kaminari.Samidare.IR.ScalarExprOps

/// The equality of plans, which is written by hand: every field of every node counts, whatever is added to them.
module PlanEqualityTests =

    /// Two values of a type that are not equal, made anew at each call.
    let rec private two (t: Type) : obj * obj =
        if t = typeof<LogicalPlan> then
            box (LogicalPlan.Empty(LogicalSchema.OfFields [ "a", LogicalTypes.Int32 ])), box (LogicalPlan.Empty(LogicalSchema.OfFields [ "b", LogicalTypes.Int32 ]))
        elif t = typeof<ScalarExpr> then box (col "a"), box (col "b")
        elif t = typeof<LogicalSchema> then box (LogicalSchema.OfFields [ "a", LogicalTypes.Int32 ]), box (LogicalSchema.OfFields [ "a", LogicalTypes.Int64 ])
        elif t = typeof<string> then box "a", box "b"
        elif t = typeof<bool> then box false, box true
        elif t = typeof<int> then box 1, box 2
        elif t = typeof<int64> then box 1L, box 2L
        elif t = typeof<uint32> then box 1u, box 2u
        elif t = typeof<float> then box 1.0, box 2.0
        elif t = typeof<TimeSpan> then box (TimeSpan.FromHours 1.0), box (TimeSpan.FromHours 2.0)
        elif t.IsGenericType && t.GetGenericTypeDefinition() = typedefof<Map<_, _>> then
            box Map.empty<string, ScalarExpr>, box (Map.ofList [ "a", col "a" ])
        elif t.IsGenericType && t.GetGenericTypeDefinition() = typedefof<list<_>> then
            let cases = FSharpType.GetUnionCases t
            let nil, cons = cases |> Array.find (fun c -> c.Name = "Empty"), cases |> Array.find (fun c -> c.Name = "Cons")
            let of' item = FSharpValue.MakeUnion(cons, [| item; FSharpValue.MakeUnion(nil, [||]) |])
            let a, b = two (t.GetGenericArguments().[0])
            of' a, of' b
        elif FSharpType.IsTuple t then
            let items = FSharpType.GetTupleElements t |> Array.map two
            FSharpValue.MakeTuple(Array.map fst items, t), FSharpValue.MakeTuple(Array.map snd items, t)
        elif FSharpType.IsRecord t then
            let fields = FSharpType.GetRecordFields t |> Array.map (fun f -> two f.PropertyType)
            FSharpValue.MakeRecord(t, Array.map fst fields), FSharpValue.MakeRecord(t, Array.map snd fields)
        elif FSharpType.IsUnion t then
            let made (case: UnionCaseInfo) = FSharpValue.MakeUnion(case, case.GetFields() |> Array.map (fun f -> fst (two f.PropertyType)))
            let cases = FSharpType.GetUnionCases t
            made cases.[0], made cases.[1]
        else
            failwith $"No two values of {t}: add them."

    [<Fact>]
    let ``Two plans are equal exactly when every field of their nodes is`` () =
        let cases = FSharpType.GetUnionCases typeof<LogicalPlan>
        for case in cases do
            let fields = case.GetFields()
            let plan (other: int) =
                FSharpValue.MakeUnion(case, fields |> Array.mapi (fun i f -> (if i = other then snd else fst) (two f.PropertyType))) :?> LogicalPlan
            Assert.True((plan -1 = plan -1), case.Name)
            Assert.Equal((plan -1).GetHashCode(), (plan -1).GetHashCode())
            fields |> Array.iteri (fun i field -> Assert.False((plan -1 = plan i), $"{case.Name}: {field.Name}"))
            for next in cases do
                if next.Tag > case.Tag then
                    let other = FSharpValue.MakeUnion(next, next.GetFields() |> Array.map (fun f -> fst (two f.PropertyType))) :?> LogicalPlan
                    Assert.False((plan -1 = other), $"{case.Name}, {next.Name}")

    /// 2^60 ways lead from the top to the bottom.
    [<Fact>]
    let ``A plan whose subplans are read twice each is compared and hashed at once`` () =
        let make () =
            [ 1..60 ]
            |> List.fold
                (fun plan id -> let shared = LogicalPlan.Shared(id, plan) in LogicalPlan.Union(shared, shared, true))
                (LogicalPlan.Empty(LogicalSchema.OfFields [ "a", LogicalTypes.Int32 ]))
        let plan = make ()
        let over = LogicalPlan.Limit(plan, 0L, 3u)
        Assert.True((over = LogicalPlan.Limit(plan, 0L, 3u)))
        Assert.False((over = LogicalPlan.Limit(plan, 0L, 4u)))
        Assert.Equal(over.GetHashCode(), LogicalPlan.Limit(make (), 0L, 3u).GetHashCode())
