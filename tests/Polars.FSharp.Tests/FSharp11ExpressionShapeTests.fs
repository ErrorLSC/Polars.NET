namespace Polars.FSharp.Tests

open System
open System.Linq
open System.Linq.Expressions
open Microsoft.FSharp.Linq.RuntimeHelpers
open Xunit
open Polars.FSharp.Query
open Polars.FSharp

type ShapeRow = { Name: string; DeptId: int }

/// <summary>
/// The expression shapes the F# 11 compiler gives LINQ, built here by hand so that they are covered whichever compiler
/// builds the tests: a tuple pattern bound in blocks (<c>Block[a]{ a = t.Item1; … }</c>, where F# 10 invoked nested
/// lambdas), an anonymous record built without naming its members, and a selection in two steps (an AnonymousObject,
/// then the result from its items). Each runs natively, every step, and agrees with LINQ to Objects.
/// </summary>
module FSharp11ExpressionShapeTests =

    let private rows = [| { Name = "a"; DeptId = 1 }; { Name = "b"; DeptId = 2 }; { Name = "c"; DeptId = 1 } |]

    /// The query built by `shape` over the rows in a frame and over the array: native, and the same rows in order.
    let private assertShape<'T> (shape: IQueryable<ShapeRow> -> Expression) =
        use frame = DataFrame.ofRecords rows
        let native = frame.AsQueryable<ShapeRow>()
        let query = native.Provider.CreateQuery<'T>(shape native)
        let report = (query :?> Kaminari.Samidare.IQueryExplainable).InspectPlan(true)
        Assert.False(report.IsFullFallback, report.FormatReport())
        Assert.True(report.FallbackBoundary.IsNone, report.FormatReport()) // every step native, none in memory
        let source = rows.AsQueryable()
        let expected = source.Provider.CreateQuery<'T>(shape source) |> Seq.map (sprintf "%A") |> List.ofSeq
        Assert.Equal<string list>(expected, query |> Seq.map (sprintf "%A") |> List.ofSeq)

    let private select (source: Expression) (selector: LambdaExpression) =
        let select =
            typeof<Queryable>.GetMethods()
            |> Array.find (fun m -> m.Name = "Select" && (m.GetParameters().[1].ParameterType.GetGenericArguments().[0].GetGenericArguments().Length = 2))
        Expression.Call(select.MakeGenericMethod(selector.Parameters.[0].Type, selector.ReturnType), source, Expression.Quote selector) :> Expression

    let private rowParameter () = Expression.Parameter(typeof<ShapeRow>, "x")

    let private field (row: Expression) (name: string) = Expression.Property(row, name) :> Expression

    [<Fact>]
    let ``A tuple pattern bound in blocks`` () =
        // rows.Select(x => (x.Name, x.DeptId)).Join(rows, fun (name, deptId) -> deptId, y => y.DeptId,
        // fun (name, deptId) y -> deptId * 10 + y.DeptId) as F# 11 builds the two lambdas over the tuple.
        assertShape<int> (fun source ->
            let x = rowParameter ()
            let pair = Expression.Lambda(Expression.New(typeof<Tuple<string, int>>.GetConstructors().[0], field x "Name", field x "DeptId"), x)
            let bound (tupledArg: ParameterExpression) (body: ParameterExpression -> ParameterExpression -> Expression) =
                let name = Expression.Variable(typeof<string>, "name")
                let deptId = Expression.Variable(typeof<int>, "deptId")
                Expression.Block(
                    [ name ],
                    Expression.Assign(name, field tupledArg "Item1"),
                    Expression.Block([ deptId ], Expression.Assign(deptId, field tupledArg "Item2"), body name deptId)) :> Expression
            let outerKey =
                let t = Expression.Parameter(typeof<Tuple<string, int>>, "tupledArg")
                Expression.Lambda(bound t (fun _ deptId -> deptId), t)
            let y = Expression.Parameter(typeof<ShapeRow>, "y")
            let innerKey = Expression.Lambda(field y "DeptId", y)
            let result =
                let t = Expression.Parameter(typeof<Tuple<string, int>>, "tupledArg")
                Expression.Lambda(bound t (fun _ deptId -> Expression.Add(Expression.Multiply(deptId, Expression.Constant 10), field y "DeptId")), t, y)
            let join =
                typeof<Queryable>.GetMethods()
                |> Array.find (fun m -> m.Name = "Join" && m.GetParameters().Length = 5)
                |> fun m -> m.MakeGenericMethod(typeof<Tuple<string, int>>, typeof<ShapeRow>, typeof<int>, typeof<int>)
            Expression.Call(join, select source.Expression pair, source.Expression, Expression.Quote outerKey, Expression.Quote innerKey, Expression.Quote result) :> Expression)

    [<Fact>]
    let ``A block whose binding uses the one before`` () =
        assertShape<int> (fun source ->
            let x = rowParameter ()
            let a = Expression.Variable(typeof<int>, "a")
            let b = Expression.Variable(typeof<int>, "b")
            let body =
                Expression.Block([ a; b ], Expression.Assign(a, field x "DeptId"), Expression.Assign(b, Expression.Add(a, Expression.Constant 1)), Expression.Multiply(a, b))
            select source.Expression (Expression.Lambda(body, x)))

    [<Fact>]
    let ``An anonymous record built without naming its members`` () =
        assertShape<{| dept: int; name: string |}> (fun source ->
            let x = rowParameter ()
            // The constructor's parameters are the fields in name order: dept, name.
            let make = Expression.New(typeof<{| dept: int; name: string |}>.GetConstructors().[0], field x "DeptId", field x "Name")
            select source.Expression (Expression.Lambda(make, x)))

    [<Fact>]
    let ``A selection in two steps through an AnonymousObject`` () =
        assertShape<{| dept: int; name: string |}> (fun source ->
            let x = rowParameter ()
            let item = typeof<AnonymousObject<string, int>>
            let first = Expression.Lambda(Expression.New(item.GetConstructors().[0], field x "Name", field x "DeptId"), x)
            let after = Expression.Parameter(item, "after")
            let make = Expression.New(typeof<{| dept: int; name: string |}>.GetConstructors().[0], field after "Item2", field after "Item1")
            select (select source.Expression first) (Expression.Lambda(make, after)))

type GroupRow = { Key: string; Day: int; Value: float }
type GroupElement = { D: int; V: float }

/// <summary>
/// Groups whose elements are converted (<c>groupValBy</c> of a record or an anonymous record), which F# builds as
/// AnonymousObjects and converts in each group's wrapper, the wrapper at times inside the row a <c>let</c> makes. Each
/// runs natively and agrees with LINQ to Objects.
/// </summary>
module GroupValByShapeTests =

    let private rows =
        [| { Key = "a"; Day = 1; Value = 1.0 }; { Key = "a"; Day = 2; Value = 3.0 }
           { Key = "b"; Day = 2; Value = 5.0 }; { Key = "b"; Day = 3; Value = 7.0 } |]

    let private assertNative (query: IQueryable<GroupRow> -> IQueryable<'T>) =
        use frame = DataFrame.ofRecords rows
        let native = query (frame.AsQueryable<GroupRow>())
        Assert.Contains("100% Native Pushdown", native.Explain())
        let shown (q: IQueryable<'T>) = q |> Seq.map (sprintf "%A") |> Seq.sort |> List.ofSeq
        Assert.Equal<string list>(shown (query (rows.AsQueryable())), shown native)

    [<Fact>]
    let ``Elements that are an anonymous record or a record`` () =
        assertNative (fun source -> query {
            for r in source do
            groupValBy {| D = r.Day; V = r.Value * 2.0 |} r.Key into g
            select {| K = g.Key; Sum = g.Sum(fun x -> x.V); Count = g.Count() |} })
        assertNative (fun source -> query {
            for r in source do
            groupValBy { D = r.Day; V = r.Value } r.Key into g
            select {| K = g.Key; Sum = g.Where(fun x -> x.D >= 2).Sum(fun x -> x.V) |} })

    [<Fact>]
    let ``A composite key`` () =
        assertNative (fun source -> query {
            for r in source do
            groupValBy {| D = r.Day; V = r.Value |} {| K = r.Key; Even = r.Day % 2 = 0 |} into g
            select {| K = g.Key.K; Even = g.Key.Even; Sum = g.Sum(fun x -> x.V) |} })

    [<Fact>]
    let ``Aggregates bound by let and filtered`` () =
        assertNative (fun source -> query {
            for r in source do
            groupValBy {| D = r.Day; V = r.Value |} r.Key into g
            let sum = g.Sum(fun x -> x.V)
            let latest = g.Max(fun x -> x.D)
            where (sum > 4.0)
            select {| K = g.Key; Sum = sum; Latest = latest |} })
        assertNative (fun source -> query {
            for r in source do
            groupValBy { D = r.Day; V = r.Value } r.Key into g
            where (g.Sum(fun x -> x.V) > 4.0)
            select {| K = g.Key; Sum = g.Sum(fun x -> x.V) |} })

    [<Fact>]
    let ``A part of the group bound by let`` () =
        assertNative (fun source -> query {
            for r in source do
            groupValBy {| D = r.Day; V = r.Value |} r.Key into g
            let late = g.Where(fun x -> x.D >= 2)
            select {| K = g.Key; Sum = late.Sum(fun x -> x.V); Count = late.Count() |} })

    [<Fact>]
    let ``A value bound by let before the grouping`` () =
        assertNative (fun source -> query {
            for r in source do
            let doubled = r.Value * 2.0
            groupValBy {| D = r.Day; V = doubled |} r.Key into g
            select {| K = g.Key; Sum = g.Sum(fun x -> x.V) |} })

    [<Fact>]
    let ``Scalar elements`` () =
        assertNative (fun source -> query {
            for r in source do
            groupValBy (r.Value + 1.0) r.Key into g
            let sum = g.Sum()
            select {| K = g.Key; Sum = sum |} })

type WideRow = { A: int; B: int; C: int; D: int; E: int; F: int; G: int; H: float; I: float }
type KeyedValue = { K: string; V: float }

/// <summary>
/// Conditions on groups written the F# way: before a <c>let</c> (which names the group itself), on a part of the group
/// bound by <c>let</c>, between two <c>let</c>s that read the group; and results of more than seven fields (nested in
/// <c>Item8</c>) and a query over a query. Each runs in the engine, without callbacks, and agrees with LINQ to Objects.
/// </summary>
module GroupConditionShapeTests =

    let private rows =
        [| { Key = "a"; Day = 1; Value = 1.0 }; { Key = "b"; Day = 2; Value = 3.0 }; { Key = "a"; Day = 3; Value = 5.0 }
           { Key = "c"; Day = 0; Value = 7.0 }; { Key = "b"; Day = 1; Value = 4.0 } |]

    let private assertNative (query: IQueryable<GroupRow> -> IQueryable<'T>) =
        use frame = DataFrame.ofRecords rows
        let native = query (frame.AsQueryable<GroupRow>())
        let report = (native :?> Kaminari.Samidare.IQueryExplainable).InspectPlan true
        Assert.False(report.IsFullFallback || report.HasClientPredicates || report.HasClientProjection || report.HasUdf, report.FormatReport())
        let shown (q: IQueryable<'T>) = q |> Seq.map (sprintf "%A") |> List.ofSeq
        Assert.Equal<string list>(shown (query (rows.AsQueryable())), shown native)

    [<Fact>]
    let ``A condition on the group, then let`` () =
        assertNative (fun source -> query {
            for r in source do
            groupBy r.Key into g
            where (g.Count(fun r -> r.Day >= 2) > 0)
            let a = g.Where(fun r -> r.Day >= 2).Average(fun r -> r.Value)
            let b = a * 2.0
            select {| K = g.Key; A = a; B = b |} })
        assertNative (fun source -> query {
            for r in source do
            groupBy {| Key = r.Key; Even = r.Day % 2 = 0 |} into g
            where (g.Any(fun r -> r.Day >= 1) && g.Any(fun r -> r.Value < 5.0))
            let a = g.Sum(fun r -> r.Value)
            sortBy g.Key.Key
            thenBy g.Key.Even
            select { K = g.Key.Key; V = Math.Round(a / 3.0, 2) } })

    [<Fact>]
    let ``A part of the group bound by let, filtered by its Any`` () =
        assertNative (fun source -> query {
            for r in source do
            groupBy r.Key into g
            let late = g.Where(fun r -> r.Day >= 2)
            where (late.Any())
            select {| K = g.Key; S = late.Sum(fun r -> r.Value) |} })
        assertNative (fun source -> query {
            for r in source do
            groupBy r.Key into g
            let late = g.Where(fun r -> r.Day >= 2)
            let early = g.Where(fun r -> r.Day < 2)
            where (early.Any() && not (late.Any(fun r -> r.Value > 4.0)))
            let total = early.Sum(fun r -> r.Value)
            sortByDescending total
            select (g.Key, total, late.Count()) })

    [<Fact>]
    let ``The group read again after let and where`` () =
        assertNative (fun source -> query {
            for r in source do
            groupBy r.Key into g
            let n = g.Count()
            where (n > 1)
            let top = g.Max(fun r -> r.Value)
            select {| K = g.Key; N = n; Top = top |} })
        assertNative (fun source -> query {
            for r in source do
            groupBy r.Key into g
            let n = g.Count()
            where (n > 1)
            let late = g.Where(fun r -> r.Day >= 2)
            sortByDescending g.Key
            select {| K = g.Key; N = n; S = late.Sum(fun r -> r.Value) |} })
        assertNative (fun source -> query {
            for r in source do
            groupBy r.Key into g
            let n = g.Count()
            where (n > 1)
            select {| K = g.Key; N = n; S = g.Sum(fun r -> r.Value) |} })

    [<Fact>]
    let ``A part of the group among more than seven values`` () =
        assertNative (fun source -> query {
            for r in source do
            groupBy r.Key into g
            let late = g.Where(fun r -> r.Day >= 1)
            let a = g.Count()
            let b = g.Sum(fun r -> r.Value)
            let c = g.Max(fun r -> r.Day)
            let d = g.Min(fun r -> r.Day)
            let e = a + c
            let f = b * 2.0
            let big = late.Where(fun r -> r.Value > 1.0)
            let i = late.Sum(fun r -> r.Value)
            where (big.Any() && i > 1.0)
            sortBy i
            select {| K = g.Key; A = a; B = b; C = c; D = d; E = e; F = f; H = big.Count(); I = i |} })

    [<Fact>]
    let ``A record of more than seven fields`` () =
        assertNative (fun source -> query {
            for r in source do
            let doubled = r.Value * 2.0
            select { A = r.Day; B = 1; C = 2; D = 3; E = 4; F = 5; G = r.Day + 1; H = r.Value; I = doubled } })

    [<Fact>]
    let ``A query over a query`` () =
        assertNative (fun source ->
            let values = query { for r in source do select { K = r.Key; V = r.Value } }
            query {
                for v in values do
                groupBy v.K into g
                select {| K = g.Key; S = g.Sum(fun v -> v.V) |} })

    let private shapeRows = [| { ShapeRow.Name = "a"; DeptId = 1 }; { ShapeRow.Name = "b"; DeptId = 2 } |]

    /// `query { .. select { record } }` as FSharp.Core 10 and older give it: the provider's query ends in AnonymousObjects,
    /// a compiled function makes the records outside of it.
    let private asFSharpCore10 (frame: DataFrame) =
        let inner =
            frame.AsQueryable<ShapeRow>().Select(fun r -> AnonymousObject<string, int>(r.Name, r.DeptId))
        Enumerable.Select(inner, fun (row: AnonymousObject<string, int>) -> { ShapeRow.Name = row.Item1; DeptId = row.Item2 }).AsQueryable()

    [<Fact>]
    let ``Explain says when FSharp.Core makes the results outside the engine`` () =
        use frame = DataFrame.ofRecords shapeRows
        let outside = "Reference FSharp.Core 11 or later"
        let selected = asFSharpCore10 frame
        Assert.Contains(outside, selected.Explain())
        Assert.Contains("100% Native Pushdown", selected.Explain()) // the plan of what the engine runs follows
        Assert.Contains(outside, selected.ExplainLogicalPlan())
        Assert.Contains(outside, selected.Where(fun r -> r.DeptId > 1).Explain())
        // A query over it, wrapped again.
        let over = Enumerable.Select(selected.Select(fun (r: ShapeRow) -> AnonymousObject<string>(r.Name)), fun (row: AnonymousObject<string>) -> row.Item1).AsQueryable()
        Assert.Contains(outside, over.Explain())

    [<Fact>]
    let ``Explain says nothing of FSharp.Core where another version changes nothing`` () =
        use frame = DataFrame.ofRecords shapeRows
        let outside = "FSharp.Core"
        Assert.DoesNotContain(outside, frame.AsQueryable<ShapeRow>().Where(fun r -> r.DeptId > 1).Explain())
        // The caller's own step in memory, and a query of an array.
        Assert.DoesNotContain(outside, Enumerable.Select(frame.AsQueryable<ShapeRow>(), fun r -> r.Name).AsQueryable().Explain())
        let array = shapeRows.AsQueryable().Select(fun (r: ShapeRow) -> AnonymousObject<string>(r.Name))
        Assert.DoesNotContain(outside, Enumerable.Select(array, fun (row: AnonymousObject<string>) -> row.Item1).AsQueryable().Explain())

/// <summary>
/// F# tuples of more than seven elements (System.Tuple nesting the eighth on in its Rest) as rows and with steps after them,
/// and the least and greatest tuple (minBy / maxBy). Each agrees with LINQ to Objects.
/// </summary>
module TupleShapeTests =

    let private rows =
        [| { Key = "a"; Day = 1; Value = 1.0 }; { Key = "b"; Day = 2; Value = 3.0 }; { Key = "a"; Day = 3; Value = 5.0 }
           { Key = "c"; Day = 0; Value = 7.0 }; { Key = "b"; Day = 1; Value = 4.0 } |]

    let private assertSame (query: IQueryable<GroupRow> -> 'T) =
        use frame = DataFrame.ofRecords rows
        Assert.Equal(sprintf "%A" (query (rows.AsQueryable())), sprintf "%A" (query (frame.AsQueryable<GroupRow>())))

    let private assertRows (query: IQueryable<GroupRow> -> IQueryable<'T>) = assertSame (query >> List.ofSeq)

    /// The rows agree with LINQ to Objects, and every step runs in the engine.
    let private assertNative (query: IQueryable<GroupRow> -> IQueryable<'T>) =
        use frame = DataFrame.ofRecords rows
        let report = (query (frame.AsQueryable<GroupRow>()) :?> Kaminari.Samidare.IQueryExplainable).InspectPlan true
        Assert.False(report.IsFullFallback || report.HasClientPredicates || report.HasClientProjection || report.HasUdf, report.FormatReport())
        assertRows query

    [<Fact>]
    let ``Rows of nine elements`` () =
        assertRows (fun source -> query {
            for r in source do
            select (r.Key, r.Day, r.Value, r.Day + 1, r.Day + 2, r.Day + 3, r.Day + 4, r.Value * 2.0, r.Key + "!") })

    /// F# builds the row of nine as an AnonymousObject first; `take` and a `where` over a `let` that takes it apart stood
    /// between that row and the result, and were refused.
    [<Fact>]
    let ``Steps between a row of nine and its result`` () =
        assertNative (fun source -> query {
            for r in source do
            where (r.Day > 1)
            select (r.Key, r.Day, r.Value, r.Day + 1, r.Day + 2, r.Day + 3, r.Day + 4, r.Value * 2.0, r.Key + "!")
            take 2 })
        assertNative (fun source -> query {
            for t in query { for r in source do select (r.Key, r.Day, r.Value, r.Day + 1, r.Day + 2, r.Day + 3, r.Day + 4, r.Value * 2.0, r.Key + "!") } do
            let (k, _, _, _, _, _, _, h, i) = t
            where (h > 4.0)
            select (i, h, k) })

    [<Fact>]
    let ``The least and greatest tuple`` () =
        assertSame (fun source -> query { for r in source do maxBy (r.Key, r.Day) })
        assertSame (fun source -> query { for r in source do minBy (r.Day, r.Value) })
        assertSame (fun source -> query { for r in source do minBy (r.Key, r.Day, r.Value, r.Day, r.Day, r.Day, r.Day, -r.Value) })


/// <summary>
/// A query bound by <c>let</c> and read inside another (F# embeds it as a value): the first rows of it for each row. Its own
/// operators were dropped and its root table read instead, silently.
/// </summary>
module EmbeddedQueryTests =

    let private rows =
        [| { Key = "a"; Day = 1; Value = 1.0 }; { Key = "b"; Day = 2; Value = 3.0 }; { Key = "a"; Day = 3; Value = 5.0 }
           { Key = "c"; Day = 0; Value = 7.0 }; { Key = "b"; Day = 1; Value = 4.0 } |]

    let private firstOfChosen (src: IQueryable<GroupRow>) =
        let chosen = query { for r in src do where (r.Value > 2.0); select r }
        query {
            for x in src do
            for y in query { for r in chosen do where (r.Day >= x.Day); sortBy r.Value; take 1 } do
            select (x.Key, x.Day, y.Value) }
        |> List.ofSeq

    [<Fact>]
    let ``A let-bound query keeps its operators`` () =
        use frame = DataFrame.ofRecords rows
        Assert.Equal<(string * int * float) list>(firstOfChosen (rows.AsQueryable()), firstOfChosen (frame.AsQueryable<GroupRow>()))

