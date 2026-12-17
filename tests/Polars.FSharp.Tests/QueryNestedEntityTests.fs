namespace Polars.FSharp.Tests

open System.Linq
open Xunit
open Polars.FSharp.Query
open Polars.FSharp

// Both records have Name and DeptId, so every pair has colliding columns.
type NeEmp = { Name: string; DeptId: int; Salary: int }
type NeDept = { DeptId: int; Name: string; Floor: string }
type NeFloor = { Floor: string; City: string }

/// Whole records selected in F# queries (tuples and anonymous records of joined records, or a record next to
/// its own fields) are materialized natively. Every result is compared, in order, with the same query over
/// in-memory arrays.
module QueryNestedEntityTests =

    let private emps =
        [|
            { NeEmp.Name = "a"; DeptId = 1; Salary = 10 }
            { NeEmp.Name = "b"; DeptId = 2; Salary = 20 }
            { NeEmp.Name = "c"; DeptId = 3; Salary = 30 }
            { NeEmp.Name = "d"; DeptId = 1; Salary = 40 }
        |]

    let private depts =
        [|
            { NeDept.DeptId = 2; Name = "d2"; Floor = "F2" }
            { NeDept.DeptId = 1; Name = "d1"; Floor = "F1" }
        |]

    let private floors = [| { Floor = "F1"; City = "P" }; { Floor = "F2"; City = "Q" } |]

    /// Runs `query` over Polars frames and over the arrays; the Polars run must be native and agree row by row.
    let private assertMatches (query: IQueryable<NeEmp> -> IQueryable<NeDept> -> IQueryable<NeFloor> -> IQueryable<'T>) =
        use de = DataFrame.ofRecords emps
        use dd = DataFrame.ofRecords depts
        use df = DataFrame.ofRecords floors

        let expected = query (emps.AsQueryable()) (depts.AsQueryable()) (floors.AsQueryable()) |> Seq.map (sprintf "%A") |> List.ofSeq
        let actual = query (de.AsQueryable<NeEmp>()) (dd.AsQueryable<NeDept>()) (df.AsQueryable<NeFloor>())

        Assert.Equal<string list>(expected, actual |> Seq.map (sprintf "%A") |> List.ofSeq)

    /// The provider query behind an F# query whose result (tuples, anonymous records) F# 10 builds in memory; F# 11
    /// lets the provider build it.
    let private assertNativeSource (query: IQueryable<NeEmp> -> IQueryable<NeDept> -> IQueryable<'T>) =
        use de = DataFrame.ofRecords emps
        use dd = DataFrame.ofRecords depts
        let q = query (de.AsQueryable<NeEmp>()) (dd.AsQueryable<NeDept>())
        // F# hands the provider a query over its AnonymousObject rows and converts them afterwards: the result
        // is an EnumerableQuery over a Select iterator whose source is the provider's query.
        let rec fields (t: System.Type) =
            if isNull t then [||]
            else
                Array.append
                    (t.GetFields(System.Reflection.BindingFlags.Instance ||| System.Reflection.BindingFlags.NonPublic ||| System.Reflection.BindingFlags.DeclaredOnly))
                    (fields t.BaseType)
        let providerQuery (o: obj) =
            let iterator = (fields (o.GetType()) |> Array.find (fun f -> f.Name = "_enumerable")).GetValue o
            fields (iterator.GetType()) |> Array.tryPick (fun f -> match f.GetValue iterator with :? IQueryable as q -> Some q | _ -> None)
        // F# 11 hands the provider the whole query, the result's construction included: it is the provider's query.
        let inner =
            match q.Expression with
            | :? System.Linq.Expressions.ConstantExpression as c -> providerQuery c.Value
            | _ -> Some(q :> IQueryable)
        Assert.True(inner.IsSome)
        Assert.False((inner.Value :?> Kaminari.Samidare.IQueryExplainable).InspectPlan(true).IsFullFallback)

    [<Fact>]
    let ``Join select tuple of records`` () =
        assertMatches (fun eq dq _ -> query { for e in eq do join d in dq on (e.DeptId = d.DeptId); select (e, d) })
        assertNativeSource (fun eq dq -> query { for e in eq do join d in dq on (e.DeptId = d.DeptId); select (e, d) })

    [<Fact>]
    let ``Join select anonymous record of records`` () =
        assertMatches (fun eq dq _ -> query { for e in eq do join d in dq on (e.DeptId = d.DeptId); select {| e = e; d = d |} })
        assertNativeSource (fun eq dq -> query { for e in eq do join d in dq on (e.DeptId = d.DeptId); select {| e = e; d = d |} })

    [<Fact>]
    let ``Join select record next to a field of the other side`` () =
        assertMatches (fun eq dq _ -> query { for e in eq do join d in dq on (e.DeptId = d.DeptId); select {| e = e; dn = d.Name |} })

    [<Fact>]
    let ``Join filtered on the right side's colliding column`` () =
        assertMatches (fun eq dq _ ->
            query {
                for e in eq do
                    join d in dq on (e.DeptId = d.DeptId)
                    where (d.Name = "d1")
                    select (e, d)
            })

    [<Fact>]
    let ``Join sorted then select tuple`` () =
        assertMatches (fun eq dq _ ->
            query {
                for e in eq do
                    join d in dq on (e.DeptId = d.DeptId)
                    sortByDescending e.Salary
                    select (d, e)
            })

    [<Fact>]
    let ``Three way join select triple`` () =
        assertMatches (fun eq dq fq ->
            query {
                for e in eq do
                    join d in dq on (e.DeptId = d.DeptId)
                    join f in fq on (d.Floor = f.Floor)
                    select (e, d, f)
            })

    [<Fact>]
    let ``Three way join select anonymous record`` () =
        assertMatches (fun eq dq fq ->
            query {
                for e in eq do
                    join d in dq on (e.DeptId = d.DeptId)
                    join f in fq on (d.Floor = f.Floor)
                    select {| f = f; e = e; d = d |}
            })

    [<Fact>]
    let ``Join with let then select record and value`` () =
        assertMatches (fun eq dq _ ->
            query {
                for e in eq do
                    join d in dq on (e.DeptId = d.DeptId)
                    let label = d.Name + "/" + e.Name
                    select (e, label)
            })

    [<Fact>]
    let ``Single table select record next to its field`` () =
        assertMatches (fun eq _ _ -> query { for e in eq do select {| e = e; n = e.Name |} })
        assertNativeSource (fun eq _ -> query { for e in eq do select {| e = e; n = e.Name |} })

    [<Fact>]
    let ``Single table select tuple of record and computed value`` () =
        assertMatches (fun eq _ _ -> query { for e in eq do select (e, e.Salary * 2) })

    [<Fact>]
    let ``Join select colliding fields of both sides`` () =
        // d.Name used to resolve to e.Name: the right side's member is found by its path in the row.
        assertMatches (fun eq dq _ -> query { for e in eq do join d in dq on (e.DeptId = d.DeptId); select {| dn = d.Name; en = e.Name |} })

    // Employee "c" (DeptId 3) has no department: the right record is null on that row.

    [<Fact>]
    let ``Left outer join select tuple of records`` () =
        assertMatches (fun eq dq _ ->
            query {
                for e in eq do
                    leftOuterJoin d in dq on (e.DeptId = d.DeptId) into ds
                    for d in ds.DefaultIfEmpty() do
                        select (e, d)
            })

    [<Fact>]
    let ``Left outer join select anonymous record of records`` () =
        assertMatches (fun eq dq _ ->
            query {
                for e in eq do
                    leftOuterJoin d in dq on (e.DeptId = d.DeptId) into ds
                    for d in ds.DefaultIfEmpty() do
                        select {| e = e; d = d |}
            })

    [<Fact>]
    let ``Left outer join select record next to its own field`` () =
        assertMatches (fun eq dq _ ->
            query {
                for e in eq do
                    leftOuterJoin d in dq on (e.DeptId = d.DeptId) into ds
                    for d in ds.DefaultIfEmpty() do
                        select {| d = d; en = e.Name |}
            })

    [<Fact>]
    let ``Left outer join keeps only unmatched rows`` () =
        assertMatches (fun eq dq _ ->
            query {
                for e in eq do
                    leftOuterJoin d in dq on (e.DeptId = d.DeptId) into ds
                    for d in ds.DefaultIfEmpty() do
                        where (isNull (box d))
                        select (e, d)
            })

    [<Fact>]
    let ``Two left outer joins select triple`` () =
        // F# nests the second join inside the first one's SelectMany; the rewriter flattens it.
        // The second key reads the outer record, so a missing department does not throw.
        assertMatches (fun eq dq _ ->
            query {
                for e in eq do
                    leftOuterJoin d in dq on (e.DeptId = d.DeptId) into ds
                    for d in ds.DefaultIfEmpty() do
                        leftOuterJoin d2 in dq on (e.DeptId + 1 = d2.DeptId) into ds2
                        for d2 in ds2.DefaultIfEmpty() do
                            select (e, d, d2)
            })

    [<Fact>]
    let ``Left outer join then inner join on the outer record`` () =
        assertMatches (fun eq dq fq ->
            query {
                for e in eq do
                    leftOuterJoin d in dq on (e.DeptId = d.DeptId) into ds
                    for d in ds.DefaultIfEmpty() do
                        join d2 in dq on (e.DeptId = d2.DeptId)
                        select {| e = e; d = d; d2 = d2 |}
            })

    // The groups of a leftOuterJoin have their default already: `for d in ds do` is the form of F#'s documentation.
    [<Fact>]
    let ``Left outer join without DefaultIfEmpty`` () =
        assertMatches (fun eq dq _ ->
            query {
                for e in eq do
                    leftOuterJoin d in dq on (e.DeptId = d.DeptId) into ds
                    for d in ds do
                        select (e, d)
            })

    [<Fact>]
    let ``Left outer join without DefaultIfEmpty then steps`` () =
        assertMatches (fun eq dq _ ->
            query {
                for e in eq do
                    leftOuterJoin d in dq on (e.DeptId = d.DeptId) into ds
                    for d in ds do
                        where (isNull (box d) || d.DeptId > 0)
                        sortByDescending e.DeptId
                        thenBy e.Name
                        select (e.Name, (if isNull (box d) then "-" else d.Name))
            })

    [<Fact>]
    let ``Left outer join without DefaultIfEmpty then a grouping`` () =
        assertMatches (fun eq dq _ ->
            query {
                for e in eq do
                    leftOuterJoin d in dq on (e.DeptId = d.DeptId) into ds
                    for d in ds do
                        groupBy e.DeptId into g
                        select (g.Key, g.Count())
            })

    // A let after the join: its row carries the group too, which the selection after it does not read.
    [<Fact>]
    let ``Left outer join then a let of the missing side`` () =
        assertMatches (fun eq dq fq ->
            query {
                for e in eq do
                    leftOuterJoin d in dq on (e.DeptId = d.DeptId) into ds
                    for d in ds do
                        let floor = (if isNull (box d) then None else Some d.Floor)
                        select (e.Name, floor, query { for f in fq do where (Some f.Floor = floor); select f.City; headOrDefault })
            })

    [<Fact>]
    let ``Left outer join tested by a match of Option.ofObj`` () =
        assertMatches (fun eq dq _ ->
            query {
                for e in eq do
                    leftOuterJoin d in dq on (e.DeptId = d.DeptId) into ds
                    for d in ds do
                        where (e.Salary > 10 || Option.isSome (Option.ofObj (box d)))
                        select (e.Name, (match Option.ofObj (box d) with Some _ -> d.Name | None -> "-"))
            })

    [<Fact>]
    let ``Left outer join without DefaultIfEmpty grouped by the record`` () =
        assertMatches (fun eq dq _ ->
            query {
                for e in eq do
                    leftOuterJoin d in dq on (e.DeptId = d.DeptId) into ds
                    for d in ds do
                        groupBy d into g
                        select (g.Key, g.Count())
            })

    [<Fact>]
    let ``Two left outer joins without DefaultIfEmpty`` () =
        assertMatches (fun eq dq _ ->
            query {
                for e in eq do
                    leftOuterJoin d in dq on (e.DeptId = d.DeptId) into ds
                    for d in ds do
                        leftOuterJoin d2 in dq on (e.DeptId + 1 = d2.DeptId) into ds2
                        for d2 in ds2 do
                            select (e, d, d2)
            })

    [<Fact>]
    let ``Left outer join filtered to the unmatched rows without DefaultIfEmpty`` () =
        assertMatches (fun eq dq _ ->
            query {
                for e in eq do
                    leftOuterJoin d in dq on (e.DeptId = d.DeptId) into ds
                    for d in ds do
                        where (isNull (box d))
                        select e.Name
            })

    [<Fact>]
    let ``A left join sorted by a member of the missing record`` () =
        assertMatches (fun eq dq fq ->
            query {
                for d in dq do
                leftOuterJoin e in eq on (d.DeptId = e.DeptId) into es
                for e in es.DefaultIfEmpty() do
                sortBy d.Name
                thenByDescending (if isNull (box e) then "" else e.Name)
                select (if isNull (box e) then "-" else e.Name)
            })

    [<Fact>]
    let ``Two left joins sorted by a member of the first missing record`` () =
        assertMatches (fun eq dq fq ->
            query {
                for d in dq do
                leftOuterJoin e in eq on (d.DeptId = e.DeptId) into es
                for e in es.DefaultIfEmpty() do
                leftOuterJoin f in fq on (d.Floor = f.Floor) into fs
                for f in fs.DefaultIfEmpty() do
                sortBy d.Name
                thenByDescending (if isNull (box e) then "" else e.Name)
                select (if isNull (box e) then "-" else e.Name)
            })

    [<Fact>]
    let ``Three left joins sorted by a member of the first missing record`` () =
        assertMatches (fun eq dq fq ->
            query {
                for d in dq do
                leftOuterJoin e in eq on (d.DeptId = e.DeptId) into es
                for e in es.DefaultIfEmpty() do
                leftOuterJoin f in fq on (d.Floor = f.Floor) into fs
                for f in fs.DefaultIfEmpty() do
                leftOuterJoin g in eq on (d.DeptId + 1 = g.DeptId) into gs
                for g in gs.DefaultIfEmpty() do
                sortBy d.Name
                thenByDescending (if isNull (box e) then "" else e.Name)
                select (if isNull (box e) then "-" else e.Name)
            })

    [<Fact>]
    let ``Three left joins select a member of the first missing record`` () =
        assertMatches (fun eq dq fq ->
            query {
                for d in dq do
                leftOuterJoin e in eq on (d.DeptId = e.DeptId) into es
                for e in es.DefaultIfEmpty() do
                leftOuterJoin f in fq on (d.Floor = f.Floor) into fs
                for f in fs.DefaultIfEmpty() do
                leftOuterJoin g in eq on (d.DeptId + 1 = g.DeptId) into gs
                for g in gs.DefaultIfEmpty() do
                select (if isNull (box e) then "-" else e.Name)
            })

    [<Fact>]
    let ``Three left joins filtered to the rows without the first`` () =
        assertMatches (fun eq dq fq ->
            query {
                for d in dq do
                leftOuterJoin e in eq on (d.DeptId = e.DeptId) into es
                for e in es.DefaultIfEmpty() do
                leftOuterJoin f in fq on (d.Floor = f.Floor) into fs
                for f in fs.DefaultIfEmpty() do
                leftOuterJoin g in eq on (d.DeptId + 1 = g.DeptId) into gs
                for g in gs.DefaultIfEmpty() do
                where (isNull (box e))
                select d.Name
            })

    [<Fact>]
    let ``Two left joins and a let`` () =
        assertMatches (fun eq dq fq ->
            query {
                for d in dq do
                leftOuterJoin e in eq on (d.DeptId = e.DeptId) into es
                for e in es.DefaultIfEmpty() do
                leftOuterJoin f in fq on (d.Floor = f.Floor) into fs
                for f in fs.DefaultIfEmpty() do
                let k = d.DeptId * 2
                sortBy d.Name
                thenByDescending (if isNull (box e) then "" else e.Name)
                select (if isNull (box e) then "-" else e.Name)
            })

    [<Fact>]
    let ``Three left joins and a let`` () =
        assertMatches (fun eq dq fq ->
            query {
                for d in dq do
                leftOuterJoin e in eq on (d.DeptId = e.DeptId) into es
                for e in es.DefaultIfEmpty() do
                leftOuterJoin f in fq on (d.Floor = f.Floor) into fs
                for f in fs.DefaultIfEmpty() do
                leftOuterJoin g in eq on (d.DeptId + 1 = g.DeptId) into gs
                for g in gs.DefaultIfEmpty() do
                let k = d.DeptId * 2
                sortBy d.Name
                thenByDescending (if isNull (box e) then "" else e.Name)
                select (if isNull (box e) then "-" else e.Name)
            })

    /// The query over the frames runs whole in the engine and agrees with the arrays.
    let private assertNative (query: IQueryable<NeEmp> -> IQueryable<NeDept> -> IQueryable<'T>) =
        use de = DataFrame.ofRecords emps
        use dd = DataFrame.ofRecords depts
        let native = query (de.AsQueryable<NeEmp>()) (dd.AsQueryable<NeDept>())
        let report = (native :?> Kaminari.Samidare.IQueryExplainable).InspectPlan true
        Assert.False(report.IsFullFallback || report.HasClientPredicates || report.HasClientProjection || report.HasUdf, report.FormatReport())
        Assert.Equal<string list>(query (emps.AsQueryable()) (depts.AsQueryable()) |> Seq.map (sprintf "%A") |> List.ofSeq, native |> Seq.map (sprintf "%A") |> List.ofSeq)

    /// A `let` after `for e in es do` and a step after it: F# carries the group `es` in the row beside it, no value of
    /// the row (it fell back to .NET). An option of a record the `let` names, also one of constants, is one value.
    [<Fact>]
    let ``A let after a left join and a step after it`` () =
        assertNative (fun eq dq -> query { for d in dq do leftOuterJoin e in eq on (d.DeptId = e.DeptId) into es; for e in es do let k = d.DeptId * 2 in where (k > 2); select d.Name })
        assertNative (fun eq dq -> query { for d in dq do leftOuterJoin e in eq on (d.DeptId = e.DeptId) into es; for e in es do let k = d.DeptId * 2 in sortByDescending k; thenBy d.Name; select (d.Name, k) })
        assertNative (fun eq dq -> query { for d in dq do leftOuterJoin e in eq on (d.DeptId = e.DeptId) into es; for e in es do let m = (if isNull (box e) then None else Some { NeFloor.Floor = e.Name; City = d.Floor }) in where m.IsSome; select m.Value.Floor })
        assertNative (fun eq dq -> query { for d in dq do leftOuterJoin e in eq on (d.DeptId = e.DeptId) into es; for e in es do let m = (if isNull (box e) || e.Salary > 10 then None else Some { NeFloor.Floor = "f"; City = "c" }) in select (d.Name, m) })

    /// An option of a record a `let` names after a left join is an item of a list.
    [<Fact>]
    let ``An option a let names after a left join in a list`` () =
        assertNative (fun eq dq -> query { for d in dq do leftOuterJoin e in eq on (d.DeptId = e.DeptId) into es; for e in es do let m = (if isNull (box e) then None else Some { NeFloor.Floor = e.Name; City = d.Floor }) in select [ m; None ] })
