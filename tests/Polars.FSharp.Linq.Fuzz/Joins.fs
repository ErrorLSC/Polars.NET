module Polars.FSharp.Linq.Fuzz.Joins

open System
open System.Linq
open System.Runtime.CompilerServices
open System.Runtime.InteropServices
open Polars.FSharp.Linq.Fuzz

// Joins over four tables: rows (q), other rows (o), shops (y) and lines of sales (l), whose keys point at rows and
// shops or at none. A composite key with a None never matches in the engine, as in EF Core (linq.md); LINQ to
// Objects matches None with None there, so the shapes keep None out of composite keys.

type private J =
    /// Rows to rows, through joins.
    static member S(run: IQueryable<Row> -> IQueryable<Row> -> IQueryable<Shop> -> IQueryable<Line> -> IQueryable<Row>, [<CallerLineNumber; Optional; DefaultParameterValue 0>] line: int) =
        Shape.Step("Joins.fs", (fun s q -> run q s.O s.Y s.L), line)

    /// Rows to records, through joins: the steps and ends of Records.fs follow.
    static member M(run: IQueryable<Row> -> IQueryable<Row> -> IQueryable<Shop> -> IQueryable<Line> -> IQueryable<Made>, [<CallerLineNumber; Optional; DefaultParameterValue 0>] line: int) =
        Shape.Step("Joins.fs", (fun s q -> run q s.O s.Y s.L), line)

    static member T(run: IQueryable<Row> -> IQueryable<Row> -> IQueryable<Shop> -> IQueryable<Line> -> 'R, [<CallerLineNumber; Optional; DefaultParameterValue 0>] line: int) =
        Shape.End("Joins.fs", (fun s q -> run q s.O s.Y s.L), line)

let steps: Step[] =
    [|
        J.S(fun q o y l -> query { for x in q do where (query { for n in l do exists (n.SaleId = x.Id) }) })
        J.S(fun q o y l -> query { for x in q do where (not (query { for n in l do exists (n.SaleId = x.Id && n.Amount > 0.0) })) })
        J.S(fun q o y l -> query { for x in q do where (query { for n in l do all (n.SaleId <> x.Id || n.ShopId = x.N) }) })
        J.S(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); select x })
        J.S(fun q o y l -> query { for x in q do join n in l.DistinctBy(fun n -> n.SaleId) on (x.Id = n.SaleId); select { x with N = n.ShopId; D = n.Amount } })
        J.S(fun q o y l -> query { for x in q do leftOuterJoin n in l on (x.Id = n.SaleId) into ns; for n in ns do select { x with T = (if isNull (box n) then None else n.Note) } })
        J.S(fun q o y l -> query { for x in q do for n in query { for n in l do where (n.SaleId = x.Id); sortBy n.Id; take 1 } do select { x with K = n.Id } })
        J.S(fun q o y l -> query { for x in q do groupJoin n in l on (x.Id = n.SaleId) into ns; where (ns.Count() > 1); select x })
        J.S(fun q o y l -> query { for x in q do join k in y on (x.K = k.Id); where (k.W = x.N || k.Name = "one"); select { x with S = k.Name } })
        J.S(fun q o y l -> let noted = query { for n in l do where n.Note.IsSome; select n.SaleId } in query { for x in q do where (noted.Contains x.Id) })
        J.S(fun q o y l -> query { for x in q do join z in (query { for z in o do where (z.B) }) on (x.K = z.K); where (x.Id <> z.Id); select { z with K = x.Id } })
    |]

let makes: Step[] =
    [|
        J.M(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); select { Id = n.Id; A = n.ShopId; L = n.Note; C = n.Amount; P = { X = x.K; Y = n.Note }; O = None; G = (x.Id, x.S) } })
        J.M(fun q o y l -> query { for n in l do leftOuterJoin k in y on (n.ShopId = Some k.Id) into ks; for k in ks do select { Id = n.Id; A = (if isNull (box k) then None else k.W); L = (if isNull (box k) then None else Some k.Name); C = n.Amount; P = { X = n.SaleId; Y = n.Note }; O = (if isNull (box k) then None else Some { X = k.Id; Y = Some k.Name }); G = (n.SaleId, "l") } })
        J.M(fun q o y l -> query { for x in q do groupJoin n in l on (x.Id = n.SaleId) into ns; select { Id = x.Id; A = Some(ns.Count()); L = x.T; C = x.D; P = { X = ns.Count(); Y = None }; O = (if ns.Any() then Some { X = x.K; Y = None } else None); G = (x.K, x.S) } })
        J.M(fun q o y l -> query { for x in q do join z in o on (x.Id = z.Id); join n in l on (z.Id = n.SaleId); select { Id = n.Id; A = z.N; L = n.Note; C = x.D + n.Amount; P = { X = z.K; Y = z.T }; O = Some { X = n.SaleId; Y = n.Note }; G = (x.K, z.S) } })
        J.M(fun q o y l -> query { for x in q do for n in query { for n in l do where (n.SaleId = x.Id); sortByDescending n.Amount; thenBy n.Id; take 1 } do select { Id = x.Id; A = n.ShopId; L = n.Note; C = n.Amount; P = { X = n.Id; Y = x.T }; O = None; G = (n.Id, x.S) } })
        J.M(fun q o y l -> let noted = query { for n in l do where n.Note.IsSome; select n.SaleId } in query { for x in q do where (noted.Contains x.Id); select { Id = x.Id; A = x.N; L = x.T; C = x.D; P = { X = x.K; Y = None }; O = None; G = (x.K, "s") } })
        J.M(fun q o y l -> query { for x in q do join k in y on (x.K = k.Id); leftOuterJoin n in l on (x.Id = n.SaleId) into ns; for n in ns do select { Id = x.Id; A = k.W; L = Some k.Name; C = (if isNull (box n) then -9.0 else n.Amount); P = { X = k.Id; Y = (if isNull (box n) then None else n.Note) }; O = (if isNull (box n) then None else Some { X = n.Id; Y = n.Note }); G = (k.Id, k.Name) } })
    |]

let ends: End[] =
    [|
        // Chains of joins, keys of every kind.
        J.T(fun q o y l -> query { for x in q do join z in o on (x.K = z.K); join k in y on (z.K = k.Id); join n in l on (x.Id = n.SaleId); select (x.Id, z.Id, k.Name, n.Id) })
        J.T(fun q o y l -> query { for x in q do join n in l on (x.N = n.ShopId); select (x.Id, n.Id) })
        J.T(fun q o y l -> query { for k in y do join n in l on (k.W = n.ShopId); select (k.Id, n.Id, n.ShopId) })
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); where (n.Amount > 0.0); join k in y on (n.ShopId = Some k.Id); select (x.Id, n.Id, k.Id) })
        J.T(fun q o y l -> query { for n in l do join x in q on (n.SaleId = x.Id); join z in o on (x.Id = z.Id); join k in y on (n.ShopId = Some k.Id); select (n.Id, x.K, z.K, k.Name) })
        J.T(fun q o y l -> query { for x in q do join z in o on ((x.K, x.S) = (z.K, z.S)); select (x.Id, z.Id) })
        J.T(fun q o y l -> query { for x in q do join z in o on ({ X = x.K; Y = Some x.S } = { X = z.K; Y = Some z.S }); select (x.Id, z.Id) })
        J.T(fun q o y l -> query { for x in q do join z in o on (struct (x.K, x.B) = struct (z.K, z.B)); select (x.Id, z.Id) })
        J.T(fun q o y l -> query { for x in q do join z in o on ({ SK = x.K; SB = x.B } = { SK = z.K; SB = z.B }); select (x.Id, z.Id, z.E) })
        J.T(fun q o y l -> query { for x in q do where x.N.IsSome; join z in o on ((x.N, x.K) = (z.N, z.K)); select (x.Id, z.Id) })
        J.T(fun q o y l -> query { for x in q do join z in o on ((x.E, x.Day) = (z.E, z.Day)); select (x.Id, z.Id) })
        J.T(fun q o y l -> query { for x in q do join z in (q.Concat o) on (x.K = z.K); select (x.Id, z.Id) })
        // Self joins.
        J.T(fun q o y l -> query { for x in q do join z in q on (x.K = z.K); where (x.Id < z.Id); select (x.Id, z.Id) })
        J.T(fun q o y l -> query { for a in l do join b in l on (a.SaleId = b.SaleId); where (a.Id <> b.Id); select (a.Id, b.Id) })
        // Left joins: the missing side as null, as an option, with DefaultIfEmpty.
        J.T(fun q o y l -> query { for x in q do leftOuterJoin n in l on (x.Id = n.SaleId) into ns; for n in ns do select (x.Id, (if isNull (box n) then None else Some n.Id), (if isNull (box n) then 0.0 else n.Amount)) })
        J.T(fun q o y l -> query { for x in q do leftOuterJoin n in l on (x.Id = n.SaleId) into ns; for n in ns do let s = (if isNull (box n) then None else n.ShopId) in select (x.Id, s, query { for k in y do where (s = Some k.Id); select k.Name; headOrDefault }) })
        J.T(fun q o y l -> query { for x in q do groupJoin n in l on (x.Id = n.SaleId) into ns; for n in ns.DefaultIfEmpty() do select (x.Id, n) })
        J.T(fun q o y l -> query { for x in q do leftOuterJoin n in l on (x.N = n.ShopId) into ns; for n in ns do select (x.Id, n) })
        J.T(fun q o y l -> query { for x in q do leftOuterJoin k in y on (x.K = k.Id) into ks; for k in ks do select (x.Id, (if isNull (box k) then None else Some k)) })
        J.T(fun q o y l -> query { for x in q do leftOuterJoin n in l on (x.Id = n.SaleId) into ns; for n in ns do select (x.Id, (match Option.ofObj (box n) with Some _ -> n.Id | None -> -1)) })
        J.T(fun q o y l -> query { for x in q do leftOuterJoin n in l on (x.Id = n.SaleId) into ns; for n in ns do where (isNull (box n)); select x.Id })
        J.T(fun q o y l -> query { for x in q do leftOuterJoin n in l on (x.Id = n.SaleId) into ns; for n in ns do where (Option.isSome (Option.ofObj (box n))); select (x.Id, n.Id) })
        J.T(fun q o y l -> query { for x in q do leftOuterJoin n in l on (x.Id = n.SaleId) into ns; for n in ns do select (x.Id, (match Option.ofObj (box n) with Some _ -> Some n.Id | None -> None)) })
        J.T(fun q o y l -> query { for x in q do leftOuterJoin n in l on (x.Id = n.SaleId) into ns; for n in ns do let s = (if isNull (box n) then None else n.ShopId) in select (x.Id, s) })
        J.T(fun q o y l -> query { for x in q do leftOuterJoin n in l on (x.Id = n.SaleId) into ns; for n in ns do select (x.Id, query { for k in y do where ((if isNull (box n) then None else n.ShopId) = Some k.Id); select k.Name; headOrDefault }) })
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); let s = n.ShopId in select (x.Id, query { for k in y do where (s = Some k.Id); select k.Name; headOrDefault }) })
        J.T(fun q o y l -> query { for x in q do let s = x.N in select (x.Id, query { for k in y do where (s = Some k.Id); select k.Name; headOrDefault }) })
        // Group joins.
        J.T(fun q o y l -> query { for x in q do groupJoin n in l on (x.Id = n.SaleId) into ns; select (x.Id, ns.Count(), ns |> Seq.sumBy (fun n -> n.Id)) })
        J.T(fun q o y l -> query { for x in q do groupJoin n in l on (x.Id = n.SaleId) into ns; select (x.Id, ns |> Seq.map (fun n -> n.Note) |> Seq.toList) })
        J.T(fun q o y l -> query { for x in q do groupJoin n in l on (x.Id = n.SaleId) into ns; where (ns.Any(fun n -> n.Note = Some "a")); select x.Id })
        J.T(fun q o y l -> query { for x in q do groupJoin k in y on (x.K = k.Id) into ks; select (x.Id, ks |> Seq.map (fun k -> k.Name) |> Seq.toList) })
        J.T(fun q o y l -> query { for k in y do groupJoin n in l on (Some k.Id = n.ShopId) into ns; select (k.Name, ns.Count(), ns.Select(fun n -> n.Amount).DefaultIfEmpty().Max()) })
        // Laterals and derived tables, inline and bound by let.
        J.T(fun q o y l -> query { for x in q do for n in query { for n in l do where (n.SaleId = x.Id); sortBy n.Amount; thenBy n.Id; take 1 } do select (x.Id, n.Id) })
        J.T(fun q o y l -> let chosen = query { for n in l do where (n.Amount > 0.0); select n } in query { for x in q do for n in query { for n in chosen do where (n.SaleId = x.Id); sortByDescending n.Id; take 1 } do select (x.Id, n.Note) })
        J.T(fun q o y l -> query { for x in q do join n in (query { for n in l do where n.Note.IsSome; select n }) on (x.Id = n.SaleId); select (x.Id, n.Note) })
        J.T(fun q o y l -> let big = query { for n in l do where (n.Amount >= 0.5) } in query { for x in q do join n in big on (x.Id = n.SaleId); select (x.Id, n.Amount) })
        J.T(fun q o y l -> query { for x in q do join g in (query { for n in l do groupValBy n.Amount n.SaleId into g; select (g.Key, g.Count()) }) on (x.Id = fst g); select (x.Id, snd g) })
        J.T(fun q o y l -> query { for x in q do join n in l.DistinctBy(fun n -> n.SaleId) on (x.Id = n.SaleId); select (x.Id, n.Id) })
        J.T(fun q o y l -> query { for x in q do select (x.Id, query { for n in l do where (n.SaleId = x.Id); sortBy n.Id; select n.Note; headOrDefault }) })
        J.T(fun q o y l -> query { for x in q do join k in y on (x.K = k.Id); let c = query { for n in l do where (n.SaleId = x.Id); count } in select (x.Id, c, k.Name) })
        // Semi and anti joins.
        J.T(fun q o y l -> query { for x in q do where (query { for n in l do exists (n.SaleId = x.Id && n.ShopId.IsSome) }); select x.Id })
        J.T(fun q o y l -> query { for x in q do where (query { for n in l do all (n.SaleId <> x.Id) }); select x.Id })
        J.T(fun q o y l -> query { for k in y do where (not (query { for n in l do exists (n.ShopId = Some k.Id) })); select k.Id })
        // Theta and cross joins.
        J.T(fun q o y l -> query { for x in q do for n in l do where (n.SaleId = x.Id || n.ShopId = x.N); select (x.Id, n.Id) })
        J.T(fun q o y l -> query { for x in q do for k in y do where (k.Id < x.K && k.W <> x.N); select (x.Id, k.Id) })
        // Steps after joins.
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); groupValBy n.Amount x.K into g; select (g.Key, g.Count(), g.Max()) })
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); groupBy x.K into g; select (g.Key, g.Count()) })
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); groupBy n.ShopId into g; select (g.Key, g |> Seq.map (fun (x, n) -> n.Id) |> Seq.toList) })
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); sortBy n.Amount; thenBy n.Id; take 3; select (x.Id, n.Id) })
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); select n.ShopId; distinct })
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); let total = n.Amount + x.D in where (total > 0.0); select (x.Id, n.Id, total) })
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); exists (n.Note = Some "b") })
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); sumBy n.Id })
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); select (x, n); headOrDefault })
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); join k in y on (n.ShopId = Some k.Id); select {| Sale = x.Id; Line = n; Shop = k |} })
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); join k in y on (n.ShopId = Some k.Id); select (x.Id, x.K, x.N, n.Id, n.ShopId, n.Amount, n.Note, k.Name, k.W) })
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); select {| x with Line = n.Id; Note = n.Note |} })
        // Night round 2026-12-17: lists, sets and maps made of joined rows, nested anonymous records, struct keys, decimals.
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); select (x.Id, [ Some n.Amount; x.F ], [ n.Note; x.T ]) })
        J.T(fun q o y l -> query { for x in q do leftOuterJoin n in l on (x.Id = n.SaleId) into ns; for n in ns do select (x.Id, (if isNull (box n) then [] else [ n.Id; n.SaleId ])) })
        J.T(fun q o y l -> query { for x in q do leftOuterJoin k in y on (x.K = k.Id) into ks; for k in ks do select {| Id = x.Id; In = {| Shop = (if isNull (box k) then None else Some k.Name); Sale = {| K = x.K; N = x.N |} |} |} })
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); groupBy (struct (x.K, n.ShopId)) into g; select (g.Key, g.Count()) })
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); groupBy { SK = x.K; SB = n.Note.IsSome } into g; select (g.Key, g |> Seq.map (fun (x, n) -> n.Id) |> Set.ofSeq) })
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); groupBy x.K into g; select (g.Key, g |> Seq.map (fun (x, n) -> n.Id, n.Amount) |> Map.ofSeq) })
        J.T(fun q o y l -> query { for x in q do join k in y on (x.K = k.Id); groupBy {| Shop = k.Name; In = {| B = x.B |} |} into g; select (g.Key.Shop, g.Key.In.B, g.Count()) })
        J.T(fun q o y l -> query { for x in q do join z in o on (x.M = z.M * 1.00m); select (x.Id, z.Id, z.M) })
        J.T(fun q o y l -> query { for x in q do join z in o on (struct (x.M * 1.0m, x.B) = struct (z.M * 1.000m, z.B)); select (x.Id, z.Id) })
        J.T(fun q o y l -> query { for x in q do leftOuterJoin z in o on (x.M = z.M * 0.50m * 2m) into zs; for z in zs do select (x.Id, (if isNull (box z) then None else Some z.Id)) })
        J.T(fun q o y l -> query { for x in q do groupBy (x.M * 1.0m) into g; join z in o on (g.Key = z.M * 1.00m); select (g.Key, g.Count(), z.Id) })
        // The rows of a left join's groups beside a value of the group.
        J.T(fun q o y l -> query { for k in y do leftOuterJoin x in q on (k.Id = x.K) into xs; for x in xs do where (Seq.length xs > 1 || k.W.IsSome); select (k.Id, Seq.length xs, (if isNull (box x) then -1 else x.Id)) })
        // The groups of another query as a join's inner side.
        J.T(fun q o y l -> query { for k in y do join g in (query { for z in o do groupBy z.K into g; select g }) on (k.Id = g.Key); where (g.Count() > 1 || k.W.IsSome); select (k.Id, g.Count(), g.Max(fun z -> z.Id)) })
        // A group held in a join's rows, read by the steps after it.
        J.T(fun q o y l -> query { for x in q do groupBy x.K into g; join z in o on (g.Key = z.K); where (g.Count() > 1 || z.B); select (z.Id, g.Key, g.Count(), g.Sum(fun x -> x.D)) })
        J.T(fun q o y l -> query { for x in q do groupBy x.K into g; join k in y on (g.Key = k.Id); sortByDescending (g.Max(fun x -> x.Id)); thenBy k.Id; join z in o on (k.Id = z.K); select (z.Id, k.Name, g.Count()) })
        J.T(fun q o y l -> (query { for x in q do select (x.M * 1.0m) }).Union(query { for z in o do select (z.M * 0.100m) }))
        J.T(fun q o y l -> query { for x in q do groupJoin n in l on (x.Id = n.SaleId) into ns; select (x.Id, ns |> Seq.map (fun n -> n.Note) |> Set.ofSeq, ns |> Seq.map (fun n -> n.Amount) |> Seq.toList) })
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); select (struct (x.Id, n.ShopId)); distinct })
        J.T(fun q o y l -> query { for x in q do join n in l on (x.Id = n.SaleId); select {| Of = {| x with Line = n.Id |}; Shop = n.ShopId |} into p; where (p.Of.Line > 0); sortBy p.Of.Id; thenBy p.Of.Line; select p })
    |]
