module Polars.FSharp.Linq.Fuzz.Items

open System
open System.Linq
open System.Runtime.CompilerServices
open System.Runtime.InteropServices
open Polars.FSharp.Linq.Fuzz

type private L =
    static member S(run: IQueryable<Item> -> IQueryable<Shop> -> IQueryable<Item>, [<CallerLineNumber; Optional; DefaultParameterValue 0>] line: int) =
        Shape.Step("Items.fs", (fun s i -> run i s.Y), line)

    static member T(run: IQueryable<Item> -> IQueryable<Shop> -> 'R, [<CallerLineNumber; Optional; DefaultParameterValue 0>] line: int) =
        Shape.End("Items.fs", (fun s i -> run i s.Y), line)

/// Steps over rows with lists and objects in their columns.
let steps: Step[] =
    [|
        L.S(fun i y -> query { for x in i do where (x.Tags.Length > 1) })
        L.S(fun i y -> query { for x in i do where (List.length x.Tags < 3) })
        L.S(fun i y -> query { for x in i do where (List.contains "a" x.Tags) })
        L.S(fun i y -> query { for x in i do where (x.Tags |> List.exists (fun t -> t = "b" || t.Length > 1)) })
        L.S(fun i y -> query { for x in i do where (x.Tags |> List.forall (fun t -> t <> "b")) })
        L.S(fun i y -> query { for x in i do where (List.isEmpty x.Tags || x.K > 1) })
        L.S(fun i y -> query { for x in i do where (x.Nums |> Array.contains x.K) })
        L.S(fun i y -> query { for x in i do where (x.Nums.Length > 0 && x.Nums[0] > 1) })
        L.S(fun i y -> query { for x in i do where (Array.sum x.Nums > 3) })
        L.S(fun i y -> query { for x in i do where (x.Opts |> List.contains None) })
        L.S(fun i y -> query { for x in i do where (x.Maybe.IsSome) })
        L.S(fun i y -> query { for x in i do where (match x.Maybe with Some p -> p.X = x.K | None -> true) })
        L.S(fun i y -> query { for x in i do where (x.At.X > 1 && x.At.Y <> Some "a") })
        L.S(fun i y -> query { for x in i do where (x.Maybe = Some x.At || x.K < 2) })
        L.S(fun i y -> query { for x in i do sortBy x.At.X; thenBy x.Id })
        L.S(fun i y -> query { for x in i do sortByDescending x.Tags.Length; thenBy x.Id })
        L.S(fun i y -> query { for x in i do sortBy x.Maybe.IsNone; thenByDescending x.Id })
        L.S(fun i y -> query { for x in i do skip 1; take 5 })
        L.S(fun i y -> query { for x in i do select { x with K = x.Nums.Length; Maybe = Some x.At } })
        L.S(fun i y -> query { for x in i do select { x with At = { x.At with Y = List.tryHead x.Tags } } })
        L.S(fun i y -> query { for x in i do join k in y on (x.K = k.Id); select x })
        L.S(fun i y -> query { for x in i do for t in x.Tags do where (t = "a"); select x })
        L.S(fun i y -> query { for x in i do groupBy x.K into g; select (g.First()) })
        L.S(fun i y -> query { for x in i do groupBy x.K into g; for x in g do where (x.Id = g.Max(fun z -> z.Id)); select x })
        L.S(fun i y -> i.DistinctBy(fun x -> x.At))
        L.S(fun i y -> i.Concat i)
        L.S(fun i y -> i.Reverse())
    |]

let ends: End[] =
    [|
        L.T(fun i y -> i)
        L.T(fun i y -> query { for x in i do select x.Tags })
        L.T(fun i y -> query { for x in i do select x.Nums })
        L.T(fun i y -> query { for x in i do select x.Opts })
        L.T(fun i y -> query { for x in i do select (x.Id, x.Maybe, x.At) })
        L.T(fun i y -> query { for x in i do select (x.Tags.Length, x.Nums.Length, List.length x.Opts, x.Tags.IsEmpty) })
        L.T(fun i y -> query { for x in i do select (Array.sum x.Nums, Array.length x.Nums, x.Nums.Sum(), x.Nums.Max(fun n -> Nullable n)) })
        L.T(fun i y -> query { for x in i do select (x.Tags |> List.map (fun t -> t + "!")) })
        L.T(fun i y -> query { for x in i do select (x.Tags |> List.filter (fun t -> t <> "a") |> List.length) })
        L.T(fun i y -> query { for x in i do select (x.Nums |> Array.map (fun n -> n * 2)) })
        L.T(fun i y -> query { for x in i do select (x.Nums |> Array.filter (fun n -> n > 1) |> Array.sum) })
        L.T(fun i y -> query { for x in i do select (x.Nums |> Seq.map (fun n -> n + x.K) |> Seq.toList) })
        L.T(fun i y -> query { for x in i do select (List.tryHead x.Tags, x.Opts |> List.choose id) })
        L.T(fun i y -> query { for x in i do select (String.Join(",", x.Tags), String.concat "-" x.Tags) })
        L.T(fun i y -> query { for x in i do select (x.Tags |> List.rev, x.Nums |> Array.sort, x.Tags |> List.distinct |> List.length) })
        L.T(fun i y -> query { for x in i do for t in x.Tags do select (x.Id, t) })
        L.T(fun i y -> query { for x in i do for n in x.Nums do where (n > 1); select (x.K, n) })
        L.T(fun i y -> query { for x in i do for o in x.Opts do select (x.Id, o) })
        L.T(fun i y -> query { for x in i do for o in x.Opts do where o.IsSome; select o.Value })
        L.T(fun i y -> query { for x in i do for t in x.Tags do groupBy t into g; select (g.Key, g.Count()) })
        L.T(fun i y -> query { for x in i do for t in x.Tags do groupValBy x.Id t into g; sortBy g.Key; select (g.Key, g |> Seq.toList) })
        L.T(fun i y -> query { for x in i do for n in x.Nums do sumBy n })
        L.T(fun i y -> query { for x in i do for n in x.Nums do for t in x.Tags do select (n, t) })
        L.T(fun i y -> query { for x in i do for n in x.Nums do join k in y on (n = k.Id); select (x.Id, k.Name) })
        L.T(fun i y -> query { for x in i do for t in x.Tags do distinct })
        L.T(fun i y -> i.SelectMany(fun x -> x.Tags |> Seq.ofList).Distinct().Order())
        L.T(fun i y -> i.SelectMany((fun (x: Item) -> x.Nums.AsEnumerable()), fun x n -> struct (x.Id, n)))
        L.T(fun i y -> query { for x in i do groupBy x.At into g; select (g.Key, g.Count()) })
        L.T(fun i y -> query { for x in i do groupBy x.Maybe into g; select (g.Key, g.Count()) })
        L.T(fun i y -> query { for x in i do groupBy x.K into g; select (g.Key, g |> Seq.sumBy (fun x -> x.Nums.Length)) })
        L.T(fun i y -> query { for x in i do groupBy x.K into g; select (g.Key, g |> Seq.map (fun x -> x.Tags) |> Seq.toList) })
        L.T(fun i y -> query { for x in i do groupBy x.K })
        L.T(fun i y -> query { for x in i do groupBy x.Tags.Length into g; select (g.Key, g.Min(fun x -> x.At.X)) })
        L.T(fun i y -> query { for x in i do join k in y on (x.At.X = k.Id); select (x, k) })
        L.T(fun i y -> query { for x in i do leftOuterJoin k in y on (x.K = k.Id) into ks; for k in ks do select (x.Tags, (if isNull (box k) then None else Some k.Name)) })
        L.T(fun i y -> query { for x in i do groupJoin z in i on (x.K = z.At.X) into zs; select (x.Id, zs |> Seq.map (fun z -> z.Id) |> Seq.toList) })
        L.T(fun i y -> query { for x in i do select (x.Maybe |> Option.map (fun p -> p.X), x.Maybe |> Option.bind (fun p -> p.Y)) })
        L.T(fun i y -> query { for x in i do select (x.Maybe = Some x.At, x.At = { X = 1; Y = None }) })
        L.T(fun i y -> query { for x in i do count })
        L.T(fun i y -> query { for x in i do head })
        L.T(fun i y -> query { for x in i do lastOrDefault })
        L.T(fun i y -> query { for x in i do select x.Tags; headOrDefault })
        L.T(fun i y -> query { for x in i do maxBy x.Tags.Length })
        L.T(fun i y -> query { for x in i do maxBy x.At.Y })
        L.T(fun i y -> query { for x in i do select (x.Id, query { for k in y do where (List.contains k.Name x.Tags); count }) })
        L.T(fun i y -> query { for x in i do select (x.Id, query { for k in y do where (Array.contains k.Id x.Nums); select k.Name } |> Seq.toList) })
        // Leftovers, 2026-12-15: sets and maps of a row's lists, lists of records, struct keys holding records.
        L.T(fun i y -> query { for x in i do select (x.Id, Set.ofList x.Tags) })
        L.T(fun i y -> query { for x in i do select (x.Id, x.Tags |> List.map (fun t -> t, x.K) |> Map.ofList) })
        L.T(fun i y -> query { for x in i do select (x.Id, [ x.At ] @ Option.toList x.Maybe) })
        L.T(fun i y -> query { for x in i do groupBy (struct (x.K, x.At)) into g; select (g.Key, g.Count()) })
    |]
