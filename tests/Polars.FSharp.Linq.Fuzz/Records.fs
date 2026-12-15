module Polars.FSharp.Linq.Fuzz.Records

open System
open System.Linq
open System.Runtime.CompilerServices
open System.Runtime.InteropServices
open Polars.FSharp.Linq.Fuzz

/// Records of the other rows, beside those a chain makes.
let private beside (o: IQueryable<Row>) =
    query { for x in o do select { Id = x.Id; A = x.N; L = x.T; C = x.D; P = { X = x.K; Y = Some x.S }; O = (if x.B then Some { X = x.K; Y = x.T } else None); G = (x.K, x.S) } }

type private R =
    /// Rows to records.
    static member M(run: IQueryable<Row> -> IQueryable<Row> -> IQueryable<Shop> -> IQueryable<Made>, [<CallerLineNumber; Optional; DefaultParameterValue 0>] line: int) =
        Shape.Step("Records.fs", (fun s q -> run q s.O s.Y), line)

    static member S(run: IQueryable<Made> -> IQueryable<Made> -> IQueryable<Shop> -> IQueryable<Made>, [<CallerLineNumber; Optional; DefaultParameterValue 0>] line: int) =
        Shape.Step("Records.fs", (fun s m -> run m (beside s.O) s.Y), line)

    static member T(run: IQueryable<Made> -> IQueryable<Made> -> IQueryable<Shop> -> 'R, [<CallerLineNumber; Optional; DefaultParameterValue 0>] line: int) =
        Shape.End("Records.fs", (fun s m -> run m (beside s.O) s.Y), line)

let private pair x y = { X = x; Y = y }

let makes: Step[] =
    [|
        R.M(fun q o y -> query { for x in q do select { Id = x.Id; A = x.N; L = x.T; C = x.D; P = { X = x.K; Y = Some x.S }; O = None; G = (x.K, x.S) } })
        R.M(fun q o y -> query { for x in q do select { Id = x.Id; A = (if x.K > 2 then Some x.K else x.N); L = Option.orElse (Some x.S) x.T; C = x.D; P = { X = x.K; Y = x.T }; O = (if x.B then Some { X = x.K; Y = x.T } else None); G = (x.Id, "g") } })
        R.M(fun q o y -> query { for x in q do select { Id = x.K; A = None; L = None; C = 1.5; P = { X = 1; Y = None }; O = (match x.N with Some n -> Some { X = n; Y = Some x.S } | None -> None); G = (x.K % 2, x.S) } })
        R.M(fun q o y -> query { for x in q do groupBy x.K into g; select { Id = g.Key; A = g.Max(fun x -> x.N); L = g.Min(fun x -> x.T); C = float (g.Count()); P = { X = g.Count(); Y = None }; O = None; G = (g.Sum(fun x -> x.Id), "s") } })
        R.M(fun q o y -> query { for x in q do groupBy x.N into g; select { Id = g.Count(); A = g.Key; L = Some(g.Min(fun x -> x.S)); C = g.Max(fun x -> x.D); P = { X = g.Max(fun x -> x.Id); Y = g.First().T }; O = (if g.Count() > 1 then Some { X = g.Count(); Y = None } else None); G = (g.Count(), "n") } })
        R.M(fun q o y -> query { for x in q do groupBy (x.B, x.T) into g; select { Id = g.Min(fun x -> x.Id); A = Some(g.Count()); L = snd g.Key; C = 0.5; P = { X = (if fst g.Key then 1 else 0); Y = snd g.Key }; O = Some { X = g.Count(); Y = snd g.Key }; G = (g.Count(), "t") } })
        R.M(fun q o y -> query { for x in q do join z in o on (x.K = z.K); select { Id = x.Id; A = z.N; L = z.T; C = x.D; P = { X = z.Id; Y = x.T }; O = Some { X = z.K; Y = z.T }; G = (z.Id, z.S) } })
        R.M(fun q o y -> query { for x in q do leftOuterJoin k in y on (x.K = k.Id) into ks; for k in ks do select { Id = x.Id; A = (if isNull (box k) then None else k.W); L = (if isNull (box k) then None else Some k.Name); C = x.D; P = { X = x.K; Y = None }; O = (if isNull (box k) then None else Some { X = k.Id; Y = Some k.Name }); G = (x.K, x.S) } })
        R.M(fun q o y -> query { for x in q do let n = query { for z in o do where (z.K = x.K); count } in select { Id = x.Id; A = Some n; L = None; C = x.D; P = { X = n; Y = x.T }; O = (if n > 1 then Some { X = n; Y = None } else None); G = (n, x.S) } })
        R.M(fun q o y -> query { for x in q do for z in o do where (z.N = x.N); select { Id = z.Id; A = x.N; L = z.T; C = z.D; P = { X = x.Id; Y = z.T }; O = None; G = (x.Id, z.S) } })
        R.M(fun q o y -> (beside q).Concat(query { for z in o do select { Id = z.Id; A = Some z.K; L = None; C = 2.0; P = { X = z.K; Y = None }; O = Some { X = 9; Y = z.T }; G = (0, "c") } }))
    |]

let steps: Step[] =
    [|
        R.S(fun m t y -> query { for x in m do where (x.O.IsSome) })
        R.S(fun m t y -> query { for x in m do where (x.O = None) })
        R.S(fun m t y -> query { for x in m do where (match x.O with Some p -> p.X > 1 | None -> false) })
        R.S(fun m t y -> query { for x in m do where (match x.O with Some { X = n; Y = Some s } -> n < s.Length + 2 | Some _ -> true | None -> x.Id > 2) })
        R.S(fun m t y -> query { for x in m do where (x.O |> Option.exists (fun p -> p.Y.IsNone)) })
        R.S(fun m t y -> query { for x in m do where (x.P.X > 1) })
        R.S(fun m t y -> query { for x in m do where (x.P.Y = x.L || x.P.Y.IsNone) })
        R.S(fun m t y -> query { for x in m do where (x.P = { X = 2; Y = Some "a" } || x.Id < 4) })
        R.S(fun m t y -> query { for x in m do where (x.P <> pair 1 None) })
        R.S(fun m t y -> query { for x in m do where (fst x.G > 1) })
        R.S(fun m t y -> query { for x in m do where (x.G <> (2, "a")) })
        R.S(fun m t y -> query { for x in m do where (x.A > Some 1 || x.L = None) })
        R.S(fun m t y -> query { for x in m do where (x.A = Some x.P.X) })
        R.S(fun m t y -> query { for x in m do sortBy x.A; thenBy x.Id; thenBy x.C })
        R.S(fun m t y -> query { for x in m do sortByDescending x.P.Y; thenBy x.P.X })
        R.S(fun m t y -> query { for x in m do sortBy (snd x.G); thenByDescending x.Id })
        R.S(fun m t y -> query { for x in m do sortBy x.O.IsNone; thenBy x.L })
        R.S(fun m t y -> query { for x in m do sortBy (match x.O with Some p -> p.X | None -> -1) })
        R.S(fun m t y -> query { for x in m do skip 1 })
        R.S(fun m t y -> query { for x in m do take 6 })
        R.S(fun m t y -> query { for x in m do skipWhile x.O.IsNone })
        R.S(fun m t y -> m.Concat t)
        R.S(fun m t y -> m.DistinctBy(fun x -> x.A))
        R.S(fun m t y -> m.DistinctBy(fun x -> x.P))
        R.S(fun m t y -> m.DistinctBy(fun x -> x.G))
        R.S(fun m t y -> m.Append { Id = -1; A = None; L = Some "e"; C = 0.5; P = { X = 0; Y = None }; O = None; G = (0, "") })
        R.S(fun m t y -> query { for x in m do select { x with A = None; P = { x.P with X = x.Id } } })
        R.S(fun m t y -> query { for x in m do select { x with O = Some x.P } })
        R.S(fun m t y -> query { for x in m do select { x with P = Option.defaultValue x.P x.O } })
        R.S(fun m t y -> query { for x in m do select { x with O = x.O |> Option.map (fun p -> { p with X = p.X + 1 }) } })
        R.S(fun m t y -> query { for x in m do select { x with O = x.O |> Option.filter (fun p -> p.X > 1); L = x.O |> Option.bind (fun p -> p.Y) } })
        R.S(fun m t y -> query { for x in m do select { x with G = (snd x.G |> String.length, string (fst x.G)) } })
        R.S(fun m t y -> query { for x in m do let (a, b) = x.G in where (a <> 1); select { x with L = Some b } })
        R.S(fun m t y -> query { for x in m do join z in t on (x.P.X = z.P.X); select { x with O = z.O } })
        R.S(fun m t y -> query { for x in m do join z in t on (fst x.G = z.Id); select { z with A = x.A } })
        R.S(fun m t y -> query { for x in m do where (query { for z in t do exists (z.P = x.P) }) })
        R.S(fun m t y -> query { for x in m do where (query { for z in t do exists (z.A = x.A && z.O.IsSome) }) })
        R.S(fun m t y -> query { for x in m do groupBy x.P into g; select { Id = g.Count(); A = g.Max(fun x -> x.A); L = g.Min(fun x -> x.L); C = 1.0; P = g.Key; O = Some g.Key; G = (g.Count(), "p") } })
        R.S(fun m t y -> query { for x in m do groupBy x.G into g; select { g.First() with Id = g.Count(); G = g.Key } })
        R.S(fun m t y -> query { for x in m do groupBy x.L into g; for x in g do where (g.Count() > 1); select x })
        R.S(fun m t y -> query { for x in m do groupBy x.A into g; select (g.OrderBy(fun x -> x.Id).ThenBy(fun x -> x.C).First()) })
        R.S(fun m t y -> query { for x in m do select (x, x.P.X + x.Id) into p; where (snd p > 1); select (fst p) })
        R.S(fun m t y -> query { for x in m do select {| M = x; W = x.O |} into p; where (p.W.IsNone || p.M.Id > 1); sortBy p.M.Id; thenBy p.M.C; select p.M })
        R.S(fun m t y -> m.Zip(t, fun x z -> { x with P = z.P }))
    |]

let ends: End[] =
    [|
        R.T(fun m t y -> m)
        R.T(fun m t y -> query { for x in m do count })
        R.T(fun m t y -> query { for x in m do select x.P })
        R.T(fun m t y -> query { for x in m do select x.O })
        R.T(fun m t y -> query { for x in m do select x.G })
        R.T(fun m t y -> query { for x in m do select x.P; distinct })
        R.T(fun m t y -> query { for x in m do select x.O; distinct })
        R.T(fun m t y -> query { for x in m do select (x.Id, x.P, x.O, x.G) })
        R.T(fun m t y -> query { for x in m do select {| x with Z = x.Id + 1 |} })
        R.T(fun m t y -> query { for x in m do select (x.O |> Option.map (fun p -> p.X), x.O |> Option.bind (fun p -> p.Y)) })
        R.T(fun m t y -> query { for x in m do select (match x.O with Some p -> $"{p.X}" | None -> "-") })
        R.T(fun m t y -> query { for x in m do select (x.P = pair 2 (Some "a"), x.O = Some x.P, x.G = (1, "a"), x.P.Y = x.L) })
        R.T(fun m t y -> query { for x in m do select (Option.defaultValue (pair 0 None) x.O) })
        R.T(fun m t y -> query { for x in m do headOrDefault })
        R.T(fun m t y -> query { for x in m do last })
        R.T(fun m t y -> query { for x in m do select x.O; headOrDefault })
        R.T(fun m t y -> query { for x in m do select x.G; headOrDefault })
        R.T(fun m t y -> query { for x in m do exists (x.O = None) })
        R.T(fun m t y -> query { for x in m do select x.P; contains (pair 2 (Some "a")) })
        R.T(fun m t y -> query { for x in m do maxBy x.P.X })
        R.T(fun m t y -> query { for x in m do minBy x.A })
        R.T(fun m t y -> query { for x in m do sumBy (fst x.G) })
        R.T(fun m t y -> query { for x in m do groupBy x.P })
        R.T(fun m t y -> query { for x in m do groupBy x.O into g; select (g.Key, g.Count()) })
        R.T(fun m t y -> query { for x in m do groupBy x.O.IsSome into g; select (g.Key, g.Max(fun x -> x.P.X), g |> Seq.map (fun x -> x.Id) |> Seq.toList) })
        R.T(fun m t y -> query { for x in m do groupBy (fst x.G, x.A) into g; sortBy (fst g.Key); thenBy (snd g.Key); select (g.Key, g.Count()) })
        R.T(fun m t y -> query { for x in m do groupBy x.P.Y into g; where (g.Count() > 1); select {| Key = g.Key; Ids = g.Select(fun x -> x.Id).ToList() |} })
        R.T(fun m t y -> query { for x in m do groupBy {| P = x.P; L = x.L |} into g; select (g.Key.P.X, g.Key.L, g.Count()) })
        R.T(fun m t y -> query { for x in m do join z in t on (x.Id = z.Id); select (x, z) })
        R.T(fun m t y -> query { for x in m do leftOuterJoin z in t on (x.P.X = z.P.X) into zs; for z in zs do select (x.Id, (if isNull (box z) then None else z.O)) })
        R.T(fun m t y -> query { for x in m do groupJoin z in t on (x.P.X = z.Id) into zs; select (x.Id, zs |> Seq.map (fun z -> z.P) |> Seq.toList) })
        R.T(fun m t y -> query { for x in m do leftOuterJoin k in y on (x.A = k.W) into ks; for k in ks do select (x.P, k) })
        R.T(fun m t y -> query { for x in m do select (x.Id, query { for z in t do where (z.Id = x.Id); sortBy z.C; select z.P; headOrDefault }) })
        R.T(fun m t y -> query { for x in m do select (x.Id, query { for z in t do where (z.A = x.A); sortBy z.Id; select z.G } |> Seq.toList) })
        R.T(fun m t y -> m.Zip t)
        R.T(fun m t y -> m.Select(fun x -> x.P).Union(t.Select(fun x -> x.P)))
        R.T(fun m t y -> m.Select(fun x -> x.O).Concat(t.Select(fun x -> x.O)))
        R.T(fun m t y -> m.Select(fun x -> x.P).Except(t.Select(fun x -> x.P)))
        R.T(fun m t y -> query { for x in m do select (if x.P.X > 1 then Ok x.Id else Error x.P.Y) })
        // Leftovers, 2026-12-15: an option of an option, DistinctBy and Zip after any maker, lists of records, struct keys.
        R.T(fun m t y -> query { for x in m do groupBy x.O into g; select (g.Key |> Option.map (fun p -> p.Y), g.Count()) })
        R.T(fun m t y -> query { for x in m do select (x.Id, x.O |> Option.map (fun p -> p.Y)) })
        R.T(fun m t y -> m.DistinctBy(fun x -> x.L))
        R.T(fun m t y -> m.DistinctBy(fun x -> x.P).Select(fun x -> x.Id))
        R.T(fun m t y -> m.Zip(t, fun a b -> (a.Id, b.L, a.P = b.P)))
        R.T(fun m t y -> query { for x in m do groupBy (struct (x.P.X, x.L)) into g; select (g.Key, g.Count()) })
        R.T(fun m t y -> query { for x in m do select (x.Id, [ x.P; { X = 0; Y = x.L } ]) })
    |]
