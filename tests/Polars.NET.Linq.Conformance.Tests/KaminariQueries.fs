/// Queries of Kaminari as F# writes them: what each gives is what LINQ to Objects gives of the same rows.
module Polars.NET.Linq.Conformance.Tests.KaminariQueries

open System
open System.Linq
open Xunit
open Kaminari.Linq

type Shop = { Id: int; Name: string; Size: int option }
/// No member of it tells that a row is there.
type Note = { Shop: string; Text: string }
type Sale = { No: int; Shop: int; Amount: float; At: DateTime }
type Told = { No: int; Told: string }
type Wide = { A: int; B: int; C: int; D: int; E: int; F: int; G: int; H: float }

let private start = DateTime(2024, 5, 1)
let private shops = [| { Id = 1; Name = "one"; Size = Some 5 }; { Id = 2; Name = "two"; Size = None }; { Id = 3; Name = "three"; Size = Some 7 } |]
let private notes : Note[] = [| { Shop = "one"; Text = "first" }; { Shop = "two"; Text = null } |]
let private sales = [| for i in 0..19 -> { No = i; Shop = i * 7 % 5; Amount = float i * 0.5; At = start.AddMinutes(float (i * 13 % 20)) } |]

/// The query over the engine and over the rows themselves; `ordered`: it says the order of its rows.
let private same (ordered: bool) (query: IQueryable<Sale> -> IQueryable<Shop> -> IQueryable<Note> -> IQueryable<'T>) =
    let expected = (query (sales.AsQueryable()) (shops.AsQueryable()) (notes.AsQueryable())).ToList() |> List.ofSeq
    let actual = (query (sales.AsQuery()) (shops.AsQuery()) (notes.AsQuery())).ToList() |> List.ofSeq
    Assert.NotEmpty expected
    if ordered then Assert.Equal<'T list>(expected, actual) else Assert.Equal<'T list>(List.sort expected, List.sort actual)

[<Fact>]
let ``whether a joined row is there`` () =
    same true (fun sales shops _ -> sales.LeftJoin(shops, (fun s -> s.Shop), (fun k -> k.Id), (fun s k -> { No = s.No; Told = if isNull (box k) then "none" else k.Name })))
    same true (fun sales shops _ -> sales.LeftJoin(shops, (fun s -> s.Shop), (fun k -> k.Id), (fun s k -> { No = s.No; Told = if obj.ReferenceEquals(k, null) then "none" else k.Name })))
    same true (fun sales shops _ -> sales.LeftJoin(shops, (fun s -> s.Shop), (fun k -> k.Id), (fun s k -> { No = s.No; Told = if not (obj.ReferenceEquals(null, k)) then k.Name else "none" })))
    // A row no member of which tells: its marker does.
    same true (fun _ shops notes -> shops.LeftJoin(notes, (fun k -> k.Name), (fun n -> n.Shop), (fun k n -> { No = k.Id; Told = if isNull (box n) then "none" elif isNull n.Text then "null" else n.Text })))

[<Fact>]
let ``query expressions`` () =
    same true (fun sales _ _ -> query { for s in sales do where (s.Amount > 2.0 && s.Shop <> 3); select { No = s.No; Told = "x" } })
    same false (fun sales shops _ -> query { for s in sales do join k in shops on (s.Shop = k.Id); select (s.No, k.Name) })
    same false (fun sales shops _ -> query { for s in sales do leftOuterJoin k in shops on (s.Shop = k.Id) into ks; for k in ks do select (s.No, (if isNull (box k) then "none" else k.Name)) })
    same true (fun sales _ _ -> query { for s in sales do groupBy s.Shop into g; sortBy g.Key; select (g.Key, g.Count(), g.Sum(fun s -> s.Amount)) })
    same true (fun sales _ _ -> query { for s in sales do groupValBy s.Amount s.Shop into g; sortByDescending g.Key; select (g.Key, g.Sum()) })
    same true (fun sales _ _ -> query { for s in sales do let twice = s.Amount * 2.0 in where (twice > 3.0); sortBy s.No; select (s.No, twice) })
    // Eight members and more, which F# nests.
    same true (fun sales _ _ -> query { for s in sales do select { A = s.No; B = 1; C = 2; D = 3; E = 4; F = 5; G = 6; H = s.Amount } })
    same true (fun _ shops _ -> query { for k in shops do where k.Size.IsSome; select k.Size.Value })

[<Fact>]
let ``values of a query`` () =
    let over (sales: IQueryable<Sale>) =
        query { for s in sales do where (s.Shop = 2); sumBy s.Amount },
        query { for s in sales do exists (s.Amount > 9.0) },
        query { for s in sales do maxBy s.No },
        query { for s in sales do where (s.No > 3); count },
        query { for s in sales do sortByDescending s.No; head }
    Assert.Equal(over (sales.AsQueryable()), over (sales.AsQuery()))

[<Fact>]
let ``function values and delegates`` () =
    let by = 3.0
    let rate (amount: float) = amount * by
    let rates = [| rate; sqrt |]
    let picked = rates[1]
    let two = fun (a: int) (b: float) -> float a + b
    let told = Func<int, string>(fun no -> $"no {no}")
    same true (fun sales _ _ -> sales.Select(fun s -> (s.No, rate s.Amount)))
    same true (fun sales _ _ -> sales.Select(fun s -> (s.No, picked s.Amount)))
    same true (fun sales _ _ -> sales.Select(fun s -> (s.No, two s.Shop s.Amount)))
    same true (fun sales _ _ -> sales.Select(fun s -> (s.No, told.Invoke s.No)))
    same true (fun sales _ _ -> query { for s in sales do where (picked s.Amount > 1.0); select (s.No, told.Invoke s.Shop) })

type Part = { Of: int; Share: float }

type Splits =
    static member Middle(amounts: float[]) = (Array.sort amounts)[amounts.Length / 2]
    static member Shares(parts: seq<Part>, all: float) = seq { for p in parts do if p.Share > 0.0 then { p with Share = p.Share / all } }

[<Fact>]
let ``a group's values given to a method`` () =
    same true (fun sales _ _ -> query { for s in sales do groupBy s.Shop into g; sortBy g.Key; select (g.Key, Splits.Middle(g.Select(fun s -> s.Amount).ToArray())) })
    same true (fun sales _ _ -> sales.GroupBy(fun s -> s.Shop).SelectMany((fun g -> Splits.Shares(g.Select(fun s -> { Of = s.No; Share = s.Amount }), g.Sum(fun s -> s.Amount))), (fun g p -> (g.Key, p.Of, p.Share))))

[<Fact>]
let ``the nearest row`` () =
    let steps = [| { No = 1; Shop = 1; Amount = 1.0; At = start.AddMinutes 5.0 }; { No = 2; Shop = 1; Amount = 2.0; At = start.AddMinutes 12.0 }; { No = 3; Shop = 4; Amount = 3.0; At = start.AddMinutes 1.0 } |]
    let last (within: TimeSpan) (s: Sale) = steps |> Array.filter (fun t -> t.Shop = s.Shop && t.At <= s.At && s.At - t.At <= within) |> Array.sortBy _.At |> Array.tryLast
    for within in [ TimeSpan.FromMinutes 3.0; TimeSpan.FromDays 1.0 ] do
        Assert.Equal<Told list>(
            [ for s in sales -> { No = s.No; Told = (match last within s with Some t -> string t.No | None -> "none") } ],
            sales.AsQuery().AsOfLeftJoin(steps, (fun s t -> s.Shop = t.Shop && s.At >= t.At && s.At - t.At <= within), (fun s t -> { No = s.No; Told = if isNull (box t) then "none" else t.No.ToString() })).ToList() |> List.ofSeq)
        Assert.Equal<(int * int) list>(
            [ for s in sales do match last within s with Some t -> (s.No, t.No) | None -> () ],
            sales.AsQuery().AsOfJoin(steps, (fun s t -> s.Shop = t.Shop && s.At >= t.At && s.At - t.At <= within), (fun s t -> (s.No, t.No))).ToList() |> List.ofSeq)
