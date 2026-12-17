namespace Polars.FSharp.Tests

open System
open System.Linq
open Xunit
open Polars.FSharp
open Polars.FSharp.Query

type QshRow = { Id: int; K: int; N: int option; F: float option; T: string option; V: int voption; D: float }

type QshShop = { Id: int; Name: string; W: int option }

type QshPair = { X: int; Y: string option }

type QshItem = { Id: int; K: int; Tags: string list; Nums: int list; At: QshPair; Maybe: QshPair option }

type QshMade = { Id: int; P: QshPair; O: QshPair option; G: int * string }

type QshShape =
    | Dot
    | Box of Side: int

/// Shapes of F# queries the fuzzer (Polars.FSharp.Linq.Fuzz) found wrong or refused, against the same query in memory.
module QueryShapeTests =

    let private rows =
        [| { Id = 0; K = 2; N = None; F = None; T = Some "a"; V = ValueNone; D = 1.0 }
           { Id = 1; K = 1; N = Some 1; F = Some nan; T = None; V = ValueSome 0; D = nan }
           { Id = 2; K = 3; N = Some 2; F = Some 1.5; T = Some "b"; V = ValueSome 4; D = 1.5 }
           { Id = 3; K = 1; N = Some 7; F = Some 0.5; T = Some ""; V = ValueNone; D = 2.0 }
           { Id = 4; K = 2; N = None; F = Some 2.5; T = Some "a"; V = ValueSome 1; D = 0.5 } |]

    let private shops =
        [| { QshShop.Id = 1; Name = "one"; W = Some 2 }
           { Id = 2; Name = "two"; W = None }
           { Id = 3; Name = "three"; W = Some 2 } |]

    let private shown (query: IQueryable<'T>) = query |> Seq.map (sprintf "%A") |> List.ofSeq

    let private check (query: IQueryable<QshRow> -> IQueryable<QshShop> -> IQueryable<'T>) =
        use left = DataFrame.ofRecords rows
        use right = DataFrame.ofRecords shops
        Assert.Equal<string list>(shown (query (rows.AsQueryable()) (shops.AsQueryable())), shown (query (left.AsQueryable<QshRow>()) (right.AsQueryable<QshShop>())))

    let private checkValue (query: IQueryable<QshRow> -> 'T) =
        use frame = DataFrame.ofRecords rows
        Assert.Equal<'T>(query (rows.AsQueryable()), query (frame.AsQueryable<QshRow>()))

    [<Fact>]
    let ``None is less than every Some`` () =
        check (fun s _ -> query { for x in s do where (x.N < Some 2); select x.Id })
        check (fun s _ -> query { for x in s do where (x.N <= Some 2); select x.Id })
        check (fun s _ -> query { for x in s do where (x.N > None); select x.Id })
        check (fun s _ -> query { for x in s do where (not (x.N > Some 1)); select x.Id })
        check (fun s _ -> query { for x in s do where (x.V < ValueSome 1); select x.Id })
        check (fun s _ -> query { for x in s do select (x.N < Some x.K, x.N <= Some x.K, x.N > Some x.K, x.N >= Some x.K, x.T < Some "b") })

    [<Fact>]
    let ``NaN in an option compares as in F# and is the least Some in an order`` () =
        check (fun s _ -> query { for x in s do select (x.F > Some 0.5, x.F = Some x.D, x.F <> Some x.D, x.F < Some x.D, x.F >= Some x.D) })
        check (fun s _ -> query { for x in s do sortBy x.F; select x.Id })
        check (fun s _ -> query { for x in s do sortByDescending x.F; select x.Id })

    [<Fact>]
    let ``Value options are tested, matched and made`` () =
        check (fun s _ -> query { for x in s do where (x.V = ValueSome 1 || x.V.IsNone); select x.Id })
        check (fun s _ -> query { for x in s do where (match x.V with ValueSome v when v > 0 -> true | _ -> false); select x.Id })
        check (fun s _ -> query { for x in s do select (if x.K > 1 then ValueSome x.K else x.V) })
        check (fun s _ -> query { for x in s do select (ValueOption.defaultValue 7 x.V, ValueOption.map (fun v -> v + 1) x.V, x.V.IsSome) })
        check (fun s _ -> query { for x in s do select (match x.N, x.V with Some a, ValueSome b -> a + b | Some a, ValueNone -> a | None, ValueSome b -> -b | None, ValueNone -> 0) })

    [<Fact>]
    let ``Functions of the Option module`` () =
        check (fun s _ -> query { for x in s do select (Option.filter (fun n -> n > 1) x.N, Option.orElse (Some "z") x.T, Option.map2 (+) x.N (Some x.K)) })
        check (fun s _ -> query { for x in s do select (Option.exists (fun n -> n > 1) x.N, Option.forall (fun n -> n > 1) x.N, Option.toNullable x.N, Option.toObj x.T) })
        check (fun s _ -> query { for x in s do select (Option.ofNullable (Option.toNullable x.N), Option.ofObj (Option.toObj x.T)) })

    let private tryTwice (n: int) = if n > 1 then Some(n * 2) else None
    let private tryText (n: int) = if n > 1 then ValueSome(string n) else ValueNone

    [<Fact>]
    let ``A function of the user's that returns an option runs as a callback`` () =
        check (fun s _ -> query { for x in s do select (x.Id, tryTwice x.K, tryText x.K) })
        check (fun s _ -> query { for x in s do where (tryTwice x.K = Some 4); select x.Id })
        use frame = DataFrame.ofRecords rows
        let report = (frame.AsQueryable<QshRow>().Select(fun x -> tryTwice x.K) :?> Kaminari.Samidare.IQueryExplainable).InspectPlan true
        Assert.True(report.HasUdf && not report.HasClientProjection, report.FormatReport())

    [<Fact>]
    let ``Tuples compare item by item`` () =
        check (fun s _ -> query { for x in s do where ((x.K, x.T) = (2, Some "a")); select x.Id })
        check (fun s _ -> query { for x in s do where ((x.K, x.N) <> (2, None)); select x.Id })
        check (fun s _ -> query { for x in s do select ((x.K, x.N) < (2, Some 1), (x.K, x.N) >= (2, None), (x.K, (x.D, x.Id)) <= (1, (2.0, 3))) })
        check (fun s _ -> query { for x in s do let (a, b) = (x.K, x.N) in where (a > 1 || b.IsNone); select x.Id })

    [<Fact>]
    let ``Least and greatest options`` () =
        checkValue (fun s -> query { for x in s do maxBy x.N })
        checkValue (fun s -> query { for x in s do minBy x.N })
        checkValue (fun s -> query { for x in s do maxBy x.T })
        // ValueNone is a value, the least one; None is a null, which LINQ passes over.
        checkValue (fun s -> query { for x in s do minBy x.V })
        checkValue (fun s -> query { for x in s do maxBy x.V })
        check (fun s _ -> query { for x in s do groupBy x.K into g; select (g.Key, g.Min(fun x -> x.V), g.Min(fun x -> x.N)) })

    [<Fact>]
    let ``An option as the key of a group`` () =
        check (fun s _ -> query { for x in s do groupBy x.N into g; sortBy g.Key; select (g.Key, g.Count()) })
        check (fun s _ -> query { for x in s do groupBy x.N into g; where g.Key.IsSome; select (g.Key.Value, g.Count()) })
        check (fun s _ -> query { for x in s do groupBy x.V into g; select (match g.Key with ValueSome v -> v | ValueNone -> -1) })

    [<Fact>]
    let ``No row gives a null record`` () =
        use frame = DataFrame.ofRecords rows
        Assert.True(isNull (box (query { for x in frame.AsQueryable<QshRow>() do where (x.Id = 99); exactlyOneOrDefault })))
        Assert.True(isNull (box (query { for x in frame.AsQueryable<QshRow>() do where (x.Id = 99); headOrDefault })))

    [<Fact>]
    let ``Seq functions over a group, and lists of one`` () =
        check (fun s _ -> query { for x in s do groupBy x.K into g; select (Seq.head g) })
        check (fun s _ -> query { for x in s do groupBy x.K into g; select (g |> Seq.maxBy (fun x -> x.Id)) into x; where (x.Id > 2); select x.T })
        check (fun s _ -> query { for x in s do groupBy x.K into g; select (g.Key, g |> Seq.sortByDescending (fun x -> x.Id) |> Seq.truncate 1 |> Seq.map (fun x -> x.Id) |> Seq.toList) })
        check (fun s y -> query { for x in s do groupJoin k in y on (x.N = k.W) into ks; select (x.Id, ks |> Seq.map (fun k -> k.Name) |> Seq.toList) })
        check (fun s y -> query { for x in s do groupJoin k in y on (x.N = k.W) into ks; select (x.Id, String.Join(",", ks.Select(fun k -> k.Name))) })
        check (fun s _ -> query { for x in s do where ([ 1; 3 ] |> List.exists (fun k -> k = x.K)); select x.Id })

    [<Fact>]
    let ``A filtered subquery yielded for every row`` () =
        check (fun s y -> query { for x in s do yield! query { for k in y do where (k.Id = x.K); select k.Name } })
        check (fun s y -> query { for x in s do for k in query { for k in y do where (k.Id >= x.K); where (k.Id <= x.Id) } do select k.Name })

    let private items =
        [| { Id = 1; K = 1; Tags = [ "a"; "b" ]; Nums = [ 1; 2 ]; At = { X = 1; Y = None }; Maybe = Some { X = 1; Y = Some "a" } }
           { Id = 2; K = 2; Tags = []; Nums = [ 3 ]; At = { X = 2; Y = Some "b" }; Maybe = None }
           { Id = 3; K = 1; Tags = [ "c" ]; Nums = []; At = { X = 1; Y = None }; Maybe = Some { X = 3; Y = None } } |]

    let private checkItems (query: IQueryable<QshItem> -> IQueryable<'T>) =
        use frame = DataFrame.ofRecords items
        let native = query (frame.AsQueryable<QshItem>())
        let report = (native :?> Kaminari.Samidare.IQueryExplainable).InspectPlan true
        Assert.False(report.IsFullFallback || report.HasClientPredicates || report.HasClientProjection || report.HasUdf, report.FormatReport())
        Assert.Equal<string list>(shown (query (items.AsQueryable())), shown native)

    [<Fact>]
    let ``An option of a record is read, tested and matched in the engine`` () =
        // A whole option of a record as the result was read wrong, silently: its first field from the struct, nulls for the others.
        checkItems (fun s -> query { for x in s do select x.Maybe })
        checkItems (fun s -> query { for x in s do where x.Maybe.IsSome; select x.Id })
        checkItems (fun s -> query { for x in s do where (match x.Maybe with Some p -> p.X = x.K | None -> true); select x.Id })
        checkItems (fun s -> query { for x in s do select (x.Maybe |> Option.map (fun p -> p.X), x.Maybe |> Option.bind (fun p -> p.Y)) })
        checkItems (fun s -> query { for x in s do select (Option.defaultValue x.At x.Maybe) })
        // The key lost the values of an option within it, silently.
        checkItems (fun s -> query { for x in s do groupBy x.Maybe into g; select (g.Key, g.Count()) })

    [<Fact>]
    let ``Options of records are made in a selection`` () =
        checkItems (fun s -> query { for x in s do select (if x.K > 1 then Some { X = x.K; Y = Some "k" } else None) })
        checkItems (fun s -> query { for x in s do select { Id = x.Id; P = x.At; O = (match x.Maybe with Some p -> Some { p with X = p.X + 1 } | None -> None); G = (0, "") } })
        checkItems (fun s ->
            let made = query { for x in s do select { Id = x.Id; P = x.At; O = (if x.K = 1 then Some x.At else None); G = (x.K, "g") } }
            query { for m in made do where (m.O.IsSome && m.P <> { X = 2; Y = None }); select (m.Id, m.O, m.G) })

    [<Fact>]
    let ``Records and lists of a row`` () =
        checkItems (fun s -> query { for x in s do where (x.At = { X = 1; Y = None }); select x.Id })
        checkItems (fun s -> query { for x in s do where (x.Tags.Length > 1 || x.Tags.IsEmpty); select (x.Id, x.Tags.Length) })
        checkItems (fun s -> query { for x in s do where (not x.Nums.IsEmpty); select x.Nums.Head })

    [<Fact>]
    let ``A list of the first row of each group`` () =
        use frame = DataFrame.ofRecords items
        let rows (s: IQueryable<QshItem>) = query { for x in (query { for x in s do groupBy x.K into g; select (g.First()) }) do for n in x.Nums do select (x.K, n) }
        Assert.Equal<string list>(shown (rows (items.AsQueryable())), shown (rows (frame.AsQueryable<QshItem>())))

    [<Fact>]
    let ``A union as a result is refused by its name`` () =
        use frame = DataFrame.ofRecords rows
        let refused (name: string) (query: IQueryable<QshRow> -> IQueryable<'T>) =
            let refusal = Assert.Throws<Polars.NET.Core.Exceptions.PolarsPushdownException>(fun () -> query (frame.AsQueryable<QshRow>()) |> List.ofSeq |> ignore)
            Assert.Contains(name, refusal.Message)
            Assert.Contains("AsSeq()", refusal.Message)
        refused "(Result)" (fun s -> query { for x in s do select (Ok x.Id: Result<int, string>) })
        refused "(Result)" (fun s -> query { for x in s do select (x.Id, (if x.K > 1 then Ok x.K else Error "k")) })
        refused "(Choice)" (fun s -> query { for x in s do select {| Id = x.Id; C = (if x.K > 1 then Choice1Of2 x.K else Choice2Of2 x.T) |} })
        refused "(QshShape)" (fun s -> query { for x in s do where (x.K > 1); select (if x.K > 2 then Box x.K else Dot) })
        refused "(QshShape)" (fun s -> query { for x in s do select (Some(Box x.K)) })
        refused "(QshShape)" (fun s -> query { for x in s do let shape = (if x.K > 1 then Box x.K else Dot) in select (x.Id, shape) })
        refused "(QshShape)" (fun s -> query { for x in s do groupBy (if x.K > 1 then Box x.K else Dot) into g; select (g.Count()) })

    [<Fact>]
    let ``A union a let holds and the result leaves out is not refused`` () =
        check (fun s _ -> query { for x in s do let shape = (x.Id, (if x.K > 1 then Box x.K else Dot)) in select (fst shape) })

    /// The query over the items gives what it gives in memory, or is refused: never another value.
    let private sameOrRefusedItems (query: IQueryable<QshItem> -> IQueryable<'T>) =
        use frame = DataFrame.ofRecords items
        match (try Some(shown (query (frame.AsQueryable<QshItem>()))) with :? Polars.NET.Core.Exceptions.PolarsPushdownException -> None) with
        | Some native -> Assert.Equal<string list>(shown (query (items.AsQueryable())), native)
        | None -> ()

    [<Fact>]
    let ``An option of an option is refused, as its Some None would read as None`` () =
        use frame = DataFrame.ofRecords items
        let refusal =
            Assert.Throws<Polars.NET.Core.Exceptions.PolarsPushdownException>(fun () ->
                query { for x in frame.AsQueryable<QshItem>() do select (x.Id, x.Maybe |> Option.map (fun p -> p.Y)) } |> List.ofSeq |> ignore)
        Assert.True(refusal.Message.Contains "option of an option (string option option)", refusal.Message)
        Assert.Contains("Option.bind gives the inner option", refusal.Message)
        checkItems (fun s -> query { for x in s do select (x.Id, x.Maybe |> Option.bind (fun p -> p.Y)) })
        sameOrRefusedItems (fun s -> query { for x in s do where ((x.Maybe |> Option.map (fun p -> p.Y)).IsSome); select x.Id })
        sameOrRefusedItems (fun s -> query { for x in s do select (x.Id, (x.Maybe |> Option.map (fun p -> p.Y)) = Some None) })
        sameOrRefusedItems (fun s -> query { for x in s do select (x.Id, x.Maybe |> Option.map (fun p -> p.Y) |> Option.isSome) })

    [<Fact>]
    let ``Sets made in a query`` () =
        sameOrRefusedItems (fun s -> query { for x in s do select (x.Id, Set.ofList x.Tags) })
        sameOrRefusedItems (fun s -> query { for x in s do select (Set.ofList (x.K :: x.Nums)) })
        check (fun s _ -> query { for x in s do groupBy x.K into g; select (g.Key, g |> Seq.map (fun x -> x.T) |> Set.ofSeq) })

    [<Fact>]
    let ``A list of a row's record and its option`` () =
        sameOrRefusedItems (fun s -> query { for x in s do select (x.Id, [ x.At ] @ Option.toList x.Maybe) })
        sameOrRefusedItems (fun s -> query { for x in s do select (x.Id, Option.toList x.Maybe) })

    /// The number of elements, which an empty sequence has too.
    let private sizeOf (shops: seq<QshShop>) = Seq.length shops + 100

    [<Fact>]
    let ``A callback over a group is not called for a query of no rows, one over a group join is`` () =
        use none = DataFrame.ofRecords ([||]: QshRow array)
        let first (s: IQueryable<QshRow>) = query { for x in s do groupBy x.K into g; select (g.Key, g.Contains(g.First()), (g |> Seq.maxBy (fun x -> x.Id)).Id) }
        Assert.Empty(first (none.AsQueryable<QshRow>()) |> List.ofSeq)
        check (fun s y -> query { for x in s do groupJoin k in y on (x.K = k.Id) into ks; select (x.Id, sizeOf ks) })
        check (fun s y -> query { for x in s do where (x.K > 5); groupJoin k in y on (x.K = k.Id) into ks; select (x.Id, sizeOf ks) })

    [<Fact>]
    let ``Pairs within a group, values of the whole group in its steps, rows of records as keys`` () =
        check (fun s _ -> query { for x in s do groupBy x.K into g; for a in g do for b in g do select (g.Key, a.Id, b.Id) })
        check (fun s _ -> query { for x in s do groupBy x.K into g; select (g.Key, g.Where(fun x -> x.Id > g.Min(fun z -> z.Id)).Select(fun x -> x.Id).ToList() |> List.ofSeq) })
        check (fun s _ -> query { for x in s do groupBy x.K into g; select (g.Key, g |> Seq.filter (fun x -> x.Id * 2 > g.Sum(fun z -> z.Id)) |> Seq.map (fun x -> x.Id) |> List.ofSeq) })
        sameOrRefusedItems (fun s -> query { for x in s do groupBy { X = x.K; Y = x.At.Y } into g; select (g.Key, g.Count()) })
        sameOrRefusedItems (fun s -> query { for x in s do groupBy (x.At, x.Maybe) into g; select (g.Key, g.Count()) })

    [<Fact>]
    let ``Counts above and below a row of its group`` () =
        check (fun s _ -> query { for x in s do groupBy x.K into g; for x in g do select (x.Id, g.Count(fun z -> z.Id > x.Id), g.Count(fun z -> z.D <= x.D), g.Count(fun z -> z.D > x.D)) })
        check (fun s _ -> query { for x in s do select (x.Id, query { for z in s do where (z.K = x.K && z.Id < x.Id); count }) })
        check (fun s _ -> query { for x in s do groupBy x.K into g; for x in g do select (x.Id, g.Count(fun z -> z.N > x.N), g.Count(fun z -> z.N <= x.N)) })

    [<Fact>]
    let ``Steps within a group by a value for each element`` () =
        check (fun s _ -> query { for x in s do groupBy x.K into g; select (g.Key, g.OrderBy(fun x -> g.Count(fun z -> z.Id > x.Id)).Select(fun x -> x.Id) |> List.ofSeq) })
        check (fun s _ -> query { for x in s do groupBy x.K into g; select (g.Key, g |> Seq.filter (fun x -> g.Count(fun z -> z.D > x.D) = 0) |> Seq.map (fun x -> x.Id) |> List.ofSeq) })

    [<Fact>]
    let ``A count is the int its method returns, whatever the engine counts`` () =
        use frame = DataFrame.ofRecords rows
        let counts (s: IQueryable<QshRow>) =
            query { for x in s do groupBy x.K into g; sortBy g.Key; select (g.Key, g.Count(), g.LongCount(), g.Count(fun x -> x.D > 1.0), g |> Seq.length, query { for z in s do where (z.K = g.Key && z.Id > 3); count }) }
        use counted = counts (frame.AsQueryable<QshRow>()) |> Query.toDataFrame
        Assert.Equal<string list>([ "i32"; "i32"; "i64"; "i32"; "i32"; "i32" ], counted.DataTypes |> List.map string)
        check (fun s _ -> counts s)
        let all (s: IQueryable<QshRow>) = query { for x in s do groupBy x.K into g; select (g.Key, g.Count()) }
        let some (s: IQueryable<QshRow>) = query { for x in s do groupBy x.K into g; select (g.Key, g.Count(fun x -> x.N.IsSome)) }
        check (fun s _ -> (all s).Except(some s).OrderBy(fun c -> c))

    [<Fact>]
    let ``A left outer join of the groups of another query reads a group where it is there`` () =
        let groups (s: IQueryable<QshRow>) = query { for x in s do groupBy x.K into g; select g }
        check (fun s y -> query { for z in y do leftOuterJoin g in groups s on (z.Id = g.Key) into gs; for g in gs.DefaultIfEmpty() do select (z.Name, (if isNull g then 0 else g.Count())) })
        check (fun s y ->
            query {
                for z in y do
                leftOuterJoin g in groups s on (z.Id = g.Key) into gs
                for g in gs.DefaultIfEmpty() do
                let n = if isNull g then -1 else g.Max(fun x -> x.Id)
                where (n <> 2)
                sortBy z.Name
                select (z.Name, n)
            })

    [<Fact>]
    let ``Operators over the rows of a group held in a join's rows`` () =
        check (fun s y -> query { for g in query { for x in s do groupBy x.K into g; select g } do join z in y on (g.Key = z.Id); for x in g.Where(fun x -> x.D > 0.6) do select (z.Name, x.Id) })
        check (fun s y -> query { for g in query { for x in s do groupBy x.K into g; select g } do join z in y on (g.Key = z.Id); for x in g.OrderByDescending(fun x -> x.Id).Take(1) do select (z.Name, x.Id) })
