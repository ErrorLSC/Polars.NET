namespace Polars.FSharp.Tests

open System
open System.Linq
open Xunit
open Polars.FSharp.Query
open Polars.FSharp

type SaleLevel =
    | Low = 0
    | High = 5
    | Mid = 2

type SaleRow = { Id: int; Shop: int; Item: string; Price: int; Rate: float; Level: SaleLevel }
type ShopRow = { No: int; City: string }
type SaleTop = { Best: int; Count: int }
type ShopItemKey = { FK: int; FI: string }

/// A row that holds a tuple.
type PairedSale = { Id: int; Pair: int * string }

/// A record of members that differ in case alone.
type Cased = { N: string; n: int }

/// Such members of one type.
type Twins = { V: int; v: int }

/// An object whose constructor computes its member.
type Doubled(price: int) =
    member val Price = price * 2
    override this.ToString() = $"D{this.Price}"

/// <summary>
/// The rows of each group with the clauses after them, groups of chosen elements, objects built of a group, keys that hold a
/// record, and conversions around aggregates, written the F# way. Each runs in the engine and agrees with LINQ to Objects.
/// </summary>
module QueryGroupRowTests =

    let private sale id shop item price rate level =
        { Id = id; Shop = shop; Item = item; Price = price; Rate = rate; Level = level }

    let private sales =
        [| sale 1 1 "a" 5 1.5 SaleLevel.Mid; sale 2 2 "b" 3 nan SaleLevel.Low; sale 3 1 "b" 5 0.5 SaleLevel.High
           sale 4 3 "c" 9 2.0 SaleLevel.High; sale 5 2 "b" 1 -1.0 SaleLevel.Low; sale 6 1 "a" 2 nan SaleLevel.Low
           sale 7 4 "d" 8 2.7 SaleLevel.Mid; sale 8 4 "e" 8 0.2 SaleLevel.High |]

    let private shops = [| { No = 1; City = "one" }; { No = 2; City = "two" }; { No = 3; City = "three" }; { No = 4; City = "four" } |]

    let private shown (q: IQueryable<'T>) = q |> Seq.map (sprintf "%A") |> List.ofSeq

    let private assertNative (query: IQueryable<SaleRow> -> IQueryable<ShopRow> -> IQueryable<'T>) =
        use saleFrame = DataFrame.ofRecords sales
        use shopFrame = DataFrame.ofRecords shops
        let native = query (saleFrame.AsQueryable<SaleRow>()) (shopFrame.AsQueryable<ShopRow>())
        let report = (native :?> Kaminari.Samidare.IQueryExplainable).InspectPlan true
        Assert.False(report.IsFullFallback || report.HasClientPredicates || report.HasClientProjection || report.HasUdf, report.FormatReport())
        Assert.Equal<string list>(shown (query (sales.AsQueryable()) (shops.AsQueryable())), shown native)

    [<Fact>]
    let ``Clauses after the rows of a group read its aggregates`` () =
        assertNative (fun sales _ -> query {
            for s in sales do
            groupBy s.Shop into g
            for x in g do
            where (x.Price = g.Max(fun z -> z.Price))
            select {| Shop = g.Key; Id = x.Id |} })
        assertNative (fun sales _ -> query {
            for s in sales do
            groupBy s.Shop into g
            for x in g do
            sortByDescending (g.Count())
            thenBy x.Id
            select (g.Key, x.Id, g.Count()) })
        assertNative (fun sales _ -> query {
            for s in sales do
            groupBy s.Shop into g
            for x in g do
            where (float x.Price > g.Average(fun z -> float z.Price))
            select x })

    [<Fact>]
    let ``A let before and after the rows of a group`` () =
        assertNative (fun sales _ -> query {
            for s in sales do
            groupBy s.Shop into g
            let top = g.Max(fun z -> z.Price)
            for x in g do
            where (x.Price = top)
            select {| Shop = g.Key; Id = x.Id; Top = top |} })
        assertNative (fun sales _ -> query {
            for s in sales do
            groupBy s.Shop into g
            for x in g do
            let below = g.Max(fun z -> z.Price) - x.Price
            where (below > 0)
            select {| Id = x.Id; Below = below |} })

    [<Fact>]
    let ``A join after the rows of a group`` () =
        assertNative (fun sales shops -> query {
            for s in sales do
            groupBy s.Shop into g
            for x in g do
            where (x.Price = g.Max(fun z -> z.Price))
            join shop in shops on (x.Shop = shop.No)
            select {| City = shop.City; Id = x.Id |} })

    [<Fact>]
    let ``Groups of chosen elements`` () =
        assertNative (fun sales _ -> query {
            for s in sales do
            groupValBy s.Price s.Shop into g
            for price in g do
            where (price = g.Max())
            select (g.Key, price) })
        assertNative (fun sales _ ->
            sales.GroupBy((fun s -> s.Shop), (fun s -> {| Id = s.Id; Price = s.Price |}))
                .SelectMany(fun g -> g.Where(fun x -> x.Price = g.Max(fun z -> z.Price))))

    [<Fact>]
    let ``Steps read objects built of a group`` () =
        assertNative (fun sales _ ->
            sales.GroupBy(fun s -> s.Shop)
                .Select(fun g -> {| Shop = g.Key; Of = {| Count = g.Count(); Best = g.Max(fun x -> x.Price) |} |})
                .Where(fun r -> r.Of.Count > 1)
                .OrderByDescending(fun r -> r.Of.Best)
                .ThenBy(fun r -> r.Shop))
        assertNative (fun sales _ ->
            sales.GroupBy(fun s -> s.Shop)
                .Select(fun g -> {| Shop = g.Key; Of = { Best = g.Max(fun x -> x.Price); Count = g.Count() } |})
                .OrderBy(fun r -> r.Of.Count)
                .ThenBy(fun r -> r.Shop))

    [<Fact>]
    let ``A record is the key, or a part of it`` () =
        assertNative (fun sales shops -> query {
            for s in sales do
            join shop in shops on (s.Shop = shop.No)
            groupValBy s shop into g
            sortBy g.Key.City
            select {| City = g.Key.City; Count = g.Count() |} })
        assertNative (fun sales shops -> query {
            for s in sales do
            join shop in shops on (s.Shop = shop.No)
            groupValBy s {| Shop = shop; Item = s.Item |} into g
            sortBy g.Key.Shop.No
            thenBy g.Key.Item
            select {| City = g.Key.Shop.City; Item = g.Key.Item; Total = g.Sum(fun x -> x.Price) |} })
        assertNative (fun sales shops -> query {
            for s in sales do
            join shop in shops on (s.Shop = shop.No)
            groupValBy s (shop, s.Item) into g
            select {| Key = g.Key; Count = g.Count() |} })

    /// <summary>The steps after <c>int (g.Average ..)</c> compared the average itself.</summary>
    [<Fact>]
    let ``A conversion around an aggregate is kept`` () =
        assertNative (fun sales _ ->
            sales.GroupBy(fun s -> s.Item)
                .Select(fun g -> {| Item = g.Key; Mean = int (g.Average(fun x -> float x.Price + 0.5)) |})
                .Where(fun r -> r.Mean = 3))
        assertNative (fun sales _ -> query {
            for s in sales do
            groupBy s.Item into g
            let mean = int (g.Average(fun x -> float x.Price + 0.5))
            sortBy mean
            thenBy g.Key
            select (g.Key, mean * 2) })
        assertNative (fun sales _ -> sales.Select(fun s -> s.Rate).Select(fun r -> int r).Where(fun r -> r = 2))
        assertNative (fun sales _ ->
            sales.GroupBy(fun s -> s.Shop).Where(fun g -> g.Max(fun x -> x.Level) = SaleLevel.Low).Select(fun g -> g.Key))

    [<Fact>]
    let ``Members that differ in case alone`` () =
        assertNative (fun sales _ -> sales.Select(fun s -> { N = s.Item; n = s.Price }))
        assertNative (fun sales _ -> sales.Select(fun s -> { V = s.Id; v = s.Price }).Where(fun t -> t.v > 4 && t.V > 1).OrderBy(fun t -> t.v).ThenBy(fun t -> t.V))
        assertNative (fun sales _ ->
            sales.Select(fun s -> {| Id = s.Id; T = { V = s.Id; v = s.Price } |}).GroupBy(fun r -> r.T).OrderBy(fun g -> g.Key.v).ThenBy(fun g -> g.Key.V).Select(fun g -> {| Key = g.Key; C = g.Count() |}))
        assertNative (fun sales _ -> sales.GroupBy(fun s -> s.Item).Select(fun g -> {| N = g.Key; n = g.Count() |}))

    [<Fact>]
    let ``What a constructor computes is not read as its argument`` () =
        use frame = DataFrame.ofRecords sales
        let rows = frame.AsQueryable<SaleRow>()
        Assert.Equal<string list>([ "D10"; "D6" ], rows.Select(fun s -> Doubled s.Price).Take(2).ToList() |> Seq.map string |> List.ofSeq)
        let refusal =
            Assert.Throws<Polars.NET.Core.Exceptions.PolarsPushdownException>(fun () ->
                rows.Select(fun s -> Doubled s.Price).Where(fun d -> d.Price = 10).ToList() |> ignore)
        Assert.Contains("The constructor of Doubled", refusal.Message)

    /// The shops of the sales whose number is their price: there is none for some.
    let private ofPrice (sales: IQueryable<SaleRow>) (shops: IQueryable<ShopRow>) =
        sales.LeftJoin(shops, (fun s -> s.Price), (fun shop -> shop.No), (fun s shop -> {| Sale = s; Shop = shop |}))

    [<Fact>]
    let ``A record that may be missing is a key`` () =
        assertNative (fun sales shops -> query {
            for s in sales do
            leftOuterJoin shop in shops on (s.Price = shop.No) into matches
            for shop in matches.DefaultIfEmpty() do
            groupBy shop into g
            select (g.Key, g.Count()) })
        assertNative (fun sales shops -> query {
            for s in sales do
            leftOuterJoin shop in shops on (s.Price = shop.No) into matches
            for shop in matches.DefaultIfEmpty() do
            groupBy shop into g
            where (not (isNull (box g.Key)))
            select {| City = g.Key.City; Count = g.Count() |} })
        assertNative (fun sales shops -> query {
            for s in sales do
            leftOuterJoin shop in shops on (s.Price = shop.No) into matches
            for shop in matches.DefaultIfEmpty() do
            groupBy {| Shop = shop; Of = s.Shop |} into g
            select {| Key = g.Key.Shop; Of = g.Key.Of; Count = g.Count() |} })
        assertNative (fun sales shops ->
            (ofPrice sales shops).GroupBy(fun p -> p.Shop).Select(fun g -> {| Key = g.Key; Count = g.Count() |}))

    [<Fact>]
    let ``A record a condition leaves out`` () =
        assertNative (fun sales _ ->
            sales.Select(fun s -> {| Id = s.Id; Shop = (if s.Price > 4 then { No = s.Price; City = s.Item } else Unchecked.defaultof<ShopRow>) |}))

    [<Fact>]
    let ``A key asked whether it is null`` () =
        assertNative (fun sales _ ->
            sales.GroupBy(fun s -> {| Shop = s.Shop; Item = s.Item |}).Where(fun g -> not (isNull (box g.Key))).Select(fun g -> {| Shop = g.Key.Shop; Count = g.Count() |}))

    [<Fact>]
    let ``Pairs within a group`` () =
        assertNative (fun sales _ -> query {
            for s in sales do
            groupBy s.Shop into g
            for a in g do
            for b in g do
            where (a.Id < b.Id)
            select (g.Key, a.Id, b.Id) })
        assertNative (fun sales _ -> query {
            for s in sales do
            groupBy s.Rate into g
            for a in g do
            for b in g do
            where (a.Id < b.Id)
            select {| A = a.Id; B = b.Id |} })

    [<Fact>]
    let ``A value of a group reads the element`` () =
        assertNative (fun sales _ -> query {
            for s in sales do
            groupBy s.Shop into g
            for x in g do
            where (g.Count(fun z -> z.Price > x.Price) = 0)
            select (g.Key, x.Id) })
        assertNative (fun sales _ -> query {
            for s in sales do
            groupBy s.Shop into g
            for x in g do
            where (not (g.Any(fun z -> z.Price > x.Price)))
            select {| Shop = g.Key; Id = x.Id; Count = g.Count() |} })
        assertNative (fun sales _ ->
            sales.GroupBy(fun s -> s.Shop).SelectMany(fun g -> g.Where(fun x -> g.Count(fun z -> z.Price > x.Price) < 2)))

    // A key that is a tuple the rows hold, whole in the selection, with steps after it.
    [<Fact>]
    let ``A key of a tuple column read whole`` () =
        assertNative (fun sales _ ->
            let paired = query { for s in sales do select { PairedSale.Id = s.Id; Pair = (s.Shop, s.Item) } }
            let grouped = query { for x in paired do groupBy x.Pair into g; select { g.First() with Id = g.Count(); Pair = g.Key } }
            query { for x in grouped do where (x.Id > 1 || fst x.Pair = 3); select (x.Pair, x.Id) })

    // Distinct rows that hold the shop of a left join, which is missing for some: the other columns of the join told those apart.
    [<Fact>]
    let ``Distinct rows holding a missing record`` () =
        assertNative (fun sales shops -> query {
            for s in sales do
            leftOuterJoin shop in shops on (s.Price = shop.No) into matches
            for shop in matches.DefaultIfEmpty() do
            select {| Shop = shop |}
            distinct })
        assertNative (fun sales shops -> query {
            for s in sales do
            leftOuterJoin shop in shops on (s.Price = shop.No) into matches
            for shop in matches.DefaultIfEmpty() do
            select (s.Shop, shop)
            distinct })
        assertNative (fun sales shops -> query {
            for s in sales do
            leftOuterJoin shop in shops on (s.Price = shop.No) into matches
            for shop in matches.DefaultIfEmpty() do
            select {| S = s.Shop; s = shop |}
            distinct })
        assertNative (fun sales shops -> (ofPrice sales shops).Select(fun p -> {| Shop = p.Shop |}).Distinct())

    // An option of an option has no column the engine holds (Some None would read as None): refused with what to write instead.
    [<Fact>]
    let ``An option of an option is refused with its fix`` () =
        use saleFrame = DataFrame.ofRecords sales
        let refusal =
            Assert.Throws<Polars.NET.Core.Exceptions.PolarsPushdownException>(fun () ->
                query { for s in saleFrame.AsQueryable<SaleRow>() do select (if s.Price > 4 then Some(if s.Shop > 1 then Some s.Id else None) else None) }
                |> List.ofSeq |> ignore)
        Assert.Contains("an option of an option (int option option) is not translated", refusal.Message)
        Assert.Contains("Option.bind gives the inner option", refusal.Message)

    // Groups joined to rows, read by their key and aggregates in the selection after the join (as C# reads them in the
    // join's result).
    [<Fact>]
    let ``Groups joined to rows then selected`` () =
        assertNative (fun sales shops -> query { for s in sales do groupBy s.Shop into g; join shop in shops on (g.Key = shop.No); select (g.Key, g.Count(), shop.City) })
        assertNative (fun sales shops -> query { for s in sales do groupBy s.Shop into g; join shop in shops on (g.Key = shop.No); select {| Shop = shop; Best = g.Max(fun s -> s.Price) |} })

    // The row of a group a step picks (Seq.maxBy) is held whole, one struct column; crossed with rows that have members
    // of the same names, a step after reads its own (it read the other side's `Id`: F# names the pair's parameters _argN,
    // which were passed over as scope names).
    [<Fact>]
    let ``A picked row of a group crossed with rows reads its own members`` () =
        assertNative (fun sales _ -> query {
            for best in query { for s in sales do groupBy s.Shop into g; select (g |> Seq.maxBy (fun s -> s.Price)) } do
            for s in sales do
            where (s.Shop = best.Shop)
            select (best.Id, s.Id, best.Price) })
        assertNative (fun sales _ -> query {
            for best in query { for s in sales do groupBy s.Level into g; select (g |> Seq.maxBy (fun s -> s.Id)) } do
            for s in sales do
            select (best.Id, s.Id) })

    // A list built in the query is a list the engine makes; a value a .NET callback makes (a set), read by a step that
    // runs in .NET, is refused with the member it reads and where to read it instead.
    [<Fact>]
    let ``A list built in the query is a value of the row a later step reads`` () =
        use saleFrame = DataFrame.ofRecords sales
        let got =
            query { for s in saleFrame.AsQueryable<SaleRow>() do let ps = [ s.Price; s.Shop ] in where (List.contains 5 ps); select (s.Id, List.max ps) }
            |> List.ofSeq
        let want = [ for s in sales do let ps = [ s.Price; s.Shop ] in if List.contains 5 ps then s.Id, List.max ps ]
        Assert.Equal<(int * int) list>(want, got)

    [<Fact>]
    let ``A step over a set built in the query is refused with what it reads`` () =
        use saleFrame = DataFrame.ofRecords sales
        let refusal =
            Assert.Throws<Polars.NET.Core.Exceptions.PolarsPushdownException>(fun () ->
                query { for s in saleFrame.AsQueryable<SaleRow>() do let ps = set [ s.Price; s.Shop ] in where (Set.contains 5 ps); select s.Id }
                |> List.ofSeq |> ignore)
        Assert.Contains("reads members of its rows (Item2) that the engine does not hold as columns", refusal.Message)

    /// The steps after a join of groups (`groupBy .. into g; join ..`) read the group's key and aggregates, made once a
    /// group before the join, also where the other side meets a group several times. They were refused.
    [<Fact>]
    let ``Steps after a join of groups read the group`` () =
        assertNative (fun sales shops -> query { for s in sales do groupBy s.Shop into g; join shop in shops on (g.Key = shop.No); where (g.Count() > 1); select (g.Key, shop.City) })
        assertNative (fun sales shops -> query { for s in sales do groupBy s.Shop into g; join shop in shops on (g.Key = shop.No); where (shop.No > 1); select (g.Key, g.Count()) })
        assertNative (fun sales shops -> query { for s in sales do groupBy s.Shop into g; join shop in shops on (g.Key = shop.No); sortByDescending (g.Sum(fun s -> s.Price)); thenBy shop.No; select (g.Key, shop.City) })
        assertNative (fun sales shops -> query { for s in sales do groupBy s.Shop into g; join shop in shops on (g.Key = shop.No); join other in shops on (shop.No + 1 = other.No); select (g.Key, g.Count(), other.City) })
        assertNative (fun sales _ -> query { for s in sales do groupBy s.Shop into g; join t in sales on (g.Key = t.Shop); where (g.Count() > 1); select (t.Id, g.Count(), g.Sum(fun s -> s.Price)) })

    /// A join whose inner side is the groups of another query reads their key and aggregates. It was refused.
    [<Fact>]
    let ``A join of the groups of another query`` () =
        assertNative (fun sales shops -> query { for shop in shops do join g in (query { for s in sales do groupBy s.Shop into g; select g }) on (shop.No = g.Key); select (shop.City, g.Count()) })
        assertNative (fun sales shops -> query { for shop in shops do join g in (query { for s in sales do groupBy s.Shop into g; select g }) on (shop.No = g.Key); where (g.Count() > 1); sortBy (g.Sum(fun s -> s.Price)); select (shop.City, g.Max(fun s -> s.Price)) })
        assertNative (fun sales _ -> query { for t in sales do join g in (query { for s in sales do groupBy s.Shop into g; select g }) on (t.Shop = g.Key); select (t.Id, g.Count()) })

    /// The rows of `leftOuterJoin .. into xs; for x in xs do` read the group (a shop without sales has one, its default),
    /// as a subquery of the outer rows. It was refused.
    [<Fact>]
    let ``The rows of a left outer join read their group`` () =
        assertNative (fun sales shops -> query { for z in shops do leftOuterJoin x in sales on (z.No = x.Shop) into xs; for x in xs do select (z.City, Seq.length xs) })
        assertNative (fun sales shops -> query { for z in shops do leftOuterJoin x in (query { for s in sales do where (s.Shop <> 4); select s }) on (z.No = x.Shop) into xs; for x in xs do select (z.City, Seq.length xs, (if isNull (box x) then 0 else x.Id)) })
        assertNative (fun sales shops -> query { for z in shops do leftOuterJoin x in sales on (z.No = x.Shop) into xs; for x in xs do where (Seq.length xs > 1); select (z.City, x.Id) })

    /// A tuple key with steps within the group by a value of each element: the engine failed ("Item1" not found).
    [<Fact>]
    let ``Steps by a value of each element under a tuple key`` () =
        assertNative (fun sales _ -> query { for s in sales do groupBy (s.Shop, s.Item) into g; select (g.Key, g.Where(fun x -> g.Count(fun z -> z.Price > x.Price) < 1).Select(fun x -> x.Id).ToList()) })
        assertNative (fun sales _ -> query { for s in sales do groupBy (struct (s.Shop, s.Level)) into g; select (g.Key, g.Sum(fun x -> g.Count(fun z -> z.Price < x.Price))) })

    /// A grouping after `leftOuterJoin .. into zs` whose elements read the group (`let n = Seq.length zs`). It was refused.
    [<Fact>]
    let ``A grouping reads the group of a left outer join`` () =
        assertNative (fun sales shops -> query { for z in shops do leftOuterJoin x in sales on (z.No = x.Shop) into xs; for x in xs do let n = Seq.length xs in groupValBy n z.City into h; select (h.Key, h.Sum()) })

    /// The rows of a group after a join of groups (`for x in g do`), and an aggregate that reads the other side. They were refused.
    [<Fact>]
    let ``The rows of a group after a join of groups`` () =
        assertNative (fun sales shops -> query { for s in sales do groupBy s.Shop into g; join z in shops on (g.Key = z.No); for x in g do select (z.City, x.Id) })
        assertNative (fun sales shops -> query { for s in sales do groupBy s.Shop into g; join z in shops on (g.Key = z.No); select (z.City, g.Count(fun x -> x.Price > z.No)) })
        assertNative (fun sales shops -> query { for x in sales do groupBy { FK = x.Shop; FI = x.Item } into g; join z in shops on (g.Key.FK = z.No); for y in g do select (z.City, y.Id) })
