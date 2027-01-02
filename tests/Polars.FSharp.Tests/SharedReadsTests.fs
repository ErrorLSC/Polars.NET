namespace Polars.FSharp.Tests

open Xunit
open Kaminari.Samidare.IR
open Kaminari.Samidare.IR.ScalarExprOps
open Kaminari.Samidare.IR.Passes

/// SharedReads over hand-built plans: which tables read several times are read once, and what of them.
module SharedReadsTests =

    let private names = LogicalSchema.OfFields [ ("id", LogicalTypes.Int64); ("name", LogicalTypes.String); ("city", LogicalTypes.String); ("born", LogicalTypes.Int64) ]
    let private facts = LogicalSchema.OfFields [ ("who", LogicalTypes.Int64); ("day", LogicalTypes.Int64); ("v", LogicalTypes.Int64); ("w", LogicalTypes.Int64) ]
    let private days = LogicalSchema.OfFields [ ("d", LogicalTypes.Int64); ("year", LogicalTypes.Int64) ]

    /// A table in memory.
    type private Held(rows: int64 option, schema: LogicalSchema) =
        interface ILogicalTableSource with
            member _.Name = "t"
            member _.Schema = schema
        interface ISourceStatistics with
            member _.EstimatedRows = rows

    /// One decoded as it is read, whose rows come in an order it says.
    type private File(rows: int64 option, schema: LogicalSchema, order: string list, rowCost: float) =
        inherit Held(rows, schema)
        new(rows, schema, order) = File(rows, schema, order, 0.0)
        interface ISourceDecoding with
            member _.RowCost = rowCost
        interface ISourceOrdering with
            member _.RowOrder = order |> List.map (fun c -> { Column = c; Descending = false; NullsLast = ValueNone })

    let private tables (people: int64) : SourceBinding array =
        [| SourceBinding.Table(File(Some people, names, []))
           SourceBinding.Table(File(Some 10_000_000L, facts, []))
           SourceBinding.Table(File(Some 70_000L, days, [])) |]

    let private scan slot schema = LogicalPlan.Scan(LogicalPlanSource.Slot slot, schema)
    let private people = scan 0 names
    let private sales = scan 1 facts
    let private calendar = scan 2 days
    let private eq name (value: int64) = ScalarExpr.Binary(BinaryOp.Eq, col name, ScalarExpr.Literal(LiteralValue.Int64 value))
    let private both a b = ScalarExpr.Binary(BinaryOp.And, a, b)
    let private either a b = ScalarExpr.Binary(BinaryOp.Or, a, b)
    let private filter e input = LogicalPlan.Filter(input, e)
    let private select columns input = LogicalPlan.Project(input, columns |> List.map (fun c -> c, col c))
    let private join left right leftKey rightKey = LogicalPlan.Join(left, right, [ col leftKey ], [ col rightKey ], JoinKind.Inner, None, JoinKeyCoalescing.KeepBoth, false, false)
    let private union a b = LogicalPlan.Union(a, b, true)

    /// The plans that are shared, each once.
    let private shared (plan: LogicalPlan) : LogicalPlan list =
        let found = System.Collections.Generic.Dictionary<int, LogicalPlan>()
        let rec look (plan: LogicalPlan) =
            match plan with
            | LogicalPlan.Shared(id, body) -> found.[id] <- body
            | _ -> ()
            LogicalPlanOps.getInputs plan |> List.iter look
        look plan
        found.Values |> List.ofSeq

    let private sharedOf sources plan = shared (SharedReads.apply true sources plan)

    /// The names of those who bought something, of two kinds of rows.
    let private named how = union (select [ "name"; "city" ] (join (filter (eq "v" 1L) sales) (how people) "who" "id")) (select [ "name"; "city" ] (join (filter (eq "w" 1L) sales) (how people) "who" "id"))

    [<Fact>]
    let ``A table that joins read whole each time is read once`` () =
        Assert.Contains(people, sharedOf (tables 100_000L) (named id))

    /// Joins in any order search the table with more rows by the keys of the other one, on whichever side it is.
    [<Fact>]
    let ``A table of which a few rows are looked up is read by each`` () =
        let few how = select [ "name" ] (how (filter (both (eq "v" 1L) (both (eq "w" 1L) (eq "day" 1L))) sales) people)
        let anyOrder left right = join left right "who" "id"
        let inOrder left right = LogicalPlan.Join(left, right, [ col "who" ], [ col "id" ], JoinKind.Inner, None, JoinKeyCoalescing.KeepBoth, false, true)
        Assert.DoesNotContain(people, sharedOf (tables 1_000_000L) (union (few anyOrder) (few anyOrder)))
        // (Where the joins would read it whole, those few rows are read once for both.)
        Assert.Contains(sharedOf (tables 1_000_000L) (union (few inOrder) (few inOrder)), fun body -> match body with LogicalPlan.Join(read, _, _, _, JoinKind.Semi, _, _, _, _) -> read = people | _ -> false)

    /// What a table is that is not read once: in memory, of rows nobody counted, in an order it says, more than is to be kept.
    [<Fact>]
    let ``Tables whose rows are not kept`` () =
        let none sources plan = Assert.DoesNotContain(people, sharedOf sources plan)
        let instead (table: Held) = tables 1L |> Array.mapi (fun i other -> if i = 0 then SourceBinding.Table table else other)
        none (instead (Held(Some 100_000L, names))) (named id)
        none (instead (File(None, names, []))) (named id)
        none (instead (File(Some 100_000L, names, [ "id" ]))) (named id)
        none (tables 100_000_000L) (named id)
        // Read once only.
        none (tables 100_000L) (join sales people "who" "id")

    [<Fact>]
    let ``Facts of which each reader's joins leave few are read by each`` () =
        let of' year columns = select columns (join sales (filter (eq "year" year) calendar) "day" "d")
        let plan = union (of' 2001L [ "v" ]) (of' 2002L [ "w" ])
        // The calendar's two years are read together, the facts are not.
        Assert.Equal<LogicalPlan list>([ filter (either (eq "year" 2001L) (eq "year" 2002L)) calendar ], sharedOf (tables 1L) plan)

    [<Fact>]
    let ``Rows are kept that a reader's filter lets through`` () =
        let kept a b = sharedOf (tables 100_000L) (union (select [ "name" ] (filter a people)) (select [ "city"; "name" ] (filter b people)))
        Assert.Equal<LogicalPlan list>([ filter (eq "born" 1L) people ], kept (eq "born" 1L) (eq "born" 1L))
        Assert.Equal<LogicalPlan list>([ filter (either (eq "born" 1L) (eq "born" 2L)) people ], kept (eq "born" 1L) (eq "born" 2L))
        // The second lets through nothing that the first does not.
        Assert.Equal<LogicalPlan list>([ filter (eq "born" 1L) people ], kept (eq "born" 1L) (both (eq "born" 1L) (eq "id" 7L)))

    /// The filter that chooses rows is still each reader's own.
    [<Fact>]
    let ``Readers keep their filters`` () =
        let plan = union (select [ "name" ] (filter (eq "born" 1L) people)) (select [ "name" ] (filter (eq "born" 2L) people))
        let read = LogicalPlan.Shared(1, filter (either (eq "born" 1L) (eq "born" 2L)) people)
        Assert.Equal(union (select [ "name" ] (filter (eq "born" 1L) read)) (select [ "name" ] (filter (eq "born" 2L) read)), SharedReads.apply true (tables 100_000L) plan)

    /// Many different tests of one row each cost more than reading the rows again.
    [<Fact>]
    let ``Rows chosen by many tests are read by each`` () =
        // One of a day, and of any of twelve values of another column.
        let one (n: int64) = select [ "v" ] (filter (both (eq "day" n) ([ 1L .. 12L ] |> List.map (fun i -> eq "w" (n * 100L + i)) |> List.reduce either)) sales)
        Assert.Empty(sharedOf (tables 1L) ([ 2L .. 6L ] |> List.fold (fun plan n -> union plan (one n)) (one 1L)))

    [<Fact>]
    let ``A filter that may fail is not tested on rows of others`` () =
        let checked' = ScalarExpr.Binary(BinaryOp.Eq, checkedNarrow LogicalTypes.Int32 (ScalarExpr.Literal(LiteralValue.Bool true)) (col "born"), ScalarExpr.Literal(LiteralValue.Int32 1))
        for body in sharedOf (tables 100_000L) (union (select [ "name" ] (filter checked' people)) (select [ "name" ] (filter (eq "born" 2L) people))) do
            Assert.Equal(people, body)

    let private ofYear year columns = select columns (join sales (filter (eq "year" year) calendar) "day" "d")

    /// Of a file whose rows are gone through from end to end for each reader.
    [<Fact>]
    let ``Facts are read once for the keys of every reader where each read costs`` () =
        let costly = tables 1L |> Array.mapi (fun i other -> if i = 1 then SourceBinding.Table(File(Some 10_000_000L, facts, [], 2.0)) else other)
        // The same days: kept once. The calendar is read by the filter both have.
        let same = union (ofYear 2001L [ "v" ]) (ofYear 2001L [ "w" ])
        Assert.Contains(sharedOf costly same, fun body -> match body with LogicalPlan.Join(read, _, [ ScalarExpr.Column "day" ], _, JoinKind.Semi, _, _, _, _) -> read = sales | _ -> false)
        // Days of two years: of either.
        let either' = sharedOf costly (union (ofYear 2001L [ "v" ]) (ofYear 2002L [ "w" ]))
        Assert.Contains(either', fun body -> match body with LogicalPlan.Join(_, LogicalPlan.Union _, _, _, JoinKind.Semi, _, _, _, _) -> true | _ -> false)
        // One reader wants them all.
        Assert.DoesNotContain(sharedOf costly (union (ofYear 2001L [ "v" ]) (select [ "w" ] sales)), fun body -> match body with LogicalPlan.Join _ -> true | _ -> false)

    /// Of text, which is gone through again by each reader, more is kept than of a file whose columns lie apart.
    [<Fact>]
    let ``A large table is read once where each read costs`` () =
        let ofCost rowCost = tables 1L |> Array.mapi (fun i other -> if i = 1 then SourceBinding.Table(File(Some 100_000_000L, facts, [], rowCost)) else other)
        let plan = [ 2L .. 6L ] |> List.fold (fun plan n -> union plan (select [ "v" ] (filter (eq "day" n) sales))) (select [ "v" ] (filter (eq "day" 1L) sales))
        Assert.Empty(sharedOf (ofCost 0.0) plan)
        Assert.Single(sharedOf (ofCost 2.0) plan) |> ignore

    /// What a window gives a row is of rows the keys would leave out.
    [<Fact>]
    let ``Keys do not reach beneath what reads other rows`` () =
        let costly = tables 1L |> Array.mapi (fun i other -> if i = 1 then SourceBinding.Table(File(Some 10_000_000L, facts, [], 2.0)) else other)
        let total = ScalarExpr.Window(ScalarExpr.Aggregation(AggKind.Sum, Some(col "v"), false), [ col "who" ], [], WindowFrame.Partition)
        let totals = LogicalPlan.Project(sales, [ "day", col "day"; "t", total ])
        let plan = union (select [ "t" ] (join totals (filter (eq "year" 2001L) calendar) "day" "d")) (ofYear 2001L [ "w" ])
        Assert.DoesNotContain(sharedOf costly plan, fun body -> match body with LogicalPlan.Join _ -> true | _ -> false)

    /// Joins computed once for two readers, which want columns of theirs: whether each then computes them itself.
    [<Fact>]
    let ``A large table joined with small ones is not kept for its readers`` () =
        let isApart rows rowCost body a b =
            let sources = tables 1L |> Array.mapi (fun i other -> if i = 1 then SourceBinding.Table(File(Some rows, facts, [], rowCost)) else other)
            let once = LogicalPlan.Shared(1, body)
            let plan = union (select [ a ] once) (select [ b ] once)
            let apart = SharedReads.apart sources plan
            if apart = union (select [ a ] body) (select [ b ] body) then true
            else
                Assert.Same(plan, apart)
                false
        let ofDays = join sales calendar "day" "d"
        Assert.True(isApart 100_000_000L 0.0 ofDays "v" "v")
        Assert.False(isApart 10_000_000L 0.0 ofDays "v" "v")
        // What counts are the columns that any of them wants.
        Assert.False(isApart 20_000_000L 0.0 ofDays "v" "v")
        Assert.True(isApart 20_000_000L 0.0 ofDays "v" "w")
        // Each read costs, the other side is large too, the rows are grouped.
        Assert.False(isApart 100_000_000L 2.0 ofDays "v" "v")
        Assert.False(isApart 100_000_000L 0.0 (join sales (LogicalPlan.Rename(sales, [ "who"; "day"; "v"; "w" ], [ "who2"; "day2"; "v2"; "w2" ])) "who" "who2") "v" "v")
        Assert.False(isApart 100_000_000L 0.0 (LogicalPlan.GroupBy(ofDays, [ col "who"; col "v" ], [], None, false)) "v" "v")
