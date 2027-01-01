namespace Kaminari.Samidare.IR.Passes

open System
open System.Collections.Generic
open Kaminari.Samidare.IR

/// Subplans a query's optimized plan computes more than once, shared: each is computed once, for all its readers.
///
/// It runs behind every other pass. What a reader filters or joins its copy by has moved into it by then, so subplans that are
/// still equal give every reader the very rows it asked for, and sharing them takes nothing from anyone. (CommonSubplanSharing, which
/// runs before the passes, takes what one reader's filters would have left out of its copy: it leaves the repeats of SQL's texts alone.)
///
/// A frontend names the columns of each place in the text anew (`ss_item_sk#3`, `ss_item_sk#60`), so equal here means equal but for the names of
/// columns: the first copy is the shared one, and the others read it with its columns renamed to theirs. TPC-DS Q44 ranks the same averages
/// upwards and downwards.
module internal RepeatedSubplans =

    let private placeholder = LogicalPlanOps.placeholder

    /// Whether an expression gives the same values each time it is evaluated over the same rows, and may as well be evaluated once.
    let rec isRepeatable (expr: ScalarExpr) : bool =
        match expr with
        | ScalarExpr.Udf _
        | ScalarExpr.Subquery _
        | ScalarExpr.Function(ScalarFunction.ShuffleRows, _, _) -> false
        | _ -> ScalarExprOps.children expr |> List.forall isRepeatable

    let private withoutAlias (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Alias(inner, _) -> inner
        | _ -> expr

    /// Whether a projection makes one row of all its input's: aggregates, nothing of a single row beside them.
    let private isOfAllRows (columns: (string * ScalarExpr) list) =
        let rec isOfGroup (expr: ScalarExpr) =
            match expr with
            | ScalarExpr.Aggregation _ -> true
            | ScalarExpr.Column _
            | ScalarExpr.OuterColumn _
            | ScalarExpr.Window _
            | ScalarExpr.Subquery _
            | ScalarExpr.Udf _ -> false
            | _ -> ScalarExprOps.children expr |> List.forall isOfGroup
        columns |> List.forall (snd >> isOfGroup) && columns |> List.exists (snd >> ScalarExprOps.aggregatesRows)

    /// Whether computing a subplan once is worth holding its rows: what joins or groups, and what reads a table for one row.
    let private isWorthSharing (plan: LogicalPlan) =
        match plan with
        | LogicalPlan.Project(_, columns) when isOfAllRows columns -> true
        | _ -> CommonSubplanSharing.isWorthSharing plan

    /// What expressions that are the same but for the names of the columns they read have in common.
    let rec private shapeOfValue (expr: ScalarExpr) : int =
        let own =
            match expr with
            | ScalarExpr.Column _ -> 1
            | ScalarExpr.Literal value -> hash value
            | ScalarExpr.Binary(op, _, _) -> 2 + hash op
            | ScalarExpr.Function(fn, _, _) -> 3 + hash fn
            | ScalarExpr.Aggregation(kind, _, _) -> 4 + hash kind
            | ScalarExpr.InList(_, InListSource.Literals values, _, _) -> 6 + hash values
            | ScalarExpr.Cast(_, target, _) -> 7 + hash target
            | ScalarExpr.Udf(name, _, _, _) -> 8 + hash name
            | _ -> 5
        ScalarExprOps.children (withoutAlias expr) |> List.fold (fun shape child -> shape * 31 + shapeOfValue (withoutAlias child)) own

    let private namesOf (plan: LogicalPlan) = (SchemaInference.inferPlanSchema plan).ColumnNames |> List.ofSeq

    /// What a node does to its input, without the names it gives columns.
    let private unnamed (node: LogicalPlan) : LogicalPlan =
        let nameless columns = columns |> List.map (fun (_, e) -> "", withoutAlias e)
        match node with
        | LogicalPlan.Project(_, columns) -> LogicalPlan.Project(placeholder, nameless columns)
        | LogicalPlan.WithColumns(_, columns) -> LogicalPlan.WithColumns(placeholder, nameless columns)
        | LogicalPlan.GroupBy(_, keys, aggs, having, inOrder) ->
            LogicalPlan.GroupBy(placeholder, keys |> List.map withoutAlias, nameless aggs, having, inOrder)
        | LogicalPlan.WithRowIndex(_, _, offset) -> LogicalPlan.WithRowIndex(placeholder, "", offset)
        | _ -> LogicalPlanOps.mapInputs (fun _ -> placeholder) node

    /// Whether two plans give the same rows, their columns' names apart; the columns of one are then those of the other place by place.
    let rec private isSame (a: LogicalPlan) (b: LogicalPlan) : bool =
        obj.ReferenceEquals(a, b)
        || match a, b with
           | LogicalPlan.Scan _, _
           | LogicalPlan.Empty _, _ -> a = b
           | LogicalPlan.Shared(x, _), LogicalPlan.Shared(y, _) -> x = y
           | LogicalPlan.Filter(x, _), LogicalPlan.Filter(y, _)
           | LogicalPlan.Project(x, _), LogicalPlan.Project(y, _)
           | LogicalPlan.GroupBy(x, _, _, _, _), LogicalPlan.GroupBy(y, _, _, _, _)
           | LogicalPlan.Sort(x, _), LogicalPlan.Sort(y, _)
           | LogicalPlan.Limit(x, _, _), LogicalPlan.Limit(y, _, _)
           | LogicalPlan.WithRowIndex(x, _, _), LogicalPlan.WithRowIndex(y, _, _) ->
               isSame x y && unnamed (LogicalPlanOps.mapExpressions (renamed x y) a) = unnamed b
           | LogicalPlan.WithColumns(x, _), LogicalPlan.WithColumns(y, _) ->
               isSame x y
               && unnamed (LogicalPlanOps.mapExpressions (renamed x y) a) = unnamed b
               // (A column of the input replaced in one is its counterpart in the other.)
               && replaced x a = replaced y b
           | LogicalPlan.Distinct(x, subset, keep, inOrder), LogicalPlan.Distinct(y, subset', keep', inOrder') ->
               let names = List.zip (namesOf x) (namesOf y) |> Map.ofList
               isSame x y && keep = keep' && inOrder = inOrder' && (subset |> Option.map (List.map (fun name -> names.[name]))) = subset'
           | LogicalPlan.Join(x, z, leftOn, rightOn, _, _, _, _, _), LogicalPlan.Join(y, w, leftOn', rightOn', _, _, _, _, _) ->
               isSame x y
               && isSame z w
               && leftOn |> List.map (renamed x y) = leftOn'
               && rightOn |> List.map (renamed z w) = rightOn'
               && kindOfJoin a = kindOfJoin b
               // (Columns of one name on both sides are one, or get a suffix: the same ones on both.)
               && inBoth x z = inBoth y w
           | LogicalPlan.Union(x, z, all), LogicalPlan.Union(y, w, all') ->
               // (Its inputs meet by name.)
               all = all' && isSame x y && isSame z w && inBoth x z = inBoth y w
           | _ -> a = b

    /// An expression over the columns of `x` as one over those of `y`, which is the same.
    and private renamed (x: LogicalPlan) (y: LogicalPlan) : ScalarExpr -> ScalarExpr =
        let names = List.zip (namesOf x) (namesOf y) |> List.filter (fun (a, b) -> a <> b) |> Map.ofList
        if names.IsEmpty then id else ScalarExprOps.renameColumns names

    /// The places of the input's columns that a WithColumns replaces, and of those that replace them.
    and private replaced (input: LogicalPlan) (node: LogicalPlan) =
        match node with
        | LogicalPlan.WithColumns(_, columns) -> meeting (namesOf input) (columns |> List.map fst)
        | _ -> []

    /// The places of the columns that have one name in both plans.
    and private inBoth (left: LogicalPlan) (right: LogicalPlan) = meeting (namesOf left) (namesOf right)

    and private meeting (left: string list) (right: string list) : (int * int) list =
        let places = right |> List.mapi (fun i name -> name, i) |> Map.ofList
        left |> List.mapi (fun i name -> places.TryFind name |> Option.map (fun j -> i, j)) |> List.choose id

    and private kindOfJoin (node: LogicalPlan) =
        match node with
        | LogicalPlan.Join(_, _, _, _, how, suffix, coalesce, nullsEqual, inOrder) -> Some(how, suffix, coalesce, nullsEqual, inOrder)
        | _ -> None

    /// What subplans that are the same have in common, told at once; how many nodes they have; and whether they may be computed once.
    let private shapesOf () : LogicalPlan -> struct (int * int * bool) =
        let shapes = Dictionary<LogicalPlan, struct (int * int * bool)>(HashIdentity.Reference)
        let rec shapeOf (node: LogicalPlan) : struct (int * int * bool) =
            match shapes.TryGetValue node with
            | true, known -> known
            | _ ->
                let kind =
                    match node with
                    | LogicalPlan.Scan(source, _) -> hash source
                    | LogicalPlan.Filter _ -> 1
                    | LogicalPlan.Project(_, columns) -> 2 + 31 * columns.Length
                    | LogicalPlan.WithColumns(_, columns) -> 3 + 31 * columns.Length
                    | LogicalPlan.GroupBy(_, keys, aggs, _, _) -> 4 + 31 * (keys.Length + 31 * aggs.Length)
                    | LogicalPlan.Join(_, _, on, _, how, _, _, _, _) -> 5 + 31 * (on.Length + 31 * hash how)
                    | LogicalPlan.Shared(id, _) -> 6 + 31 * id
                    | LogicalPlan.Limit(_, offset, count) -> 7 + 31 * hash (offset, count)
                    | _ -> 8
                let mutable shape, size = LogicalPlanOps.expressionsOf node |> List.fold (fun shape e -> shape * 31 + shapeOfValue (withoutAlias e)) kind, 1
                let mutable repeatable = LogicalPlanOps.expressionsOf node |> List.forall isRepeatable && (LogicalPlanOps.perRowPlans node).IsEmpty
                for input in LogicalPlanOps.getInputs node do
                    let struct (s, n, r) = shapeOf input
                    shape <- shape * 31 + s
                    size <- min (Int32.MaxValue / 2) (size + n)
                    repeatable <- repeatable && r
                shapes.[node] <- struct (shape, size, repeatable)
                struct (shape, size, repeatable)
        shapeOf

    /// Groupings of the same rows by the same keys, and aggregates of all of the same rows, that differ in what they compute alone, as one that computes all of it, which
    /// each then reads its own columns of. (TPC-DS Q9 asks for a count and two averages of the same rows, each in a subquery of its own.)
    let private withAggregatesTogether (plan: LogicalPlan) : LogicalPlan =
        let shapeOf = shapesOf ()
        /// The input, the keys and the aggregates of a node that may compute more of them.
        let parts (node: LogicalPlan) =
            match node with
            | LogicalPlan.Project(input, columns) when isOfAllRows columns -> ValueSome(struct (input, [], columns))
            | LogicalPlan.GroupBy(input, keys, aggs, None, _) -> ValueSome(struct (input, keys, aggs))
            | _ -> ValueNone
        let orderOf (node: LogicalPlan) = match node with LogicalPlan.GroupBy(_, _, _, _, inOrder) -> Some inOrder | _ -> None
        let found, met = ResizeArray<LogicalPlan>(), HashSet<LogicalPlan>(HashIdentity.Reference)
        plan
        |> LogicalPlanOps.sharedOnce (fun visit node ->
            // (A node met again by another way is one object, and is shared as it is.)
            if (parts node).IsSome && (let struct (_, _, repeatable) = shapeOf node in repeatable) && met.Add node then found.Add node
            LogicalPlanOps.getInputs node |> List.iter visit)
        /// For each node, the one whose input is read instead, the name its columns have there, and all that is computed there.
        let instead = Dictionary<LogicalPlan, struct (LogicalPlan * string list * Dictionary<ScalarExpr, string>)>(HashIdentity.Reference)
        for _, alike in
            found
            |> Seq.groupBy (fun node ->
                let struct (input, keys, _) = (parts node).Value
                let struct (shape, _, _) = shapeOf input
                struct (shape, orderOf node, keys |> List.map (withoutAlias >> shapeOfValue))) do
            let firsts = ResizeArray<struct (LogicalPlan * Dictionary<ScalarExpr, string> * ResizeArray<struct (LogicalPlan * string list)>)>()
            for node in alike do
                let struct (input, keys, aggs) = (parts node).Value
                let first =
                    firsts
                    |> Seq.tryFind (fun struct (first, _, _) ->
                        let struct (input', keys', _) = (parts first).Value
                        isSame input input' && keys |> List.map (withoutAlias >> renamed input input') = (keys' |> List.map withoutAlias))
                let struct (first, all, readers) =
                    match first with
                    | Some known -> known
                    | None ->
                        let added = struct (node, Dictionary(HashIdentity.Structural), ResizeArray())
                        firsts.Add added
                        added
                let struct (input', _, _) = (parts first).Value
                let taken = keys.Length
                let own =
                    aggs
                    |> List.map (fun (_, e) ->
                        let e = renamed input input' (withoutAlias e)
                        match all.TryGetValue e with
                        | true, name -> name
                        | _ ->
                            let name = $"together#{taken + all.Count}"
                            all.[e] <- name
                            name)
                readers.Add(struct (node, own))
            for struct (first, all, readers) in firsts do
                // (Where each computes all there is they are the same as they stand.)
                if readers.Exists(fun struct (_, own) -> (List.distinct own).Length < all.Count) then
                    for struct (node, own) in readers do
                        instead.[node] <- struct (first, own, all)
        if instead.Count = 0 then
            plan
        else
            let together = Dictionary<LogicalPlan, LogicalPlan>(HashIdentity.Reference)
            plan
            |> LogicalPlanOps.sharedOnce (fun rewrite node ->
                match instead.TryGetValue node with
                | true, struct (first, own, all) ->
                    let one =
                        match together.TryGetValue first with
                        | true, known -> known
                        | _ ->
                            // (In the order they were met: nothing is taken out.)
                            let computed = all |> Seq.map (fun entry -> entry.Value, entry.Key) |> List.ofSeq
                            let known =
                                match first with
                                | LogicalPlan.GroupBy(input, keys, _, _, inOrder) ->
                                    LogicalPlan.GroupBy(rewrite input, keys |> List.mapi (fun i key -> ScalarExpr.Alias(withoutAlias key, $"together#{i}")), computed, None, inOrder)
                                | _ -> LogicalPlan.Project(rewrite (LogicalPlanOps.getInputs first).Head, computed)
                            together.[first] <- known
                            known
                    let keys = match first with LogicalPlan.GroupBy(_, keys, _, _, _) -> keys |> List.mapi (fun i _ -> $"together#{i}") | _ -> []
                    LogicalPlan.Project(one, List.zip (namesOf node) (keys @ own) |> List.map (fun (name, there) -> name, ScalarExpr.Column there))
                | _ -> LogicalPlanOps.mapInputs rewrite node)

    /// One position of a node in the plan's tree.
    [<AllowNullLiteral>]
    type private Place(node: LogicalPlan, children: Place list) =
        member _.Node = node
        member _.Children = children
        /// Whether it is in a copy that is no longer computed.
        member val IsGone = false with get, set
        /// The shared subplan it is a copy of: its number, and its first place.
        member val Copies: struct (int * Place) voption = ValueNone with get, set

    /// Shares the subplans that `isWorthSharing` and that the plan holds more than once, the largest first.
    let apply (plan: LogicalPlan) : LogicalPlan =
        let plan = withAggregatesTogether plan
        let shapeOf = shapesOf ()
        let places = ResizeArray<Place>()
        let met = HashSet<int>()
        let mutable nextId = 0
        let rec placeOf (node: LogicalPlan) : Place =
            let children =
                match node with
                // Computed once already: from its second reader on it is not looked into.
                | LogicalPlan.Shared(id, body) ->
                    nextId <- max nextId (id + 1)
                    if met.Add id then [ placeOf body ] else []
                | _ -> LogicalPlanOps.getInputs node |> List.map placeOf
            let place = Place(node, children)
            places.Add place
            place

        let root = placeOf plan
        let rec leave (place: Place) =
            place.IsGone <- true
            place.Children |> List.iter leave

        let candidates =
            places
            |> Seq.filter (fun place ->
                let struct (_, _, repeatable) = shapeOf place.Node
                repeatable && not place.Node.IsShared && isWorthSharing place.Node)
            |> Seq.groupBy (fun place -> shapeOf place.Node)
            |> Seq.map (fun (struct (_, size, _), alike) -> size, List.ofSeq alike)
            |> Seq.filter (fun (_, alike) -> alike.Length > 1)
            |> Seq.sortByDescending fst
            |> List.ofSeq

        let mutable isShared = false
        for _, alike in candidates do
            // Those a larger one took with it are no longer there; of the others each goes to the first it is the same as.
            let firsts = ResizeArray<Place>()
            for place in alike do
                if not place.IsGone && place.Copies.IsNone then
                    match firsts |> Seq.tryFind (fun first -> isSame first.Node place.Node) with
                    | None -> firsts.Add place
                    | Some first ->
                        if first.Copies.IsNone then
                            first.Copies <- ValueSome(struct (nextId, first))
                            nextId <- nextId + 1
                        place.Copies <- first.Copies
                        place.Children |> List.iter leave
                        isShared <- true

        if not isShared then
            plan
        else
            let bodies = Dictionary<int, LogicalPlan>()
            let rec built (place: Place) : LogicalPlan =
                match place.Copies with
                | ValueNone -> below place
                | ValueSome(struct (id, first)) ->
                    let shared = bodyOf id (fun () -> below first)
                    match List.zip (namesOf first.Node) (namesOf place.Node) with
                    | names when names |> List.forall (fun (theirs, own) -> theirs = own) -> shared
                    | names -> LogicalPlan.Project(shared, names |> List.map (fun (theirs, own) -> own, ScalarExpr.Column theirs))
            and bodyOf (id: int) (body: unit -> LogicalPlan) =
                match bodies.TryGetValue id with
                | true, known -> known
                | _ ->
                    let known = LogicalPlan.Shared(id, body ())
                    bodies.[id] <- known
                    known
            and below (place: Place) : LogicalPlan =
                match place.Node, place.Children with
                | LogicalPlan.Shared(id, _), [] -> bodies.[id]
                | LogicalPlan.Shared(id, _), body :: _ -> bodyOf id (fun () -> built body)
                | node, children ->
                    let left = Queue children
                    LogicalPlanOps.mapInputs (fun _ -> built (left.Dequeue())) node

            built root
