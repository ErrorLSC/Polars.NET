namespace Kaminari.Samidare.IR.Passes

open System
open System.Collections.Generic
open Kaminari.Samidare.IR
open Kaminari.Samidare.IR.ScalarExprOps

/// Groups a large table by numbers in place of a small table's strings, where what comes behind the grouping goes on by those
/// strings: windows partitioned by them, joins of the groups with themselves. The strings are fetched by number where a value of
/// theirs is first needed, or behind all of it (TPC-DS Q47, Q57, Q67). Or where nothing goes on by them at all: they only tell the groups
/// apart, and no string is ever fetched (Q23 groups by an item's description beside its key, and reads the key).
///
/// The strings of one table that are used together everywhere have one number, the place of the row's strings among all there
/// are, in the order a Sort gives them: numbers are equal where all the strings are (a null equal to a null, as a grouping has
/// it) and sort as the strings do. Two things a number tells besides: it is null where all its strings are, so that a row an
/// outer join found no partner for and a level of a roll-up that leaves the keys out have the number their nulls had; and it is
/// below zero where some are, since a join finds no partner for a key with a null in it.
///
/// It pays where many rows are grouped for each row of the table, and only where the numbers are used again or the strings are not: a grouping
/// whose groups are sorted and given out is as fast by its strings. So a grouping is left alone unless its rows are estimated to be so many, by
/// row counts its sources tell, and a window or a join behind it takes the numbers, or all that is behind it lets them go.
module internal NumberedStrings =

    /// The fewest rows a grouping has for each row of the table its strings are from: the table's strings are sorted for their numbers. Measured over
    /// 8000 to 2 million rows, tables of 300 to 144 000 and one to seven strings: 40 to 55 % of the time is saved from there on by one or two short
    /// strings (which pay from 4 rows on), 15 to 30 % by a customer's seven, which cost more than they save at 10.
    [<Literal>]
    let private LeastPerNumbered = 16.0

    /// And the fewest rows at all: below it the stages that number and fetch are most of a query's time.
    [<Literal>]
    let private LeastGrouped = 8192.0

    /// One number for some string columns of a table.
    type private Numbering =
        {
            /// The grouping it is made for, and the places of its keys that the number stands for.
            Group: LogicalPlan
            Keys: int list
            /// The table with the number beside its columns: the plan, the number's column and the strings', in their order.
            Table: LogicalPlan
            Number: string
            Strings: string list
        }

    /// A number that the rows of a rewritten plan have in place of strings.
    type private Held =
        {
            Numbering: Numbering
            /// The number's column.
            Name: string
            /// The columns the plan had of the strings, by name, and which of the numbering's strings each is.
            Columns: Map<string, int>
        }

    /// A key of a grouping that is a string column of a small table.
    type private Key = { Table: LogicalPlan; Column: string }

    let private namesOf (plan: LogicalPlan) = (SchemaInference.inferPlanSchema plan).ColumnNames |> List.ofSeq

    let private isText (t: LogicalType) =
        match t with
        | LogicalType.Arrow(:? Apache.Arrow.Types.StringType | :? Apache.Arrow.Types.StringViewType) -> true
        | _ -> false

    /// The slot of the table a plan reads row by row, if that is all it does.
    let rec private tableOf (plan: LogicalPlan) : int option =
        match plan with
        | LogicalPlan.Scan(LogicalPlanSource.Slot slot, _) -> Some slot
        | LogicalPlan.Filter(input, _)
        | LogicalPlan.Project(input, _) when LogicalPlanOps.expressionsOf plan |> List.forall (fun e -> not (dependsOnOtherRows e || aggregatesRows e || containsCallback e)) -> tableOf input
        | _ -> None

    /// The input a column of a join comes from, under its own name.
    let private sideOf (left: LogicalPlan) (right: LogicalPlan) (how: JoinKind) (column: string) =
        if namesOf left |> List.contains column then Some left
        elif how.IsSemi || how.IsAnti then None
        elif namesOf right |> List.contains column then Some right
        else None

    /// The table, and the column of it, that a grouping's input has a column from, through joins, filters and renames.
    let rec private traced (plan: LogicalPlan) (column: string) : Key option =
        if (tableOf plan).IsSome then
            Some { Table = plan; Column = column }
        else
            match plan with
            | LogicalPlan.Filter(input, _) -> traced input column
            | LogicalPlan.Project(input, columns) ->
                match columns |> List.tryFind (fun (name, _) -> name = column) with
                | Some(_, ScalarExpr.Column source) -> traced input source
                | _ -> None
            // (A column a full join makes of two keys has the values of both sides.)
            | LogicalPlan.Join(left, right, _, _, how, _, _, _, _) when not how.IsFull -> sideOf left right how column |> Option.bind (fun side -> traced side column)
            | _ -> None

    /// How many times the numbers added to a table reach the plan's rows: as `carried` takes them.
    let rec private reaches (table: LogicalPlan) (plan: LogicalPlan) : int =
        if obj.ReferenceEquals(plan, table) then
            1
        else
            match plan with
            | LogicalPlan.Filter(input, _)
            | LogicalPlan.Project(input, _) -> reaches table input
            | LogicalPlan.Join(left, right, _, _, how, _, _, _, _) -> reaches table left + (if how.IsSemi || how.IsAnti then 0 else reaches table right)
            | _ -> 0

    /// The plan with tables replaced by the ones that have numbers, the numbers among its columns.
    let rec private carried (tables: (LogicalPlan * (LogicalPlan * string list)) list) (plan: LogicalPlan) : LogicalPlan * string list =
        match tables |> List.tryFind (fun (table, _) -> obj.ReferenceEquals(table, plan)) with
        | Some(_, numbered) -> numbered
        | None ->
            match plan with
            | LogicalPlan.Filter(input, predicate) ->
                let input, numbers = carried tables input
                LogicalPlan.Filter(input, predicate), numbers
            | LogicalPlan.Project(input, columns) ->
                let input, numbers = carried tables input
                LogicalPlan.Project(input, columns @ (numbers |> List.map (fun n -> n, col n))), numbers
            | LogicalPlan.Join(left, right, leftOn, rightOn, how, suffix, coalesce, nullsEqual, inOrder) ->
                let left, ofLeft = carried tables left
                let right, ofRight = if how.IsSemi || how.IsAnti then right, [] else carried tables right
                LogicalPlan.Join(left, right, leftOn, rightOn, how, suffix, coalesce, nullsEqual, inOrder), ofLeft @ ofRight
            | _ -> plan, []

    let private withoutAlias (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Alias(inner, _) -> inner
        | _ -> expr

    /// The keys of a grouping, with their names.
    let private keysOf (node: LogicalPlan) : (string * ScalarExpr) list =
        match node with
        | LogicalPlan.GroupBy(_, keys, _, _, _) -> List.zip (namesOf node |> List.take keys.Length) (keys |> List.map withoutAlias)
        | LogicalPlan.GroupingSets(_, spec) -> spec.KeyAliases
        | _ -> []

    /// What is grouped by numbers, and how: the keys of each grouping that have one together.
    type private Choice = Dictionary<LogicalPlan, int list list>

    /// One rewriting of a plan by a choice of numbers. What it finds against the choice it notes, for the next one.
    type private Rewriting(choice: Choice, keys: Dictionary<LogicalPlan, Map<int, Key>>, nullsLast: bool, firstId: int) =
        let shared = Dictionary<int, struct (LogicalPlan * Held list)>()
        let mutable nextId = firstId
        let mutable names = 0
        let fresh (what: string) =
            names <- names + 1
            $"{what}\000{names}"

        /// Keys of a grouping that were used apart from others they have a number with.
        member val Apart = ResizeArray<struct (LogicalPlan * int list * int list)>()
        /// The groupings whose numbers a window or a join took.
        member val Used = HashSet<LogicalPlan>(HashIdentity.Reference)
        /// The groupings of whose numbers one was let go: the rows behind have neither it nor its strings.
        member val LetGo = HashSet<LogicalPlan>(HashIdentity.Reference)
        /// The groupings of whose numbers one had strings of its fetched.
        member val Read = HashSet<LogicalPlan>(HashIdentity.Reference)

        /// Whether it paid to group by numbers: they were used again, or none of their strings was read.
        member this.Pays(group: LogicalPlan) = this.Used.Contains group || this.LetGo.Contains group && not (this.Read.Contains group)

        /// Notes the numbers among `held` that are not among those `kept`.
        member private this.Leaves(held: Held list, kept: Held list) =
            for h in held do
                if kept |> List.forall (fun k -> k.Name <> h.Name) then this.LetGo.Add h.Numbering.Group |> ignore

        /// The table of the keys with a number for each of `together`, and those numberings.
        member private _.Numbered(group: LogicalPlan, table: LogicalPlan, together: (int list * string list) list) : LogicalPlan * Numbering list =
            let columns = namesOf table |> List.map (fun n -> n, col n)
            let ranks =
                together
                |> List.map (fun (_, strings) ->
                    let orders = strings |> List.map (fun s -> { Expr = col s; Descending = false; NullsLast = nullsLast })
                    let rank = ScalarExpr.Function(ScalarFunction.Rank(RankMethod.Dense, None), [], LogicalType.Unknown)
                    fresh "rank", ScalarExpr.Cast(ScalarExpr.Window(rank, [], orders, WindowFrame.Partition), LogicalTypes.Int64, false))
            let numbers =
                List.zip together ranks
                |> List.map (fun ((_, strings), (rank, _)) ->
                    let isNull (s: string) = ScalarExpr.Unary(UnaryOp.IsNull, col s)
                    let anyNull = strings |> List.map isNull |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.Or, a, b))
                    let allNull = strings |> List.map isNull |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.And, a, b))
                    let ofSome = if strings.Length = 1 then col rank else ScalarExpr.Conditional(anyNull, ScalarExpr.Unary(UnaryOp.Negate, col rank), col rank)
                    fresh "number", ScalarExpr.Conditional(allNull, ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Int64), ofSome))
            let plan = LogicalPlan.Shared(nextId, LogicalPlan.Project(LogicalPlan.Project(table, columns @ ranks), columns @ numbers))
            nextId <- nextId + 1
            plan, List.map2 (fun (keys, strings) (number, _) -> { Group = group; Keys = keys; Table = plan; Number = number; Strings = strings }) together numbers

        /// The rows with the strings that the numbers `held` stand for, in place of the numbers.
        member private this.Fetched(plan: LogicalPlan, held: Held list) : LogicalPlan =
            held
            |> List.fold
                (fun plan held ->
                    let numbering = held.Numbering
                    this.Read.Add numbering.Group |> ignore
                    let number = fresh "number"
                    let read = held.Columns |> Map.toList |> List.map snd |> List.distinct |> List.map (fun i -> i, fresh "string") |> Map.ofList
                    let strings = read |> Map.toList |> List.map (fun (i, name) -> name, col numbering.Strings.[i])
                    let known = LogicalPlan.Distinct(LogicalPlan.Project(numbering.Table, (number, col numbering.Number) :: strings), Some [ number ], DistinctKeep.Any, false)
                    let joined = LogicalPlan.Join(plan, known, [ col held.Name ], [ col number ], JoinKind.Left, None, JoinKeyCoalescing.KeepBoth, false, true)
                    let kept = namesOf plan |> List.filter (fun n -> n <> held.Name) |> List.map (fun n -> n, col n)
                    LogicalPlan.Project(joined, kept @ (held.Columns |> Map.toList |> List.map (fun (name, i) -> name, col read.[i]))))
                plan

        /// The rows as `original` gives them, all strings fetched.
        member private this.Restored(original: LogicalPlan, plan: LogicalPlan, held: Held list) : LogicalPlan =
            if held.IsEmpty then
                plan
            else
                LogicalPlan.Project(this.Fetched(plan, held), namesOf original |> List.map (fun n -> n, col n))

        /// Notes that of the strings of a number those `columns` name are used without the others.
        member private this.Part(held: Held, strings: int list) =
            let numbering = held.Numbering
            this.Apart.Add(struct (numbering.Group, numbering.Keys, strings |> List.map (fun i -> numbering.Keys.[i])))

        /// The number that stands for the strings of `columns`, where these are all it stands for; else it is noted.
        member private this.Whole(held: Held, columns: string seq) : bool =
            let strings = columns |> Seq.map (fun c -> held.Columns.[c]) |> Seq.distinct |> List.ofSeq
            let whole = strings.Length = held.Numbering.Strings.Length
            if not whole then this.Part(held, strings)
            whole

        /// Expressions that only tell rows equal or not (keys of a grouping, a window's partitions), by numbers. `needs` takes
        /// the numbers whose strings are read otherwise.
        member private this.Keys(held: Held list, needs: HashSet<string>, exprs: ScalarExpr list) : ScalarExpr list =
            let columnsOf (h: Held) = exprs |> List.choose (function ScalarExpr.Column c when h.Columns.ContainsKey c -> Some c | _ -> None)
            let given = HashSet<string>()
            exprs
            |> List.choose (fun e ->
                match e with
                | ScalarExpr.Column c ->
                    match held |> List.tryFind (fun h -> h.Columns.ContainsKey c) with
                    | None -> Some e
                    | Some h when given.Contains h.Name -> None
                    | Some h when this.Whole(h, columnsOf h) ->
                        given.Add h.Name |> ignore
                        Some(col h.Name)
                    | Some h ->
                        needs.Add h.Name |> ignore
                        Some e
                | _ -> Some(this.Value(held, needs, e)))

        /// What rows are sorted by, by numbers.
        member private this.Orders(held: Held list, needs: HashSet<string>, orders: SortOrder list) : SortOrder list =
            match orders with
            | [] -> []
            | { Expr = ScalarExpr.Column c } as first :: rest when held |> List.exists (fun h -> h.Columns.ContainsKey c) ->
                let h = held |> List.find (fun h -> h.Columns.ContainsKey c)
                match h.Numbering.Strings.Length with
                | 1 -> { first with Expr = col h.Name } :: this.Orders(held, needs, rest)
                | strings ->
                    // The number has the strings' order where they are sorted by one behind another, all of them one way.
                    let isNext (i: int) (o: SortOrder) =
                        o.Descending = first.Descending
                        && o.NullsLast = (nullsLast <> o.Descending)
                        && (match o.Expr with ScalarExpr.Column c -> h.Columns.TryFind c = Some i | _ -> false)
                    if orders.Length >= strings && orders |> List.take strings |> List.mapi isNext |> List.forall id then
                        { first with Expr = ScalarExpr.Unary(UnaryOp.Abs, col h.Name) } :: this.Orders(held, needs, List.skip strings orders)
                    else
                        needs.Add h.Name |> ignore
                        for i in 0 .. strings - 1 do this.Part(h, [ i ])
                        first :: this.Orders(held, needs, rest)
            | first :: rest -> { first with Expr = this.Value(held, needs, first.Expr) } :: this.Orders(held, needs, rest)

        /// An expression whose value is used, its windows by numbers.
        member private this.Value(held: Held list, needs: HashSet<string>, expr: ScalarExpr) : ScalarExpr =
            match expr with
            | ScalarExpr.Column c ->
                held |> List.tryFind (fun h -> h.Columns.ContainsKey c) |> Option.iter (fun h -> needs.Add h.Name |> ignore)
                expr
            | ScalarExpr.Window(inner, partition, orders, frame) ->
                let partition' = this.Keys(held, needs, partition)
                for h in held do
                    if partition' |> List.contains (col h.Name) then this.Used.Add h.Numbering.Group |> ignore
                ScalarExpr.Window(this.Value(held, needs, inner), partition', this.Orders(held, needs, orders), frame)
            | _ -> mapChildren (fun e -> this.Value(held, needs, e)) expr

        /// `rewrite` over the rows of `input`, with the strings fetched that it needs.
        member private this.Over(input: LogicalPlan, held: Held list, rewrite: Held list -> HashSet<string> -> LogicalPlan -> struct (LogicalPlan * Held list)) : struct (LogicalPlan * Held list) =
            let needs = HashSet<string>()
            let result = rewrite held needs input
            if needs.Count = 0 then
                result
            else
                let fetched, rest = held |> List.partition (fun h -> needs.Contains h.Name)
                this.Over(this.Fetched(input, fetched), rest, rewrite)

        /// Columns given names, those that are strings held by number left out, and the numbers under the names of `columns`.
        member private this.Named(held: Held list, needs: HashSet<string>, columns: (string * ScalarExpr) list) : (string * ScalarExpr) list * Held list =
            let holder (e: ScalarExpr) =
                match e with
                | ScalarExpr.Column c -> held |> List.tryPick (fun h -> h.Columns.TryFind c |> Option.map (fun i -> h, i))
                | _ -> None
            let given = columns |> List.choose (fun (name, e) -> holder e |> Option.map (fun (h, i) -> h.Name, (name, i)))
            let kept =
                held
                |> List.choose (fun h ->
                    match given |> List.filter (fun (n, _) -> n = h.Name) with
                    | [] -> None
                    | ofIt -> Some { h with Columns = ofIt |> List.map snd |> Map.ofList })
            let values = columns |> List.choose (fun (name, e) -> if (holder e).IsSome then None else Some(name, this.Value(held, needs, e)))
            values, kept

        /// A grouping whose keys are numbers where the choice has them, over the tables that have these.
        member private this.Grouped(node: LogicalPlan, input: LogicalPlan, together: int list list) : struct (LogicalPlan * Held list) =
            let own = keys.[node]
            let named = keysOf node
            let tables = own |> Map.toList |> List.map (fun (_, key) -> key.Table) |> List.fold (fun known t -> if known |> List.exists (fun k -> obj.ReferenceEquals(k, t)) then known else known @ [ t ]) []
            let numbered =
                tables
                |> List.map (fun table ->
                    let ofTable = together |> List.filter (fun places -> obj.ReferenceEquals(own.[places.Head].Table, table))
                    table, this.Numbered(node, table, ofTable |> List.map (fun places -> places, places |> List.map (fun i -> own.[i].Column))))
            let input, _ = carried (numbered |> List.map (fun (table, (plan, numberings)) -> table, (plan, numberings |> List.map _.Number))) input
            let numberings = numbered |> List.collect (snd >> snd)
            let held = numberings |> List.map (fun n -> { Numbering = n; Name = n.Number; Columns = n.Keys |> List.mapi (fun i place -> fst named.[place], i) |> Map.ofList })
            // The place of a number among the keys: that of its first string.
            let numberAt (place: int) = numberings |> List.tryFind (fun n -> List.contains place n.Keys)
            let grouped =
                match node with
                | LogicalPlan.GroupBy(_, groupKeys, aggs, having, inOrder) ->
                    let groupKeys =
                        groupKeys
                        |> List.mapi (fun i key ->
                            match numberAt i with
                            | None -> Some key
                            | Some n when n.Keys.Head = i -> Some(col n.Number)
                            | Some _ -> None)
                        |> List.choose id
                    LogicalPlan.GroupBy(input, groupKeys, aggs, having, inOrder)
                | LogicalPlan.GroupingSets(_, spec) ->
                    let kept = [ for i in 0 .. named.Length - 1 do match numberAt i with Some n when n.Keys.Head <> i -> () | _ -> i ]
                    let numberOf (name: string) = named |> List.tryFindIndex (fun (n, _) -> n = name) |> Option.bind (fun i -> numberAt i |> Option.map (fun n -> i, n))
                    LogicalPlan.GroupingSets(
                        input,
                        { spec with
                            KeyAliases = kept |> List.map (fun i -> match numberAt i with Some n -> n.Number, col n.Number | None -> named.[i])
                            // (Strings of one number are in the same levels.)
                            Levels = spec.Levels |> List.map (fun (places, literals) -> places |> List.choose (fun p -> kept |> List.tryFindIndex ((=) p)), literals)
                            OutputColumns =
                                spec.OutputColumns
                                |> List.choose (fun name ->
                                    match numberOf name with
                                    | None -> Some name
                                    | Some(i, n) -> if n.Keys.Head = i then Some n.Number else None)
                        }
                    )
                | _ -> node
            struct (grouped, held)

        /// A join, by the numbers where both sides have the same ones for its keys.
        member private this.Joined(node: LogicalPlan, left: LogicalPlan, ofLeft: Held list, right: LogicalPlan, ofRight: Held list) : struct (LogicalPlan * Held list) =
            match node with
            | LogicalPlan.Join(originalLeft, originalRight, leftOn, rightOn, how, suffix, coalesce, nullsEqual, inOrder) ->
                let onlyLeft = how.IsSemi || how.IsAnti
                let merged = SchemaInference.coalescedRightKeys how coalesce leftOn rightOn
                let clashes = not onlyLeft && not (Set.intersect (Set.ofList (namesOf originalLeft)) (Set.ofList (namesOf originalRight))).IsEmpty
                if clashes || (how.IsFull && not merged.IsEmpty) then
                    // (What the columns are called hangs on those of the other side.)
                    struct (LogicalPlan.Join(this.Restored(originalLeft, left, ofLeft), this.Restored(originalRight, right, ofRight), leftOn, rightOn, how, suffix, coalesce, nullsEqual, inOrder), [])
                else
                    // Both sides may read one grouping: its numbers then have one name.
                    let renames = ofRight |> List.filter (fun r -> ofLeft |> List.exists (fun l -> l.Name = r.Name)) |> List.map (fun r -> r.Name, fresh "number") |> Map.ofList
                    let right = if renames.IsEmpty then right else LogicalPlan.Project(right, namesOf right |> List.map (fun n -> (renames.TryFind n |> Option.defaultValue n), col n))
                    let ofRight = ofRight |> List.map (fun r -> { r with Name = renames.TryFind r.Name |> Option.defaultValue r.Name })
                    let pairs = List.zip leftOn rightOn
                    let held (side: Held list) (e: ScalarExpr) =
                        match e with
                        | ScalarExpr.Column c -> side |> List.tryPick (fun h -> h.Columns.TryFind c |> Option.map (fun i -> h, i))
                        | _ -> None
                    // The strings of one number on both sides, each beside itself.
                    let alike =
                        pairs
                        |> List.choose (fun (l, r) ->
                            match held ofLeft l, held ofRight r with
                            | Some(a, i), Some(b, j) when i = j && a.Numbering.Number = b.Numbering.Number -> Some(struct (a, b), i)
                            | _ -> None)
                        |> List.groupBy fst
                        |> List.map (fun (struct (a, b), of') -> a, b, of' |> List.map snd |> List.distinct)
                    let whole, parts = alike |> List.partition (fun (a, _, strings) -> strings.Length = a.Numbering.Strings.Length)
                    for a, _, strings in parts do this.Part(a, strings)
                    let isByNumber (l: ScalarExpr, r: ScalarExpr) =
                        match held ofLeft l, held ofRight r with
                        | Some(a, i), Some(b, j) -> i = j && whole |> List.exists (fun (x, y, _) -> x.Name = a.Name && y.Name = b.Name)
                        | _ -> false
                    let needsLeft, needsRight = HashSet<string>(), HashSet<string>()
                    let others =
                        pairs |> List.filter (isByNumber >> not) |> List.map (fun (l, r) -> this.Value(ofLeft, needsLeft, l), this.Value(ofRight, needsRight, r))
                    if needsLeft.Count + needsRight.Count > 0 then
                        let fetchedOf (needs: HashSet<string>) (plan: LogicalPlan) (side: Held list) =
                            let fetched, rest = side |> List.partition (fun h -> needs.Contains h.Name)
                            this.Fetched(plan, fetched), rest
                        let left, ofLeft = fetchedOf needsLeft left ofLeft
                        let right, ofRight = fetchedOf needsRight right ofRight
                        this.Joined(node, left, ofLeft, right, ofRight)
                    else
                        // A key with a null among its strings has no partner, unless nulls are equal.
                        let key (h: Held) =
                            if nullsEqual || h.Numbering.Strings.Length = 1 then col h.Name
                            else
                                ScalarExpr.Conditional(
                                    ScalarExpr.Binary(BinaryOp.Gt, col h.Name, ScalarExpr.Literal(LiteralValue.Int64 0L)),
                                    col h.Name,
                                    ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Int64)
                                )
                        for a, _, _ in whole do this.Used.Add a.Numbering.Group |> ignore
                        let on = (whole |> List.map (fun (a, b, _) -> key a, key b)) @ others
                        let joined = LogicalPlan.Join(left, right, List.map fst on, List.map snd on, how, suffix, (if merged.IsEmpty then coalesce else JoinKeyCoalescing.KeepBoth), nullsEqual, inOrder)
                        if onlyLeft then
                            this.Leaves(ofRight, [])
                            struct (joined, ofLeft)
                        else
                            let ofRight =
                                ofRight
                                |> List.map (fun h -> { h with Columns = h.Columns |> Map.filter (fun name _ -> not (merged.Contains name)) })
                                |> List.filter (fun h -> not h.Columns.IsEmpty)
                            let both = ofLeft @ ofRight
                            let isHeld (name: string) = both |> List.exists (fun h -> h.Columns.ContainsKey name)
                            let columns = (namesOf node |> List.filter (isHeld >> not)) @ (both |> List.map _.Name)
                            struct (LogicalPlan.Project(joined, columns |> List.map (fun n -> n, col n)), both)
            | _ -> struct (node, [])

        /// The plan by numbers, and the numbers its rows have in place of columns: its other columns are those of `node`.
        member this.Rewritten(node: LogicalPlan) : struct (LogicalPlan * Held list) =
            match node with
            | LogicalPlan.Shared(id, body) ->
                match shared.TryGetValue id with
                | true, known -> known
                | _ ->
                    let struct (body', held) = this.Rewritten body
                    let known = struct ((if obj.ReferenceEquals(body, body') then node else LogicalPlan.Shared(id, body')), held)
                    shared.[id] <- known
                    known
            | _ ->
                let inputs = LogicalPlanOps.getInputs node |> List.map (fun input -> input, this.Rewritten input)
                // Each input in its turn, as this rewriting has it.
                let withInputs (inputs: LogicalPlan list) =
                    let left = Queue inputs
                    LogicalPlanOps.mapInputs (fun _ -> left.Dequeue()) node
                let restored () = withInputs (inputs |> List.map (fun (original, struct (plan, held)) -> this.Restored(original, plan, held)))
                match node, inputs with
                | _, [ (input, struct (plan, [])) ] when choice.ContainsKey node && obj.ReferenceEquals(input, plan) -> this.Grouped(node, plan, choice.[node])
                | _ when inputs |> List.forall (fun (_, struct (_, held)) -> held.IsEmpty) -> struct (restored (), [])
                | LogicalPlan.Join _, [ (_, struct (left, ofLeft)); (_, struct (right, ofRight)) ] -> this.Joined(node, left, ofLeft, right, ofRight)
                | LogicalPlan.Project(_, columns), [ (_, struct (plan, held)) ] ->
                    this.Over(plan, held, fun held needs input ->
                        let values, kept = this.Named(held, needs, columns)
                        this.Leaves(held, kept)
                        struct (LogicalPlan.Project(input, values @ (kept |> List.map (fun h -> h.Name, col h.Name))), kept))
                | LogicalPlan.Filter(_, predicate), [ (_, struct (plan, held)) ] ->
                    this.Over(plan, held, fun held needs input -> struct (LogicalPlan.Filter(input, this.Value(held, needs, predicate)), held))
                | LogicalPlan.Sort(_, orders), [ (_, struct (plan, held)) ] ->
                    this.Over(plan, held, fun held needs input -> struct (LogicalPlan.Sort(input, this.Orders(held, needs, orders)), held))
                | LogicalPlan.Limit _, [ (_, struct (plan, held)) ] -> struct (withInputs [ plan ], held)
                | LogicalPlan.GroupBy(original, groupKeys, aggs, having, inOrder), [ (_, struct (plan, held)) ] ->
                    let named = keysOf node
                    this.Over(plan, held, fun held needs input ->
                        // (The numbers are keys under their own names, the other keys keep theirs.)
                        let byNumber = this.Keys(held, needs, named |> List.map snd)
                        let numbers = held |> List.filter (fun h -> byNumber |> List.contains (col h.Name))
                        let _, kept = this.Named(numbers, HashSet(), named)
                        this.Leaves(held, kept)
                        let isHeld (e: ScalarExpr) = match withoutAlias e with ScalarExpr.Column c -> numbers |> List.exists (fun h -> h.Columns.ContainsKey c) | _ -> false
                        let others = groupKeys |> List.filter (isHeld >> not) |> List.map (fun e -> this.Value(held, needs, e))
                        let value (e: ScalarExpr) = this.Value(held, needs, e)
                        struct (LogicalPlan.GroupBy(input, (numbers |> List.map (fun h -> col h.Name)) @ others, aggs |> List.map (fun (name, e) -> name, value e), Option.map value having, inOrder), kept))
                | _ -> struct (restored (), [])

        /// The whole plan, its columns as they were.
        member this.Whole(plan: LogicalPlan) : LogicalPlan =
            let struct (rewritten, held) = this.Rewritten plan
            this.Restored(plan, rewritten, held)

    /// The keys of a grouping that may be numbered, by place: strings of tables of few rows beside those that are grouped.
    let private keysToNumber (sources: SourceBinding array) (estimates: JoinReordering.SourceEstimates) (leastGrouped: float) (node: LogicalPlan) : Map<int, Key> =
        match node with
        | LogicalPlan.GroupBy(input, _, _, _, _)
        | LogicalPlan.GroupingSets(input, _) ->
            let rows = lazy (if JoinReordering.knowsRows sources input then fst (JoinReordering.estimate estimates input) else 0.0)
            let schema = SchemaInference.inferPlanSchema input
            let isSmall (table: LogicalPlan) =
                match tableOf table with
                | Some slot ->
                    let own = estimates.Rows slot
                    rows.Value >= leastGrouped && rows.Value >= own * LeastPerNumbered && reaches table input = 1
                | None -> false
            keysOf node
            |> List.mapi (fun i (_, key) ->
                match key with
                | ScalarExpr.Column column when schema.TryFindField column |> Option.exists (fun f -> isText f.DataType) ->
                    traced input column |> Option.filter (fun key -> isSmall key.Table) |> Option.map (fun key -> i, key)
                | _ -> None)
            |> List.choose id
            |> Map.ofList
        | _ -> Map.empty

    /// The plan with groupings by numbers where `leastGrouped` rows or more are grouped.
    let applyFrom (leastGrouped: float) (sources: SourceBinding array) (plan: LogicalPlan) : LogicalPlan =
        let estimates = JoinReordering.sourceEstimates sources
        let keys = Dictionary<LogicalPlan, Map<int, Key>>(HashIdentity.Reference)
        let choice = Choice(HashIdentity.Reference)
        let seen = HashSet<int>()
        let mutable lastId = -1
        let mutable nullsLast = None
        let rec visit (node: LogicalPlan) =
            match node with
            | LogicalPlan.Shared(id, _) -> lastId <- max lastId id
            // (The order of the strings that the numbers have is the first sort's.)
            | LogicalPlan.Sort(_, first :: _) when nullsLast.IsNone -> nullsLast <- Some(first.NullsLast <> first.Descending)
            | _ -> ()
            match node with
            | LogicalPlan.Shared(id, _) when not (seen.Add id) -> ()
            | _ ->
                let own = keysToNumber sources estimates leastGrouped node
                if not own.IsEmpty then
                    // Together at first: the strings of one table that are in the same levels.
                    let levels (place: int) =
                        match node with
                        | LogicalPlan.GroupingSets(_, spec) -> spec.Levels |> List.map (fun (places, _) -> List.contains place places)
                        | _ -> []
                    let together =
                        own
                        |> Map.toList
                        |> List.fold
                            (fun (classes: int list list) (place, key) ->
                                match classes |> List.tryFindIndex (fun c -> obj.ReferenceEquals(own.[c.Head].Table, key.Table) && levels c.Head = levels place) with
                                | Some at -> classes |> List.mapi (fun i c -> if i = at then c @ [ place ] else c)
                                | None -> classes @ [ [ place ] ])
                            []
                    keys.[node] <- own
                    choice.[node] <- together
                LogicalPlanOps.getInputs node |> List.iter visit
        visit plan

        // Each round takes strings apart that were used so, or leaves out the groupings it does not pay for: it ends.
        let rec settle () =
            if choice.Count = 0 then
                plan
            else
                let rewriting = Rewriting(choice, keys, defaultArg nullsLast true, lastId + 1)
                let rewritten = rewriting.Whole plan
                if rewriting.Apart.Count > 0 then
                    for struct (group, places, part) in rewriting.Apart do
                        choice.[group] <-
                            choice.[group]
                            |> List.collect (fun c ->
                                if c |> List.forall (fun p -> List.contains p places) then
                                    let inside, outside = c |> List.partition (fun p -> List.contains p part)
                                    [ inside; outside ] |> List.filter (List.isEmpty >> not)
                                else
                                    [ c ])
                    settle ()
                else
                    match choice.Keys |> Seq.filter (rewriting.Pays >> not) |> List.ofSeq with
                    | [] -> rewritten
                    | unused ->
                        for group in unused do choice.Remove group |> ignore
                        settle ()
        settle ()

    /// The plan with groupings of many rows by strings of small tables made by numbers, where windows and joins use these or nothing reads the strings.
    let apply (sources: SourceBinding array) (plan: LogicalPlan) : LogicalPlan = applyFrom LeastGrouped sources plan
