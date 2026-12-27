namespace Kaminari.Samidare.IR.Passes

open System.Collections.Generic
open Apache.Arrow
open Apache.Arrow.Types
open Kaminari.Samidare.IR

/// Reads the fields of a table's structs at the table, where nothing above needs the structs whole.
///
/// `SELECT d.g, sum(t.s.a) FROM t JOIN d ...` takes one field of `s`, but behind the join: the struct goes there whole, and all of it is read of
/// the file. This pass has the field as a column of its own right over the scan and its filters
/// (`WITH_COLUMNS "s.a" = struct_field_by_name(s, "a")`), carries that column up, and reads it in place of the field. `s` stays among the columns,
/// read by nobody: a backend that leaves out the columns nobody reads (the managed engine) then reads the field alone.
///
/// Of a list of structs (`UNNEST(items)`, `list_transform(items, x -> x.price)`) the fields read of its items are found the same way; the column then holds
/// lists of structs with those fields alone, under its own name.
///
/// A field that is read with nothing between it and the scan but steps of each row stays where it is. A column that is read whole anywhere (a
/// null test, a comparison, the result) is left alone, as are nodes that take their input's columns as they come (DISTINCT over all of them).
/// For a complete plan, after every other pass: the columns it adds have names no one else knows.
module internal FieldReads =

    /// What is read of a column: all of it, or fields (each by the names that lead to it, with their types); whether one of them
    /// is read behind a node that takes the rows on to others (a join, a sort).
    [<RequireQualifiedAccess>]
    type private Read =
        | Whole
        | Fields of paths: Map<string list, LogicalType list> * isBehind: bool
        /// Of a list: how many items it has, and these fields of each.
        | Items of paths: Map<string list, LogicalType list> * isBehind: bool

    /// What is read of a node's columns; None: every one, whole.
    type private Reads = Map<string, Read> option

    /// The columns that hold a field each: of a column, by the names that lead to the field.
    type private Held = Map<string, Map<string list, string>>

    let private union (x: Map<string list, LogicalType list>) (y: Map<string list, LogicalType list>) = Map.fold (fun all path types -> Map.add path types all) x y

    let private both (a: Read) (b: Read) =
        match a, b with
        | Read.Fields(x, behindX), Read.Fields(y, behindY) -> Read.Fields(union x y, behindX || behindY)
        | Read.Items(x, behindX), Read.Items(y, behindY) -> Read.Items(union x y, behindX || behindY)
        | _ -> Read.Whole

    let private add (column: string) (read: Read) (reads: Map<string, Read>) =
        reads |> Map.change column (function Some known -> Some(both known read) | None -> Some read)

    let private merge (a: Map<string, Read>) (b: Map<string, Read>) = Map.fold (fun all column read -> add column read all) a b

    /// Whether two say the same (the types of a field are).
    let private said (a: Reads) (b: Reads) =
        let words (reads: Reads) =
            reads |> Option.map (Map.map (fun _ read -> match read with Read.Whole -> None | Read.Fields(paths, isBehind) | Read.Items(paths, isBehind) -> Some(paths |> Map.toList |> List.map fst, isBehind, read.IsItems)))
        words a = words b

    let private behind (reads: Map<string, Read>) =
        reads |> Map.map (fun _ read -> match read with Read.Fields(paths, _) -> Read.Fields(paths, true) | Read.Items(paths, _) -> Read.Items(paths, true) | Read.Whole -> Read.Whole)

    /// A column, or a field in one: the column and the fields that lead there, from the outermost.
    let rec private fieldOf (expr: ScalarExpr) : (string * (string * LogicalType) list) option =
        match expr with
        | ScalarExpr.Column name -> Some(name, [])
        | ScalarExpr.Function(ScalarFunction.StructFieldByName, [ inner; ScalarExpr.Literal(LiteralValue.String field) ], fieldType) ->
            fieldOf inner |> Option.map (fun (column, path) -> column, path @ [ field, fieldType ])
        | _ -> None

    /// A field of one item of a list (`items[1].price`): the list, the item's place, and the fields that lead there.
    let rec private fieldOfItem (expr: ScalarExpr) : (ScalarExpr * ScalarExpr * string list * LogicalType list) option =
        match expr with
        | ScalarExpr.Function(ScalarFunction.StructFieldByName, [ inner; ScalarExpr.Literal(LiteralValue.String field) ], fieldType) ->
            match inner with
            | ScalarExpr.Function(ScalarFunction.ListGet, [ list; place ], _) -> Some(list, place, [ field ], [ fieldType ])
            | _ -> fieldOfItem inner |> Option.map (fun (list, place, path, types) -> list, place, path @ [ field ], types @ [ fieldType ])
        | _ -> None

    let private readOf (path: (string * LogicalType) list) =
        if path.IsEmpty then Read.Whole else Read.Fields(Map.ofList [ List.unzip path ], false)

    /// The fields that what is worked out for each item of a list reads of the item, which is the element `out` lambdas further out; None: all of it.
    let rec private itemReads (out: int) (body: ScalarExpr) : Map<string list, LogicalType list> option =
        let all (reads: Map<string list, LogicalType list> option list) =
            List.fold (fun known more -> match known, more with Some x, Some y -> Some(union x y) | _ -> None) (Some Map.empty) reads
        match fieldOf body, body with
        | Some(name, path), _ when ScalarExprOps.ElementOf name = out -> if path.IsEmpty then None else Some(Map.ofList [ List.unzip path ])
        | Some _, _ -> Some Map.empty
        | None, ScalarExpr.Function(fn, list :: bodies, _) when ScalarExprOps.hasElementLambda fn -> all (itemReads out list :: (bodies |> List.map (itemReads (out + 1))))
        | None, _ -> ScalarExprOps.children body |> List.map (itemReads out) |> all

    /// What an expression reads of the columns.
    let rec private readsOf (expr: ScalarExpr) : Map<string, Read> =
        match fieldOf expr, expr with
        // (An element of a list is no column.)
        | Some(column, _), _ when ScalarExprOps.ElementOf column >= 0 -> Map.empty
        | Some(column, path), _ -> Map.ofList [ column, readOf path ]
        | None, ScalarExpr.Function(ScalarFunction.StructFieldByName, _, _) when (fieldOfItem expr).IsSome ->
            let list, place, path, types = (fieldOfItem expr).Value
            merge (ofList list (Some(Map.ofList [ path, types ])) false) (readsOf place)
        | None, ScalarExpr.Function(ScalarFunction.ListLen, [ list ], _) -> ofList list (Some Map.empty) false
        // (Not looked through by who runs it: the lists are to have fewer fields before it.)
        | None, ScalarExpr.Function(ScalarFunction.ListNumbers, [ list ], _) -> ofList list (Some Map.empty) true
        | None, ScalarExpr.Function((ScalarFunction.ListEval | ScalarFunction.ListAny | ScalarFunction.ListAll), [ list; body ], _) -> merge (ofList list (itemReads 0 body) false) (readsOf body)
        | None, _ -> ScalarExprOps.children expr |> List.map readsOf |> List.fold merge Map.empty

    /// What is read of the columns by who reads these fields (None: everything) of the items of a list. The items a condition keeps go on as they are:
    /// those of the column are then to have fewer fields before it, as where they are read behind other rows' work.
    and private ofList (list: ScalarExpr) (paths: Map<string list, LogicalType list> option) (isFiltered: bool) : Map<string, Read> =
        match list, paths with
        | ScalarExpr.Column name, Some paths when ScalarExprOps.ElementOf name < 0 -> Map.ofList [ name, Read.Items(paths, isFiltered) ]
        | ScalarExpr.Function(ScalarFunction.ListFilter, [ all; test ], _), Some paths ->
            merge (ofList all (itemReads 0 test |> Option.map (union paths)) true) (readsOf test)
        // (Of each list side by side, what is read of its own field of the items.)
        | ScalarExpr.Function(ScalarFunction.ListZip _, lists, _), Some paths when lists |> List.forall _.IsAlias ->
            lists
            |> List.map (function
                | ScalarExpr.Alias(own, name) ->
                    let below = [ for KeyValue(path, types) in paths do if path.Head = name then path.Tail, types.Tail ]
                    ofList own (if below |> List.exists (fst >> List.isEmpty) then None else Some(Map.ofList below)) true
                | other -> readsOf other)
            |> List.fold merge Map.empty
        | _ -> readsOf list

    let private readsOfAll (exprs: ScalarExpr list) = exprs |> List.map readsOf |> List.fold merge Map.empty

    let private fieldRead (from: ScalarExpr) (path: (string * LogicalType) list) =
        path |> List.fold (fun inner (field, t) -> ScalarExpr.Function(ScalarFunction.StructFieldByName, [ inner; ScalarExpr.Literal(LiteralValue.String field) ], t)) from

    /// The column that holds a field, or what the field lies in: with the names that lead to that.
    let private heldFor (held: Held) (column: string) (path: string list) : (string list * string) option =
        Map.tryFind column held |> Option.bind (fun fields -> [ 1 .. path.Length ] |> List.tryPick (fun n -> let start = List.truncate n path in Map.tryFind start fields |> Option.map (fun name -> start, name)))

    let rec private reading (held: Held) (expr: ScalarExpr) : ScalarExpr =
        match fieldOf expr with
        | Some(column, path) ->
            match heldFor held column (List.map fst path) with
            | Some(start, name) -> fieldRead (ScalarExpr.Column name) (List.skip start.Length path)
            | None -> expr
        | None -> if held.IsEmpty then expr else ScalarExprOps.mapChildren (reading held) expr

    /// Whether the plan reads a field of a struct or takes lists apart, and holds no subquery. (Each shared subplan is looked at once: nested ones have as many readers
    /// as there are ways to them.)
    let private applies (plan: LogicalPlan) =
        let seen = HashSet<int>()
        let mutable readsField, holdsPlans = false, false
        let rec inExpr (expr: ScalarExpr) =
            match expr with
            | ScalarExpr.Function((ScalarFunction.StructFieldByName | ScalarFunction.ListLen), _, _) -> readsField <- true
            | ScalarExpr.Subquery _ -> holdsPlans <- true
            | _ -> ()
            ScalarExprOps.children expr |> List.iter inExpr
        let rec inPlan (plan: LogicalPlan) =
            let isNew = match plan with LogicalPlan.Shared(id, _) -> seen.Add id | _ -> true
            if isNew then
                if not (LogicalPlanOps.perRowPlans plan).IsEmpty then holdsPlans <- true
                if plan.IsExplode then readsField <- true
                LogicalPlanOps.expressionsOf plan |> List.iter inExpr
                LogicalPlanOps.getInputs plan |> List.iter inPlan
        inPlan plan
        readsField && not holdsPlans

    let rec private isTable (plan: LogicalPlan) =
        match plan with
        | LogicalPlan.Scan _ -> true
        | LogicalPlan.Filter(input, _) -> isTable input
        | _ -> false

    /// The narrowest field of a struct whose values have a width: what says at the least cost how many there are.
    let private leastField (fields: StructType) =
        fields.Fields
        |> Seq.choose (fun f -> match f.DataType with :? FixedWidthType as t -> Some(t.BitWidth, f) | _ -> None)
        |> Seq.sortBy fst
        |> Seq.tryHead
        |> Option.map (fun (_, f) -> [ f.Name ])

    /// `value`, a struct of `fields`, with these of them alone, each in the structs it lies in; None where that is all of them, or where a name is not that of one field.
    let rec private narrowed (value: ScalarExpr) (fields: StructType) (paths: string list list) : ScalarExpr option =
        let wanted = paths |> List.map List.head |> Set.ofList
        let kept = fields.Fields |> Seq.filter (fun f -> wanted.Contains f.Name) |> List.ofSeq
        if kept.Length <> wanted.Count then None
        else
            let items =
                kept
                |> List.map (fun f ->
                    let whole = fieldRead value [ f.Name, LogicalType.Arrow f.DataType ]
                    let below = paths |> List.choose (function head :: rest when head = f.Name -> Some rest | _ -> None)
                    match f.DataType with
                    | :? StructType as inner when not (below |> List.exists List.isEmpty) ->
                        match narrowed whole inner below with
                        | Some(ScalarExpr.Function(_, _, LogicalType.Arrow t) as less) -> Field(f.Name, t, true), less, true
                        | _ -> f, whole, false
                    | _ -> f, whole, false)
            if items.Length = fields.Fields.Count && not (items |> List.exists (fun (_, _, isLess) -> isLess)) then None
            else Some(ScalarExpr.Function(ScalarFunction.AsStruct, items |> List.map (fun (f, value, _) -> ScalarExpr.Alias(value, f.Name)), LogicalType.Arrow(StructType(items |> List.map (fun (f, _, _) -> f)))))

    /// The lists of a column with these fields of their items alone (none: the least that says how many items there are).
    let private narrowedItems (column: string) (listType: LogicalType) (paths: string list list) : ScalarExpr option =
        let item =
            match listType with
            | LogicalType.ListOf(LogicalType.Arrow(:? StructType as fields)) -> Some fields
            | LogicalType.Arrow(:? ListType as t) -> (match t.ValueDataType with :? StructType as fields -> Some fields | _ -> None)
            | _ -> None
        item
        |> Option.bind (fun fields ->
            let paths = if paths.IsEmpty then leastField fields |> Option.toList else paths
            if paths.IsEmpty then None else narrowed (ScalarExpr.Column "") fields paths)
        |> Option.map (fun less -> ScalarExpr.Function(ScalarFunction.ListEval, [ ScalarExpr.Column column; less ], LogicalType.ListOf(match less with ScalarExpr.Function(_, _, t) -> t | _ -> LogicalType.Unknown)))

    let private namesOf (plan: LogicalPlan) = (SchemaInference.inferPlanSchema plan).ColumnNames

    /// One walk over a plan. `shared`: what all readers of a shared subplan read of it, known once a walk adds nothing to it.
    type private Walk(shared: Dictionary<int, Reads>) =
        let made = Dictionary<int, LogicalPlan * Held>()
        let mutable names = 0

        let fresh (column: string) (path: string list) =
            names <- names + 1
            column + "." + String.concat "." path + "\000" + string names

        /// Whether a shared subplan was found to be read more of than was known.
        member val Learned = false with get, set

        /// The node with columns more for the fields read of it (as far as that can be), and which those are.
        member this.Node(plan: LogicalPlan, reads: Reads) : LogicalPlan * Held =
            match plan with
            | _ when isTable plan -> this.Table(plan, reads)
            | LogicalPlan.Filter(input, predicate) ->
                let input, held = this.Node(input, reads |> Option.map (merge (readsOf predicate)))
                LogicalPlan.Filter(input, reading held predicate), held
            | LogicalPlan.Limit(input, offset, count) ->
                let input, held = this.Node(input, reads)
                LogicalPlan.Limit(input, offset, count), held
            | LogicalPlan.WithRowIndex(input, name, offset) ->
                let input, held = this.Node(input, reads |> Option.map (Map.remove name >> behind))
                LogicalPlan.WithRowIndex(input, name, offset), held
            | LogicalPlan.Sort(input, orderings) ->
                let input, held = this.Node(input, reads |> Option.map (behind >> merge (orderings |> List.map _.Expr |> readsOfAll)))
                LogicalPlan.Sort(input, orderings |> List.map (fun o -> { o with Expr = reading held o.Expr })), held
            | LogicalPlan.Distinct(input, Some subset, keep, ordered) ->
                let input, held = this.Node(input, reads |> Option.map (behind >> merge (subset |> List.map (fun c -> c, Read.Whole) |> Map.ofList)))
                LogicalPlan.Distinct(input, Some subset, keep, ordered), held
            | LogicalPlan.Explode(input, columns, emptyAsNull, keepNulls) ->
                // Whoever reads fields of the items as rows reads them of the lists; whoever reads nothing of them, how many there are.
                let ofItems (reads: Map<string, Read>) =
                    columns
                    |> List.map (fun c ->
                        match Map.tryFind c reads with
                        | None -> c, Read.Items(Map.empty, true)
                        | Some(Read.Fields(paths, _)) -> c, Read.Items(paths, true)
                        | Some _ -> c, Read.Whole)
                    |> Map.ofList
                let input, held = this.Node(input, reads |> Option.map (fun reads -> merge (ofItems reads) (reads |> Map.filter (fun c _ -> not (List.contains c columns)) |> behind)))
                LogicalPlan.Explode(input, columns, emptyAsNull, keepNulls), held
            | LogicalPlan.GroupBy(input, keys, aggs, having, ordered) ->
                let input, held = this.Node(input, Some(readsOfAll (LogicalPlanOps.expressionsOf plan)))
                // (A key goes by the name it had.)
                let key (key: ScalarExpr) (name: string) =
                    match key, reading held key with
                    | (ScalarExpr.Column _ | ScalarExpr.Alias _), read -> read
                    | _, read -> if obj.Equals(read, key) then key else ScalarExpr.Alias(read, name)
                let keys = List.map2 key keys (List.truncate keys.Length (namesOf plan))
                LogicalPlan.GroupBy(input, keys, aggs |> List.map (fun (name, e) -> name, reading held e), having |> Option.map (reading held), ordered), Map.empty
            | LogicalPlan.GroupingSets(input, spec) ->
                let input, held = this.Node(input, Some(readsOfAll (LogicalPlanOps.expressionsOf plan)))
                LogicalPlanOps.mapExpressions (reading held) (LogicalPlan.GroupingSets(input, spec)), Map.empty
            | LogicalPlan.Project(input, projections) ->
                let input, now, held = this.Values(input, projections, reads, Some Map.empty)
                LogicalPlan.Project(input, now), held
            | LogicalPlan.WithColumns(input, columns) ->
                let replaced = columns |> List.map fst |> Set.ofList
                let input, now, held = this.Values(input, columns, reads, reads |> Option.map (Map.filter (fun name _ -> not (replaced.Contains name))))
                LogicalPlan.WithColumns(input, now), held
            | LogicalPlan.Join(left, right, leftOn, rightOn, how, suffix, coalesce, nullsEqual, ordered) ->
                let onlyLeft = (how = JoinKind.Semi || how = JoinKind.Anti)
                let leftNames = Set.ofList (namesOf left)
                // The right input's columns by the names the join gives them.
                let ofRight =
                    if onlyLeft then Map.empty
                    else
                        let merged = SchemaInference.coalescedRightKeys how coalesce leftOn rightOn
                        namesOf right
                        |> List.filter (merged.Contains >> not)
                        |> List.map (fun name -> (if leftNames.Contains name then name + defaultArg suffix Kaminari.Samidare.LinqConstants.DefaultRightSuffix else name), name)
                        |> Map.ofList
                let left, heldLeft =
                    this.Node(left, reads |> Option.map (Map.filter (fun name _ -> leftNames.Contains name) >> behind >> merge (readsOfAll leftOn)))
                let right, heldRight =
                    let above =
                        if onlyLeft then Some Map.empty
                        else reads |> Option.map (Map.toList >> List.choose (fun (name, read) -> Map.tryFind name ofRight |> Option.map (fun own -> own, read)) >> Map.ofList)
                    this.Node(right, above |> Option.map (behind >> merge (readsOfAll rightOn)))
                let held =
                    ofRight |> Map.fold (fun held name own -> match Map.tryFind own heldRight with Some fields -> Map.add name fields held | None -> held) heldLeft
                LogicalPlan.Join(left, right, leftOn |> List.map (reading heldLeft), rightOn |> List.map (reading heldRight), how, suffix, coalesce, nullsEqual, ordered), held
            | LogicalPlan.Union(left, right, true) -> this.Union(plan, left, right, reads)
            | LogicalPlan.Shared(id, input) ->
                let known = match shared.TryGetValue id with | true, known -> Some known | _ -> None
                let all: Reads =
                    match known, reads with
                    | None, _ -> reads |> Option.map behind
                    | Some(Some known), Some reads -> Some(merge known (behind reads))
                    | _ -> None
                if known |> Option.forall (said all >> not) then
                    shared.[id] <- all
                    this.Learned <- true
                let input, held =
                    match made.TryGetValue id with
                    | true, known -> known
                    | _ ->
                        let known = this.Node(input, all)
                        made.[id] <- known
                        known
                LogicalPlan.Shared(id, input), held
            | other -> LogicalPlanOps.mapInputs (fun input -> fst (this.Node(input, None))) other, Map.empty

        /// A table and its filters, the fields read of it behind them beside its columns, and its lists of structs with the fields read of their items
        /// alone, by their names: whoever reads them finds what it reads.
        member private _.Table(plan: LogicalPlan, reads: Reads) : LogicalPlan * Held =
            let rec ofFilters (plan: LogicalPlan) =
                match plan with
                | LogicalPlan.Filter(input, predicate) -> merge (readsOf predicate) (ofFilters input)
                | _ -> Map.empty
            let all = match reads with None -> Map.empty | Some reads -> merge reads (ofFilters plan)
            let lists =
                let schema = SchemaInference.inferPlanSchema plan
                [ for KeyValue(column, read) in all do
                      match read, schema.TryFindField column with
                      | Read.Items(paths, true), Some field ->
                          match narrowedItems column field.DataType (paths |> Map.toList |> List.map fst) with
                          | Some lists -> column, lists
                          | None -> ()
                      | _ -> () ]
            let columns =
                [ for KeyValue(column, read) in all do
                      match read with
                      | Read.Fields(paths, true) ->
                          for KeyValue(path, types) in paths do
                              // (Of `s.n` and `s.n.c`, the one the other lies in.)
                              if not ([ 1 .. path.Length - 1 ] |> List.exists (fun n -> paths.ContainsKey(List.truncate n path))) then
                                  column, path, fresh column path, fieldRead (ScalarExpr.Column column) (List.zip path types)
                      | _ -> () ]
            if columns.IsEmpty && lists.IsEmpty then plan, Map.empty
            else
                let held = columns |> List.groupBy (fun (column, _, _, _) -> column) |> List.map (fun (column, fields) -> column, fields |> List.map (fun (_, path, name, _) -> path, name) |> Map.ofList)
                LogicalPlan.WithColumns(plan, lists @ (columns |> List.map (fun (_, _, name, value) -> name, value))), Map.ofList held

        /// The input, the values and the held fields of a node that names values, `others` read of the input's columns beside them.
        member private this.Values(input: LogicalPlan, values: (string * ScalarExpr) list, reads: Reads, others: Reads) =
            let readOfName (name: string) = match reads with None -> Some Read.Whole | Some reads -> Map.tryFind name reads
            let isWindowed = values |> List.exists (snd >> ScalarExprOps.containsWindow)
            let ofValue (name: string, value: ScalarExpr) =
                match fieldOf value, readOfName name with
                // What nobody reads is not worked out.
                | Some _, None -> Map.empty
                | Some(column, path), Some(Read.Fields(fields, isBehind)) ->
                    let names, types = List.unzip path
                    Map.ofList [ column, Read.Fields(fields |> Map.toList |> List.map (fun (path, t) -> names @ path, types @ t) |> Map.ofList, isBehind) ]
                | Some(column, []), Some(Read.Items _ as read) -> Map.ofList [ column, read ]
                | None, Some(Read.Items(paths, _)) -> ofList value (Some paths) true
                | _ -> readsOf value
            let inner = others |> Option.map (merge (values |> List.map ofValue |> List.fold merge Map.empty) >> (if isWindowed then behind else id))
            let input, held = this.Node(input, inner)
            let more =
                [ for name, value in values do
                      match fieldOf value, readOfName name with
                      | Some(column, path), Some(Read.Fields(fields, _)) ->
                          let start = List.map fst path
                          for KeyValue(path, _) in fields do
                              match heldFor held column (start @ path) with
                              | Some(whole, own) when whole.Length > start.Length -> name, List.skip start.Length whole, own
                              | _ -> ()
                      | _ -> () ]
                |> List.distinct
                |> List.map (fun (name, path, own) -> name, path, fresh name path, own)
            let now = (values |> List.map (fun (name, value) -> name, reading held value)) @ (more |> List.map (fun (_, _, name, own) -> name, ScalarExpr.Column own))
            let ofNames = more |> List.groupBy (fun (name, _, _, _) -> name) |> List.map (fun (name, fields) -> name, fields |> List.map (fun (_, path, own, _) -> path, own) |> Map.ofList)
            // The columns that go on beside the values, and no others.
            let through = match others with Some others -> held |> Map.filter (fun name _ -> others.ContainsKey name) | None -> Map.empty
            input, now, List.fold (fun all (name, fields) -> Map.add name fields all) through ofNames

        /// Rows of two inputs, paired by the names of their columns (single ones as they are): those with a field more on both sides.
        member private this.Union(plan: LogicalPlan, left: LogicalPlan, right: LogicalPlan, reads: Reads) : LogicalPlan * Held =
            let ofLeft, ofRight = namesOf left, namesOf right
            let rightName (name: string) = if ofRight.Length = 1 then ofRight.Head else name
            match reads with
            | Some reads when ofLeft.Length = ofRight.Length && (ofLeft.Length = 1 || Set.ofList ofLeft = Set.ofList ofRight) ->
                // (The lists of both sides are to stay of one type.)
                let reads = reads |> Map.map (fun _ read -> if read.IsItems then Read.Whole else read) |> behind
                let left, heldLeft = this.Node(left, Some reads)
                let right, heldRight = this.Node(right, Some(reads |> Map.toList |> List.map (fun (name, read) -> rightName name, read) |> Map.ofList))
                let more =
                    [ for name in ofLeft do
                          match Map.tryFind name heldLeft, Map.tryFind (rightName name) heldRight with
                          | Some a, Some b ->
                              for KeyValue(path, l) in a do
                                  match Map.tryFind path b with
                                  | Some r -> name, path, fresh name path, l, r
                                  | None -> ()
                          | _ -> () ]
                if more.IsEmpty then LogicalPlan.Union(left, right, true), Map.empty
                else
                    let side (input: LogicalPlan) (own: string -> string) (field: string * string -> string) =
                        LogicalPlan.Project(input, (ofLeft |> List.map (fun name -> name, ScalarExpr.Column(own name))) @ (more |> List.map (fun (_, _, name, l, r) -> name, ScalarExpr.Column(field (l, r)))))
                    let held = more |> List.groupBy (fun (name, _, _, _, _) -> name) |> List.map (fun (name, fields) -> name, fields |> List.map (fun (_, path, own, _, _) -> path, own) |> Map.ofList)
                    LogicalPlan.Union(side left id fst, side right rightName snd, true), Map.ofList held
            | _ -> LogicalPlanOps.mapInputs (fun input -> fst (this.Node(input, None))) plan, Map.empty

    /// The plan, its rows and columns the same.
    let apply (plan: LogicalPlan) : LogicalPlan =
        if not (applies plan) then plan
        else
            let shared = Dictionary<int, Reads>()
            let rec walk () =
                let one = Walk shared
                let now = fst (one.Node(plan, None))
                if one.Learned then walk () else now
            walk ()
