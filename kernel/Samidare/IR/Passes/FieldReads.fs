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
/// lists of structs with those fields alone, null where they were, under its own name. A list in a struct is held as a field is, its items the same way.
/// Whether a struct is null is held too: a column that is true, or null where the struct is, which it then is behind an outer join as well.
///
/// A field that is read with nothing between it and the scan but steps of each row stays where it is. A column that is read whole anywhere (a
/// comparison, the result) is left alone, as are nodes that take their input's columns as they come (DISTINCT over all of them).
/// For a complete plan, after every other pass: the columns it adds have names no one else knows.
module internal FieldReads =

    /// What is read of values: all of them, or of structs these fields, and of lists this of their items. (Nothing of these: how many there are.)
    [<RequireQualifiedAccess>]
    type private Read =
        | Whole
        | Parts of fields: Map<string, Read> * items: Read option

    /// What is read of a node's columns, and whether that is behind a node that takes the rows on to others (a join, a sort); None: every one, whole.
    type private Reads = Map<string, Read * bool> option

    /// The columns that hold a field each: of a column, by the names that lead to the field.
    type private Held = Map<string, Map<string list, string>>

    /// Whether a value is null, as if it were a field of it.
    [<Literal>]
    let private NullTest = "\000"

    let private nothing = Read.Parts(Map.empty, None)
    let private fieldOnly (name: string) (read: Read) = Read.Parts(Map.ofList [ name, read ], None)
    let private itemsOnly (read: Read) = Read.Parts(Map.empty, Some read)

    let rec private both (a: Read) (b: Read) =
        match a, b with
        | Read.Parts(fields, items), Read.Parts(more, others) ->
            let fields = Map.fold (fun all name read -> all |> Map.change name (function Some known -> Some(both known read) | None -> Some read)) fields more
            Read.Parts(fields, (match items, others with Some x, Some y -> Some(both x y) | _ -> Option.orElse others items))
        | _ -> Read.Whole

    let private merge (a: Map<string, Read * bool>) (b: Map<string, Read * bool>) =
        Map.fold (fun all column (read, isBehind) -> all |> Map.change column (function Some(known, wasBehind) -> Some(both known read, wasBehind || isBehind) | None -> Some(read, isBehind))) a b

    /// (The others into the first one: of a long chain of conditions that has the columns of all but the last.)
    let private mergeAll (reads: Map<string, Read * bool> list) =
        match reads with
        | [] -> Map.empty
        | first :: rest -> List.fold merge first rest

    let private behind (reads: Map<string, Read * bool>) = reads |> Map.map (fun _ (read, _) -> read, true)

    /// A column, or a field in one: the column and the fields that lead there, from the outermost.
    let rec private fieldOf (expr: ScalarExpr) : (string * (string * LogicalType) list) option =
        match expr with
        | ScalarExpr.Column name -> Some(name, [])
        | ScalarExpr.Function(ScalarFunction.StructFieldByName, [ inner; ScalarExpr.Literal(LiteralValue.String field) ], fieldType) ->
            fieldOf inner |> Option.map (fun (column, path) -> column, path @ [ field, fieldType ])
        | _ -> None

    /// Whether parts of the items of lists are read, or of lists in structs.
    let rec private isOfItems (read: Read) =
        match read with
        | Read.Whole -> false
        | Read.Parts(fields, items) -> items.IsSome || fields |> Map.exists (fun _ read -> isOfItems read)

    /// What is read of the columns, and of the elements around it by their names, by who reads `read` of the value of an expression, behind it or not.
    let rec private readBy (read: Read) (isBehind: bool) (expr: ScalarExpr) : Map<string, Read * bool> =
        let whole = readBy Read.Whole false
        let ofElement (body: Map<string, Read * bool>) = Map.tryFind (ScalarExprOps.elementName 0) body |> Option.map fst |> Option.defaultValue nothing
        // What the body of a lambda reads but of its element: the elements around it are one lambda nearer out there. (A list of the row is a value the
        // body is given, whole: it is to have fewer fields before that.)
        let ofRow (body: Map<string, Read * bool>) =
            Map.ofList
                [ for KeyValue(name, read) in body do
                      match ScalarExprOps.ElementOf name with
                      | 0 -> ()
                      | -1 -> name, (fst read, snd read || isOfItems (fst read))
                      | out -> ScalarExprOps.elementName (out - 1), read ]
        match expr, read with
        | ScalarExpr.Column name, _ -> Map.ofList [ name, (read, isBehind) ]
        | ScalarExpr.Function(ScalarFunction.StructFieldByName, [ inner; ScalarExpr.Literal(LiteralValue.String field) ], _), _ -> readBy (fieldOnly field read) isBehind inner
        | ScalarExpr.Function(ScalarFunction.ListGet, [ list; place ], _), _ -> merge (readBy (itemsOnly read) isBehind list) (whole place)
        | ScalarExpr.Function(ScalarFunction.ListLen, [ list ], _), _ -> readBy (itemsOnly nothing) false list
        // (Not looked through by who runs it: the lists are to have fewer fields before it.)
        | ScalarExpr.Function(ScalarFunction.ListNumbers, [ list ], _), _ -> readBy (itemsOnly nothing) true list
        | ScalarExpr.Unary((UnaryOp.IsNull | UnaryOp.IsNotNull), value), _ -> readBy (fieldOnly NullTest Read.Whole) false value
        // (The items a condition keeps go on as they are.)
        | ScalarExpr.Function(ScalarFunction.ListFilter, [ all; test ], _), Read.Parts(_, items) ->
            let test = whole test
            merge (readBy (itemsOnly (both (defaultArg items nothing) (ofElement test))) isBehind all) (ofRow test)
        // (Of each list side by side, what is read of its own field of the items.)
        | ScalarExpr.Function(ScalarFunction.ListZip _, lists, _), Read.Parts(_, items) when items <> Some Read.Whole && lists |> List.forall _.IsAlias ->
            let fields = match items with Some(Read.Parts(fields, _)) -> fields | _ -> Map.empty
            lists
            |> List.map (function
                | ScalarExpr.Alias(own, name) -> readBy (itemsOnly (Map.tryFind name fields |> Option.defaultValue nothing)) true own
                | other -> whole other)
            |> mergeAll
        | ScalarExpr.Function((ScalarFunction.ListEval | ScalarFunction.ListAny | ScalarFunction.ListAll), [ list; body ], _), _ ->
            let body = whole body
            merge (readBy (itemsOnly (ofElement body)) false list) (ofRow body)
        | ScalarExpr.Function(ScalarFunction.ListFold, [ ScalarExpr.Function(ScalarFunction.AsStruct, [ ScalarExpr.Alias(items, _); state ], _); body ], _), _ ->
            let body = whole body
            let ofItem = match ofElement body with Read.Whole -> Read.Whole | Read.Parts(fields, _) -> Map.tryFind ScalarExprOps.FoldItem fields |> Option.defaultValue nothing
            mergeAll [ readBy (itemsOnly ofItem) false items; whole state; ofRow body ]
        | ScalarExpr.Function(fn, list :: bodies, _), _ when ScalarExprOps.hasElementLambda fn -> mergeAll (whole list :: (bodies |> List.map (whole >> ofRow)))
        | _ -> ScalarExprOps.children expr |> List.map whole |> mergeAll

    /// What is read of the columns by who reads `read` of an expression's value. (An element of a list is no column.)
    let private readsBy (read: Read) (isBehind: bool) (expr: ScalarExpr) = readBy read isBehind expr |> Map.filter (fun name _ -> ScalarExprOps.ElementOf name < 0)

    let private readsOf = readsBy Read.Whole false

    let private readsOfAll (exprs: ScalarExpr list) = exprs |> List.map readsOf |> mergeAll

    let private fieldRead (from: ScalarExpr) (path: (string * LogicalType) list) =
        path |> List.fold (fun inner (field, t) -> ScalarExpr.Function(ScalarFunction.StructFieldByName, [ inner; ScalarExpr.Literal(LiteralValue.String field) ], t)) from

    /// The column that holds a field, or what the field lies in: with the names that lead to that.
    let private heldFor (held: Held) (column: string) (path: string list) : (string list * string) option =
        Map.tryFind column held |> Option.bind (fun fields -> [ 1 .. path.Length ] |> List.tryPick (fun n -> let start = List.truncate n path in Map.tryFind start fields |> Option.map (fun name -> start, name)))

    let rec private reading (held: Held) (expr: ScalarExpr) : ScalarExpr =
        let inHeld (value: ScalarExpr) (more: string list) =
            fieldOf value
            |> Option.bind (fun (column, path) ->
                heldFor held column (List.map fst path @ more)
                |> Option.map (fun (start, name) -> fieldRead (ScalarExpr.Column name) (path |> List.skip (min start.Length path.Length))))
        match expr with
        | _ when held.IsEmpty -> expr
        | ScalarExpr.Unary((UnaryOp.IsNull | UnaryOp.IsNotNull) as test, value) when (fieldOf value).IsSome -> ScalarExpr.Unary(test, inHeld value [ NullTest ] |> Option.defaultValue value)
        | _ when (fieldOf expr).IsSome -> inHeld expr [] |> Option.defaultValue expr
        | _ -> ScalarExprOps.mapChildren (reading held) expr

    /// Whether the plan reads a field of a struct, asks whether a column is null or takes lists apart, and holds no subquery. (Each shared subplan is looked at once: nested ones have as many readers
    /// as there are ways to them.)
    let private applies (plan: LogicalPlan) =
        let seen = HashSet<int>()
        let mutable readsField, holdsPlans = false, false
        let rec inExpr (expr: ScalarExpr) =
            match expr with
            | ScalarExpr.Function((ScalarFunction.StructFieldByName | ScalarFunction.ListLen), _, _) -> readsField <- true
            | ScalarExpr.Unary((UnaryOp.IsNull | UnaryOp.IsNotNull), ScalarExpr.Column _) -> readsField <- true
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

    /// The field of a struct by its name; None: it has none, or several.
    let private fieldNamed (structs: StructType) (name: string) = structs.Fields |> Seq.filter (fun f -> f.Name = name) |> List.ofSeq |> List.tryExactlyOne

    /// The fields read of structs that are items or lie in items: where there is none, the narrowest whose values have a width, which says at the least cost how
    /// many there are, and which are null.
    let private fieldsOrLeast (structs: StructType) (fields: Map<string, Read>) =
        let fields = Map.remove NullTest fields
        if not fields.IsEmpty then fields
        else
            structs.Fields
            |> Seq.choose (fun f -> match f.DataType with :? FixedWidthType as t -> Some(t.BitWidth, f.Name) | _ -> None)
            |> Seq.sortBy fst
            |> Seq.tryHead
            |> Option.map (fun (_, name) -> name, Read.Whole)
            |> Option.toList
            |> Map.ofList

    /// `value`, of a type, with what is read of it alone: structs with fewer fields, null where they were, and lists of those; with its type then. None where that is
    /// all of it, or where a name is not that of one field.
    let rec private narrowed (value: ScalarExpr) (valueType: IArrowType) (read: Read) : (ScalarExpr * IArrowType) option =
        match valueType, read with
        | (:? StructType as structs), Read.Parts(fields, _) ->
            let fields = fieldsOrLeast structs fields
            if fields.IsEmpty || fields |> Map.exists (fun name _ -> (fieldNamed structs name).IsNone) then None
            else
                let kept =
                    [ for f in structs.Fields do
                          match Map.tryFind f.Name fields with
                          | None -> ()
                          | Some read ->
                              let whole = fieldRead value [ f.Name, LogicalType.Arrow f.DataType ]
                              match narrowed whole f.DataType read with
                              | Some(less, t) -> Field(f.Name, t, true), less, true
                              | None -> f, whole, false ]
                if kept.Length = structs.Fields.Count && not (kept |> List.exists (fun (_, _, isLess) -> isLess)) then None
                else
                    let less = StructType(kept |> List.map (fun (f, _, _) -> f))
                    let made = ScalarExpr.Function(ScalarFunction.AsStruct, kept |> List.map (fun (f, value, _) -> ScalarExpr.Alias(value, f.Name)), LogicalType.Arrow less)
                    Some(ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, value), ScalarExpr.Literal(LiteralValue.Null(LogicalType.Arrow less)), made), less)
        | (:? ListType as lists), Read.Parts(_, items) ->
            narrowed (ScalarExpr.Column(ScalarExprOps.elementName 0)) lists.ValueDataType (defaultArg items nothing)
            |> Option.map (fun (less, item) -> ScalarExpr.Function(ScalarFunction.ListEval, [ value; less ], LogicalType.ListOf(LogicalType.Arrow item)), ListType(Field("item", item, true)))
        | _ -> None

    /// The values that hold what is read of the structs at a path, each by the names that lead to it: their fields, lists of these with what is read of their
    /// items alone, and whether a struct is null.
    let rec private holding (path: string list) (value: ScalarExpr) (valueType: IArrowType) (read: Read) : (string list * ScalarExpr) list =
        match valueType, read with
        | (:? StructType as structs), Read.Parts(fields, _) ->
            [ for KeyValue(name, read) in fields do
                  if name = NullTest then
                      path @ [ name ],
                      ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, value), ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Boolean), ScalarExpr.Literal(LiteralValue.Bool true))
                  else
                      match fieldNamed structs name with
                      | Some f -> yield! holding (path @ [ name ]) (fieldRead value [ name, LogicalType.Arrow f.DataType ]) f.DataType read
                      | None -> () ]
        | _ when path.IsEmpty -> []
        | _ -> [ path, narrowed value valueType read |> Option.map fst |> Option.defaultValue value ]

    /// What is read, with the field said that stands for how many items there are: lists with it alone are then of one type wherever they come from.
    let rec private settled (isItem: bool) (valueType: IArrowType) (read: Read) : Read =
        match valueType, read with
        | (:? StructType as structs), Read.Parts(fields, _) ->
            let fields = if isItem then fieldsOrLeast structs fields else fields
            Read.Parts(fields |> Map.map (fun name read -> match fieldNamed structs name with Some f -> settled isItem f.DataType read | None -> read), None)
        | (:? ListType as lists), Read.Parts(_, items) -> itemsOnly (settled true lists.ValueDataType (defaultArg items nothing))
        | _ -> read

    /// What is read, lists whole.
    let rec private listsWhole (valueType: IArrowType) (read: Read) : Read =
        match valueType, read with
        | (:? StructType as structs), Read.Parts(fields, items) ->
            Read.Parts(fields |> Map.map (fun name read -> match fieldNamed structs name with Some f -> listsWhole f.DataType read | None -> read), items)
        | (:? ListType), _ -> Read.Whole
        | _ -> read

    /// What is read of what lies at a path of names; None: nothing asks for it.
    let rec private readAt (read: Read) (path: string list) : Read option =
        match path, read with
        | [], _ | _, Read.Whole -> Some read
        | name :: rest, Read.Parts(fields, _) -> Map.tryFind name fields |> Option.bind (fun read -> readAt read rest)

    let private typeIn (schema: LogicalSchema) (column: string) = schema.TryFindField column |> Option.bind (fun field -> LogicalTypes.tryArrow field.DataType)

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
                let input, held = this.Node(input, reads |> Option.map (behind >> merge (subset |> List.map (fun c -> c, (Read.Whole, false)) |> Map.ofList)))
                LogicalPlan.Distinct(input, Some subset, keep, ordered), held
            | LogicalPlan.Explode(input, columns, emptyAsNull, keepNulls) ->
                // Whoever reads fields of the items as rows reads them of the lists; whoever reads nothing of them, how many there are.
                let ofItems (reads: Map<string, Read * bool>) =
                    columns |> List.map (fun c -> c, (itemsOnly (Map.tryFind c reads |> Option.map fst |> Option.defaultValue nothing), true)) |> Map.ofList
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
                if known <> Some all then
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
            let schema = SchemaInference.inferPlanSchema plan
            let parts = [ for KeyValue(column, (read, isBehind)) in all do if isBehind && read <> Read.Whole then match typeIn schema column with Some t -> column, t, read | None -> () ]
            let lists = parts |> List.choose (fun (column, t, read) -> match t with :? ListType -> narrowed (ScalarExpr.Column column) t read |> Option.map (fun (less, _) -> column, less) | _ -> None)
            let columns = [ for column, t, read in parts do for path, value in holding [] (ScalarExpr.Column column) t read do column, path, fresh column path, value ]
            if columns.IsEmpty && lists.IsEmpty then plan, Map.empty
            else
                let held = columns |> List.groupBy (fun (column, _, _, _) -> column) |> List.map (fun (column, fields) -> column, fields |> List.map (fun (_, path, name, _) -> path, name) |> Map.ofList)
                LogicalPlan.WithColumns(plan, lists @ (columns |> List.map (fun (_, _, name, value) -> name, value))), Map.ofList held

        /// The input, the values and the held fields of a node that names values, `others` read of the input's columns beside them.
        member private this.Values(input: LogicalPlan, values: (string * ScalarExpr) list, reads: Reads, others: Reads) =
            let readOfName (name: string) = match reads with None -> Some(Read.Whole, false) | Some reads -> Map.tryFind name reads
            let isWindowed = values |> List.exists (snd >> ScalarExprOps.containsWindow)
            let ofValue (name: string, value: ScalarExpr) =
                match fieldOf value, readOfName name with
                // What nobody reads is not worked out.
                | Some _, None -> Map.empty
                | _, Some(read, isBehind) -> readsBy read isBehind value
                | None, None -> readsOf value
            let inner = others |> Option.map (merge (values |> List.map ofValue |> mergeAll) >> (if isWindowed then behind else id))
            let input, held = this.Node(input, inner)
            let more =
                [ for name, value in values do
                      match fieldOf value, readOfName name with
                      | Some(column, path), Some(read, _) ->
                          let start = List.map fst path
                          for KeyValue(whole, own) in Map.tryFind column held |> Option.defaultValue Map.empty do
                              if whole.Length > start.Length && List.truncate start.Length whole = start && read <> Read.Whole then
                                  let below = List.skip start.Length whole
                                  if (readAt read below).IsSome then name, below, own
                      | _ -> () ]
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
                // (The lists of both sides are to stay of one type: they are looked into where they are of one, and then each side gives what is read, and no more.)
                let before, beforeRight = SchemaInference.inferPlanSchema left, SchemaInference.inferPlanSchema right
                let reads =
                    reads
                    |> Map.map (fun name (read, _) ->
                        match typeIn before name, typeIn beforeRight (rightName name) with
                        | Some l, Some r when LogicalType.Arrow l = LogicalType.Arrow r -> settled false l read, true
                        | Some t, _ | _, Some t -> listsWhole t read, true
                        | _ -> Read.Whole, true)
                let left, heldLeft = this.Node(left, Some reads)
                let right, heldRight = this.Node(right, Some(reads |> Map.toList |> List.map (fun (name, read) -> rightName name, read) |> Map.ofList))
                let now, nowRight = SchemaInference.inferPlanSchema left, SchemaInference.inferPlanSchema right
                let exactly (schema: LogicalSchema) (column: string) (read: Read) =
                    typeIn schema column |> Option.bind (fun t -> match t with :? ListType -> narrowed (ScalarExpr.Column column) t read |> Option.map fst | _ -> None) |> Option.defaultValue (ScalarExpr.Column column)
                let readOf (name: string) (path: string list) = Map.tryFind name reads |> Option.bind (fun (read, _) -> readAt read path) |> Option.defaultValue Read.Whole
                let isLess (was: LogicalSchema) (schema: LogicalSchema) (column: string) =
                    match typeIn was column, typeIn schema column with
                    | Some(:? ListType as a), Some b -> LogicalType.Arrow a <> LogicalType.Arrow b
                    | _ -> false
                let lists = ofLeft |> List.filter (fun name -> isLess before now name || isLess beforeRight nowRight (rightName name)) |> Set.ofList
                let more =
                    [ for name in ofLeft do
                          match Map.tryFind name heldLeft, Map.tryFind (rightName name) heldRight with
                          | Some a, Some b ->
                              for KeyValue(path, l) in a do
                                  match Map.tryFind path b with
                                  | Some r -> name, path, fresh name path, l, r
                                  | None -> ()
                          | _ -> () ]
                if more.IsEmpty && lists.IsEmpty then LogicalPlan.Union(left, right, true), Map.empty
                else
                    let side (input: LogicalPlan) (schema: LogicalSchema) (own: string -> string) (field: string * string -> string) =
                        LogicalPlan.Project(
                            input,
                            (ofLeft |> List.map (fun name -> name, (if lists.Contains name then exactly schema (own name) (readOf name []) else ScalarExpr.Column(own name))))
                            @ (more |> List.map (fun (column, path, name, l, r) -> name, exactly schema (field (l, r)) (readOf column path)))
                        )
                    let held = more |> List.groupBy (fun (name, _, _, _, _) -> name) |> List.map (fun (name, fields) -> name, fields |> List.map (fun (_, path, own, _, _) -> path, own) |> Map.ofList)
                    LogicalPlan.Union(side left now id fst, side right nowRight rightName snd, true), Map.ofList held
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
