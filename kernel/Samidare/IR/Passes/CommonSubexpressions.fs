namespace Kaminari.Samidare.IR.Passes

open System
open System.Collections.Generic
open Kaminari.Samidare.IR

/// Computes once the scalar subexpressions that a node's expressions repeat.
///
/// An expression builder that puts one Expression instance in two places, or a translation that reads a value twice
/// (a null test and the value), gives a tree whose size grows with the paths through it: a value read twice at each of
/// k levels is 2^k copies. An engine plans and evaluates every copy: the one measured, its own common-subexpression
/// elimination notwithstanding, took seconds to plan from about four levels (2026-12-15).
///
/// For each Project, WithColumns and Filter, the pass:
/// 1. Identifies every subtree by structure in one walk over the node's expressions (a subtree's identity is its node
///    over its children's identities). The rest of the pass works on the distinct subtrees, never on the copies.
/// 2. Picks, outermost first, the repeats worth a column: a row-wise subtree that reads a column, occurring n >= 2
///    times, whose copies after the first hold (n - 1) x size >= `MinSavedNodes` nodes. Inside a pick, a subtree
///    counts once per occurrence in the pick's one computation. Measured on the first backend, a node costs about
///    2.2 us to plan and 13 us per million rows to run, a layer of columns as much as 8 to 23 nodes: the break-even
///    lies between 37 and 118 nodes, and 64 sits on the flat part past it.
/// 3. Computes each pick into a temporary column of a WithColumns under the node, a pick that reads another one layer
///    above it, and reads the columns in place of the picks. The node's output keeps its columns: a Project lists only
///    its own, a WithColumns or Filter gets a Project of its original columns above it.
///
/// Row-wise means the value of a row reads only that row: no aggregation, window, sort, frame function, subquery or
/// callback (a callback runs once for each place it is written in). A raising node is row-wise: its guard is one of
/// its arguments (RaisingGuards), so it raises wherever it is evaluated exactly where it did in place. The element
/// lambda of a list function (`Column ""` is the element) is never hoisted from; the call as a whole may be.
///
/// Temporary names depend only on the node (the first `__cse_k` free in it), so equal subplans stay equal for
/// CommonSubplanSharing. The pass runs on a complete plan before the other passes (whose walks would pay for the
/// copies too) and again after them, for repeats their substitutions make (collapsing chained projections).
module internal CommonSubexpressions =

    /// The copies a repeat must save, in expression nodes, to be computed once in a column of its own.
    [<Literal>]
    let MinSavedNodes = 64L

    /// Counts and sizes saturate: a tree of many shared levels has more paths than an int64 counts.
    let private saturated = Int64.MaxValue / 4L

    /// The function's arguments read in a list element's context (`Column ""` is the element), after the first.
    let private hasElementLambda (fn: ScalarFunction) =
        match fn with
        | ScalarFunction.ListEval
        | ScalarFunction.ListFilter
        | ScalarFunction.ListAny
        | ScalarFunction.ListAll -> true
        | _ -> false

    /// The immediate sub-expressions, each with whether it is read in a list element's context.
    let private childrenIn (inElement: bool) (expr: ScalarExpr) : (bool * ScalarExpr) list =
        match expr with
        | ScalarExpr.Function(fn, first :: rest, _) when hasElementLambda fn -> (inElement, first) :: (rest |> List.map (fun e -> true, e))
        | _ -> ScalarExprOps.children expr |> List.map (fun e -> inElement, e)

    /// Whether the node itself computes a row from that row alone (its children aside).
    let private isRowWiseNode (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Aggregation _
        | ScalarExpr.Window _
        | ScalarExpr.SortBy _
        | ScalarExpr.Subquery _
        | ScalarExpr.OuterColumn _
        | ScalarExpr.Udf _
        | ScalarExpr.Alias _ -> false
        | ScalarExpr.Function(fn, _, _) -> not (ScalarExprOps.isFrameFunction fn)
        | _ -> true

    /// A column or a literal: written in place in the node over it, never a subtree of its own.
    let private isLeaf (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.Column _
        | ScalarExpr.Literal _ -> true
        | _ -> false

    /// What tells apart literals that `Equals` takes as equal: 0.0 and -0.0, decimals of other scales, date-times of
    /// other kinds or offsets.
    let private literalBits (expr: ScalarExpr) : obj =
        match expr with
        | ScalarExpr.Literal(LiteralValue.Float16 v) -> box (BitConverter.HalfToInt16Bits v)
        | ScalarExpr.Literal(LiteralValue.Float32 v) -> box (BitConverter.SingleToInt32Bits v)
        | ScalarExpr.Literal(LiteralValue.Float64 v) -> box (BitConverter.DoubleToInt64Bits v)
        | ScalarExpr.Literal(LiteralValue.Decimal v) -> box (struct (v, v.Scale))
        | ScalarExpr.Literal(LiteralValue.DateTime v) -> box (struct (v.Ticks, v.Kind))
        | ScalarExpr.Literal(LiteralValue.DateTimeOffset v) -> box (struct (v.Ticks, v.Offset))
        | _ -> null

    /// The placeholder of subtree `id` in the node over it. A shell holds no OuterColumn of its own: nodes holding one
    /// are not row-wise and are never compared.
    let private placeholder (id: int) (dataType: LogicalType) = ScalarExpr.OuterColumn(-1 - id, "", dataType)

    let private (|Placeholder|_|) (expr: ScalarExpr) =
        match expr with
        | ScalarExpr.OuterColumn(scope, "", _) when scope < 0 -> Some(-1 - scope)
        | _ -> None

    /// The distinct subtrees of one node's expressions, by id. A subtree is its shell: the node with its leaves in place
    /// and a placeholder for each other child. Ids grow from leaves to roots: a subtree's children have smaller ids.
    type private Subtrees(schema: LogicalSchema) =
        let ids = Dictionary<ScalarExpr, int>(HashIdentity.Reference)
        let elementIds = Dictionary<ScalarExpr, int>(HashIdentity.Reference)
        let byShape = Dictionary<struct (ScalarExpr * obj * bool), int>()
        let shells = ResizeArray<ScalarExpr>()
        let kids = ResizeArray<int array>()
        let sizes = ResizeArray<int64>()
        let rowWise = ResizeArray<bool>()
        let readsColumn = ResizeArray<bool>()
        let hoistable = ResizeArray<bool>()
        let types = Dictionary<int, LogicalType>()

        let add (shell: ScalarExpr) (children: int array) (size: int64) (isRowWise: bool) (reads: bool) (isHoistable: bool) =
            let id = shells.Count
            shells.Add shell
            kids.Add children
            sizes.Add size
            rowWise.Add isRowWise
            readsColumn.Add reads
            hoistable.Add isHoistable
            id

        member _.Count = shells.Count
        /// The ids of the subtrees the shell holds, once per placeholder.
        member _.Kids(id: int) = kids.[id]
        /// The nodes of the subtree with every copy written out.
        member _.Size(id: int) = sizes.[id]
        /// Whether the subtree may be computed into a column: row-wise throughout, outside a list element's context,
        /// and reading a column.
        member _.Hoistable(id: int) = hoistable.[id]

        /// The subtree's type over the node's input, Unknown where inference cannot tell.
        member this.TypeOf(id: int) : LogicalType =
            match types.TryGetValue id with
            | true, t -> t
            | _ ->
                let typed =
                    shells.[id]
                    |> ScalarExprOps.mapChildren (fun child ->
                        match child with
                        | Placeholder kid -> placeholder kid (this.TypeOf kid)
                        | _ -> child)
                let t = SchemaInference.inferScalarType schema typed
                types.[id] <- t
                t

        /// The subtree with each placeholder replaced by what `child` makes of its subtree.
        member _.Rebuild(id: int, child: int -> ScalarExpr) : ScalarExpr =
            shells.[id]
            |> ScalarExprOps.mapChildren (fun e ->
                match e with
                | Placeholder kid -> child kid
                | _ -> e)

        /// The id of a subtree (not a leaf) read in the given context.
        member this.IdOf(inElement: bool, expr: ScalarExpr) : int =
            let memo = if inElement then elementIds else ids
            match memo.TryGetValue expr with
            | true, id -> id
            | _ ->
                let children = childrenIn inElement expr
                let childIds = children |> List.map (fun (context, child) -> if isLeaf child then -1 else this.IdOf(context, child))
                let mutable size = 1L
                let mutable isRowWise = isRowWiseNode expr
                let mutable reads = false
                for (_, child), childId in List.zip children childIds do
                    if childId < 0 then
                        size <- size + 1L
                        match child with
                        | ScalarExpr.Column name when name <> "" -> reads <- true
                        | _ -> ()
                    else
                        size <- min (size + sizes.[childId]) saturated
                        isRowWise <- isRowWise && rowWise.[childId]
                        reads <- reads || readsColumn.[childId]
                let shell =
                    if childIds |> List.forall (fun c -> c < 0) then
                        expr
                    else
                        let next = ref childIds
                        expr
                        |> ScalarExprOps.mapChildren (fun child ->
                            let childId = List.head next.Value
                            next.Value <- List.tail next.Value
                            if childId < 0 then child else placeholder childId LogicalType.Unknown)
                let children = childIds |> List.filter (fun c -> c >= 0) |> Array.ofList
                let id =
                    if not isRowWise then
                        // Never equal to another: nothing over it is hoisted.
                        add shell children size false reads false
                    else
                        let bits =
                            match ScalarExprOps.children expr |> List.map literalBits |> List.filter (isNull >> not) with
                            | [] -> null
                            | found -> box found
                        let key = struct (shell, bits, inElement)
                        match byShape.TryGetValue key with
                        | true, id -> id
                        | _ ->
                            let id = add shell children size true reads (not inElement && reads)
                            byShape.[key] <- id
                            id
                memo.[expr] <- id
                id

    /// The node's input under the layers of temporary columns its expressions need, and the expressions over them;
    /// None when no repeat is worth one. `reserved` holds the names a temporary column may not have besides the input's.
    let private hoist (input: LogicalPlan) (reserved: string seq) (exprs: ScalarExpr list) : (LogicalPlan * ScalarExpr list) option =
        let inputSchema = SchemaInference.inferPlanSchema input
        let subtrees = Subtrees inputSchema
        let roots = exprs |> List.map (fun e -> if isLeaf e then -1 else subtrees.IdOf(false, e))
        let count = subtrees.Count
        // How often each subtree is computed: each root once; a child as often as its parent, or once per placeholder
        // in a pick's single computation. Parents before children (larger ids first), so a count is final when read.
        let computed = Array.zeroCreate<int64> count
        for root in roots do
            if root >= 0 then computed.[root] <- computed.[root] + 1L
        let picked = Array.zeroCreate<bool> count
        for id in count - 1 .. -1 .. 0 do
            let n = computed.[id]
            picked.[id] <-
                subtrees.Hoistable id
                && n >= 2L
                && float (n - 1L) * float (subtrees.Size id) >= float MinSavedNodes
                // A column of an unknown type would lose what the expression tells its readers.
                && subtrees.TypeOf id <> LogicalType.Unknown
            let each = if picked.[id] then 1L else n
            for kid in subtrees.Kids id do
                computed.[kid] <- min (computed.[kid] + each) saturated
        if not (Array.contains true picked) then
            None
        else
            // A pick's layer: one above the highest pick it reads.
            let layer = Array.zeroCreate<int> count
            let below = Array.zeroCreate<int> count
            for id in 0 .. count - 1 do
                below.[id] <- subtrees.Kids id |> Array.fold (fun high kid -> max high (if picked.[kid] then layer.[kid] else below.[kid])) 0
                if picked.[id] then layer.[id] <- below.[id] + 1
            let taken = HashSet<string>(Seq.append inputSchema.ColumnNames reserved, StringComparer.Ordinal)
            let names = Dictionary<int, string>()
            let mutable next = 0
            let ordered = [ for id in 0 .. count - 1 do if picked.[id] then yield id ] |> List.sortBy (fun id -> layer.[id], id)
            for id in ordered do
                while taken.Contains $"__cse_{next}" do
                    next <- next + 1
                names.[id] <- $"__cse_{next}"
                next <- next + 1
            let built = Dictionary<int, ScalarExpr>()
            let rec computation (id: int) : ScalarExpr =
                match built.TryGetValue id with
                | true, e -> e
                | _ ->
                    let e = subtrees.Rebuild(id, read)
                    built.[id] <- e
                    e
            and read (id: int) : ScalarExpr =
                match names.TryGetValue id with
                | true, name -> ScalarExpr.Column name
                | _ -> computation id
            let layered =
                ordered
                |> List.groupBy (fun id -> layer.[id])
                |> List.fold (fun plan (_, ids) -> LogicalPlan.WithColumns(plan, ids |> List.map (fun id -> names.[id], computation id))) input
            Some(layered, List.map2 (fun root e -> if root < 0 then e else read root) roots exprs)

    /// Whether the expressions hold enough nodes for a repeat to save `MinSavedNodes`: a repeat of size s occurring
    /// n times needs n x s >= MinSavedNodes + s nodes. Stops counting there.
    let private largeEnough (exprs: ScalarExpr list) =
        let mutable budget = MinSavedNodes + 1L
        let rec visit (expr: ScalarExpr) =
            budget <- budget - 1L
            if budget > 0L then ScalarExprOps.children expr |> List.iter visit
        exprs |> List.iter visit
        budget <= 0L

    /// The plan's columns, read by name.
    let private restore (schema: LogicalSchema) (plan: LogicalPlan) : LogicalPlan =
        LogicalPlan.Project(plan, schema.ColumnNames |> List.map (fun name -> name, ScalarExpr.Column name))

    let private hoistNode (plan: LogicalPlan) : LogicalPlan =
        match plan with
        | LogicalPlan.Project(input, projections) when largeEnough (List.map snd projections) ->
            match hoist input (List.map fst projections) (List.map snd projections) with
            | Some(layered, exprs) -> LogicalPlan.Project(layered, List.zip (List.map fst projections) exprs)
            | None -> plan
        | LogicalPlan.WithColumns(input, columns) when largeEnough (List.map snd columns) ->
            match hoist input (List.map fst columns) (List.map snd columns) with
            | Some(layered, exprs) ->
                restore (SchemaInference.inferPlanSchema plan) (LogicalPlan.WithColumns(layered, List.zip (List.map fst columns) exprs))
            | None -> plan
        | LogicalPlan.Filter(input, predicate) when largeEnough [ predicate ] ->
            match hoist input [] [ predicate ] with
            | Some(layered, [ predicate ]) -> restore (SchemaInference.inferPlanSchema plan) (LogicalPlan.Filter(layered, predicate))
            | _ -> plan
        | _ -> plan

    /// The plan with the repeats of its Project, WithColumns and Filter nodes computed once.
    let apply (plan: LogicalPlan) : LogicalPlan =
        let visited = Dictionary<LogicalPlan, LogicalPlan>(HashIdentity.Reference)
        let rec visit (node: LogicalPlan) =
            match visited.TryGetValue node with
            | true, result -> result
            | _ ->
                let result = node |> LogicalPlanOps.mapInputs visit |> hoistNode
                visited.[node] <- result
                result
        visit plan
