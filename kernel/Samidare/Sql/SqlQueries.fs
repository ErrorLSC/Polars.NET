namespace Kaminari.Samidare.Sql

open System
open System.Collections.Generic
open Kaminari.Samidare.IR

/// A query's output column: its name, the IR column holding it, its type.
type internal SqlOutput = { Name: string; Internal: string; Type: LogicalType }

/// A bound query: its plan, whose columns are the outputs' `Internal` names, and its outputs in order.
type internal SqlBound = { Plan: LogicalPlan; Columns: SqlOutput list }

/// A translated query: its plan (columns named as the query names them, subqueries replaced by joins), the sources its
/// Scan slots read, and its columns.
type internal SqlPlan =
    { Plan: LogicalPlan
      Sources: SourceBinding array
      Columns: (string * LogicalType) list
      /// Whether no ORDER BY says the order of the query's rows: they come in any.
      InAnyOrder: bool }

/// One query block's FROM as a join of tables, recorded to share it with the blocks that join the same tables on the same
/// equalities (see `shareJoinCores`).
type internal SqlJoinCore =
    { /// The plan the block was bound to (its tables joined, its conditions applied), replaced by reference when shared.
      Bound: LogicalPlan
      /// The tables, unfiltered, in FROM order, with their columns.
      Tables: (LogicalPlan * SqlRelation list) list
      /// The equalities between columns of two tables: the join's keys.
      Keys: ScalarExpr list
      /// The other conditions (each of the row alone): the block's own filter over the shared join.
      Filters: ScalarExpr list }

/// One translation's state: the text (for errors), the catalog, the sources read, fresh names, subquery scopes.
type internal SqlTranslation(text: string, catalog: ISqlCatalog, supportsAssertions: bool, runsWindowFrames: bool, marker: string, listTable: SqlListParameter -> ILogicalTableSource option, optimize: SourceBinding array -> LogicalPlan -> struct (LogicalPlan * int array)) =
    let sources = ResizeArray<SourceBinding>()
    let slots = Dictionary<ILogicalTableSource, int>(HashIdentity.Reference)
    let series = Dictionary<struct (string * int64 * int64 * int64 * string), SeriesSource>()
    let lists = Dictionary<SqlListParameter, struct (string * ILogicalTableSource)>(HashIdentity.Reference)
    let mutable names = 0
    let mutable scopes = 0
    let mutable shared = 0
    let mutable rebound = 0
    let mutable explained = 0
    let subqueries = SharedOnce<bool>()
    let correlated = SharedOnce<bool>()
    let numbers = Dictionary<SqlQuery, int>(HashIdentity.Reference)
    let texts = Dictionary<string, int>()
    member _.Text = text
    member _.Zone = catalog.TimeZone
    member _.SupportsAssertions = supportsAssertions

    /// Whether an error may be looked into by binding the query it is of once more, for a better word on it: a few times in all, as each query around it would do so again.
    member _.Explains() =
        explained <- explained + 1
        explained <= 8

    /// A plan of its own optimized, for a source that runs it itself: its rows alone matter, not their order.
    member _.Optimize(sources: SourceBinding array, plan: LogicalPlan) = optimize sources plan

    /// Whether the steps of a recursion may be bound once more, in the types they gave the first time. Recursions within recursions are bound again with those
    /// around them, twice as often a level: how often in all is bounded, whatever the text.
    member _.BindsAgain() =
        rebound <- rebound + 1
        rebound <= 64

    /// Why the engine does not run a window (see SqlBinder.WindowRefusal): one without frames, what has no other form.
    member _.WindowRefusal(window: ScalarExpr) = if runsWindowFrames then None else Passes.WindowFrames.refusal window

    /// An id for a common table expression's shared plan.
    member _.NextShared() =
        shared <- shared + 1
        shared

    /// Whether a plan holds a subquery (LogicalPlanOps.containsSubqueries), each shared plan looked at once in the whole translation.
    member _.HoldsSubqueries(plan: LogicalPlan) : bool = LogicalPlanOps.containsSubqueriesKnown subqueries plan

    /// Whether a plan reads a column of a query around it, each shared plan looked at once in the whole translation.
    member _.ReadsOuter(plan: LogicalPlan) : bool =
        let rec reads (plan: LogicalPlan) =
            correlated.Of(plan, fun plan -> LogicalPlanOps.expressionsOf plan |> List.exists ScalarExprOps.containsOuterColumn || LogicalPlanOps.getInputs plan |> List.exists reads)
        reads plan

    /// The number of a query's text, one for all queries written alike. The derived tables in its FROM stand in the text by their own numbers: written out, a query
    /// within queries would be written once more for each around it.
    member this.NumberOf(query: SqlQuery) : int =
        match numbers.TryGetValue query with
        | true, number -> number
        | _ ->
            let rec table (t: SqlTableRef) =
                Depth.check ()
                match t with
                // (A name no text can write.)
                | SqlTableRef.Derived(q, alias, span) -> SqlTableRef.Table([ { Text = "\001" + string (this.NumberOf q); Quoted = false; Span = span } ], None, alias, span)
                | SqlTableRef.Join(left, right, kind, condition, span) -> SqlTableRef.Join(table left, table right, kind, condition, span)
                | SqlTableRef.Pivot(source, pivot, alias, span) -> SqlTableRef.Pivot(table source, pivot, alias, span)
                | SqlTableRef.Unpivot(source, unpivot, alias, span) -> SqlTableRef.Unpivot(table source, unpivot, alias, span)
                | other -> other
            let rec body (b: SqlQueryBody) =
                Depth.check ()
                match b with
                | SqlQueryBody.Select s -> SqlQueryBody.Select { s with From = s.From |> List.map table }
                | SqlQueryBody.Nested q -> SqlQueryBody.Nested(numbered q)
                | SqlQueryBody.SetOperation(op, all, left, right, span) -> SqlQueryBody.SetOperation(op, all, body left, body right, span)
                | SqlQueryBody.Values _ -> b
            and numbered (q: SqlQuery) = { q with With = q.With |> List.map (fun cte -> { cte with Query = numbered cte.Query }); Body = body q.Body }
            let text = SqlFormat.query (numbered query)
            let number =
                match texts.TryGetValue text with
                | true, number -> number
                | _ -> texts.Count
            texts.[text] <- number
            numbers.[query] <- number
            number

    /// Derived tables bound so far, by the number of their text and the common table expressions in scope: a derived table written
    /// again is the same plan, shared as a common table expression is.
    member val DerivedTables = Dictionary<string, SqlBound * int>()

    /// Query blocks' joins of tables, by the tables (in order) and the equalities joining them: blocks that differ only
    /// in their other conditions share one join.
    member val JoinCores = Dictionary<string, ResizeArray<SqlJoinCore>>()
    member _.Catalog = catalog

    /// The files the text reads as tables, opened, by where they stand in it.
    member val Files: IReadOnlyDictionary<int, ILogicalTableSource> = readOnlyDict [] with get, set

    /// The name of a table of a list's values, one no text can write; None for a list read as one.
    member _.ListTable(list: SqlListParameter) : string option =
        match lists.TryGetValue list with
        | true, struct (name, _) -> Some name
        | _ ->
            listTable list
            |> Option.map (fun table ->
                let name = $"\000{lists.Count}"
                lists.[list] <- struct (name, table)
                name)

    /// The tables a name may refer to: the catalog's, and those of the lists.
    member _.FindTables(name: SqlIdentifier) =
        if name.Text.StartsWith '\000' then [ for struct (own, table) in lists.Values do if own = name.Text then own, table ]
        else catalog.FindTables name
    member _.Sources = sources.ToArray()

    /// A column name no other column of the translation has: `name#n`, or behind the `#` its marker first, which tells it from the
    /// columns of other translations its plan may be written into.
    member _.Fresh(name: string) =
        names <- names + 1
        $"{name}#{marker}{names}"

    member _.NextScope() =
        scopes <- scopes + 1
        scopes

    /// The rows a plan reads at most: its largest table's estimate (0 when no table has one).
    member _.EstimatedRows(plan: LogicalPlan) : int64 =
        plan
        |> LogicalPlanOps.sharedOnce (fun largest p ->
            match p with
            | LogicalPlan.Scan(LogicalPlanSource.Slot slot, _) when slot < sources.Count ->
                match sources.[slot] with
                | SourceBinding.Table table -> QueryStatistics.RowCount table |> Option.defaultValue 0L
                | SourceBinding.InMemory(rows, _) -> int64 rows.Length
            | other -> LogicalPlanOps.getInputs other |> List.fold (fun most input -> max most (largest input)) 0L)

    /// The source of a series: one for every place that reads the same, so that they compare as one.
    member _.Series(name: string, first: int64, step: int64, count: int64, numberType: LogicalType) : SeriesSource =
        let key = struct (name, first, step, count, numberType.Display)
        match series.TryGetValue key with
        | true, known -> known
        | _ ->
            let made = SeriesSource(name, first, step, count, numberType)
            series.[key] <- made
            made

    member _.Slot(source: ILogicalTableSource) =
        match slots.TryGetValue source with
        | true, slot -> slot
        | _ ->
            let slot = sources.Count
            sources.Add(SourceBinding.Table source)
            slots.[source] <- slot
            slot

/// What a query is bound in: the common table expressions in reach and the query around it (for correlation).
type internal SqlEnvironment =
    { Ctes: (SqlIdentifier * SqlBound * int) list
      Outer: (SqlScope * int) option
      /// Names no table may be read by here, though one has them, with why and what to write: those of a recursion in reach where it may not be read.
      Barred: (SqlIdentifier * string * string) list
      /// The recursion of a WITH being defined and the common table expressions behind it, which it may not read. (What is told of one is made when it is.)
      Later: (SqlIdentifier * SqlCommonTable list) list
      /// The common table expression being defined, where it is not a recursive one.
      Defining: SqlIdentifier option }

/// Builds the IR plan of a query (sql-frontend design, S3): FROM (comma lists joined on the WHERE's equalities), WHERE,
/// GROUP BY (and grouping sets), HAVING, SELECT, DISTINCT, ORDER BY, LIMIT, set operations, common table expressions
/// and subqueries.
module internal SqlQueries =

    let private fail (t: SqlTranslation) (span: SqlSpan) (reason: string) (suggestion: string option) : 'T =
        raise (SqlException(reason, t.Text, span, suggestion))

    let private col name = ScalarExpr.Column name

    /// A plan of one row and no columns that matter (SELECT without FROM).
    let private oneRow = LogicalPlan.Project(LogicalPlan.Empty { Fields = [] }, [ "one", ScalarExpr.Aggregation(AggKind.Len, None, false) ])

    /// Whether an IR column holds one of the relations' columns.
    let private holds (relations: SqlRelation list) (column: string) = relations |> List.exists (fun r -> SqlColumnIndex.Holds(r.Columns, column))

    /// Whether an expression reads only plain columns of this row (no subquery, no outer column, no other rows).
    let private rowLocal (e: ScalarExpr) =
        not (ScalarExprOps.containsOuterColumn e) && (ScalarExprOps.subqueries e).IsEmpty && not (ScalarExprOps.dependsOnOtherRows e)

    /// An equality conjunct between an expression over `left`'s columns and one over `right`'s: the two sides in that order.
    let private equiKey (left: SqlRelation list) (right: SqlRelation list) (conjunct: ScalarExpr) =
        match conjunct with
        | ScalarExpr.Binary(BinaryOp.Eq, a, b) when rowLocal a && rowLocal b ->
            let ca, cb = ScalarExprOps.collectColumns a, ScalarExprOps.collectColumns b
            if ca.IsEmpty || cb.IsEmpty then None
            elif Set.forall (holds left) ca && Set.forall (holds right) cb then Some(a, b)
            elif Set.forall (holds left) cb && Set.forall (holds right) ca then Some(b, a)
            else None
        | _ -> None

    /// A condition with SQL's IN under OR made two-valued: in a filter's positive position NULL drops the row as FALSE
    /// does, so `x IN (subquery)` there is `x IS NOT NULL AND x IN (subquery)` with nulls matching nulls, which the
    /// Decorrelation pass attaches under OR (it joins null-aware IN only as a whole conjunct).
    let private twoValuedInUnderOr (condition: ScalarExpr) =
        let isExists (e: ScalarExpr) = match e with ScalarExpr.Subquery(_, _, SubqueryKind.Exists) -> true | _ -> false
        /// `(a, b) IN (query)` as it is bound: whether a row equals it, and the tests of whether a NULL leaves it open.
        let rowIn (e: ScalarExpr) =
            match e with
            | ScalarExpr.Conditional(found, ScalarExpr.Literal(LiteralValue.Bool true), ScalarExpr.Conditional(undecided, ScalarExpr.Literal(LiteralValue.Null _), ScalarExpr.Literal(LiteralValue.Bool false))) when
                isExists found && FilterShapes.disjuncts undecided |> List.forall isExists
                ->
                Some(found, FilterShapes.disjuncts undecided)
            | _ -> None
        /// Of rows too, where a condition is as good as false when it is NULL: IN is that a row equals it, NOT IN that none does and none is left open.
        let ofRow (e: ScalarExpr) =
            match e with
            | ScalarExpr.Unary(UnaryOp.Not, inner) ->
                match rowIn inner with
                | Some(found, undecided) -> found :: undecided |> List.map (fun test -> ScalarExpr.Unary(UnaryOp.Not, test)) |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.And, a, b))
                | None -> e
            | _ -> match rowIn e with Some(found, _) -> found | None -> e
        let rec underOr (e: ScalarExpr) =
            match e with
            | ScalarExpr.Binary((BinaryOp.Or | BinaryOp.And) as op, a, b) -> ScalarExpr.Binary(op, underOr a, underOr b)
            | ScalarExpr.Subquery(scope, plan, SubqueryKind.In(target, false)) ->
                ScalarExpr.Binary(BinaryOp.And, ScalarExpr.Unary(UnaryOp.IsNotNull, target), ScalarExpr.Subquery(scope, plan, SubqueryKind.In(target, true)))
            | other -> ofRow other
        let rec top (e: ScalarExpr) =
            match e with
            | ScalarExpr.Binary(BinaryOp.And, a, b) -> ScalarExpr.Binary(BinaryOp.And, top a, top b)
            | ScalarExpr.Binary(BinaryOp.Or, _, _) -> underOr e
            | other -> ofRow other
        top condition

    /// The conjuncts of a condition with what every disjunct of an OR holds taken out of it:
    /// `(a AND x) OR (a AND y)` is `a AND (x OR y)` (Kleene logic distributes), so a join key written in each branch
    /// (TPC-DS Q13, Q48) joins the tables instead of filtering their cross product.
    let private factorOrs (conjuncts: ScalarExpr list) : ScalarExpr list = FilterShapes.factorDisjunctions conjuncts

    let private conjoin (conjuncts: ScalarExpr list) =
        conjuncts |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.And, a, b))

    let private join left right (keys: (ScalarExpr * ScalarExpr) list) kind =
        LogicalPlan.Join(left, right, keys |> List.map fst, keys |> List.map snd, kind, None, JoinKeyCoalescing.KeepBoth, false, true)

    /// A key that is NULL, and meets no row, where the conditions do not hold.
    let private onlyWhere (conditions: ScalarExpr list) (key: ScalarExpr) =
        if conditions.IsEmpty then key else ScalarExpr.Conditional(conjoin conditions, key, ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Null))

    /// The left's rows that have (that have not) a row on the right equal in the keys, a NULL equal to none.
    let private semiJoin (kind: SqlJoinKind) left right (keys: (ScalarExpr * ScalarExpr) list) =
        LogicalPlan.Join(left, right, keys |> List.map fst, keys |> List.map snd, (if kind = SqlJoinKind.Semi then JoinKind.Semi else JoinKind.Anti), None, JoinKeyCoalescing.Default, false, true)

    /// An inequality conjunct between an expression over `left`'s columns and one over `right`'s: the two sides in that order, on which side of the
    /// left's value the right's lies, and whether they may be equal.
    let private nearestKey (left: SqlRelation list) (right: SqlRelation list) (conjunct: ScalarExpr) =
        match conjunct with
        | ScalarExpr.Binary((BinaryOp.Lt | BinaryOp.LtEq | BinaryOp.Gt | BinaryOp.GtEq) as op, a, b) ->
            let orEqual = (op = BinaryOp.LtEq || op = BinaryOp.GtEq)
            let below, above = AsofStrategy.Backward, AsofStrategy.Forward
            let isGreater = (op = BinaryOp.Gt || op = BinaryOp.GtEq)
            // The sides of an equality of the two are found as a join key's are.
            match equiKey left right (ScalarExpr.Binary(BinaryOp.Eq, a, b)) with
            | Some(l, r) -> Some(l, r, (if obj.ReferenceEquals(l, a) = isGreater then below else above), orEqual)
            | None -> None
        | _ -> None

    /// The left's rows, each with the one of the right's that is nearest to it by `nearest` among those equal in the keys.
    let private asOfJoin (kind: SqlJoinKind) left right (keys: (ScalarExpr * ScalarExpr) list) (l: ScalarExpr, r: ScalarExpr, strategy: AsofStrategy, orEqual: bool) =
        LogicalPlan.JoinAsOf(left, right, {
            How =
                match kind with
                | SqlJoinKind.Left -> AsofKind.Left
                | SqlJoinKind.Right -> AsofKind.Right
                | SqlJoinKind.Full -> AsofKind.Full
                | SqlJoinKind.Semi -> AsofKind.Semi
                | SqlJoinKind.Anti -> AsofKind.Anti
                | _ -> AsofKind.Inner
            LeftOn = l
            RightOn = r
            LeftBy = List.map fst keys
            RightBy = List.map snd keys
            Strategy = strategy
            Tolerance = None
            AllowEq = orEqual
            InputsInOrder = false
            MaintainOrder = true
            Suffix = None
        })

    /// The join each row of which is a pair of rows, or one of them alone: an ASOF one gives rows as the join of its kind does.
    let private rowsAsOf (kind: SqlJoinKind) = match kind with SqlJoinKind.AsOf kind -> kind | kind -> kind

    /// Rewrites the column names and the windows an expression holds (not inside subqueries): SELECT aliases in ORDER
    /// BY, the windows of a WINDOW clause.
    let rec private rewriteCalls (f: SqlName -> SqlExpr option) (window: SqlWindow -> SqlWindow) (ofCall: SqlFunctionCall -> SqlFunctionCall) (e: SqlExpr) : SqlExpr =
        Depth.check ()
        let s = rewriteCalls f window ofCall
        let kind =
            match e.Kind with
            | SqlExprKind.Column name ->
                match f name with
                | Some replacement -> replacement.Kind
                | None -> e.Kind
            | SqlExprKind.Literal _
            | SqlExprKind.ListParameter _
            | SqlExprKind.AllColumns
            | SqlExprKind.Exists _
            | SqlExprKind.ScalarSubquery _ -> e.Kind
            | SqlExprKind.Row items -> SqlExprKind.Row(List.map s items)
            | SqlExprKind.Unary(op, a) -> SqlExprKind.Unary(op, s a)
            | SqlExprKind.Binary(op, a, b) -> SqlExprKind.Binary(op, s a, s b)
            | SqlExprKind.IsNull(a, n) -> SqlExprKind.IsNull(s a, n)
            | SqlExprKind.IsDistinctFrom(a, b, n) -> SqlExprKind.IsDistinctFrom(s a, s b, n)
            | SqlExprKind.Between(a, b, c, n) -> SqlExprKind.Between(s a, s b, s c, n)
            | SqlExprKind.InList(a, items, n) -> SqlExprKind.InList(s a, List.map s items, n)
            | SqlExprKind.InSubquery(a, q, n) -> SqlExprKind.InSubquery(s a, q, n)
            | SqlExprKind.Quantified(a, op, all, q) -> SqlExprKind.Quantified(s a, op, all, q)
            | SqlExprKind.Like(a, p, esc, n) -> SqlExprKind.Like(s a, s p, Option.map s esc, n)
            | SqlExprKind.ILike(a, p, esc, n) -> SqlExprKind.ILike(s a, s p, Option.map s esc, n)
            | SqlExprKind.RLike(a, p, n) -> SqlExprKind.RLike(s a, s p, n)
            | SqlExprKind.Case(o, whens, otherwise) -> SqlExprKind.Case(Option.map s o, whens |> List.map (fun (w, v) -> s w, s v), Option.map s otherwise)
            | SqlExprKind.Cast(a, t, isTry) -> SqlExprKind.Cast(s a, t, isTry)
            | SqlExprKind.ToColumn(a, t, column) -> SqlExprKind.ToColumn(s a, t, column)
            | SqlExprKind.Extract(field, a) -> SqlExprKind.Extract(field, s a)
            | SqlExprKind.Subscript(a, k) -> SqlExprKind.Subscript(s a, s k)
            | SqlExprKind.MapLiteral entries -> SqlExprKind.MapLiteral(entries |> List.map (fun (k, v) -> s k, s v))
            | SqlExprKind.ArrayLiteral items -> SqlExprKind.ArrayLiteral(items |> List.map s)
            | SqlExprKind.Series series -> SqlExprKind.Series { series with Arguments = List.map s series.Arguments }
            | SqlExprKind.Field(a, field) -> SqlExprKind.Field(s a, field)
            | SqlExprKind.StructLiteral fields -> SqlExprKind.StructLiteral(fields |> List.map (fun (name, v) -> name, s v))
            | SqlExprKind.StructInsert(a, fields) -> SqlExprKind.StructInsert(s a, fields |> List.map (fun (name, v) -> name, s v))
            | SqlExprKind.Slice(a, low, high, step) -> SqlExprKind.Slice(s a, Option.map s low, Option.map s high, Option.map s step)
            // (The item's name is the item's in the body, whatever else has it.)
            | SqlExprKind.Lambda(parameters, body) ->
                let isItem (written: SqlName) = parameters |> List.exists (fun p -> SqlNames.matches written.Head p.Text)
                SqlExprKind.Lambda(parameters, rewriteCalls (fun written -> if isItem written then None else f written) window ofCall body)
            | SqlExprKind.Function call ->
                SqlExprKind.Function
                    { ofCall call with
                        Arguments = List.map s call.Arguments
                        OrderBy = call.OrderBy |> List.map (fun o -> { o with Expr = s o.Expr })
                        Filter = Option.map s (ofCall call).Filter
                        Over =
                            call.Over
                            |> Option.map (fun w ->
                                let w = window w
                                { w with
                                    PartitionBy = List.map s w.PartitionBy
                                    OrderBy = w.OrderBy |> List.map (fun o -> { o with Expr = s o.Expr }) }) }
        { e with Kind = kind }

    let private substitute (f: SqlName -> SqlExpr option) (e: SqlExpr) : SqlExpr = rewriteCalls f id id e

    /// The aggregates of an expression over the rows of a condition alone, beside their own FILTER.
    let private filtered (condition: SqlExpr) (e: SqlExpr) : SqlExpr =
        let over (call: SqlFunctionCall) =
            if SqlCalls.isAggregateCall call then
                { call with Filter = Some(match call.Filter with Some own -> { own with Kind = SqlExprKind.Binary(SqlBinaryOp.And, condition, own) } | None -> condition) }
            else call
        rewriteCalls (fun _ -> None) id over e

    /// A SELECT item with its expressions by `f`.
    let private ofItem (f: SqlExpr -> SqlExpr) (item: SqlSelectItem) : SqlSelectItem =
        match item with
        | SqlSelectItem.Expr(e, alias) -> SqlSelectItem.Expr(f e, alias)
        | SqlSelectItem.Wildcard(qualifier, changes, span) -> SqlSelectItem.Wildcard(qualifier, { changes with Replace = changes.Replace |> List.map (fun (e, name) -> f e, name) }, span)

    /// ORDER BY ALL as an ORDER BY of every column's number.
    let private orderedByAll (columns: int) (orderBy: SqlOrderItem list) : SqlOrderItem list =
        match orderBy with
        | [ { Expr = { Kind = SqlExprKind.AllColumns } as all } as item ] -> [ for n in 1 .. columns -> { item with Expr = { all with Kind = SqlExprKind.Literal(SqlLiteral.Integer(string n)) } } ]
        | _ -> orderBy

    /// A query's WINDOW clause written into the windows that name it: `OVER w` is w, `OVER (w ORDER BY x)` w with an
    /// order of its own (w has none) and a frame of its own. A window of the clause may build on those before it.
    let private namedWindows (t: SqlTranslation) (s: SqlSelect) (orderBy: SqlOrderItem list) : SqlSelect * SqlOrderItem list =
        if s.Windows.IsEmpty then s, orderBy
        else
            let resolve (defined: (SqlIdentifier * SqlWindow) list) (w: SqlWindow) : SqlWindow =
                match w.Base with
                | None -> w
                | Some named ->
                    match defined |> List.tryFind (fun (n, _) -> SqlNames.matches named n.Text) with
                    | None -> fail t named.Span $"No window named {named.Text} in this query" (Some "Name it in the WINDOW clause before the window that builds on it.")
                    | Some(_, definition) ->
                        if not w.PartitionBy.IsEmpty then
                            fail t w.Span $"A window over {named.Text} cannot partition again" (Some $"Write PARTITION BY where {named.Text} is defined.")
                        if not w.OrderBy.IsEmpty && not definition.OrderBy.IsEmpty then
                            fail t w.Span $"A window over {named.Text} cannot order again: {named.Text} has an ORDER BY" None
                        if w.Frame.IsSome && definition.Frame.IsSome then
                            fail t w.Span $"A window over {named.Text} cannot take another frame: {named.Text} has one" None
                        { Base = None
                          PartitionBy = definition.PartitionBy
                          OrderBy = (if definition.OrderBy.IsEmpty then w.OrderBy else definition.OrderBy)
                          Frame = (if w.Frame.IsSome then w.Frame else definition.Frame)
                          Span = w.Span }
            let defined =
                s.Windows
                |> List.fold
                    (fun (defined: (SqlIdentifier * SqlWindow) list) (name: SqlIdentifier, w: SqlWindow) ->
                        if defined |> List.exists (fun (n, _) -> SqlNames.matches name n.Text) then
                            fail t name.Span $"The window {name.Text} is defined twice" None
                        defined @ [ name, resolve defined w ])
                    []
            let written = rewriteCalls (fun _ -> None) (resolve defined) id
            { s with
                DistinctOn = List.map written s.DistinctOn
                Items = s.Items |> List.map (ofItem written)
                Qualify = Option.map written s.Qualify
                Windows = [] },
            orderBy |> List.map (fun o -> { o with Expr = written o.Expr })

    /// The rows with lists of theirs taken apart, the lists side by side: each row once for every item of its longest list, with the columns `kept`, the
    /// item of each list (NULL beyond its end) in the column named with it and in `number` the items' number. (`keepsUnmatched`: a row without items stays, with NULLs.)
    let private takenApart (t: SqlTranslation) (kept: string list) (lists: (string * ScalarExpr * LogicalType) list) (number: string option) (keepsUnmatched: bool) : LogicalPlan -> LogicalPlan =
        let kept = kept |> List.map (fun c -> c, col c)
        let exploded column (list: ScalarExpr) rows = LogicalPlan.Explode(LogicalPlan.Project(rows, kept @ [ column, list ]), [ column ], keepsUnmatched, keepsUnmatched)
        match lists, number with
        | [ (column, list, _) ], None -> exploded column list
        | _ ->
            // (The columns are the fields of the one the items lie in.)
            let items = t.Fresh "items"
            let field (name, fieldType) = name, ScalarExpr.Function(ScalarFunction.StructFieldByName, [ col items; ScalarExpr.Literal(LiteralValue.String name) ], fieldType)
            let fields = (lists |> List.map (fun (name, _, itemType) -> name, itemType)) @ (number |> Option.toList |> List.map (fun name -> name, LogicalTypes.Int64))
            let apart = kept @ List.map field fields
            exploded items (SqlConversions.sideBySide lists number).Expr >> (fun rows -> LogicalPlan.Project(rows, apart))

    /// The name a SELECT item shows: its alias, a column's name, otherwise its text.
    let private displayName (t: SqlTranslation) (e: SqlExpr) (alias: SqlIdentifier option) =
        match alias, e.Kind with
        | Some a, _ -> a.Text
        | None, SqlExprKind.Column name -> (List.last name).Text
        | None, SqlExprKind.Field(_, field) -> field.Text
        | None, _ -> t.Text.Substring(e.Span.Start, e.Span.Length)

    let private integerLiteral (e: SqlExpr) =
        match e.Kind with
        | SqlExprKind.Literal(SqlLiteral.Integer text) ->
            match Int64.TryParse text with
            | true, v -> Some v
            | _ -> None
        | _ -> None

    /// A FROM item before it is planned: inner joins and comma lists are one group of items joined on the equalities
    /// among their conditions and the WHERE's; an outer join keeps its two sides (its ON condition bound).
    [<RequireQualifiedAccess>]
    type private FromNode =
        | Leaf of LogicalPlan * SqlRelation list
        | Group of FromNode list * conditions: ScalarExpr list
        | Outer of SqlJoinKind * FromNode * FromNode * on: ScalarExpr * span: SqlSpan
        /// A LATERAL query after every item to its left: its OuterColumns of `scope` read their row.
        | Lateral of left: FromNode * scope: int * plan: LogicalPlan * SqlRelation list * keepsUnmatched: bool
        /// UNNEST after every item to its left: `explode` makes of their rows one for each item, with the relation's columns.
        | Unnest of left: FromNode * explode: (LogicalPlan -> LogicalPlan) * SqlRelation

    let rec private relationsOf (node: FromNode) : SqlRelation list =
        Depth.check ()
        match node with
        | FromNode.Leaf(_, rs) -> rs
        | FromNode.Group(items, _) -> items |> List.collect relationsOf
        | FromNode.Outer(kind, l, _, _, _) when (match rowsAsOf kind with SqlJoinKind.Semi | SqlJoinKind.Anti -> true | _ -> false) -> relationsOf l
        | FromNode.Outer(_, l, r, _, _) -> relationsOf l @ relationsOf r
        | FromNode.Lateral(left, _, _, rs, _) -> relationsOf left @ rs
        | FromNode.Unnest(left, _, relation) -> relationsOf left @ [ relation ]

    /// A FROM item whose rows are each row's of the items to its left, by its name: UNNEST, and a series over a column.
    let private (|PerRow|_|) (ref: SqlTableRef) : string option =
        let rec readsColumn (e: SqlExpr) = e.Kind.IsColumn || SqlCalls.children e |> List.exists readsColumn
        match ref with
        | SqlTableRef.Unnest _ -> Some "UNNEST"
        | SqlTableRef.Call(call, _, _, _) -> Some (call.Name |> List.map _.Text |> String.concat ".")
        | SqlTableRef.Series(series, _, _) when series.Arguments |> List.exists readsColumn -> Some series.Name
        | _ -> None

    /// Whether a FROM item is, or joins, a LATERAL query.
    let rec private holdsLateral (ref: SqlTableRef) : bool =
        Depth.check ()
        match ref with
        | SqlTableRef.Lateral _
        | PerRow _ -> true
        | SqlTableRef.Join(left, right, _, _, _) -> holdsLateral left || holdsLateral right
        | SqlTableRef.Table _
        | SqlTableRef.Files _
        | SqlTableRef.Series _
        | SqlTableRef.Unnest _
        | SqlTableRef.Call _
        // (A LATERAL query within its table is that table's own.)
        | SqlTableRef.Unpivot _
        | SqlTableRef.Pivot _
        | SqlTableRef.Derived _ -> false

    /// The columns a conjunct reads of this row, the outer columns of its subqueries included.
    let private reads (conjunct: ScalarExpr) =
        ScalarExprOps.subqueries conjunct
        |> List.fold (fun acc (scope, plan, _) -> Set.union acc (LogicalPlanOps.outerColumns scope plan)) (ScalarExprOps.collectColumns conjunct)

    /// Whether a conjunct can filter rows holding these columns before they are joined: it reads some of them and
    /// nothing else, no column of the query around, nor a subquery of it that does (a correlation stays on top, where the Decorrelation pass pulls
    /// it up from; it does not pull through joins), and it cannot fail (one that may, a conversion, is evaluated only
    /// on the rows the joins keep: SEMANTICS.md, Rows a raising expression sees).
    let private within (relations: SqlRelation list) (conjunct: ScalarExpr) =
        let r = reads conjunct
        not r.IsEmpty && Set.forall (holds relations) r && not (LogicalPlanOps.expressionReadsEnclosingRow conjunct) && not (ScalarExprOps.raises conjunct)

    /// The plan with copies of a common table expression's plan for the references whose filters select branches of
    /// a UNION ALL in it.
    ///
    /// Every reference of a common table expression holds its shared plan, which the optimizer filters by what its
    /// references read (`SharedConsumerFilters`): TPC-DS Q64 reads its cross_sales once per year, one computation over
    /// both years. A filter that tests a column the plan gives as a literal (a branch of a union marked by
    /// `'s' AS sale_type`) selects branches, which it cannot drop behind a shared plan's barrier: then each filtered
    /// reference takes its own copy, where constant folding drops the branches it does not read, and the references
    /// without filters share the plan. Q4 and Q11 read a union of channels' yearly totals once per channel and year:
    /// sharing even the branches (two references per channel, each a year) saves no work, and the engine computes
    /// shared plans one after another, where copies run side by side (Q4: 590 ms in copies, 1090 shared by branch).
    let private unshareSelectingBranches (plan: LogicalPlan) : LogicalPlan =
        let selectsBranches = HashSet<int>()
        let visited = HashSet<int>()
        /// The output columns a plan gives as a literal in some row source: through projections, filters and unions.
        let rec literalColumns (p: LogicalPlan) : Set<string> =
            Depth.check ()
            match p with
            | LogicalPlan.Project(input, columns) ->
                let below = literalColumns input
                columns
                |> List.choose (fun (name, expr) ->
                    match expr with
                    | ScalarExpr.Literal _ -> Some name
                    | ScalarExpr.Column source when below.Contains source -> Some name
                    | _ -> None)
                |> Set.ofList
            | LogicalPlan.Filter(input, _) -> literalColumns input
            | LogicalPlan.Union(left, right, true) -> Set.union (literalColumns left) (literalColumns right)
            | _ -> Set.empty
        let rec visit (p: LogicalPlan) =
            match p with
            | LogicalPlan.Filter(LogicalPlan.Project(LogicalPlan.Shared(id, body), renames), predicate) ->
                let literals = literalColumns body
                let read = ScalarExprOps.collectColumns predicate
                let selects =
                    renames
                    |> List.exists (fun (name, expr) ->
                        match expr with
                        | ScalarExpr.Column source -> literals.Contains source && read.Contains name
                        | _ -> false)
                if selects && LogicalPlanOps.sizeWrittenOut body <= LogicalPlanOps.MostWrittenOut then selectsBranches.Add id |> ignore
                share id body
            | LogicalPlan.Shared(id, body) -> share id body
            | other -> LogicalPlanOps.getInputs other |> List.iter visit
        and share id body = if visited.Add id then visit body
        visit plan
        let rewrite (rewrite: LogicalPlan -> LogicalPlan) (p: LogicalPlan) =
            match p with
            | LogicalPlan.Filter(LogicalPlan.Project(LogicalPlan.Shared(id, body), renames), predicate) when selectsBranches.Contains id ->
                LogicalPlan.Filter(LogicalPlan.Project(rewrite body, renames), predicate)
            | other -> LogicalPlanOps.mapInputs rewrite other
        if selectsBranches.Count = 0 then plan else LogicalPlanOps.sharedOnce rewrite plan

    /// The plan with a shared plan that only one reference holds made plain: a shared plan is computed once and kept,
    /// which keeps the engine from optimizing across it.
    let private unshareSingle (plan: LogicalPlan) : LogicalPlan =
        let counts = Dictionary<int, int>()
        let rec count (p: LogicalPlan) =
            match p with
            | LogicalPlan.Shared(id, input) ->
                let seen = match counts.TryGetValue id with | true, n -> n | _ -> 0
                counts.[id] <- seen + 1
                if seen = 0 then count input
            | other -> LogicalPlanOps.getInputs other |> List.iter count
        count plan
        let unwrap (unwrap: LogicalPlan -> LogicalPlan) (p: LogicalPlan) =
            match p with
            | LogicalPlan.Shared(id, input) when counts.[id] = 1 -> unwrap input
            | other -> LogicalPlanOps.mapInputs unwrap other
        LogicalPlanOps.sharedOnce unwrap plan

    // ----------------------------------------------------------------------------------------------------------
    // Queries
    // ----------------------------------------------------------------------------------------------------------

    /// Records a query block's FROM, bound to `bound`, when it is a join of tables another block may join alike (see
    /// `shareJoinCores`): every item a table (no derived table, common table expression or outer join), every condition of
    /// the row alone, the tables connected by equalities between their columns. The key is the tables in order and those
    /// equalities, each column named by its table's position and its own (a table read twice is told apart by position).
    let private recordJoinCore (t: SqlTranslation) (from: FromNode) (conjuncts: ScalarExpr list) (bound: LogicalPlan) =
        let rec flat (node: FromNode) =
            Depth.check ()
            match node with
            | FromNode.Leaf(plan, rs) -> Some([ plan, rs ], [])
            | FromNode.Group(items, conditions) ->
                let parts = items |> List.map flat
                if parts |> List.forall Option.isSome then
                    let parts = parts |> List.choose id
                    Some(parts |> List.collect fst, (parts |> List.collect snd) @ conditions)
                else
                    None
            | FromNode.Outer _
            | FromNode.Lateral _
            | FromNode.Unnest _ -> None
        // A table as `bindTable` reads it: every column of a scan under its own name.
        let slotOf (plan: LogicalPlan) =
            match plan with
            | LogicalPlan.Project(LogicalPlan.Scan(LogicalPlanSource.Slot slot, schema), columns) when
                columns.Length = schema.Fields.Length
                && List.forall2 (fun (_, e) (f: LogicalField) -> e = ScalarExpr.Column f.Name) columns schema.Fields
                ->
                Some slot
            | _ -> None
        match flat from with
        | Some(tables, conditions) when tables.Length >= 2 ->
            let slots = tables |> List.map (fst >> slotOf)
            let all = conditions @ conjuncts
            if slots |> List.forall Option.isSome && List.forall rowLocal all then
                let position = Dictionary<string, int * int>()
                tables
                |> List.iteri (fun i (_, rs) -> rs |> List.collect (fun r -> r.Columns) |> List.iteri (fun j c -> position.[c.Internal] <- (i, j)))
                let edge (c: ScalarExpr) =
                    match c with
                    | ScalarExpr.Binary(BinaryOp.Eq, ScalarExpr.Column a, ScalarExpr.Column b) ->
                        match position.TryGetValue a, position.TryGetValue b with
                        | (true, (i, j)), (true, (k, l)) when i <> k -> Some(min (i, j) (k, l), max (i, j) (k, l))
                        | _ -> None
                    | _ -> None
                let edges = all |> List.map (fun c -> c, edge c)
                // The equalities alone connect the tables: the shared join has no cross join.
                let reached = HashSet<int>([ 0 ])
                let mutable grown = true
                while grown do
                    grown <- false
                    for _, e in edges do
                        match e with
                        | Some((i, _), (k, _)) when reached.Contains i <> reached.Contains k ->
                            reached.Add i |> ignore
                            reached.Add k |> ignore
                            grown <- true
                        | _ -> ()
                if reached.Count = tables.Length then
                    let key =
                        String.Join(",", slots |> List.map (fun s -> string s.Value))
                        + "|"
                        + String.Join(",", edges |> List.choose snd |> List.map (fun ((i, j), (k, l)) -> $"{i}.{j}={k}.{l}") |> List.sort)
                    let core =
                        { Bound = bound
                          Tables = tables
                          Keys = edges |> List.filter (snd >> Option.isSome) |> List.map fst
                          Filters = edges |> List.filter (snd >> Option.isNone) |> List.map fst }
                    match t.JoinCores.TryGetValue key with
                    | true, uses -> uses.Add core
                    | _ -> t.JoinCores.[key] <- ResizeArray [ core ]
        | _ -> ()

    /// `env` with a common table expression in reach, which hides others of its name.
    let private withTable (name: SqlIdentifier) (bound: SqlBound) (id: int) (env: SqlEnvironment) : SqlEnvironment =
        { env with
            Ctes = (name, bound, id) :: env.Ctes
            Barred = env.Barred |> List.filter (fun (barred, _, _) -> not (SqlNames.matches barred name.Text || SqlNames.matches name barred.Text)) }

    /// Whether the text of `span` has the word `name` in it: without it nothing there reads a table of that name.
    let private mentions (t: SqlTranslation) (span: SqlSpan) (name: string) =
        t.Text.AsSpan(span.Start, span.Length).IndexOf(name.Replace("\"", "\"\"").AsSpan(), StringComparison.OrdinalIgnoreCase) >= 0

    /// The rows of all of `plans`, one after another: a tree as shallow as they allow.
    let rec private unionOf (plans: LogicalPlan list) : LogicalPlan =
        match plans with
        | [ plan ] -> plan
        | _ ->
            let left, right = List.splitAt (plans.Length / 2) plans
            LogicalPlan.Union(unionOf left, unionOf right, true)

    /// From so many parts on a chain of UNIONs is put together as unionOf does.
    [<Literal>]
    let private ManyParts = 8

    /// The parts between the UNIONs (with ALL or without) that `body` ends in, before those `behind`; the first may be another set operation.
    let rec private unionParts (all: bool) (body: SqlQueryBody) (behind: SqlQueryBody list) : SqlQueryBody list =
        match body with
        | SqlQueryBody.SetOperation(SqlSetOp.Union, every, left, right, _) when every = all -> unionParts all left (right :: behind)
        | first -> first :: behind

    let private spanOf (body: SqlQueryBody) =
        match body with
        | SqlQueryBody.Select select -> select.Span
        | SqlQueryBody.Nested q -> q.Span
        | SqlQueryBody.Values(_, span)
        | SqlQueryBody.SetOperation(_, _, _, _, span) -> span

    let rec bindQuery (t: SqlTranslation) (env: SqlEnvironment) (q: SqlQuery) : SqlBound =
        let env =
            q.With
            |> List.fold
                (fun (env: SqlEnvironment, behind: SqlCommonTable list) cte ->
                    let behind = behind.Tail
                    if env.Ctes |> List.exists (fun (name, _, _) -> SqlNames.matches cte.Name name.Text && SqlNames.matches name cte.Name.Text) then
                        fail t cte.Name.Span $"The common table expression {cte.Name.Text} is defined twice" None
                    let bound =
                        if not q.Recursive then bindQuery t { env with Defining = Some cte.Name } cte.Query
                        else
                            bindRecursive t (if behind.IsEmpty then env else { env with Later = (cte.Name, behind) :: env.Later }) cte
                    let bound =
                        if cte.Columns.IsEmpty then bound
                        elif cte.Columns.Length <> bound.Columns.Length then
                            fail t cte.Span $"{cte.Name.Text} names {cte.Columns.Length} columns, but its query gives {bound.Columns.Length}" None
                        else { bound with Columns = List.map2 (fun (c: SqlIdentifier) (o: SqlOutput) -> { o with Name = c.Text }) cte.Columns bound.Columns }
                    // Its subqueries become joins here, once, so that every reference holds the same plan.
                    let bound =
                        if not (t.HoldsSubqueries bound.Plan) then bound
                        else
                            let options: Passes.Decorrelation.Options = { Fresh = t.Fresh; SupportsAssertions = t.SupportsAssertions; CanonicalSlot = Passes.Decorrelation.slotsAlike (fun () -> t.Sources) }
                            match Passes.Decorrelation.tryPlan options bound.Plan with
                            | Ok plan -> { bound with Plan = plan }
                            | Error _ -> bound
                    withTable cte.Name bound (t.NextShared()) env, behind)
                (env, q.With)
            |> fst
        let bound =
            match q.Body with
            | SqlQueryBody.Select select -> bindSelect t env select q.OrderBy
            | body -> sortByOutputs t env (bindBody t env body) q.OrderBy
        limit t q bound

    /// A query of WITH RECURSIVE that may read itself: where it does, its rows are a RecursiveTable's. (sql: `seed UNION [ALL] step [UNION [ALL] step ...]`)
    and private bindRecursive (t: SqlTranslation) (env: SqlEnvironment) (cte: SqlCommonTable) : SqlBound =
        let name = cte.Name
        let q = cte.Query
        if not (mentions t q.Span name.Text) then bindQuery t env q
        else
        let barred why hint (env: SqlEnvironment) = { env with Barred = (name, why, hint) :: env.Barred }
        let shape = $"Write WITH RECURSIVE {name.Text} AS (SELECT ... UNION ALL SELECT ... FROM {name.Text} ...): the rows to start from, then what is made of the rows found last."
        match q.Body with
        | SqlQueryBody.SetOperation(SqlSetOp.Union, all, _, _, _) when q.With.IsEmpty ->
            // The parts between UNIONs of the one kind, the first perhaps other set operations.
            let parts = unionParts all q.Body []
            let mark = t.NextScope()
            // A part's rows as a plan no subquery is left in, which reads no row of a query around.
            let finished (body: SqlQueryBody) (bound: SqlBound) =
                if LogicalPlanOps.readsOuter (fun scope -> scope <= mark) bound.Plan then
                    fail t (spanOf body) $"The recursive query {name.Text} reads a column of the query around it, which is not supported" (Some "Carry that column along as one of its own, and join by it.")
                bound
            let widthOf (first: SqlBound) (body: SqlQueryBody) (bound: SqlBound) =
                if bound.Columns.Length <> first.Columns.Length then
                    fail t (spanOf body) $"This part of {name.Text} gives {bound.Columns.Length} columns, the first {first.Columns.Length}" None
            let first =
                let env =
                    match parts.Head with
                    | SqlQueryBody.SetOperation(SqlSetOp.Union, _, _, _, _) ->
                        let other = if all then "UNION" else "UNION ALL"
                        barred $"The recursive query {name.Text} has both UNION and UNION ALL" $"""Which rows go on is said once: write {(if all then "UNION ALL" else "UNION")} in place of {other}, or put the parts in parentheses.""" env
                    | _ -> barred $"The first part of the recursive query {name.Text} reads itself" shape env
                finished parts.Head (bindBody t env parts.Head)
            if not cte.Columns.IsEmpty && cte.Columns.Length <> first.Columns.Length then
                fail t cte.Span $"{name.Text} names {cte.Columns.Length} columns, but its query gives {first.Columns.Length}" None
            let names = if cte.Columns.IsEmpty then first.Columns |> List.map _.Name else cte.Columns |> List.map _.Text
            // The columns as the tables of the rounds have them, each name once.
            let fields =
                let given = HashSet<string>()
                names |> List.mapi (fun i n -> if given.Add n then n else $"{n}#{i}")
            let schemaOf (types: LogicalType list) =
                { Fields = List.map2 (fun n t -> { Name = n; DataType = LogicalTypes.tryArrow t |> Option.map LogicalType.Arrow |> Option.defaultValue t; Nullable = true }) fields types }
            let rowsOf (types: LogicalType list) (source: ILogicalTableSource) : SqlBound =
                let columns = List.map2 (fun n ty -> { Name = n; Internal = t.Fresh n; Type = ty }) names types
                let scan = LogicalPlan.Scan(LogicalPlanSource.Slot(t.Slot source), source.Schema)
                { Plan = LogicalPlan.Project(scan, List.map2 (fun (c: SqlOutput) field -> c.Internal, col field) columns fields); Columns = columns }
            let reads (round: ILogicalTableSource) (bound: SqlBound) =
                let slot = t.Slot round
                let mutable found = false
                bound.Plan
                |> LogicalPlanOps.rewriteNested (fun node ->
                    (match node with
                     | LogicalPlan.Scan(LogicalPlanSource.Slot read, _) when read = slot -> found <- true
                     | _ -> ())
                    None)
                |> ignore
                found
            /// The types of the rows, those of a part taken in: what they meet in, or with `keeps` the type there is where the part's has but more digits
            /// before the point (a sum has one more each round: a number beyond the type fails there).
            let meeting (keeps: bool) (types: LogicalType list) (body: SqlQueryBody) (bound: SqlBound) =
                List.map3
                    (fun field ty (c: SqlOutput) ->
                        match SqlTypes.common ty c.Type with
                        | None -> fail t (spanOf body) $"Column {field} of {name.Text} is {SqlTypes.display ty} in one part and {SqlTypes.display c.Type} in this one" (SqlTypes.nestedAdvice ty c.Type)
                        | Some met when not keeps || met.Display = ty.Display -> met
                        | Some met ->
                            match SqlTypes.classify ty, SqlTypes.asDecimal ty, SqlTypes.asDecimal c.Type with
                            | SqlTypeClass.Decimal _, Some(_, scale), Some(_, given) when given <= scale -> ty
                            | _, Some(_, scale), Some(digits, given) when given > scale ->
                                let wide = SqlTypes.display (SqlTypes.decimal (SqlTypes.fitDecimal (digits + 6) given))
                                fail t (spanOf body) $"Column {field} of {name.Text} is {SqlTypes.display ty} in the rows it starts from, and this part gives {SqlTypes.display c.Type}, which has more places"
                                    (Some $"Say the type in the first part, CAST(... AS {wide}), or DOUBLE; or round here: CAST(... AS {SqlTypes.display ty}).")
                            | _ -> met)
                    names types bound.Columns
            let roundOf types = RecursionRound(name.Text, schemaOf types)
            let bindStep (round: RecursionRound) types body =
                let bound = finished body (bindBody t (withTable name (rowsOf types round) (t.NextShared()) env) body)
                widthOf first body bound
                bound
            // The parts in turn: one that does not read the rows found before is one more to start from.
            let round = roundOf (first.Columns |> List.map _.Type)
            let starts, steps =
                parts.Tail
                |> List.map (fun body -> body, bindStep round (first.Columns |> List.map _.Type) body)
                |> List.partition (fun (_, bound) -> not (reads round bound))
            let starting = (parts.Head, first) :: starts
            let types = starts |> List.fold (fun types (body, bound) -> meeting false types body bound) (first.Columns |> List.map _.Type)
            /// Until the parts give the types they read, whichever are the wider.
            let rec settled (round: RecursionRound) (read: LogicalType list) (types: LogicalType list) (steps: (SqlQueryBody * SqlBound) list) =
                let met = steps |> List.fold (fun types (body, bound) -> meeting true types body bound) types
                // (A column that is NULL in every part is one of integers, as DuckDB has it.)
                let met = met |> List.map (fun ty -> if SqlTypes.isNull ty then LogicalTypes.Int32 else ty)
                if List.forall2 (fun (a: LogicalType) (b: LogicalType) -> a.Display = b.Display) met read then round, met, steps
                elif not (t.BindsAgain()) then
                    fail t cte.Span $"The types of the columns of {name.Text} are not found: each part gives wider ones than it reads" (Some "Say them in the first part: CAST(... AS type).")
                else
                    let round = roundOf met
                    settled round met met (steps |> List.map (fun (body, _) -> body, bindStep round met body))
            /// The rows of several parts under the names and in the types of the rounds.
            let together (types: LogicalType list) (parts: (SqlQueryBody * SqlBound) list) =
                parts
                |> List.map (fun (_, bound) ->
                    let cast (ty: LogicalType) (c: SqlOutput) =
                        if ty.Display = c.Type.Display then col c.Internal
                        else
                            match SqlTypes.common ty c.Type with
                            | Some met when met.Display = ty.Display -> SqlConversions.widen t.Zone c.Type ty (col c.Internal)
                            | _ -> ScalarExprOps.checkedRescale ty ScalarExprOps.unguarded (ScalarExpr.Cast(col c.Internal, SqlTypes.decimal (SqlTypes.asDecimal c.Type).Value, true))
                    LogicalPlan.Project(bound.Plan, List.map3 (fun field ty c -> field, cast ty c) fields types bound.Columns))
                |> unionOf
            if steps.IsEmpty then
                // Nothing reads itself: a query like any other.
                let columns = List.map2 (fun n ty -> { Name = n; Internal = t.Fresh n; Type = ty }) names types
                let rows = together types starting
                let rows = if all then rows else LogicalPlan.Distinct(rows, None, DistinctKeep.Any, false)
                sortByOutputs t env { Plan = LogicalPlan.Project(rows, List.map2 (fun (c: SqlOutput) field -> c.Internal, col field) columns fields); Columns = columns } q.OrderBy
                |> limit t q
            else
                match q.OrderBy, q.Limit |> Option.orElse q.Offset with
                | item :: _, _ -> fail t item.Span $"ORDER BY of the recursive query {name.Text} itself is not supported: its rows are found in rounds" (Some $"Order the rows where they are read: SELECT ... FROM {name.Text} ORDER BY ...")
                | [], Some e -> fail t e.Span $"LIMIT of the recursive query {name.Text} itself is not supported" (Some $"Write it where the rows are read, which ends the recursion too: SELECT ... FROM {name.Text} LIMIT ...")
                | [], None -> ()
                let round, types, steps = settled round (first.Columns |> List.map _.Type) types steps
                let part (parts: (SqlQueryBody * SqlBound) list) =
                    let options: Passes.Decorrelation.Options = { Fresh = t.Fresh; SupportsAssertions = t.SupportsAssertions; CanonicalSlot = Passes.Decorrelation.slotsAlike (fun () -> t.Sources) }
                    match Passes.Decorrelation.tryPlan options (unshareSelectingBranches (together types parts)) with
                    | Error reason -> fail t cte.Span $"This subquery is not supported: {reason}" None
                    | Ok plan ->
                        let plan, sources = PlannedTables.own true (unshareSingle plan) t.Sources
                        // A round is there while its own recursion runs.
                        if sources |> Array.exists (function SourceBinding.Table(:? RecursionRound as other) -> not (obj.ReferenceEquals(other, round)) | _ -> false) then
                            fail t cte.Span $"The recursive query {name.Text} reads the rows of the one around it, which is not supported" (Some "Make one recursion of the two, a column telling their rows apart.")
                        let plan = unshareSingle plan
                        // (Not `lazy`, which keeps what it failed with: a plan too deep for one stack is optimized again on a larger one, Depth.guarded.)
                        Lazy<RecursionPart>((fun () ->
                            use _schemas = PlanSchemaCache.Enter()
                            let struct (plan, inOrder) = t.Optimize(sources, plan)
                            { Plan = plan; Sources = sources; InOrder = inOrder }), Threading.LazyThreadSafetyMode.PublicationOnly)
                rowsOf types (RecursiveTable(name.Text, schemaOf types, part starting, part steps, round, not all))
        | _ -> bindQuery t (barred $"The recursive query {name.Text} has no part to start from" shape env) q

    /// The rows of a sorted plan behind the first `skip`, `n` of them, and those behind these that the order does not tell from the last: as many have
    /// that rank or a lower one.
    and private withTies (t: SqlTranslation) (n: int64) (skip: int64) (plan: LogicalPlan) : LogicalPlan =
        let ranked (rows: LogicalPlan) (orders: SortOrder list) =
            let int64Literal (v: int64) = ScalarExpr.Literal(LiteralValue.Int64 v)
            let place (method: RankMethod) =
                let rank = ScalarExpr.Function(ScalarFunction.Rank(method, None), [], LogicalType.Unknown)
                ScalarExpr.Cast(ScalarExpr.Window(rank, [], orders, WindowFrame.Partition), LogicalTypes.Int64, false)
            let rank, number = t.Fresh "rank", t.Fresh "number"
            let last = ScalarExpr.Binary(BinaryOp.LtEq, col rank, int64Literal (if n > Int64.MaxValue - skip then Int64.MaxValue else skip + n))
            let places, kept =
                if skip = 0L then [ rank, place RankMethod.Min ], last
                else
                    [ rank, place RankMethod.Min; number, place RankMethod.Ordinal ],
                    ScalarExpr.Binary(BinaryOp.And, last, ScalarExpr.Binary(BinaryOp.Gt, col number, int64Literal skip))
            LogicalPlan.Sort(LogicalPlan.Filter(LogicalPlan.WithColumns(rows, places), kept), orders)
        // (The columns of the places are left behind where the query's own are chosen.)
        let rec tied (plan: LogicalPlan) =
            match plan with
            | LogicalPlan.Project(input, columns) -> LogicalPlan.Project(tied input, columns)
            | LogicalPlan.Sort(input, orders) -> ranked input orders
            | LogicalPlan.Distinct(LogicalPlan.Sort(_, orders), _, _, _) -> ranked plan orders
            | _ -> invalidOp "WITH TIES over rows without an order"
        if n = 0L then LogicalPlan.Limit(plan, 0L, 0u) else tied plan

    and private limit (t: SqlTranslation) (q: SqlQuery) (bound: SqlBound) : SqlBound =
        let count (e: SqlExpr) what =
            match integerLiteral e with
            | Some v when v >= 0L -> v
            | _ ->
                match e.Kind with
                | SqlExprKind.Literal(SqlLiteral.Parameter(_, LiteralValue.Int32 n)) when n >= 0 -> int64 n
                | SqlExprKind.Literal(SqlLiteral.Parameter(_, LiteralValue.Int64 n)) when n >= 0L -> n
                | _ -> fail t e.Span $"{what} must be a whole number, none below 0, written as a literal or given as a parameter" None
        match q.Limit, q.Offset with
        | None, None -> bound
        | Some limit, offset when q.Ties ->
            let n = count limit "FETCH FIRST"
            let skip = offset |> Option.map (fun o -> count o "OFFSET") |> Option.defaultValue 0L
            { bound with Plan = withTies t n skip bound.Plan }
        | limit, offset ->
            let n = limit |> Option.map (fun l -> count l "LIMIT") |> Option.defaultValue (int64 UInt32.MaxValue)
            let skip = offset |> Option.map (fun o -> count o "OFFSET") |> Option.defaultValue 0L
            { bound with Plan = LogicalPlan.Limit(bound.Plan, skip, uint32 (min n (int64 UInt32.MaxValue))) }

    /// The two sides of UNION BY NAME, each with the columns of both: the left's, and behind them those the right alone has.
    and private byName (t: SqlTranslation) (left: SqlQueryBody) (l: SqlBound) (right: SqlQueryBody) (r: SqlBound) : SqlBound * SqlBound =
        let named (body: SqlQueryBody) (bound: SqlBound) =
            let columns = Dictionary<string, SqlOutput>(StringComparer.OrdinalIgnoreCase)
            for c in bound.Columns do
                if not (columns.TryAdd(c.Name, c)) then
                    fail t (spanOf body) $"UNION BY NAME finds two columns named {c.Name} on one side" (Some "Give one of them another name with AS.")
            columns
        let ofLeft = named left l
        let ofRight = named right r
        let own = r.Columns |> List.filter (fun c -> not (ofLeft.ContainsKey c.Name))
        let whole (bound: SqlBound) (columnsOf: Dictionary<string, SqlOutput>) =
            let columns =
                l.Columns @ own
                |> List.map (fun c ->
                    match columnsOf.TryGetValue c.Name with
                    | true, there -> { there with Name = c.Name }, col there.Internal
                    | _ -> { Name = c.Name; Internal = t.Fresh c.Name; Type = LogicalTypes.Null }, ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Null))
            { Plan = LogicalPlan.Project(bound.Plan, columns |> List.map (fun (c, e) -> c.Internal, e)); Columns = List.map fst columns }
        whole l ofLeft, whole r ofRight

    and private bindBody (t: SqlTranslation) (env: SqlEnvironment) (body: SqlQueryBody) : SqlBound =
        Depth.check ()
        match body with
        | SqlQueryBody.Select select -> bindSelect t env select []
        | SqlQueryBody.Nested q -> bindQuery t env q
        | SqlQueryBody.Values(rows, span) -> bindValues t env rows span
        | SqlQueryBody.SetOperation(SqlSetOp.Union, all, _, _, _) when (unionParts all body []).Length > ManyParts ->
            // (Many parts are put together side by side, not one on another: a tree as deep as they are many would be dear to every pass, and too deep for the stack.)
            let parts = unionParts all body [] |> List.map (fun part -> part, bindBody t env part)
            let first = (snd parts.Head).Columns
            let outputs =
                parts.Tail
                |> List.fold
                    (fun (outputs: SqlOutput list) (part, bound: SqlBound) ->
                        if bound.Columns.Length <> first.Length then
                            fail t (spanOf part) $"The two sides of UNION give {first.Length} and {bound.Columns.Length} columns" None
                        List.map2
                            (fun (a: SqlOutput) (b: SqlOutput) ->
                                match SqlTypes.common a.Type b.Type with
                                | Some common -> { a with Type = common }
                                | None -> fail t (spanOf part) $"Column {a.Name} is {SqlTypes.display a.Type} on one side and {SqlTypes.display b.Type} on the other" (SqlTypes.nestedAdvice a.Type b.Type))
                            outputs
                            bound.Columns)
                    (first |> List.map (fun c -> { c with Internal = t.Fresh c.Name }))
            let rows =
                parts
                |> List.map (fun (_, bound) ->
                    LogicalPlan.Project(
                        bound.Plan,
                        List.map2 (fun (o: SqlOutput) (c: SqlOutput) -> o.Internal, (if o.Type.Display = c.Type.Display then col c.Internal else SqlConversions.widen t.Zone c.Type o.Type (col c.Internal))) outputs bound.Columns
                    ))
                |> unionOf
            { Plan = (match rows with LogicalPlan.Union(a, b, _) -> LogicalPlan.Union(a, b, all) | one -> one); Columns = outputs }
        | SqlQueryBody.SetOperation(op, all, left, right, span) ->
            let l, r = bindBody t env left, bindBody t env right
            let op, l, r = if op = SqlSetOp.UnionByName then (let l, r = byName t left l right r in SqlSetOp.Union, l, r) else op, l, r
            if l.Columns.Length <> r.Columns.Length then
                fail t span $"The two sides of {SqlFormat.setOperation op} give {l.Columns.Length} and {r.Columns.Length} columns" None
            // Matched by position: both sides take the left's names, in the type each pair meets in.
            let outputs =
                List.map2
                    (fun (a: SqlOutput) (b: SqlOutput) ->
                        match SqlTypes.common a.Type b.Type with
                        | Some common -> { Name = a.Name; Internal = t.Fresh a.Name; Type = common }
                        | None -> fail t span $"Column {a.Name} is {SqlTypes.display a.Type} on one side and {SqlTypes.display b.Type} on the other" (SqlTypes.nestedAdvice a.Type b.Type))
                    l.Columns
                    r.Columns
            let side (b: SqlBound) =
                LogicalPlan.Project(
                    b.Plan,
                    List.map2
                        (fun (o: SqlOutput) (c: SqlOutput) ->
                            o.Internal, (if o.Type.Display = c.Type.Display then col c.Internal else SqlConversions.widen t.Zone c.Type o.Type (col c.Internal)))
                        outputs
                        b.Columns)
            let lp, rp = side l, side r
            let plan =
                match op, all with
                | SqlSetOp.Union, true -> LogicalPlan.Union(lp, rp, true)
                | SqlSetOp.Union, false ->
                    // Rows made distinct once, at the end: `a UNION b UNION c` tells the rows of a and b apart with those of c.
                    let repeated (b: SqlBound) =
                        match b.Plan with
                        | LogicalPlan.Union(x, y, false) -> side { b with Plan = LogicalPlan.Union(x, y, true) }
                        | _ -> side b
                    LogicalPlan.Union(repeated l, repeated r, false)
                | (SqlSetOp.Intersect | SqlSetOp.Except | SqlSetOp.UnionByName), false ->
                    // Distinct rows of the left with (without) an equal row on the right; NULL equals NULL here. The
                    // join only filters the left's rows, so they are made distinct before it, and the right only
                    // answers whether a row exists: each side is a Distinct over its own plan, which eager aggregation
                    // computes on the fact table's keys (TPC-DS Q14's cross_items intersects three channels' items).
                    // A side that is itself a set operation's result is distinct already.
                    let distinct (b: SqlBound) (plan: LogicalPlan) =
                        match b.Plan with
                        | LogicalPlan.Join(_, _, _, _, (JoinKind.Semi | JoinKind.Anti), _, _, true, _)
                        | LogicalPlan.Union(_, _, false)
                        | LogicalPlan.Distinct(_, None, _, _) -> plan
                        | _ -> LogicalPlan.Distinct(plan, None, DistinctKeep.Any, false)
                    let keys = outputs |> List.map (fun o -> col o.Internal, col o.Internal)
                    let kind = if op = SqlSetOp.Intersect then JoinKind.Semi else JoinKind.Anti
                    LogicalPlan.Join(distinct l lp, distinct r rp, keys |> List.map fst, keys |> List.map snd, kind, None, JoinKeyCoalescing.Default, true, true)
                | _ ->
                    // Each row as often as in the side that has it less often (INTERSECT), or as is left of the left's when the right's
                    // are taken away (EXCEPT): the rows alike are numbered on each side, and compared with their numbers.
                    let number = t.Fresh "number"
                    let names = outputs |> List.map (fun o -> col o.Internal)
                    let place = ScalarExpr.Window(ScalarExpr.Function(ScalarFunction.Rank(RankMethod.Ordinal, None), [], LogicalType.Unknown), names, [], WindowFrame.Partition)
                    let numbered (plan: LogicalPlan) = LogicalPlan.WithColumns(plan, [ number, place ])
                    let keys = names @ [ col number ]
                    let kind = if op = SqlSetOp.Intersect then JoinKind.Semi else JoinKind.Anti
                    let kept = LogicalPlan.Join(numbered lp, numbered rp, keys, keys, kind, None, JoinKeyCoalescing.Default, true, true)
                    LogicalPlan.Project(kept, outputs |> List.map (fun o -> o.Internal, col o.Internal))
            { Plan = plan; Columns = outputs }

    /// `VALUES` rows: each row one projection of one row, all of them a UNION ALL, every column in the type its values
    /// meet in; columns named col0, col1, ... (as DuckDB names them).
    and private bindValues (t: SqlTranslation) (env: SqlEnvironment) (rows: SqlExpr list list) (span: SqlSpan) : SqlBound =
        let width = rows.Head.Length
        match rows |> List.tryFind (fun row -> row.Length <> width) with
        | Some row -> fail t span $"Each row of VALUES must have {width} values, not {row.Length}" None
        | None -> ()
        let binder =
            { Text = t.Text
              Scope = { Relations = []; Outer = env.Outer }
              Aggregates = SqlAggregates.Refused "in VALUES"
              WindowsRefused = Some "in VALUES"
              Unnests = SqlUnnests.Refused "in VALUES"
              Subquery = subquery t env
              NextScope = t.NextScope
              WindowRefusal = t.WindowRefusal
              Known = Map.empty
              Zone = t.Zone
              Catalog = t.Catalog
              Once = None }
        let bound = rows |> List.map (List.map (SqlExpressions.bind binder))
        let types =
            bound
            |> List.transpose
            |> List.mapi (fun i values ->
                values
                |> List.map (fun v -> v.Type)
                |> List.reduce (fun a b ->
                    match SqlTypes.common a b with
                    | Some c -> c
                    | None -> fail t span $"Column {i + 1} of VALUES holds values of types {SqlTypes.display a} and {SqlTypes.display b}" (SqlTypes.nestedAdvice a b)))
        let columns = types |> List.mapi (fun i ty -> { Name = $"col{i}"; Internal = t.Fresh $"col{i}"; Type = ty })
        let rowPlan (row: SqlValue list) =
            LogicalPlan.Project(
                oneRow,
                List.map2 (fun (c: SqlOutput) (v: SqlValue) -> c.Internal, (if v.Type.Display = c.Type.Display then v.Expr else SqlConversions.widen t.Zone v.Type c.Type v.Expr)) columns row)
        let plan = bound |> List.map rowPlan |> unionOf
        { Plan = plan; Columns = columns }

    /// ORDER BY over a query's outputs only (after a set operation).
    and private sortByOutputs (t: SqlTranslation) (env: SqlEnvironment) (bound: SqlBound) (orderBy: SqlOrderItem list) : SqlBound =
        if orderBy.IsEmpty then bound
        else
            let relation = { Name = None; Columns = bound.Columns |> List.map (fun o -> { Name = o.Name; Internal = o.Internal; Type = o.Type; Field = None; Unqualified = true }); Within = []; IsItem = false }
            let binder =
                { Text = t.Text
                  Scope = { Relations = [ relation ]; Outer = env.Outer }
                  Aggregates = SqlAggregates.Refused "in ORDER BY"
                  WindowsRefused = Some "in the ORDER BY of a set operation"
                  Unnests = SqlUnnests.Refused "in the ORDER BY of a set operation"
                  Subquery = subquery t env
                  NextScope = t.NextScope
                  WindowRefusal = t.WindowRefusal
                  Known = Map.empty
                  Zone = t.Zone
                  Catalog = t.Catalog
                  Once = None }
            let orders =
                orderedByAll bound.Columns.Length orderBy
                |> List.map (fun item ->
                    match integerLiteral item.Expr with
                    | Some n ->
                        if n < 1L || n > int64 bound.Columns.Length then fail t item.Expr.Span $"ORDER BY {n} is not a column position (1 to {bound.Columns.Length})" None
                        sortOrder item (col bound.Columns.[int n - 1].Internal)
                    | None -> sortOrder item (SqlExpressions.bind binder item.Expr).Expr)
            { bound with Plan = LogicalPlan.Sort(bound.Plan, orders) }

    and sortOrder (item: SqlOrderItem) (expr: ScalarExpr) : SortOrder =
        let descending = item.Direction = SqlSortDirection.Descending
        let nullsLast =
            match item.Nulls with
            | SqlNullOrder.First -> false
            | SqlNullOrder.Last -> true
            | SqlNullOrder.Default -> descending
        { Expr = expr; Descending = descending; NullsLast = nullsLast }

    /// Binds a subquery inside an expression: a scope number of its own, the enclosing scope as its outer scope.
    and private subquery (t: SqlTranslation) (env: SqlEnvironment) : SqlBinder -> SqlQuery -> SqlSubquery =
        fun binder q ->
            let scope = t.NextScope()
            let bound = bindQuery t { env with Outer = Some(binder.Scope, scope) } q
            { Scope = scope; Plan = bound.Plan; Columns = bound.Columns |> List.map (fun o -> o.Internal, o.Type) }

    // ----------------------------------------------------------------------------------------------------------
    // FROM
    // ----------------------------------------------------------------------------------------------------------

    /// The columns a query in FROM gives, under its alias.
    and private relationOf (t: SqlTranslation) (bound: SqlBound) (alias: SqlTableAlias option) (span: SqlSpan) : SqlRelation =
        let renames = alias |> Option.map (fun a -> a.Columns) |> Option.defaultValue []
        if renames.Length > bound.Columns.Length then fail t span $"The derived table has {bound.Columns.Length} columns; the alias names {renames.Length}" None
        let columns =
            bound.Columns
            |> List.mapi (fun i o -> { Name = (if i < renames.Length then renames.[i].Text else o.Name); Internal = o.Internal; Type = o.Type; Field = None; Unqualified = true })
        { Name = alias |> Option.map (fun a -> a.Name); Columns = columns; Within = []; IsItem = false }

    /// The columns of a table (each with its name, the IR column's and its type) by the names of an alias's list, which renames the first of them.
    and private aliased (t: SqlTranslation) (table: string) (alias: SqlTableAlias option) (span: SqlSpan) (columns: (string * string * LogicalType) list) : SqlColumn list =
        let renames = alias |> Option.map (fun a -> a.Columns) |> Option.defaultValue []
        if renames.Length > columns.Length then
            fail t span $"{table} has {columns.Length} columns; the alias names {renames.Length}" None
        columns
        |> List.mapi (fun i (n, internalName, ty) ->
            { Name = (if i < renames.Length then renames.[i].Text else n); Internal = internalName; Type = ty; Field = None; Unqualified = true })

    /// The rows of a source, under fresh names.
    and private scanOf (t: SqlTranslation) (source: ILogicalTableSource) (within: SqlIdentifier list) (name: SqlIdentifier option) (alias: SqlTableAlias option) (span: SqlSpan) : LogicalPlan * SqlRelation list =
        let fields = source.Schema.Fields
        let renamed = fields |> List.map (fun f -> f.Name, t.Fresh f.Name, f.DataType)
        let scan = LogicalPlan.Scan(LogicalPlanSource.Slot(t.Slot source), source.Schema)
        let plan = LogicalPlan.Project(scan, List.map2 (fun (_, fresh, _) (f: LogicalField) -> fresh, col f.Name) renamed fields)
        let shown = match name with Some name -> name.Text | None -> "The table of files"
        plan, [ { Name = name; Columns = aliased t shown alias span renamed; Within = within; IsItem = false } ]

    and private bindTable (t: SqlTranslation) (env: SqlEnvironment) (ref: SqlTableRef) : LogicalPlan * SqlRelation list =
        match ref with
        | SqlTableRef.Files(files, alias, span) ->
            let source =
                match t.Files.TryGetValue files.Span.Start with
                | true, source -> source
                | _ -> fail t files.Span "Files are not read by a query's text here" (Some "Add them as a table.")
            // Without an alias they go by the name of the one file, without its extensions.
            let named =
                match alias, files.Paths with
                | Some a, _ -> Some a.Name
                | None, [ path ] ->
                    let last = path.Text.TrimEnd('/', '\\').Split([| '/'; '\\' |]) |> Array.last
                    let last = if last.EndsWith(".gz", StringComparison.OrdinalIgnoreCase) || last.EndsWith(".zst", StringComparison.OrdinalIgnoreCase) then IO.Path.GetFileNameWithoutExtension last else last
                    match IO.Path.GetFileNameWithoutExtension last with
                    | "" -> None
                    | name when name.AsSpan().IndexOfAny("*?[") >= 0 -> None
                    | name -> Some { Text = name; Quoted = false; Span = path.Span }
                | _ -> None
            scanOf t source [] named alias span
        // A table of a catalog that was added: never a common table expression.
        | SqlTableRef.Table(_ :: _ :: _ as name, version, alias, span) ->
            let place = SqlNameText.span name
            let source =
                match t.Catalog with
                | :? IQualifiedTables as tables -> (try tables.Find { Name = name; Version = version } with SqlTableUnreadable(reason, hint) -> fail t place reason hint)
                | _ -> fail t place "Table names of several parts are not supported here" None
            let within, last = List.splitAt (name.Length - 1) name
            // (The table a statement changes is read under a name no text can write, and known by the one the text has.)
            let isNamed = alias.IsSome && not (last.Head.Text.StartsWith '\002')
            scanOf t source (if isNamed then [] else within) (Some(alias |> Option.map _.Name |> Option.defaultValue last.Head)) alias span
        | SqlTableRef.Table(name, _, alias, span) ->
            let part = name.Head
            let relationName = alias |> Option.map (fun a -> a.Name) |> Option.defaultValue part
            let named = aliased t relationName.Text alias span
            match env.Barred |> List.tryFind (fun (barred, _, _) -> SqlNames.matches part barred.Text) with
            | Some(_, why, hint) -> fail t part.Span why (Some hint)
            | None -> ()
            match env.Later |> List.tryPick (fun (reader, behind) -> behind |> List.tryFind (fun cte -> SqlNames.matches part cte.Name.Text) |> Option.map (fun cte -> reader, cte)) with
            | Some(reader, cte) when not (env.Ctes |> List.exists (fun (name, _, _) -> SqlNames.matches part name.Text)) ->
                fail t part.Span $"{reader.Text} reads {cte.Name.Text}, which is defined after it"
                    (Some "Define what is read first. Two queries that read each other are not supported: make one of them, a column telling its rows apart.")
            | _ -> ()
            match env.Ctes |> List.tryFind (fun (cte, _, _) -> SqlNames.matches part cte.Text) with
            | Some(_, bound, id) ->
                // A reference of its own: the CTE's plan, shared by every reference (see `unshareSelectingBranches` and
                // `unshareSingle`), under fresh names.
                let renamed = bound.Columns |> List.map (fun o -> o.Name, t.Fresh o.Name, o.Type)
                let body = if t.HoldsSubqueries bound.Plan then bound.Plan else LogicalPlan.Shared(id, bound.Plan)
                let plan = LogicalPlan.Project(body, List.map2 (fun (_, fresh, _) (o: SqlOutput) -> fresh, col o.Internal) renamed bound.Columns)
                plan, [ { Name = Some relationName; Columns = named renamed; Within = []; IsItem = false } ]
            | None ->
                match (try t.FindTables part with SqlTableUnreadable(reason, hint) -> fail t part.Span reason hint) with
                | [ (_, source) ] -> scanOf t source [] (Some relationName) alias span
                | [] when env.Defining |> Option.exists (fun name -> SqlNames.matches part name.Text) ->
                    fail t part.Span $"The common table expression {part.Text} reads itself" (Some "A query that does is written WITH RECURSIVE.")
                | [] ->
                    let hint =
                        if part.Quoted && part.Text.AsSpan().IndexOfAny('/', '\\', '.') >= 0 then Some "In double quotes it is a table's name: write a file's path in single quotes."
                        else
                        match t.Catalog with
                        | :? IQualifiedTables as tables when (tables.With part.Text).IsSome -> tables.With part.Text |> Option.map (fun known -> $"Did you mean {known}?")
                        | _ -> SqlNames.suggest part.Text t.Catalog.TableNames |> Option.map (fun n -> $"Did you mean {n}?")
                    fail t part.Span $"Unknown table {part.Text}" hint
                | many ->
                    let names = many |> List.map fst |> String.concat ", "
                    fail t part.Span $"The table name {part.Text} is ambiguous: {names}" (Some "Quote it to match one exactly.")
        | SqlTableRef.Derived(query, alias, span) ->
            // A derived table written twice (TPC-DS Q65's sa and sc) is bound once and shared, under fresh names the
            // second time; one written once is unshared again (`unshareSingle`). Not one that reads the query around
            // or holds a subquery, as common table expressions.
            let key = String.Join("|", t.NumberOf query :: (env.Ctes |> List.map (fun (_, _, id) -> id)))
            let bound =
                match t.DerivedTables.TryGetValue key with
                | true, (first, id) ->
                    let fresh = first.Columns |> List.map (fun o -> { o with Internal = t.Fresh o.Name })
                    let plan =
                        LogicalPlan.Project(
                            LogicalPlan.Shared(id, first.Plan),
                            List.map2 (fun (f: SqlOutput) (o: SqlOutput) -> f.Internal, col o.Internal) fresh first.Columns
                        )
                    { first with Plan = plan; Columns = fresh }
                | _ ->
                    let bound = bindQuery t env query
                    if t.HoldsSubqueries bound.Plan || t.ReadsOuter bound.Plan then
                        bound
                    else
                        let id = t.NextShared()
                        t.DerivedTables.[key] <- (bound, id)
                        { bound with Plan = LogicalPlan.Shared(id, bound.Plan) }
            bound.Plan, [ relationOf t bound alias span ]
        | SqlTableRef.Pivot(source, pivot, alias, span) ->
            let bound = bindPivot t env source pivot span
            bound.Plan, [ relationOf t bound alias span ]
        | SqlTableRef.Unpivot(source, unpivot, alias, span) ->
            let plan, relation = bindUnpivot t env source unpivot alias span
            plan, [ relation ]
        | SqlTableRef.Lateral _ -> failwith "[Samidare Bug] A LATERAL query bound as a table of its own."
        | SqlTableRef.Unnest _
        | SqlTableRef.Call _ -> failwith "[Samidare Bug] Rows for each row of the left bound as a table of their own."
        | SqlTableRef.Series(series, alias, span) ->
            match bindSeries t env None series alias span false with
            | FromNode.Leaf(plan, relations) -> plan, relations
            | _ -> failwith "[Samidare Bug] A series that reads no row bound as one that does."
        | SqlTableRef.Join(left, right, kind, condition, span) ->
            let side = bindAlone t env
            match right with
            | SqlTableRef.Lateral(_, _, span) -> fail t span "A LATERAL query is not joined with USING" (Some "Write the condition with ON, or in the query's WHERE.")
            | PerRow what -> fail t right.Span $"{what} is not joined with USING" (Some $"Write CROSS JOIN {what}(...), or LEFT JOIN {what}(...) ON TRUE.")
            | _ -> ()
            let lp, lr = side left
            let rp, rr = side right
            let relations = lr @ rr
            match kind, condition with
            | SqlJoinKind.Cross, _ -> LogicalPlan.Join(lp, rp, [], [], JoinKind.Cross, None, JoinKeyCoalescing.KeepBoth, false, true), relations
            | _, (SqlJoinCondition.Using _ | SqlJoinCondition.Natural) ->
                let names =
                    match condition with
                    | SqlJoinCondition.Using names -> names
                    | _ ->
                        // The columns both sides name, in the left side's order.
                        let named (relations: SqlRelation list) =
                            relations |> List.collect (fun r -> r.Columns) |> List.filter (fun c -> c.Unqualified) |> List.map (fun c -> c.Name) |> List.distinct
                        let right = named rr
                        match named lr |> List.filter (fun l -> right |> List.exists (fun r -> String.Equals(l, r, StringComparison.OrdinalIgnoreCase))) with
                        | [] -> fail t span "NATURAL JOIN: the two sides share no column name" (Some "Name the columns to join on with ON, or write CROSS JOIN for every pair of rows.")
                        | shared -> shared |> List.map (fun n -> { Text = n; Quoted = false; Span = span })
                let scope (rs: SqlRelation list) = { Relations = rs; Outer = None }
                let find (rs: SqlRelation list) (n: SqlIdentifier) side =
                    match SqlNames.reach (scope rs) [ n ] with
                    | SqlResolution.Found(c, _, _) -> c
                    | _ -> fail t n.Span $"USING names {n.Text}, which is not a single column of the {side} side" None
                let pairs = names |> List.map (fun n -> find lr n "left", find rr n "right")
                // Each pair's two keys in the type they meet in.
                let typed =
                    pairs
                    |> List.map (fun (a, b) ->
                        match SqlTypes.common a.Type b.Type with
                        | Some c ->
                            let cast (x: SqlColumn) = if x.Type.Display = c.Display then col x.Internal else SqlConversions.widen t.Zone x.Type c (col x.Internal)
                            (cast a, cast b), c
                        | None -> fail t span $"USING compares {a.Name} of types {SqlTypes.display a.Type} and {SqlTypes.display b.Type}" (SqlTypes.nestedAdvice a.Type b.Type))
                let keys = typed |> List.map fst
                // The key is named once unqualified: the right side's copy is reached qualified only.
                let hidden = pairs |> List.map (fun (_, b) -> b.Internal) |> Set.ofList
                let rr = rr |> List.map (fun r -> { r with Columns = r.Columns |> List.map (fun c -> if hidden.Contains c.Internal then { c with Unqualified = false } else c) })
                let isAsOf = kind.IsAsOf
                let kind = rowsAsOf kind
                let nearest () =
                    // The last column named is the one to come nearest by, as in left >= right; the others are equal.
                    let by, (l, r) = List.take (keys.Length - 1) keys, List.last keys
                    checkNearest t span (l, lp) (r, rp)
                    asOfJoin kind lp rp by (l, r, AsofStrategy.Backward, true)
                match kind with
                | SqlJoinKind.Right
                | SqlJoinKind.Full ->
                    // Unqualified, the key is the value of whichever side has the row: COALESCE of the two, in the left
                    // key's place (SELECT *). Each side's own key stays reached qualified: each relation of the left is
                    // there twice, under its name for qualified names only and unnamed, the key replaced, for the rest.
                    let joined =
                        if isAsOf then nearest ()
                        elif kind = SqlJoinKind.Full then join lp rp keys JoinKind.Full
                        else join rp lp (keys |> List.map (fun (a, b) -> b, a)) JoinKind.Left
                    let coalesced = List.map2 (fun (a: SqlColumn, _) (keys, common) -> a.Internal, (t.Fresh a.Name, common, keys)) pairs typed
                    let plan =
                        LogicalPlan.WithColumns(joined, coalesced |> List.map (fun (_, (name, _, (a, b))) -> name, ScalarExpr.Coalesce [ a; b ]))
                    let replaced = coalesced |> List.map (fun (key, (name, common, _)) -> key, (name, common)) |> Map
                    let lr =
                        lr
                        |> List.collect (fun r ->
                            [ { r with Columns = r.Columns |> List.map (fun c -> { c with Unqualified = false }) }
                              { Name = None
                                Within = []
                                IsItem = false
                                Columns =
                                  r.Columns
                                  |> List.map (fun c ->
                                      match replaced.TryFind c.Internal with
                                      | Some(name, common) -> { c with Internal = name; Type = common }
                                      | None -> c) } ])
                    plan, lr @ rr
                | SqlJoinKind.Semi
                | SqlJoinKind.Anti -> (if isAsOf then nearest () else semiJoin kind lp rp keys), lr
                | _ when isAsOf -> nearest (), lr @ rr
                | SqlJoinKind.Left -> join lp rp keys JoinKind.Left, lr @ rr
                | _ -> join lp rp keys JoinKind.Inner, lr @ rr
            | _, SqlJoinCondition.On on ->
                let conjuncts = bindCondition t env relations "in a JOIN condition" on |> FilterShapes.conjuncts
                onJoin t kind (lp, lr) (rp, rr) conjuncts on.Span, (match rowsAsOf kind with SqlJoinKind.Semi | SqlJoinKind.Anti -> lr | _ -> relations)
            | _, SqlJoinCondition.None -> fail t span "This join needs ON or USING" None

    /// range or generate_series after the items to its left. Over constants alone a table whose rows the backend makes; else each row's numbers behind an
    /// Explode: of the rows to the left where it reads them (`left`), of the one row there is where it reads none (a subquery's value).
    /// (`keepsUnmatched`: a row without numbers stays, with NULLs.)
    and private bindSeries (t: SqlTranslation) (env: SqlEnvironment) (left: FromNode option) (series: SqlSeries) (alias: SqlTableAlias option) (span: SqlSpan) (keepsUnmatched: bool) : FromNode =
        let name = series.Name
        let where = $"in {name}"
        let relations = left |> Option.map relationsOf |> Option.defaultValue []
        let binder =
            { Text = t.Text
              Scope = { Relations = relations; Outer = env.Outer }
              Aggregates = SqlAggregates.Refused where
              WindowsRefused = Some where
              Unnests = SqlUnnests.Refused where
              Subquery = subquery t env
              NextScope = t.NextScope
              WindowRefusal = t.WindowRefusal
              Known = Map.empty
              Zone = t.Zone
              Catalog = t.Catalog
              Once = None }
        // What is worked out once for a row, a value that is no literal: the dates, and the numbers made of them.
        let held = ResizeArray<string * ScalarExpr>()
        let hold (into: ResizeArray<string * ScalarExpr>) (what: string) (e: ScalarExpr) =
            match e with
            | ScalarExpr.Literal _
            | ScalarExpr.Column _ -> e
            | _ ->
                let column = t.Fresh what
                into.Add((column, e))
                col column
        let dates = ResizeArray<string * ScalarExpr>()
        let numbers = SqlExpressions.seriesNumbers binder series (hold dates)
        let given = if series.Ordinality then [ name, numbers.ItemType; "ordinality", LogicalTypes.Int64 ] else [ name, numbers.ItemType ]
        let renames = alias |> Option.map _.Columns |> Option.defaultValue []
        if renames.Length > given.Length then
            let what = if series.Ordinality then $"{name} WITH ORDINALITY gives two columns" else $"{name} gives one column"
            fail t renames.[given.Length].Span what (if series.Ordinality then None else Some "WITH ORDINALITY gives the number's place as one more.")
        let columns =
            given
            |> List.mapi (fun i (n, itemType) -> { Name = (if i < renames.Length then renames.[i].Text else n); Internal = t.Fresh n; Type = itemType; Field = None; Unqualified = true })
        let relation = { Name = Some(alias |> Option.map _.Name |> Option.defaultValue { Text = name; Quoted = false; Span = span }); Columns = columns; Within = []; IsItem = true }
        match left, constantSeries t series span numbers with
        | None, Some source ->
            let scan = LogicalPlan.Scan(LogicalPlanSource.Slot(t.Slot source), (source :> ILogicalTableSource).Schema)
            FromNode.Leaf(LogicalPlan.Project(scan, List.map2 (fun (c: SqlColumn) v -> c.Internal, v) columns (List.truncate columns.Length [ numbers.Of(col source.Name); col source.Ordinality ])), [ relation ])
        | _ ->
            let kept = relations |> List.collect _.Columns |> List.map _.Internal |> List.distinct |> List.map (fun c -> c, col c)
            let numbers = { numbers with First = hold held "first" numbers.First; Stop = hold held "stop" numbers.Stop; Step = hold held "step" numbers.Step }
            let index = t.Fresh "index"
            // (The columns read behind the Explode go through it.)
            let item = numbers.ItemAt(col index)
            let readBehind = ScalarExprOps.collectColumns item
            let through = Seq.append dates held |> Seq.filter (fun (c, _) -> readBehind.Contains c) |> Seq.map (fun (c, _) -> c, col c) |> List.ofSeq
            let values = [ item; ScalarExpr.Binary(BinaryOp.Add, col index, ScalarExpr.Literal(LiteralValue.Int64 1L)) ]
            let explode rows =
                // (One held value may be made of those held before it.)
                let rows =
                    ((rows, kept), dates)
                    ||> Seq.fold (fun (rows, had) (c, e) -> LogicalPlan.Project(rows, had @ [ c, e ]), had @ [ c, col c ])
                    |> fun (rows, had) -> if held.Count = 0 then rows else LogicalPlan.Project(rows, had @ List.ofSeq held)
                let indices = ScalarExpr.Function(ScalarFunction.ListIndices, [ numbers.Count ], LogicalType.ListOf LogicalTypes.Int64)
                let exploded = LogicalPlan.Explode(LogicalPlan.Project(rows, kept @ through @ [ index, indices ]), [ index ], keepsUnmatched, keepsUnmatched)
                LogicalPlan.Project(exploded, kept @ List.map2 (fun (c: SqlColumn) v -> c.Internal, v) columns (List.truncate columns.Length values))
            match left with
            | Some left -> FromNode.Unnest(left, explode, relation)
            | None -> FromNode.Leaf(explode oneRow, [ relation ])

    /// The table of a series whose numbers are known; None where one is worked out as the query runs.
    and private constantSeries (t: SqlTranslation) (series: SqlSeries) (span: SqlSpan) (numbers: SqlSeriesNumbers) : SeriesSource option =
        let numberType = numbers.NumberType
        // The number an expression is, None within: NULL.
        let rec valueOf (e: ScalarExpr) : Int128 option option =
            let both a b (f: Int128 -> Int128 -> Int128) = Option.map2 (Option.map2 f) (valueOf a) (valueOf b)
            let castTo (toType: LogicalType) (outside: Int128 -> Int128 option) (inner: ScalarExpr) =
                match SeriesSource.Bounds toType with
                | Some(least, greatest) ->
                    valueOf inner |> Option.map (Option.bind (fun n -> if n < Int128.op_Implicit least || n > Int128.op_Implicit greatest then outside n else Some n))
                | None -> None
            let refused (toType: LogicalType) (n: Int128) = fail t span $"{n} is outside the range of {SqlTypes.display toType}" None
            match e with
            | ScalarExpr.Literal(LiteralValue.Null _) -> Some None
            | ScalarExpr.Literal(LiteralValue.Int32 n) -> Some(Some(Int128.op_Implicit n))
            | ScalarExpr.Literal(LiteralValue.Int64 n) -> Some(Some(Int128.op_Implicit n))
            | ScalarExpr.Literal(LiteralValue.UInt64 n) -> Some(Some(Int128.op_Implicit n))
            // (TRY_CAST of a number the type does not hold is NULL.)
            | ScalarExpr.Function(ScalarFunction.NarrowOrNull, [ inner ], toType) -> castTo toType (fun _ -> None) inner
            | ScalarExpr.Function(ScalarFunction.CheckedNarrow, inner :: _, toType)
            | ScalarExpr.Cast(inner, toType, _) -> castTo toType (refused toType) inner
            | ScalarExpr.Unary(UnaryOp.Negate, a) -> valueOf a |> Option.map (Option.map (fun n -> -n))
            | ScalarExpr.Binary(BinaryOp.Add, a, b) -> both a b (fun a b -> a + b)
            | ScalarExpr.Binary(BinaryOp.Subtract, a, b) -> both a b (fun a b -> a - b)
            | ScalarExpr.Binary(BinaryOp.Multiply, a, b) -> both a b (fun a b -> a * b)
            | _ -> None
        let bigint (e: ScalarExpr) = valueOf (ScalarExpr.Cast(e, LogicalTypes.Int64, true))
        match bigint numbers.First, bigint numbers.Stop, bigint numbers.Step with
        | Some first, Some stop, Some step ->
            if step = Some Int128.Zero then
                fail t (List.last series.Arguments).Span $"The step of {series.Name} is 0" (Some "Its numbers never come to the stop: a step is above 0, or below it to count down.")
            let first, step, count =
                match first, stop, step with
                | Some first, Some stop, Some step ->
                    // The distance to go, and how much of it a step takes; the stop itself is one number more.
                    let one = Int128.One
                    let distance, by = if step > Int128.Zero then stop - first, step else first - stop, -step
                    let count =
                        if numbers.IncludesStop then (if distance < Int128.Zero then Int128.Zero else distance / by + one)
                        elif distance <= Int128.Zero then Int128.Zero
                        else (distance - one) / by + one
                    if count > Int128.op_Implicit Int64.MaxValue then fail t span $"{series.Name} gives {count} rows, more than a table has" None
                    let toInt64 (n: Int128) : int64 = Int128.op_Explicit n
                    toInt64 first, toInt64 step, toInt64 count
                // (Of a NULL there are no numbers.)
                | _ -> 0L, 1L, 0L
            let source = t.Series(series.Name, first, step, count, numberType)
            if count > 0L then
                let least, greatest = (SeriesSource.Bounds numberType).Value
                match [ first; source.Last ] |> List.tryFind (fun n -> n < least || n > greatest) with
                | Some n -> fail t series.Type.Value.Span $"{series.Name} gives {n}, which is outside the range of {SqlTypes.display numberType}" (Some "Name a wider type, or none: the numbers are BIGINTs then.")
                | None -> ()
            Some source
        | _ -> None

    /// A condition bound over relations: its IR expression, SQL's IN under OR made two-valued.
    and private bindCondition (t: SqlTranslation) (env: SqlEnvironment) (relations: SqlRelation list) (where: string) (e: SqlExpr) : ScalarExpr =
        let binder =
            { Text = t.Text
              Scope = { Relations = relations; Outer = env.Outer }
              Aggregates = SqlAggregates.Refused where
              WindowsRefused = Some where
              Unnests = SqlUnnests.Refused where
              Subquery = subquery t env
              NextScope = t.NextScope
              WindowRefusal = t.WindowRefusal
              Known = Map.empty
              Zone = t.Zone
              Catalog = t.Catalog
              Once = None }
        let v = SqlExpressions.bind binder e
        match SqlTypes.classify v.Type with
        | SqlTypeClass.Boolean -> twoValuedInUnderOr v.Expr
        | SqlTypeClass.Null -> (match v.Expr with ScalarExpr.Literal _ -> ScalarExpr.Literal(LiteralValue.Bool false) | worked -> SqlConversions.nullAs LogicalTypes.Boolean worked)
        | _ -> fail t e.Span $"A condition is needed {where}, not a value of type {SqlTypes.display v.Type}" None

    /// A join on an ON condition's conjuncts: equalities between the two sides are its keys. An inner join filters by
    /// the rest; an outer join's other conditions restrict either the side whose rows may go unmatched (they filter it before the join) or
    /// the kept side alone (its key is NULL where they do not hold, and meets no row); so do a full join's of one side each. By any other
    /// condition, or without an equality, the pairs that meet are found by an inner join of the rows with their numbers (see `metByNumber`).
    /// A semi or anti join takes any condition. An ASOF join takes, beside its equalities, one inequality between the two sides, and conditions of
    /// one side alone, which are asked before the nearest row is looked for.
    and private onJoin (t: SqlTranslation) (kind: SqlJoinKind) (lp: LogicalPlan, lr: SqlRelation list) (rp: LogicalPlan, rr: SqlRelation list) (conjuncts: ScalarExpr list) (span: SqlSpan) : LogicalPlan =
        let classified = conjuncts |> List.map (fun c -> c, equiKey lr rr c)
        let keys = classified |> List.choose snd
        let rest = classified |> List.filter (fun (_, k) -> k.IsNone) |> List.map fst
        let readsOnly (side: SqlRelation list) (e: ScalarExpr) = rowLocal e && Set.forall (holds side) (ScalarExprOps.collectColumns e)
        match kind with
        | SqlJoinKind.Inner
        | SqlJoinKind.Cross ->
            let joined = if keys.IsEmpty then LogicalPlan.Join(lp, rp, [], [], JoinKind.Cross, None, JoinKeyCoalescing.KeepBoth, false, true) else join lp rp keys JoinKind.Inner
            if rest.IsEmpty then joined else LogicalPlan.Filter(joined, conjoin rest)
        | SqlJoinKind.Left
        | SqlJoinKind.Right ->
            let innerPlan = if kind = SqlJoinKind.Left then rp else lp
            let innerSide, keptSide = if kind = SqlJoinKind.Left then rr, lr else lr, rr
            let ofInner, others = rest |> List.partition (readsOnly innerSide)
            if keys.IsEmpty || others |> List.exists (readsOnly keptSide >> not) then
                let kept = if kind = SqlJoinKind.Left then lp else rp
                metByNumber t false kept (if ofInner.IsEmpty then innerPlan else LogicalPlan.Filter(innerPlan, conjoin ofInner)) (if kind = SqlJoinKind.Left then keys else keys |> List.map (fun (a, b) -> b, a)) others
            else
            let innerPlan = if ofInner.IsEmpty then innerPlan else LogicalPlan.Filter(innerPlan, conjoin ofInner)
            let keys = if kind = SqlJoinKind.Left then keys else keys |> List.map (fun (a, b) -> b, a)
            let keys =
                match keys with
                | (kept, inner) :: more -> (onlyWhere others kept, inner) :: more
                | _ -> keys
            join (if kind = SqlJoinKind.Left then lp else rp) innerPlan keys JoinKind.Left
        | SqlJoinKind.Semi
        | SqlJoinKind.Anti ->
            let ofRight, others = rest |> List.partition (readsOnly rr)
            if not keys.IsEmpty && others.IsEmpty then semiJoin kind lp (if ofRight.IsEmpty then rp else LogicalPlan.Filter(rp, conjoin ofRight)) keys
            else
                // By any other condition: EXISTS over the right's rows, which reads the left's as its outer row.
                let scope = t.NextScope()
                let test = readingLeft (FromNode.Leaf(lp, lr)) scope (conjoin conjuncts)
                let exists = ScalarExpr.Subquery(scope, LogicalPlan.Filter(rp, test), SubqueryKind.Exists)
                LogicalPlan.Filter(lp, (if kind = SqlJoinKind.Semi then exists else ScalarExpr.Unary(UnaryOp.Not, exists)))
        | SqlJoinKind.Full ->
            let ofLeft, others = rest |> List.partition (readsOnly lr)
            let ofRight, others = others |> List.partition (readsOnly rr)
            match keys with
            | (l, r) :: more when others.IsEmpty -> join lp rp ((onlyWhere ofLeft l, onlyWhere ofRight r) :: more) JoinKind.Full
            | _ -> metByNumber t true lp rp keys rest
        | SqlJoinKind.AsOf how ->
            let nearest, others = rest |> List.partition (fun c -> (nearestKey lr rr c).IsSome)
            let ofRight, others = others |> List.partition (readsOnly rr)
            let ofLeft, others = others |> List.partition (readsOnly lr)
            match nearest |> List.choose (nearestKey lr rr) with
            | [] ->
                fail t span "An ASOF JOIN needs an inequality between its two sides: the row that comes nearest by it is taken" (Some "As in ON t.symbol = q.symbol AND t.at >= q.at, each side of it over one of the tables.")
            | _ :: _ :: _ as several ->
                fail t span $"An ASOF JOIN takes one inequality between its two sides, and this condition has {several.Length}" (Some "The nearest row is chosen by one of them. A test of the row chosen goes into WHERE.")
            | [ _ ] when not others.IsEmpty ->
                fail t span "A condition of an ASOF JOIN compares its two sides by =, or once by <, <=, > or >=, or reads one side alone; this one has another" (Some "A test of the row chosen goes into WHERE.")
            | [ (l, r, strategy, orEqual) ] ->
                checkNearest t span (l, lp) (r, rp)
                let filtered plan conditions = if List.isEmpty conditions then plan else LogicalPlan.Filter(plan, conjoin conditions)
                // The rows of a side that come out whether they have a match or not stay, without one where its conditions do not hold.
                let lp, l =
                    match how with
                    | SqlJoinKind.Left
                    | SqlJoinKind.Full
                    | SqlJoinKind.Anti -> lp, onlyWhere ofLeft l
                    | _ -> filtered lp ofLeft, l
                let rp, r =
                    match how with
                    | SqlJoinKind.Right
                    | SqlJoinKind.Full -> rp, onlyWhere ofRight r
                    | _ -> filtered rp ofRight, r
                asOfJoin how lp rp keys (l, r, strategy, orEqual)

    /// Refuses what no row comes nearest by.
    and private checkNearest (t: SqlTranslation) (span: SqlSpan) (l: ScalarExpr, lp: LogicalPlan) (r: ScalarExpr, rp: LogicalPlan) : unit =
        for key, plan in [ l, lp; r, rp ] do
            let keyType = SchemaInference.inferScalarType (SchemaInference.inferPlanSchema plan) key
            match SqlTypes.classify keyType with
            | SqlTypeClass.Null
            | SqlTypeClass.Integer _
            | SqlTypeClass.Decimal _
            | SqlTypeClass.Floating _
            | SqlTypeClass.Date
            | SqlTypeClass.Time
            | SqlTypeClass.Timestamp
            | SqlTypeClass.Instant
            | SqlTypeClass.Interval -> ()
            | _ -> fail t span $"An ASOF JOIN finds the nearest row by a number, a date or a time, not by a value of type {SqlTypes.display keyType}" None

    /// An outer join by any condition: the rows of the kept side are numbered, those that meet are found by an inner join and a filter, and are joined back to
    /// the kept rows by the number. With `full` the other side's are too, and those that met none follow, NULLs for the kept side's columns.
    and private metByNumber (t: SqlTranslation) (full: bool) (kept: LogicalPlan) (other: LogicalPlan) (keys: (ScalarExpr * ScalarExpr) list) (conditions: ScalarExpr list) : LogicalPlan =
        let columnsOf plan = (SchemaInference.inferPlanSchema plan).Fields |> List.map (fun f -> f.Name, f.DataType)
        let keptColumns, otherColumns = columnsOf kept, columnsOf other
        let same columns = columns |> List.map (fun (c, _) -> c, col c)
        let numbered plan =
            let number = t.Fresh "row"
            LogicalPlan.Shared(t.NextShared(), LogicalPlan.WithRowIndex(plan, number, Some 0u)), number
        let keptRows, keptNumber = numbered kept
        let otherRows, otherNumber = if full then numbered other else other, ""
        let pairs = if keys.IsEmpty then LogicalPlan.Join(keptRows, otherRows, [], [], JoinKind.Cross, None, JoinKeyCoalescing.KeepBoth, false, true) else join keptRows otherRows keys JoinKind.Inner
        let pairs = if conditions.IsEmpty then pairs else LogicalPlan.Filter(pairs, conjoin conditions)
        let metNumber, metOther = t.Fresh "met", t.Fresh "met"
        let met = LogicalPlan.Project(pairs, (metNumber, col keptNumber) :: (if full then [ metOther, col otherNumber ] else []) @ same otherColumns)
        let met = if full then LogicalPlan.Shared(t.NextShared(), met) else met
        let ofKept = LogicalPlan.Project(join keptRows met [ col keptNumber, col metNumber ] JoinKind.Left, same keptColumns @ same otherColumns)
        if not full then ofKept
        else
            let alone = semiJoin SqlJoinKind.Anti otherRows met [ col otherNumber, col metOther ]
            let nulls = keptColumns |> List.map (fun (c, ty) -> c, ScalarExpr.Cast(ScalarExpr.Literal(LiteralValue.Null ty), ty, false))
            LogicalPlan.Union(ofKept, LogicalPlan.Project(alone, nulls @ same otherColumns), true)

    /// A FROM item planned apart from those around it.
    and private bindAlone (t: SqlTranslation) (env: SqlEnvironment) (ref: SqlTableRef) : LogicalPlan * SqlRelation list =
        if holdsLateral ref then
            let node = flatten t env ref
            let plan, left = build t node []
            (if left.IsEmpty then plan else LogicalPlan.Filter(plan, conjoin left)), relationsOf node
        else
            bindTable t env ref

    /// `table PIVOT (aggregates FOR on IN (values) GROUP BY keys)`: the query
    /// SELECT keys, aggregate FILTER (WHERE on = value) AS value, ... FROM the table GROUP BY keys.
    and private bindPivot (t: SqlTranslation) (env: SqlEnvironment) (source: SqlTableRef) (pivot: SqlPivot) (span: SqlSpan) : SqlBound =
        let plan, relations = bindAlone t env source
        let columns = relations |> List.collect (fun r -> r.Columns) |> List.filter (fun c -> c.Unqualified)
        // The table as a common table expression that no text can name, its columns by their names, those of a name two have by one of their own.
        let isAlone (c: SqlColumn) = columns |> List.filter (fun other -> String.Equals(other.Name, c.Name, StringComparison.OrdinalIgnoreCase)) |> List.length = 1
        let given = columns |> List.map (fun c -> c, { Text = (if isAlone c then c.Name else t.Fresh c.Name); Quoted = true; Span = span })
        let table = { Text = t.Fresh "pivoted"; Quoted = true; Span = span }
        let named (c: SqlColumn, name: SqlIdentifier) =
            let read =
                match c.Field with
                | None -> col c.Internal
                | Some field -> ScalarExpr.Function(ScalarFunction.StructFieldByName, [ col c.Internal; ScalarExpr.Literal(LiteralValue.String field) ], c.Type)
            { Name = name.Text; Internal = t.Fresh c.Name; Type = c.Type }, read
        let outputs = given |> List.map named
        let rows = { Plan = LogicalPlan.Project(plan, outputs |> List.map (fun (o, read) -> o.Internal, read)); Columns = List.map fst outputs }
        let env = { env with Ctes = (table, rows, t.NextShared()) :: env.Ctes }
        let scope = { Relations = relations; Outer = env.Outer }
        let read = HashSet<string>()
        let find (name: SqlName) =
            match SqlNames.resolve scope name with
            | SqlResolution.Found(c, [], fields) -> given |> List.tryFind (fun (other, _) -> other = c) |> Option.map (fun (_, own) -> own, fields)
            | _ -> None
        /// An expression over the table's columns as they are named here. (A name that is none of them is told where it is bound.)
        let over (e: SqlExpr) =
            e
            |> substitute (fun name ->
                find name
                |> Option.map (fun (own, fields) ->
                    read.Add own.Text |> ignore
                    fields |> List.fold (fun whole field -> { whole with Kind = SqlExprKind.Field(whole, field) }) { e with Kind = SqlExprKind.Column [ own ] }))
        let written (e: SqlExpr) = t.Text.Substring(e.Span.Start, e.Span.Length)
        let nameOf (e: SqlExpr, label: string option) =
            match label, e.Kind with
            | Some label, _ -> label
            | None, SqlExprKind.Literal(SqlLiteral.String text | SqlLiteral.Typed(_, text)) -> text
            | None, SqlExprKind.Literal(SqlLiteral.Boolean value) -> if value then "true" else "false"
            | None, SqlExprKind.Literal SqlLiteral.Null -> "NULL"
            | None, SqlExprKind.Literal(SqlLiteral.Parameter(_, given)) -> SqlParameters.textOf given
            | _ -> written e
        let node (at: SqlExpr) kind = { at with Kind = kind }
        // The condition and the name of each combination of values, the last column's changing first.
        let combinations =
            (pivot.On, [ [], [] ])
            ||> List.foldBack (fun on behind ->
                let column = over on.Column
                let values = on.Values |> List.collect (fun (e, label) -> SqlCalls.itemsOf e |> List.map (fun item -> item, label))
                if values.IsEmpty then fail t on.Column.Span "PIVOT needs values that get columns, and the list of them is empty" None
                [ for value in values do
                    for conditions, names in behind do
                        let e = fst value
                        let isValue =
                            match e.Kind with
                            | SqlExprKind.Literal SqlLiteral.Null -> node e (SqlExprKind.IsNull(column, false))
                            | _ -> node e (SqlExprKind.Binary(SqlBinaryOp.Eq, column, over e))
                        isValue :: conditions, nameOf value :: names ])
            |> List.map (fun (conditions, names) -> conditions |> List.reduce (fun a b -> node a (SqlExprKind.Binary(SqlBinaryOp.And, a, b))), String.Join("_", names))
        let count: SqlExpr =
            { Kind = SqlExprKind.Function { Name = [ { Text = "count"; Quoted = false; Span = span } ]; Distinct = false; Star = true; Arguments = []; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None }
              Span = span }
        let aggregates =
            match pivot.Aggregates with
            | [] -> [ count, "" ]
            | [ e, None ] -> [ over e, "" ]
            | several -> several |> List.map (fun (e, alias) -> over e, "_" + (match alias with Some a -> a.Text | None -> written e))
        for e, _ in aggregates do
            if not (SqlCalls.containsAggregate e) then
                fail t e.Span "PIVOT puts the rows of a group together by an aggregate" (Some $"Where there is one row for each value, single({written e}) gives its value, and fails where there are several.")
        let keys =
            match pivot.GroupBy with
            | Some names ->
                names
                |> List.map (fun name ->
                    match find name with
                    | Some(own, []) -> given |> List.find (fun (_, other) -> other = own)
                    | _ ->
                        let last = List.last name
                        let hint = SqlNames.suggest last.Text (columns |> List.map (fun c -> c.Name)) |> Option.map (fun n -> $"Did you mean {n}?")
                        fail t last.Span $"The GROUP BY of PIVOT names {last.Text}, which is no column of its table" hint)
            | None -> given |> List.filter (fun (_, own) -> not (read.Contains own.Text))
        let columnOf (own: SqlIdentifier) : SqlExpr = { Kind = SqlExprKind.Column [ own ]; Span = own.Span }
        let quoted text : SqlIdentifier = { Text = text; Quoted = true; Span = span }
        let made = [ for condition, name in combinations do for e, suffix in aggregates -> filtered condition e, name + suffix ]
        match made |> List.countBy snd |> List.tryFind (fun (_, n) -> n > 1) with
        | Some(name, _) -> fail t span $"PIVOT makes two columns named {name}" (Some "Is a value listed twice? Name one of them otherwise: IN (1 AS a, 2 AS b).")
        | None -> ()
        match keys |> List.tryFind (fun (c, _) -> made |> List.exists (fun (_, name) -> name = c.Name)) with
        | Some(c, _) -> fail t span $"PIVOT makes a column named {c.Name}, as one of its keys" (Some "Name the value otherwise: IN (1 AS a, 2 AS b).")
        | None -> ()
        let items = [ for c, own in keys -> SqlSelectItem.Expr(columnOf own, Some(quoted c.Name)) ] @ [ for e, name in made -> SqlSelectItem.Expr(e, Some(quoted name)) ]
        let relation = match relations with [ { Name = Some name } ] -> Some { Name = { name with Quoted = true }; Columns = [] } | _ -> None
        bindSelect
            t
            env
            { Distinct = false; DistinctOn = []; Items = items; From = [ SqlTableRef.Table([ table ], None, relation, span) ]; Where = None
              GroupBy = keys |> List.map (snd >> columnOf >> SqlGroupingItem.Expr); Having = None; Windows = []; Qualify = None; Span = span }
            []

    /// `table UNPIVOT (value FOR name IN (items))`: each row once for each item, with the columns no item reads, the item's name and its value.
    and private bindUnpivot (t: SqlTranslation) (env: SqlEnvironment) (source: SqlTableRef) (unpivot: SqlUnpivot) (alias: SqlTableAlias option) (span: SqlSpan) : LogicalPlan * SqlRelation =
        let plan, relations = bindAlone t env source
        let binder =
            { Text = t.Text
              Scope = { Relations = relations; Outer = env.Outer }
              Aggregates = SqlAggregates.Refused "in UNPIVOT"
              WindowsRefused = Some "in UNPIVOT"
              Unnests = SqlUnnests.Refused "in UNPIVOT"
              Subquery = subquery t env
              NextScope = t.NextScope
              WindowRefusal = t.WindowRefusal
              Known = Map.empty
              Zone = t.Zone
              Catalog = t.Catalog
              Once = None }
        let valueOf (c: SqlColumn) =
            match c.Field with
            | None -> col c.Internal
            | Some field -> ScalarExpr.Function(ScalarFunction.StructFieldByName, [ col c.Internal; ScalarExpr.Literal(LiteralValue.String field) ], c.Type)
        let columns = relations |> List.collect (fun r -> r.Columns) |> List.filter (fun c -> c.Unqualified)
        let rec nameOf (e: SqlExpr) =
            match e.Kind with
            | SqlExprKind.Column name -> Some (List.last name).Text
            | SqlExprKind.Cast(inner, _, _) -> nameOf inner
            | _ -> None
        // Each item's label, value and type.
        let items =
            unpivot.Items
            |> List.collect (function
                | SqlUnpivotItem.Expr(e, label) ->
                    let v = SqlExpressions.bind binder e
                    let label =
                        match label |> Option.orElseWith (fun () -> nameOf e) with
                        | Some label -> label
                        | None -> fail t e.Span "UNPIVOT needs a name for a value that is no column" (Some $"Write {t.Text.Substring(e.Span.Start, e.Span.Length)} AS 'name'.")
                    // (A column goes by the name it has, however it is written here.)
                    let label =
                        match v.Expr with
                        | ScalarExpr.Column internalName when (nameOf e) = Some label -> columns |> List.tryFind (fun c -> c.Internal = internalName && c.Field.IsNone) |> Option.map (fun c -> c.Name) |> Option.defaultValue label
                        | _ -> label
                    [ label, v.Expr, v.Type ]
                | SqlUnpivotItem.Star(changes, span) ->
                    for name in changes.Exclude do
                        if columns |> List.forall (fun c -> not (SqlNames.matches name c.Name)) then
                            let hint = SqlNames.suggest name.Text (columns |> List.map (fun c -> c.Name)) |> Option.map (fun n -> $"Did you mean {n}?")
                            fail t name.Span $"EXCLUDE names {name.Text}, which is no column of the table of UNPIVOT" hint
                    match columns |> List.filter (fun c -> changes.Exclude |> List.forall (fun name -> not (SqlNames.matches name c.Name))) with
                    | [] -> fail t span "EXCLUDE leaves no column to take apart" None
                    | taken -> taken |> List.map (fun c -> c.Name, valueOf c, c.Type))
        let read = items |> List.map (fun (_, e, _) -> reads e) |> Set.unionMany
        let kept = columns |> List.filter (fun c -> c.Field.IsSome || not (read.Contains c.Internal))
        for name, what in [ unpivot.Name, "names"; unpivot.Value, "values" ] do
            if kept |> List.exists (fun c -> SqlNames.matches name c.Name) then
                fail t name.Span $"The column of {what} of UNPIVOT is named {name.Text}, as a column of the table that stays" (Some "Name it otherwise: UNPIVOT (amount FOR month IN (...)), UNPIVOT ... ON ... INTO NAME month VALUE amount.")
        if SqlNames.matches unpivot.Name unpivot.Value.Text then fail t unpivot.Value.Span $"The columns of names and of values of UNPIVOT are both named {unpivot.Name.Text}" None
        let valueType =
            items
            |> List.reduce (fun (a, e, x) (b, _, y) ->
                match SqlTypes.common x y with
                | Some both -> a, e, both
                | None ->
                    let hint = SqlTypes.nestedAdvice x y |> Option.defaultValue $"Cast one of them: {b}::VARCHAR."
                    fail t span $"UNPIVOT puts {a} ({SqlTypes.display x}) and {b} ({SqlTypes.display y}) in one column, and no type holds both" (Some hint))
            |> fun (_, _, common) -> common
        let keptColumns = kept |> List.map (fun c -> { c with Internal = (if c.Field.IsNone then c.Internal else t.Fresh c.Name); Field = None }, valueOf c)
        let values = items |> List.map (fun (label, e, itemType) -> t.Fresh label, (if itemType.Display = valueType.Display then e else SqlConversions.widen t.Zone itemType valueType e))
        let name, value = t.Fresh unpivot.Name.Text, t.Fresh unpivot.Value.Text
        let index = keptColumns |> List.map (fun (c, e) -> c.Internal, e) |> List.distinctBy fst
        let rows =
            LogicalPlan.Unpivot(
                LogicalPlan.Project(plan, index @ values),
                List.map fst index,
                [ name, items |> List.map (fun (label, _, _) -> ScalarExpr.Literal(LiteralValue.String label)); value, values |> List.map (fst >> col) ])
        let rows = if unpivot.IncludesNulls then rows else LogicalPlan.Filter(rows, ScalarExpr.Unary(UnaryOp.IsNotNull, col value))
        let made (identifier: SqlIdentifier) internalName columnType = { Name = identifier.Text; Internal = internalName; Type = columnType; Field = None; Unqualified = true }
        let all = (keptColumns |> List.map fst) @ [ made unpivot.Name name LogicalTypes.String; made unpivot.Value value valueType ]
        let renames = alias |> Option.map (fun a -> a.Columns) |> Option.defaultValue []
        if renames.Length > all.Length then fail t span $"UNPIVOT gives {all.Length} columns; the alias names {renames.Length}" None
        let all = all |> List.mapi (fun i c -> if i < renames.Length then { c with Name = renames.[i].Text } else c)
        rows, { Name = alias |> Option.map (fun a -> a.Name); Columns = all; Within = []; IsItem = false }

    /// A FROM item as a node of its own.
    and private flatten (t: SqlTranslation) (env: SqlEnvironment) (ref: SqlTableRef) : FromNode =
        Depth.check ()
        match extend t env ([], []) ref with
        | [ single ], [] -> single
        | items, conditions -> FromNode.Group(items, conditions)

    /// The items to the left of a FROM item and their conditions, with the item: inner joins (and their ON conditions)
    /// merge into the group; USING joins are planned as written. A LATERAL query reads the rows of all the items before it,
    /// and takes them in.
    and private extend (t: SqlTranslation) (env: SqlEnvironment) (items: FromNode list, conditions: ScalarExpr list) (ref: SqlTableRef) : FromNode list * ScalarExpr list =
        Depth.check ()
        let before = FromNode.Group(items, conditions)
        let onOf (nodes: FromNode list) (e: SqlExpr) = bindCondition t env (nodes |> List.collect relationsOf) "in a JOIN condition" e
        match ref with
        | SqlTableRef.Join(left, right, ((SqlJoinKind.Inner | SqlJoinKind.Cross) as kind), condition, _) when
            (match condition with SqlJoinCondition.Using _ | SqlJoinCondition.Natural -> false | _ -> true)
            ->
            let withLeft = extend t env (items, conditions) left
            let joined, conditions = extend t env withLeft right
            match kind, condition with
            | SqlJoinKind.Inner, SqlJoinCondition.On e ->
                // The condition sees the two sides joined here, not the items before them, unless a LATERAL query took those in.
                let mine = if holdsLateral ref then joined else List.skip items.Length joined
                joined, conditions @ (onOf mine e |> FilterShapes.conjuncts |> factorOrs)
            | _ -> joined, conditions
        | SqlTableRef.Join(left, SqlTableRef.Lateral(query, alias, span), SqlJoinKind.Left, SqlJoinCondition.On e, _) ->
            let left = FromNode.Group(extend t env (items, conditions) left)
            let scope, plan, relation = bindLateral t env left query alias span
            // The condition chooses among the query's rows: a row of the left that it leaves none stays, once.
            let on = onOf [ left; FromNode.Leaf(plan, [ relation ]) ] e |> FilterShapes.conjuncts |> List.filter (fun c -> c <> ScalarExpr.Literal(LiteralValue.Bool true))
            let plan = if on.IsEmpty then plan else LogicalPlan.Filter(plan, conjoin (on |> List.map (readingLeft left scope)))
            [ FromNode.Lateral(left, scope, plan, [ relation ], true) ], []
        // LEFT JOIN UNNEST(list) ON TRUE: a row of the left whose list has no item (or is NULL) stays, once, with a NULL.
        | SqlTableRef.Join(left, ((PerRow _ | SqlTableRef.Series _) as right), SqlJoinKind.Left, SqlJoinCondition.On { Kind = SqlExprKind.Literal(SqlLiteral.Boolean true) }, _) ->
            [ perRow t env (FromNode.Group(extend t env (items, conditions) left)) right true ], []
        | SqlTableRef.Join(_, PerRow what, SqlJoinKind.Left, SqlJoinCondition.On e, _) ->
            fail t e.Span $"A LEFT JOIN with {what} takes the condition ON TRUE" (Some "Filter the items in WHERE, or in a query around.")
        | SqlTableRef.Join(_, (PerRow _ | SqlTableRef.Lateral _ as right), SqlJoinKind.AsOf _, _, _) ->
            fail t right.Span "An ASOF JOIN cannot take rows made for each row of the left side (UNNEST, a series, a LATERAL query)" (Some "In a LATERAL query the nearest row is the first by its order: ... ORDER BY at DESC LIMIT 1.")
        | SqlTableRef.Join(_, (PerRow _ | SqlTableRef.Lateral _ as right), (SqlJoinKind.Semi | SqlJoinKind.Anti), _, _) ->
            fail t right.Span "A SEMI or ANTI JOIN cannot take rows made for each row of the left side (UNNEST, a series, a LATERAL query)" (Some "Write the condition in WHERE: EXISTS (SELECT ...), or list_contains(list, x).")
        | SqlTableRef.Join(_, (PerRow what as right), ((SqlJoinKind.Right | SqlJoinKind.Full) as kind), _, _) ->
            let word = if kind = SqlJoinKind.Right then "RIGHT" else "FULL"
            fail t right.Span $"A {word} JOIN cannot take {what}: its rows exist only for a row of the left side" (Some $"Use CROSS JOIN {what}(...) or LEFT JOIN {what}(...) ON TRUE.")
        | SqlTableRef.Join(_, SqlTableRef.Lateral(_, _, span), ((SqlJoinKind.Right | SqlJoinKind.Full) as kind), _, _) ->
            let word = if kind = SqlJoinKind.Right then "RIGHT" else "FULL"
            fail t span $"A {word} JOIN cannot take a LATERAL query: its rows exist only for a row of the left side" (Some "Use JOIN LATERAL or LEFT JOIN LATERAL.")
        // A LATERAL query inside the kept side of a left join reads the items before it: they join that side first.
        | SqlTableRef.Join(left, right, SqlJoinKind.Left, SqlJoinCondition.On e, _) when holdsLateral left ->
            let l = FromNode.Group(extend t env (items, conditions) left)
            let r = after t env l right
            [ FromNode.Outer(SqlJoinKind.Left, l, r, onOf [ l; r ] e, e.Span) ], []
        | SqlTableRef.Join(left, right, kind, SqlJoinCondition.On e, _) ->
            let l = flatten t env left
            let r = if kind = SqlJoinKind.Left then after t env l right else flatten t env right
            items @ [ FromNode.Outer(kind, l, r, onOf [ l; r ] e, e.Span) ], conditions
        | SqlTableRef.Lateral(query, alias, span) ->
            let scope, plan, relation = bindLateral t env before query alias span
            if items.IsEmpty then [ FromNode.Leaf(plan, [ relation ]) ], conditions
            else [ FromNode.Lateral(before, scope, plan, [ relation ], false) ], []
        | PerRow _ -> [ perRow t env before ref false ], []
        | SqlTableRef.Series(series, _, span) when not items.IsEmpty ->
            let rows =
                try
                    bindTable t env ref
                with :? SqlException when t.Explains() ->
                    let readsBefore =
                        try
                            perRow t env before ref false |> ignore
                            true
                        with :? SqlException -> false
                    if readsBefore then
                        fail t span $"A subquery in {series.Name} that reads a column of the tables to its left is not supported" (Some $"Work it out before: ... CROSS JOIN LATERAL (SELECT max(x) AS n FROM ...) q, {series.Name}(q.n).")
                    reraise ()
            items @ [ FromNode.Leaf rows ], conditions
        | SqlTableRef.Derived _ -> items @ [ after t env before ref ], conditions
        | other -> items @ [ FromNode.Leaf(bindTable t env other) ], conditions

    /// UNNEST or a series for each row of the items to its left.
    and private perRow (t: SqlTranslation) (env: SqlEnvironment) (left: FromNode) (ref: SqlTableRef) (keepsUnmatched: bool) : FromNode =
        match ref with
        | SqlTableRef.Unnest(lists, ordinality, alias, span) -> unnested t env left lists ordinality alias span keepsUnmatched
        | SqlTableRef.Call(call, ordinality, alias, span) -> called t env left call ordinality alias span keepsUnmatched
        | SqlTableRef.Series(series, alias, span) -> bindSeries t env (Some left) series alias span keepsUnmatched
        | _ -> failwith "[Samidare Bug] No rows for each row of the left."

    /// What the lists of `what`, a FROM item after others with these relations, are bound in.
    and private listsBinder (t: SqlTranslation) (env: SqlEnvironment) (relations: SqlRelation list) (what: string) : SqlBinder =
        { Text = t.Text
          Scope = { Relations = relations; Outer = env.Outer }
          Aggregates = SqlAggregates.Refused $"in {what}"
          WindowsRefused = Some $"in {what}"
          Unnests = SqlUnnests.Refused $"in {what}"
          Subquery = subquery t env
          NextScope = t.NextScope
          WindowRefusal = t.WindowRefusal
          Known = Map.empty
          Zone = t.Zone
          Catalog = t.Catalog
          Once = None }

    /// What json_each and json_tree give, as a list of structs.
    and private jsonRows (binder: SqlBinder) (call: SqlFunctionCall) (span: SqlSpan) : SqlValue =
        SqlJsonFunctions.rows (SqlScalarCalls.SqlScalarCall(binder, span, (List.last call.Name).Text.ToLowerInvariant(), call, call.Arguments |> List.map (SqlExpressions.bind binder)))

    /// `f(a, b)` after the items to its left, which it takes in: their rows, one for each of the values the catalog's function gives for them, in a column, or a column
    /// for each member where they are objects, WITH ORDINALITY its number in one more (`keepsUnmatched`: a row it gives none for stays with NULLs).
    and private called (t: SqlTranslation) (env: SqlEnvironment) (left: FromNode) (call: SqlFunctionCall) (ordinality: bool) (alias: SqlTableAlias option) (span: SqlSpan) (keepsUnmatched: bool) : FromNode =
        let relations = relationsOf left
        let name = List.last call.Name
        let shown = $"{name.Text.ToLowerInvariant()}()"
        let ofJson = call.Name.Length = 1 && SqlJsonFunctions.rowNames.Contains(name.Text.ToLowerInvariant())
        if not ofJson && (call.Name.Length > 1 || (t.Catalog.FindFunction name.Text).IsNone) then
            match name.Text.ToLowerInvariant() with
            | "summary" -> fail t name.Span "summary() is not supported" (Some "Ask for what it is to tell: SELECT count(x), min(x), max(x), avg(x) FROM t. (A program has Query.Summarize() for it.)")
            | "histogram_values" -> fail t name.Span "histogram_values() is not supported" (Some "Write SELECT x, count(*) FROM t GROUP BY x, or group by the bounds of ranges.")
            | _ -> ()
            let hint =
                match SqlNames.suggest name.Text t.Catalog.FunctionNames with
                | Some near when call.Name.Length = 1 -> $"Did you mean {near}?"
                | _ -> "Those that give rows are range(...), generate_series(...), UNNEST(...), json_each(...), json_tree(...), the functions added to the catalog, and those that read files: read_parquet(...), read_csv(...), read_json(...), read_arrow(...), read_avro(...), read_orc(...), read_xlsx(...), delta_scan(...)."
            fail t name.Span $"There is no function {shown} that gives rows" (Some hint)
        let binder = listsBinder t env relations $"{shown} in FROM"
        let v =
            if ofJson then jsonRows binder call span
            else SqlExpressions.bind binder { Kind = SqlExprKind.Function call; Span = span }
        let itemType =
            match SqlTypes.classify v.Type with
            | SqlTypeClass.List item -> item
            | _ -> fail t name.Span $"{shown} gives one value, no rows" (Some "Call it where a value stands: in SELECT, WHERE, ...")
        let item = t.Fresh "item"
        // The members of its objects, or the one value.
        let parts =
            match SqlTypes.classify itemType with
            | SqlTypeClass.Struct fields -> fields |> List.map (fun (field, fieldType) -> field, t.Fresh field, fieldType, Some field)
            | _ -> [ name.Text, item, itemType, None ]
        let columns =
            [ for shown, column, columnType, _ in parts do yield { Name = shown; Internal = column; Type = columnType; Field = None; Unqualified = true }
              if ordinality then yield { Name = "ordinality"; Internal = t.Fresh "ordinality"; Type = LogicalTypes.Int64; Field = None; Unqualified = true } ]
        let relationName, renamed =
            match alias with
            | Some { Name = name; Columns = renamed } ->
                if renamed.Length > columns.Length then fail t renamed.[columns.Length].Span $"{shown} gives {columns.Length} column(s); the alias names {renamed.Length}" None
                name, renamed
            | None -> name, []
        let columns = columns |> List.mapi (fun i c -> if i < renamed.Length then { c with Name = renamed.[i].Text } else c)
        let kept = relations |> List.collect (fun r -> r.Columns) |> List.map (fun c -> c.Internal) |> List.distinct
        let explode = takenApart t kept [ item, v.Expr, itemType ] (if ordinality then Some (List.last columns).Internal else None) keepsUnmatched
        let members =
            parts
            |> List.choose (fun (_, column, columnType, field) ->
                field |> Option.map (fun field -> column, ScalarExpr.Function(ScalarFunction.StructFieldByName, [ col item; ScalarExpr.Literal(LiteralValue.String field) ], columnType)))
        let rows (plan: LogicalPlan) = if members.IsEmpty then explode plan else LogicalPlan.WithColumns(explode plan, members)
        FromNode.Unnest(left, rows, { Name = Some relationName; Columns = columns; Within = []; IsItem = members.IsEmpty })

    /// UNNEST(list, ...) after the items to its left, which it takes in: their rows, one for each item of the row's list with
    /// the item in a column of its own (several lists: side by side, a column for each), WITH ORDINALITY its number in another (`keepsUnmatched`: a row whose list has no item, or is NULL, stays with a NULL).
    and private unnested (t: SqlTranslation) (env: SqlEnvironment) (left: FromNode) (lists: SqlExpr list) (ordinality: bool) (alias: SqlTableAlias option) (span: SqlSpan) (keepsUnmatched: bool) : FromNode =
        let relations = relationsOf left
        let binder = listsBinder t env relations "UNNEST"
        let bound =
            lists
            |> List.map (fun list ->
                let v = SqlConversions.ofAnySize (SqlExpressions.bind binder list)
                let itemType = SqlConversions.unnestedItem binder list.Span v
                v.Expr, itemType)
        let given =
            (match lists with
             | [ _ ] -> [ "unnest" ]
             | _ -> lists |> List.mapi (fun i _ -> $"unnest{i + 1}"))
            @ (if ordinality then [ "ordinality" ] else [])
        let name, renamed =
            match alias with
            | Some { Name = name; Columns = columns } ->
                if columns.Length > given.Length then
                    let count = match given.Length with 1 -> "one column" | 2 -> "two columns" | n -> $"{n} columns"
                    let what = if ordinality then "UNNEST WITH ORDINALITY" elif lists.Length > 1 then "UNNEST of several lists" else "UNNEST"
                    fail t columns.[given.Length].Span $"{what} gives {count}" (if ordinality then None else Some "WITH ORDINALITY gives the item's number as one more.")
                name, columns |> List.map _.Text
            | None -> { Text = "unnest"; Quoted = false; Span = span }, []
        let columns =
            List.map2 (fun name itemType -> { Name = name; Internal = t.Fresh name; Type = itemType; Field = None; Unqualified = true })
                (renamed @ List.skip renamed.Length given)
                ((bound |> List.map snd) @ (if ordinality then [ LogicalTypes.Int64 ] else []))
        let kept = relations |> List.collect (fun r -> r.Columns) |> List.map (fun c -> c.Internal) |> List.distinct
        let items = List.map2 (fun (list, itemType) (c: SqlColumn) -> c.Internal, list, itemType) bound (List.take bound.Length columns)
        let explode = takenApart t kept items (if ordinality then Some (List.last columns).Internal else None) keepsUnmatched
        let relation = { Name = Some name; Columns = columns; Within = []; IsItem = lists.Length = 1 }
        FromNode.Unnest(left, explode, relation)

    /// A FROM item as a node of its own, which comes after `before`: a query that reads the rows of those items without the
    /// word LATERAL is refused with the word, not taken for one (a name mistyped would silently choose other rows).
    and private after (t: SqlTranslation) (env: SqlEnvironment) (before: FromNode) (ref: SqlTableRef) : FromNode =
        Depth.check ()
        match ref with
        | SqlTableRef.Derived(query, alias, span) ->
            try
                FromNode.Leaf(bindTable t env ref)
            with :? SqlException as unbound when not (relationsOf before).IsEmpty && t.Explains() ->
                let readsBefore =
                    try
                        let scope, plan, _ = bindLateral t env before query alias span
                        not (LogicalPlanOps.outerColumns scope plan).IsEmpty
                    with :? SqlException -> false
                if readsBefore then
                    fail t unbound.Span "This query in FROM reads a column of the tables to its left, which takes the word LATERAL" (Some "Write JOIN LATERAL (...) ON ..., or CROSS APPLY (...).")
                reraise ()
        | _ -> flatten t env ref

    /// A LATERAL query over the rows of `left`: the scope its OuterColumns read them by, its plan and its columns.
    and private bindLateral (t: SqlTranslation) (env: SqlEnvironment) (left: FromNode) (query: SqlQuery) (alias: SqlTableAlias option) (span: SqlSpan) : int * LogicalPlan * SqlRelation =
        let scope = t.NextScope()
        let bound = bindQuery t { env with Outer = Some({ Relations = relationsOf left; Outer = env.Outer }, scope) } query
        scope, bound.Plan, relationOf t bound alias span

    /// A condition over the rows of `left` and of a LATERAL query, evaluated over the query's rows alone: the columns of
    /// the left are its outer row's, also where a subquery in the condition reads them.
    and private readingLeft (left: FromNode) (scope: int) (condition: ScalarExpr) : ScalarExpr =
        let types = relationsOf left |> List.collect _.Columns |> List.map (fun c -> c.Internal, c.Type) |> dict
        let rec onLeft (e: ScalarExpr) =
            match e with
            | ScalarExpr.Column name when types.ContainsKey name -> ScalarExpr.OuterColumn(scope, name, types.[name])
            | _ ->
                match ScalarExprOps.mapChildren onLeft e with
                | ScalarExpr.Subquery(inner, plan, kind) ->
                    let read name t = ScalarExpr.OuterColumn((if types.ContainsKey name then scope else inner), name, t)
                    ScalarExpr.Subquery(inner, LogicalPlanOps.mapOuterColumns inner read plan, kind)
                | mapped -> mapped
        onLeft condition

    /// The plan of a FROM node, with the conjuncts from outside it that it can apply before joining (each as deep as the
    /// columns it reads allow); the others are returned. In a group every condition is joined or filtered, its
    /// equalities chosen as join keys item by item. An outer join takes conjuncts on the side whose rows it keeps.
    and private build (t: SqlTranslation) (node: FromNode) (outside: ScalarExpr list) : LogicalPlan * ScalarExpr list =
        Depth.check ()
        match node with
        | FromNode.Leaf(plan, rs) ->
            let mine, rest = outside |> List.partition (within rs)
            (if mine.IsEmpty then plan else LogicalPlan.Filter(plan, conjoin mine)), rest
        | FromNode.Group(items, conditions) ->
            let mine, rest = outside |> List.partition (within (relationsOf node))
            let all = conditions @ mine
            // Each item takes the conditions it alone reads; the rest join or filter the items. A subquery is not joined
            // to the item with the most rows (the fact table) before the other items reduce it: a semi or anti join on
            // a whole fact table (TPC-DS Q16, Q94) costs more than on the rows the dimensions keep.
            let largest =
                if items.Length < 2 then -1
                else
                    let rec leaves (n: FromNode) =
                        Depth.check ()
                        match n with
                        | FromNode.Leaf(plan, _) -> [ plan ]
                        | FromNode.Group(members, _) -> members |> List.collect leaves
                        | FromNode.Outer(_, l, r, _, _) -> leaves l @ leaves r
                        | FromNode.Lateral(left, _, plan, _, _) -> plan :: leaves left
                        | FromNode.Unnest(left, _, _) -> leaves left
                    items |> List.mapi (fun i item -> i, leaves item |> List.map t.EstimatedRows |> List.fold max 0L) |> List.maxBy snd |> fst
            let relationsOfItems = lazy (items |> List.map relationsOf) // once, not for each condition
            let owner (c: ScalarExpr) =
                relationsOfItems.Value
                |> List.tryFindIndex (fun relations -> within relations c)
                |> Option.filter (fun i -> i <> largest || (ScalarExprOps.subqueries c).IsEmpty)
            let owned = all |> List.map (fun c -> c, owner c)
            let built, leftovers =
                items
                |> List.mapi (fun i item ->
                    let plan, left = build t item (owned |> List.choose (fun (c, o) -> if o = Some i then Some c else None))
                    (plan, relationsOf item), left)
                |> List.unzip
            let pending = (owned |> List.filter (fun (_, o) -> o.IsNone) |> List.map fst) @ List.concat leftovers
            let plan, left = joinGreedy t built pending
            (if left.IsEmpty then plan else LogicalPlan.Filter(plan, conjoin left)), rest
        | FromNode.Outer(kind, l, r, on, span) ->
            let preserved =
                match kind with
                | SqlJoinKind.Left
                | SqlJoinKind.Semi
                | SqlJoinKind.Anti
                | SqlJoinKind.AsOf(SqlJoinKind.Inner | SqlJoinKind.Left | SqlJoinKind.Semi | SqlJoinKind.Anti) -> Some l
                | SqlJoinKind.Right -> Some r
                | _ -> None // (of an ASOF JOIN fewer right rows would be other matches)
            let mine, rest =
                match preserved with
                | Some side -> outside |> List.partition (within (relationsOf side))
                | None -> [], outside
            let side (n: FromNode) =
                let plan, left = build t n (if preserved |> Option.exists (fun p -> obj.ReferenceEquals(p, n)) then mine else [])
                (if left.IsEmpty then plan else LogicalPlan.Filter(plan, conjoin left)), relationsOf n
            onJoin t kind (side l) (side r) (FilterShapes.conjuncts on) span, rest
        | FromNode.Lateral(left, scope, plan, _, keepsUnmatched) ->
            let mine, rest = outside |> List.partition (within (relationsOf left))
            let rows, unused = build t left mine
            LogicalPlan.Lateral((if unused.IsEmpty then rows else LogicalPlan.Filter(rows, conjoin unused)), scope, plan, keepsUnmatched, None), rest
        // What reads the rows alone filters them before their lists are taken apart (and joins them: a comma list's WHERE);
        // what reads the items filters the items.
        | FromNode.Unnest(left, explode, _) ->
            let ofRows, others = outside |> List.partition (within (relationsOf left))
            let ofItems, rest = others |> List.partition (within (relationsOf node))
            let filtered plan conjuncts = if List.isEmpty conjuncts then plan else LogicalPlan.Filter(plan, conjoin conjuncts)
            filtered (explode (build t left ofRows ||> filtered)) ofItems, rest

    /// Items joined one after another, starting from the one with the most rows (the fact table, as a LINQ query is
    /// written: the optimizer's rewrites read the fact table on the left), each next on the equalities between it and
    /// those joined so far (in FROM order among the items that have one; an item with none is a cross join); the
    /// conjuncts not used as keys are returned.
    and private joinGreedy (t: SqlTranslation) (items: (LogicalPlan * SqlRelation list) list) (conjuncts: ScalarExpr list) : LogicalPlan * ScalarExpr list =
        let items =
            match items with
            | [] | [ _ ] -> items
            | _ ->
                let largest = items |> List.maxBy (fst >> t.EstimatedRows)
                largest :: (items |> List.filter (fun i -> not (obj.ReferenceEquals(i, largest))))
        match items with
        | [] -> oneRow, conjuncts
        | (first, firstRelations) :: others ->
            let mutable plan = first
            let mutable joined = firstRelations
            let mutable remaining = others
            let mutable pending = conjuncts
            while not remaining.IsEmpty do
                let keysWith (relations: SqlRelation list) =
                    pending |> List.choose (fun c -> equiKey joined relations c |> Option.map (fun k -> c, k))
                let next =
                    remaining
                    |> List.tryPick (fun (p, rs) ->
                        match keysWith rs with
                        | [] -> None
                        | keys -> Some(p, rs, keys))
                match next with
                | Some(p, rs, keys) ->
                    plan <- join plan p (keys |> List.map snd) JoinKind.Inner
                    joined <- joined @ rs
                    let used = keys |> List.map fst
                    pending <- pending |> List.filter (fun c -> not (used |> List.exists (fun u -> obj.ReferenceEquals(u, c))))
                    remaining <- remaining |> List.filter (fun (q, _) -> not (obj.ReferenceEquals(q, p)))
                | None ->
                    let p, rs = remaining.Head
                    plan <- LogicalPlan.Join(plan, p, [], [], JoinKind.Cross, None, JoinKeyCoalescing.KeepBoth, false, true)
                    joined <- joined @ rs
                    remaining <- remaining.Tail
            plan, pending

    // ----------------------------------------------------------------------------------------------------------
    // SELECT
    // ----------------------------------------------------------------------------------------------------------

    and private bindSelect (t: SqlTranslation) (env: SqlEnvironment) (s: SqlSelect) (orderBy: SqlOrderItem list) : SqlBound =
        let s, orderBy = namedWindows t s orderBy
        let from =
            s.From
            |> List.fold
                (fun (items, conditions) ref ->
                    match ref with
                    // The joins of one item are planned together, then joined with the other items.
                    | SqlTableRef.Join _ when not (holdsLateral ref) -> items @ [ flatten t env ref ], conditions
                    | _ -> extend t env (items, conditions) ref)
                ([], [])
            |> FromNode.Group
        let relations = relationsOf from
        // Two FROM items under one name are ambiguous wherever they are named.
        relations
        |> List.choose (fun r -> r.Name |> Option.map (fun last -> SqlNameText.shown r.Path, last))
        |> List.groupBy (fun (path, _) -> path.ToUpperInvariant())
        |> List.tryFind (fun (_, ns) -> ns.Length > 1)
        |> Option.iter (fun (_, ns) -> fail t (snd ns.[1]).Span $"The name {fst ns.[1]} is given to two tables in this FROM" (Some "Give one of them another alias."))
        let scope = { Relations = relations; Outer = env.Outer }
        // The name an item gives itself is read by the items behind it, WHERE and HAVING (the last of two alike), where no column has it.
        let s =
            let mutable named: (SqlIdentifier * SqlExpr) list = []
            let read (e: SqlExpr) =
                let given (name: SqlName) =
                    match SqlNames.resolve scope name with
                    | SqlResolution.NotFound _
                    | SqlResolution.NoRelation _ ->
                        named
                        |> List.tryFind (fun (alias, _) -> SqlNames.matches name.Head alias.Text)
                        |> Option.map (fun (_, e) -> name.Tail |> List.fold (fun (whole: SqlExpr) field -> { whole with Kind = SqlExprKind.Field(whole, field) }) e)
                    | _ -> None
                if named.IsEmpty then e else substitute given e
            let items =
                s.Items
                |> List.map (fun item ->
                    match ofItem read item, item with
                    // (An item that is such a name alone keeps it.)
                    | SqlSelectItem.Expr(e, None), SqlSelectItem.Expr(({ Kind = SqlExprKind.Column name } as written), None) when e <> written -> SqlSelectItem.Expr(e, Some(List.last name))
                    | (SqlSelectItem.Expr(e, Some alias) as item), _ ->
                        named <- (alias, e) :: named
                        item
                    | item, _ -> item)
            { s with Items = items; Where = Option.map read s.Where; Having = Option.map read s.Having }
        // The lists UNNEST takes apart in SELECT and ORDER BY, each with the column of its items: one list is taken apart once.
        let unnests = ResizeArray<ScalarExpr * SqlValue>()
        let itemOf (list: SqlValue) =
            match unnests |> Seq.tryFind (fun (known, _) -> known = list.Expr) with
            | Some(_, item) -> item
            | None ->
                let itemType = match SqlTypes.classify list.Type with SqlTypeClass.List itemType -> itemType | _ -> failwith "[Samidare Bug] UNNEST of no list."
                let item = { Expr = col (t.Fresh "unnest"); Type = itemType }
                unnests.Add((list.Expr, item))
                item
        let binderFor aggregates windows =
            { Text = t.Text
              Scope = scope
              Aggregates = aggregates
              WindowsRefused = windows
              Unnests = SqlUnnests.Items itemOf
              Subquery = subquery t env
              NextScope = t.NextScope
              WindowRefusal = t.WindowRefusal
              Known = Map.empty
              Zone = t.Zone
              Catalog = t.Catalog
              Once = None }
        // `x IN @ids` of many values, a condition of its own: a table of them is joined, not each row tested against a list the plan holds. (The rows
        // are the same: IN means the same of a query's rows.)
        let rec listsAsTables (e: SqlExpr) : SqlExpr =
            Depth.check ()
            match e.Kind with
            | SqlExprKind.Binary(SqlBinaryOp.And, a, b) -> { e with Kind = SqlExprKind.Binary(SqlBinaryOp.And, listsAsTables a, listsAsTables b) }
            | SqlExprKind.InList({ Kind = SqlExprKind.Column _ } as x, [ { Kind = SqlExprKind.ListParameter list } as item ], negated) ->
                let isKey =
                    let v = SqlExpressions.bind (binderFor (SqlAggregates.Refused "in WHERE") (Some "in WHERE")) x
                    match SqlTypes.classify v.Type, SqlTypes.classify list.ItemType with
                    | SqlTypeClass.String, SqlTypeClass.String
                    | SqlTypeClass.Date, SqlTypeClass.Date
                    | SqlTypeClass.Uuid, SqlTypeClass.Uuid
                    | SqlTypeClass.Integer(_, true), SqlTypeClass.Integer(_, true) -> true
                    | _ -> false
                match (if isKey then t.ListTable list else None) with
                | Some name ->
                    let query = SqlParser.parseQuery SqlDialect.Standard "SELECT * FROM t"
                    let query =
                        match query.Body with
                        | SqlQueryBody.Select select ->
                            { query with Body = SqlQueryBody.Select { select with From = [ SqlTableRef.Table([ { Text = name; Quoted = true; Span = item.Span } ], None, None, item.Span) ] } }
                        | _ -> query
                    { e with Kind = SqlExprKind.InSubquery(x, query, negated) }
                | None -> e
            | _ -> e
        let where =
            s.Where
            |> Option.map (if env.Outer.IsNone then listsAsTables else id)
            |> Option.map (fun w ->
                let v = SqlExpressions.bind (binderFor (SqlAggregates.Refused "in WHERE") (Some "in WHERE")) w
                match SqlTypes.classify v.Type with
                | SqlTypeClass.Boolean -> twoValuedInUnderOr v.Expr
                | SqlTypeClass.Null -> (match v.Expr with ScalarExpr.Literal _ -> ScalarExpr.Literal(LiteralValue.Bool false) | worked -> SqlConversions.nullAs LogicalTypes.Boolean worked)
                | _ -> fail t w.Span $"WHERE needs a condition, not a value of type {SqlTypes.display v.Type}" None)
        // The FROM joined with the WHERE's conjuncts taken where they apply; the rest (a correlation with the query
        // around, a condition reading no column) filter the joined rows.
        let conjuncts = where |> Option.map (FilterShapes.conjuncts >> factorOrs) |> Option.defaultValue []
        let input, leftover = build t from conjuncts
        if leftover.IsEmpty && env.Outer.IsNone then recordJoinCore t from conjuncts input
        let input = if leftover.IsEmpty then input else LogicalPlan.Filter(input, conjoin leftover)

        let selectExprs = s.Items |> List.choose (function SqlSelectItem.Expr(e, alias) -> Some(e, alias) | _ -> None)
        let aggregating =
            not s.GroupBy.IsEmpty || s.Having.IsSome
            || (let contains = SqlCalls.containsAggregateIn (Dictionary<SqlExpr, bool>(HashIdentity.Reference))
                selectExprs |> List.exists (fst >> contains)
                || orderBy |> List.exists (fun o -> contains o.Expr)
                || s.DistinctOn |> List.exists contains
                || s.Qualify |> Option.exists contains)

        // The value each SELECT item names, bound by `bindItem`, and the plan the items are evaluated over.
        let outputsOf (bindItem: SqlExpr -> SqlValue) =
            /// The columns of a star but for those EXCLUDE names, those REPLACE names with their new values.
            let changed (star: string) (changes: SqlStarChanges) (span: SqlSpan) (columns: (string * SqlValue * SqlExpr option) list) =
                for name, clause in (changes.Exclude |> List.map (fun n -> n, "EXCLUDE")) @ (changes.Replace |> List.map (fun (_, n) -> n, "REPLACE")) @ (changes.Rename |> List.map (fun (n, _) -> n, "RENAME")) do
                    if columns |> List.forall (fun (column, _, _) -> not (SqlNames.matches name column)) then
                        let hint = SqlNames.suggest name.Text (columns |> List.map (fun (column, _, _) -> column)) |> Option.map (fun n -> $"Did you mean {n}?")
                        fail t name.Span $"{clause} names {name.Text}, which is no column of {star}" hint
                let kept = columns |> List.filter (fun (column, _, _) -> changes.Exclude |> List.forall (fun name -> not (SqlNames.matches name column)))
                if kept.IsEmpty then fail t span $"EXCLUDE leaves no column of {star}" None
                kept
                |> List.map (fun (column, v, e) ->
                    match changes.Replace |> List.tryFind (fun (_, name) -> SqlNames.matches name column) with
                    | Some(replacement, _) -> column, bindItem replacement, Some replacement
                    | None ->
                        match changes.Rename |> List.tryFind (fun (name, _) -> SqlNames.matches name column) with
                        | Some(_, name) -> name.Text, v, e
                        | None -> column, v, e)
            s.Items
            |> List.collect (fun item ->
                match item with
                // `unnest(s)`: the fields of a struct as columns; of a list with max_depth or recursive those of its items, and of the structs in them.
                | SqlSelectItem.Expr({ Kind = SqlExprKind.Function(SqlCalls.Unnest(list, depth) as call) } as e, alias) when SqlCalls.rowCalls list = 0 ->
                    let bound = bindItem list
                    let struct (lists, taken, left) = SqlConversions.unnestLevels bound.Type depth
                    if lists > 1 && (s.Items |> List.sumBy (function SqlSelectItem.Expr(e, _) -> SqlCalls.rowCalls e | _ -> 0)) > 1 then
                        fail t e.Span "UNNEST of lists within lists cannot lie beside another one: which of its items goes with which row is not said" (Some "Unnest one of them in a query in FROM.")
                    let rec fieldsOf (whole: SqlExpr) (ofType: LogicalType) (left: int) =
                        match SqlTypes.classify ofType with
                        | SqlTypeClass.Struct fields when left > 0 ->
                            Some(
                                fields
                                |> List.collect (fun (field, fieldType) ->
                                    let read = { whole with Kind = SqlExprKind.Field(whole, { Text = field; Quoted = true; Span = e.Span }) }
                                    fieldsOf read fieldType (left - 1) |> Option.defaultWith (fun () -> [ field, bindItem read, Some read ]))
                            )
                        | _ -> None
                    let items =
                        if lists = 0 then list
                        else { e with Kind = SqlExprKind.Function { call with Arguments = [ list; { list with Kind = SqlExprKind.Literal(SqlLiteral.Integer(string lists)) } ] } }
                    fieldsOf items taken left |> Option.defaultWith (fun () -> [ displayName t e alias, bindItem e, Some e ])
                | SqlSelectItem.Expr(e, alias) -> [ displayName t e alias, bindItem e, Some e ]
                // `s.*`, `t.s.*`: the fields of a struct, where no table has the name.
                | SqlSelectItem.Wildcard(Some name, changes, span) when
                    not (SqlNames.within relations name |> List.exists (fun (_, length) -> length = name.Length))
                    && not (name.Tail.IsEmpty && relations |> List.exists (fun r -> r.Name |> Option.exists (fun n -> SqlNames.matches name.Head n.Text)))
                    && (name.Length > 1 || not (SqlNames.resolve scope name).IsNotFound)
                    ->
                    let whole = { Kind = SqlExprKind.Column name; Span = span }
                    match SqlTypes.classify (bindItem whole).Type with
                    | SqlTypeClass.Struct fields ->
                        [ for field, _ in fields do
                              let read = { whole with Kind = SqlExprKind.Field(whole, { Text = field; Quoted = true; Span = span }) }
                              field, bindItem read, Some read ]
                        |> changed ((name |> List.map _.Text |> String.concat ".") + ".*") changes span
                    | _ ->
                        let shown = name |> List.map (fun n -> n.Text) |> String.concat "."
                        fail t span $"{shown}.* reads the fields of a struct, and {shown} is {SqlTypes.display (bindItem whole).Type}" None
                | SqlSelectItem.Wildcard(qualifier, changes, span) ->
                    if aggregating then fail t span "SELECT * cannot be used with GROUP BY or aggregates" (Some "Name the columns.")
                    let reached =
                        match qualifier with
                        | None -> relations
                        | Some name ->
                            let named =
                                match name with
                                | [ q ] -> relations |> List.filter (fun r -> r.Name |> Option.exists (fun n -> SqlNames.matches q n.Text))
                                | _ -> SqlNames.within relations name |> List.map fst
                            let shown = SqlNameText.shown name
                            match named with
                            | [] -> fail t span $"No table or alias named {shown} in this query" None
                            | [ r ] -> [ r ]
                            | many ->
                                let choices = many |> List.map (fun r -> SqlNameText.shown r.Path + ".*") |> String.concat " or "
                                fail t span $"{shown}.* is ambiguous: it could be {choices}" (Some "Give one of the tables an alias.")
                    if reached.IsEmpty then fail t span "SELECT * needs a FROM" None
                    [ for r in reached do
                          for c in r.Columns do
                              if c.Unqualified || qualifier.IsSome then c.Name, { Expr = col c.Internal; Type = c.Type }, None ]
                    |> changed (match qualifier with Some q -> (q |> List.map _.Text |> String.concat ".") + ".*" | None -> "*") changes span)

        let mutable grouped: (LogicalPlan -> LogicalPlan) option = None
        /// Without GROUP BY keys: the aggregates written into an expression in place of their columns.
        let mutable keylessInline: (ScalarExpr -> ScalarExpr) option = None
        let selectBinder =
            if not aggregating then binderFor (SqlAggregates.Refused "here") None
            else
                // Grouping keys: GROUP BY items bound over the input; a name that is no input column may be a SELECT alias.
                let keyBinder = binderFor (SqlAggregates.Refused "in GROUP BY") (Some "in GROUP BY")
                let keys = ResizeArray<ScalarExpr * SqlValue>()
                let keyIndex (v: SqlValue) =
                    match keys |> Seq.tryFindIndex (fun (k, _) -> k = v.Expr) with
                    | Some i -> i
                    | None ->
                        keys.Add((v.Expr, { Expr = col (t.Fresh "key"); Type = v.Type }))
                        keys.Count - 1
                let bindKey (e: SqlExpr) =
                    let aliasOf (name: SqlName) =
                        match name with
                        | [ n ] ->
                            match SqlNames.resolve scope name with
                            | SqlResolution.NotFound _ ->
                                selectExprs |> List.tryFind (fun (_, a) -> a |> Option.exists (fun a -> SqlNames.matches n a.Text)) |> Option.map fst
                            | _ -> None
                        | _ -> None
                    let target =
                        match e.Kind, integerLiteral e with
                        | _, Some n ->
                            if n < 1L || n > int64 selectExprs.Length then fail t e.Span $"GROUP BY {n} is not a SELECT item position" None
                            fst selectExprs.[int n - 1]
                        | SqlExprKind.Column name, _ -> aliasOf name |> Option.defaultValue e
                        | _ -> e
                    keyIndex (SqlExpressions.bind keyBinder target)
                /// The key sets an item groups by (several for ROLLUP, CUBE and GROUPING SETS).
                let rec setsOf (item: SqlGroupingItem) : int list list =
                    match item with
                    | SqlGroupingItem.Expr e -> [ [ bindKey e ] ]
                    // (An item of literals alone is one value whatever the groups are; with no other item all rows are one group.)
                    | SqlGroupingItem.All _ ->
                        let rec readsRow (e: SqlExpr) =
                            match e.Kind with
                            | SqlExprKind.Column _
                            | SqlExprKind.Exists _
                            | SqlExprKind.ScalarSubquery _
                            | SqlExprKind.InSubquery _
                            | SqlExprKind.Quantified _ -> true
                            | _ -> SqlCalls.children e |> List.exists readsRow
                        [ selectExprs |> List.filter (fun (e, _) -> readsRow e && not (SqlCalls.containsAggregate e)) |> List.map (fun (e, _) -> keyIndex (SqlExpressions.bind keyBinder e)) ]
                    | SqlGroupingItem.Set(es, _) -> [ es |> List.map bindKey ]
                    | SqlGroupingItem.Rollup(items, _) ->
                        let parts = items |> List.map (fun i -> List.concat (setsOf i))
                        [ for n in parts.Length .. -1 .. 0 -> List.concat (List.take n parts) ]
                    | SqlGroupingItem.Cube(items, span) ->
                        let parts = items |> List.map (fun i -> List.concat (setsOf i))
                        if parts.Length > 12 then fail t span "CUBE of more than 12 elements is not supported" None
                        [ for mask in (1 <<< parts.Length) - 1 .. -1 .. 0 ->
                              parts |> List.indexed |> List.filter (fun (i, _) -> mask &&& (1 <<< (parts.Length - 1 - i)) <> 0) |> List.collect snd ]
                    | SqlGroupingItem.GroupingSets(items, _) -> items |> List.collect setsOf
                let sets =
                    s.GroupBy
                    |> List.fold (fun acc item -> [ for a in acc do for b in setsOf item -> a @ b ]) [ [] ]
                    |> List.map List.distinct
                let keyCount = keys.Count
                let plainGrouping = sets |> List.forall (fun set -> set.Length = keyCount)
                let aggregates = ResizeArray<string * SqlValue>()
                let known = Dictionary<ScalarExpr, SqlValue>() // each aggregate once, and the value that holds it
                let groupingColumns = Dictionary<int, string>()
                let grouping =
                    { Keys = List.ofSeq keys
                      Aggregate =
                        fun v ->
                            match known.TryGetValue v.Expr with
                            | true, held -> held
                            | _ ->
                                let name = t.Fresh "agg"
                                aggregates.Add((name, v))
                                let held = { Expr = col name; Type = v.Type }
                                known.Add(v.Expr, held)
                                held
                      GroupingOf =
                        fun index ->
                            if plainGrouping then None
                            else
                                let name =
                                    match groupingColumns.TryGetValue index with
                                    | true, n -> n
                                    | _ ->
                                        let n = t.Fresh "grouping"
                                        groupingColumns.[index] <- n
                                        n
                                Some { Expr = col name; Type = LogicalTypes.Int32 }
                      Once = SqlBoundOnce() }
                let keyName (v: SqlValue) = match v.Expr with ScalarExpr.Column n -> n | _ -> invalidOp "key"
                if keys.Count = 0 then
                    // (Asked once all are there.)
                    let byName = lazy (aggregates |> Seq.map (fun (n, v) -> KeyValuePair(n, v.Expr)) |> Dictionary<string, ScalarExpr>)
                    keylessInline <- Some(ScalarExprOps.substitute (fun name -> match byName.Value.TryGetValue name with | true, e -> Some e | _ -> None))
                grouped <-
                    Some(fun input ->
                        let keyList = List.ofSeq keys
                        let aggs = aggregates |> Seq.map (fun (n, v) -> n, v.Expr) |> List.ofSeq
                        if keyList.IsEmpty then
                            LogicalPlan.Project(input, (if aggs.IsEmpty then [ "one", ScalarExpr.Aggregation(AggKind.Len, None, false) ] else aggs))
                        elif plainGrouping then
                            LogicalPlan.GroupBy(input, keyList |> List.map (fun (e, v) -> ScalarExpr.Alias(e, keyName v)), aggs, None, false)
                        else
                            let levels =
                                sets
                                |> List.map (fun set ->
                                    let literals =
                                        groupingColumns
                                        |> Seq.map (fun kv -> kv.Value, ScalarExpr.Literal(LiteralValue.Int32(if List.contains kv.Key set then 0 else 1)))
                                        |> Map.ofSeq
                                    set, literals)
                            let spec =
                                { KeyAliases = keyList |> List.map (fun (e, v) -> keyName v, e)
                                  Aggs = aggs
                                  Levels = levels
                                  OutputColumns = (keyList |> List.map (snd >> keyName)) @ (aggs |> List.map fst) @ (groupingColumns.Values |> List.ofSeq)
                                  LevelMerges = None
                                  MaintainOrder = false }
                            LogicalPlan.GroupingSets(input, spec))
                binderFor (SqlAggregates.Grouped grouping) None

        let outputs = outputsOf (SqlExpressions.bind selectBinder)
        let having =
            s.Having
            |> Option.map (fun h ->
                let v = SqlExpressions.bind { selectBinder with WindowsRefused = Some "in HAVING" } h
                match SqlTypes.classify v.Type with
                | SqlTypeClass.Boolean -> twoValuedInUnderOr v.Expr
                | _ -> fail t h.Span "HAVING needs a condition" None)

        // ORDER BY: a position, an output's name, or an expression (SELECT aliases in it stand for their expressions).
        let outputNames = outputs |> List.map (fun (name, _, _) -> name)
        let aliasExpr (name: SqlName) =
            match name with
            // (`s.a`: the field a of the item s, where the FROM has neither a table s nor such a column.)
            | n :: fields when fields.IsEmpty || not (SqlNames.resolve scope name).IsFound ->
                match outputs |> List.filter (fun (o, _, e) -> e.IsSome && SqlNames.matches n o) with
                | (_, _, Some e) :: _ -> Some(fields |> List.fold (fun (whole: SqlExpr) field -> { whole with Kind = SqlExprKind.Field(whole, field) }) e)
                | _ -> None
            | _ -> None
        let hidden = ResizeArray<string * SqlValue>()
        // (DISTINCT ON reads its expressions as ORDER BY does: `clause` names the one.)
        let placed (clause: string) (e: SqlExpr) =
            let output =
                match integerLiteral e, e.Kind with
                | Some n, _ ->
                    if n < 1L || n > int64 outputs.Length then fail t e.Span $"{clause} {n} is not a column position (1 to {outputs.Length})" None
                    Some(int n - 1)
                | None, SqlExprKind.Column [ n ] ->
                    match outputNames |> List.indexed |> List.filter (fun (_, o) -> SqlNames.matches n o) with
                    | [ (i, _) ] -> Some i
                    | (i, _) :: more when more |> List.forall (fun (j, _) -> let (_, a, _), (_, b, _) = outputs.[i], outputs.[j] in a.Expr = b.Expr) -> Some i
                    | _ :: _ -> fail t e.Span $"{clause} {n.Text} could be more than one SELECT item" None
                    | [] -> None
                | _ -> None
            match output with
            | Some i -> Choice1Of2 i
            | None ->
                let v = SqlExpressions.bind selectBinder (substitute aliasExpr e)
                match outputs |> List.tryFindIndex (fun (_, o, _) -> o.Expr = v.Expr), hidden |> Seq.tryFind (fun (_, h) -> h.Expr = v.Expr) with
                | Some i, _ -> Choice1Of2 i
                | None, Some(name, _) -> Choice2Of2 name
                | None, None ->
                    if s.Distinct && s.DistinctOn.IsEmpty then fail t e.Span "With SELECT DISTINCT, ORDER BY expressions must appear in the select list" None
                    let name = t.Fresh "sort"
                    hidden.Add((name, v))
                    Choice2Of2 name
        let orders = orderedByAll outputs.Length orderBy |> List.map (fun item -> placed "ORDER BY" item.Expr, item)
        let distinctOn = s.DistinctOn |> List.map (placed "DISTINCT ON")

        // QUALIFY: a condition over the rows as selected, a hidden item the rows are filtered by (SELECT aliases in it
        // stand for their expressions).
        let qualify =
            s.Qualify
            |> Option.map (fun q ->
                // (A column of the FROM comes before a SELECT item of its name, as in GROUP BY.)
                let aliasOrColumn (name: SqlName) =
                    match SqlNames.resolve scope name with
                    | SqlResolution.Found _
                    | SqlResolution.Ambiguous _ -> None
                    | _ -> aliasExpr name
                let v = SqlExpressions.bind { selectBinder with Unnests = SqlUnnests.Refused "in QUALIFY" } (substitute aliasOrColumn q)
                match SqlTypes.classify v.Type with
                | SqlTypeClass.Boolean ->
                    let name = t.Fresh "qualify"
                    let condition = { v with Expr = twoValuedInUnderOr v.Expr }
                    // (The lists taken apart are those of the rows it leaves: it is no item beside theirs.)
                    if unnests.Count = 0 then hidden.Add((name, condition))
                    name, condition.Expr
                | _ -> fail t q.Span "QUALIFY needs a condition" None)

        // The plan: input, grouping, HAVING, the items (and hidden sort keys), QUALIFY, DISTINCT, ORDER BY.
        let columns = outputs |> List.map (fun (name, v, _) -> { Name = name; Internal = t.Fresh name; Type = v.Type })
        let items = (List.map2 (fun (o: SqlOutput) (_, v: SqlValue, _) -> o.Internal, v.Expr) columns outputs) @ (hidden |> Seq.map (fun (n, v) -> n, v.Expr) |> List.ofSeq)
        let projected =
            // Aggregates without GROUP BY keys, each item over them: one Project of the items with the aggregates written
            // in (the shape a scalar subquery's aggregate takes, which the Decorrelation pass reads).
            let inlined =
                match keylessInline with
                // A window reads the row the aggregates give, and so may what is worked out for each item of a list.
                // (So does a subquery that reads one of them as its outer row's: `(sum(x), 1) IN (SELECT ...)`.)
                | Some writeIn when unnests.Count = 0 && having.IsNone && qualify.IsNone && not (items |> List.exists (fun (_, e) -> ScalarExprOps.containsWindow e || ScalarExprOps.subqueries e |> List.exists (fun (scope, plan, _) -> not (LogicalPlanOps.outerColumns scope plan).IsEmpty) || not (ScalarExprOps.elementsReadOfRow e).IsEmpty)) ->
                    let items = items |> List.map (fun (n, e) -> n, writeIn e)
                    if items |> List.forall (snd >> ScalarExprOps.aggregatesRows) then Some(LogicalPlan.Project(input, items)) else None
                | _ -> None
            match inlined with
            | Some plan -> plan
            | None ->
                let source = match grouped with Some g -> g input | None -> input
                let source = match having with Some h -> LogicalPlan.Filter(source, h) | None -> source
                // A window that reads another one's value (nth_value) reads it as a column, worked out beneath.
                let beneath = ResizeArray<string * ScalarExpr>()
                let rec lifted (inWindow: bool) (e: ScalarExpr) =
                    match e with
                    | ScalarExpr.Window _ when inWindow ->
                        let window = ScalarExprOps.mapChildren (lifted true) e
                        match beneath |> Seq.tryFind (fun (_, w) -> w = window) with
                        | Some(name, _) -> col name
                        | None ->
                            let name = t.Fresh "window"
                            beneath.Add((name, window))
                            col name
                    | _ -> ScalarExprOps.mapChildren (lifted (inWindow || e.IsWindow)) e
                let items = items |> List.map (fun (n, e) -> n, lifted false e)
                let unnests = unnests |> Seq.map (fun (list, item) -> lifted false list, item) |> List.ofSeq
                let qualify = qualify |> Option.map (fun (name, condition) -> name, lifted false condition)
                let source = if beneath.Count = 0 then source else LogicalPlan.WithColumns(source, List.ofSeq beneath)
                if unnests.IsEmpty then LogicalPlan.Project(source, items)
                else
                    // UNNEST: the windows and QUALIFY see the rows as they are, the items are worked out over those repeated for the lists' items.
                    let windows = ResizeArray<string * ScalarExpr>()
                    let rec overWindows (e: ScalarExpr) =
                        match e with
                        | ScalarExpr.Window _ ->
                            match windows |> Seq.tryFind (fun (_, w) -> w = e) with
                            | Some(name, _) -> col name
                            | None ->
                                let name = t.Fresh "window"
                                windows.Add((name, e))
                                col name
                        | _ -> ScalarExprOps.mapChildren overWindows e
                    let items = items |> List.map (fun (n, e) -> n, overWindows e)
                    let lists = [ for list, item in unnests -> (match item.Expr with ScalarExpr.Column n -> n | _ -> invalidOp "item"), overWindows list, item.Type ]
                    let read = (items |> List.map (snd >> reads)) @ (lists |> List.map (fun (_, list, _) -> reads list)) |> Set.unionMany
                    let ofItems = lists |> List.map (fun (name, _, _) -> name) |> Set.ofList
                    let kept = Set.difference read ofItems |> Set.toList
                    let made = Seq.toList windows
                    let ofRows = kept |> List.filter (fun c -> made |> List.forall (fun (name, _) -> name <> c)) |> List.map (fun c -> c, col c)
                    let source =
                        match qualify with
                        | Some(name, condition) -> LogicalPlan.Filter(LogicalPlan.Project(source, ofRows @ made @ [ name, condition ]), col name)
                        | None when made.IsEmpty -> source
                        | None -> LogicalPlan.Project(source, ofRows @ made)
                    LogicalPlan.Project(takenApart t kept lists None false source, items)
        let projected = match qualify with Some(name, _) when unnests.Count = 0 -> LogicalPlan.Filter(projected, col name) | _ -> projected
        // (With DISTINCT, the rows are distinct by their items: the hidden condition is true on every row left.)
        let distinct = if s.Distinct && distinctOn.IsEmpty then LogicalPlan.Distinct(projected, None, DistinctKeep.Any, false) else projected
        let nameOf = function Choice1Of2 i -> columns.[i].Internal | Choice2Of2 name -> name
        let sorted =
            if orders.IsEmpty then distinct
            else
                let sortOrders =
                    orders
                    |> List.map (fun (target, item) -> sortOrder item (col (nameOf target)))
                LogicalPlan.Sort(distinct, sortOrders)
        // DISTINCT ON: of the rows alike in its expressions the first as they are sorted, which keep that order.
        let sorted =
            if distinctOn.IsEmpty then sorted
            else LogicalPlan.Distinct(sorted, Some(distinctOn |> List.map nameOf |> List.distinct), DistinctKeep.First, not orders.IsEmpty)
        let plan = if hidden.Count = 0 then sorted else LogicalPlan.Project(sorted, columns |> List.map (fun c -> c.Internal, col c.Internal))
        { Plan = plan; Columns = columns }

    // ----------------------------------------------------------------------------------------------------------
    // Statements
    // ----------------------------------------------------------------------------------------------------------

    /// Query blocks joining the same tables on the same equalities and differing in their other conditions (TPC-DS
    /// Q88's eight half-hour counts, Q90's two) share one join of the unfiltered tables, which each block filters by its
    /// own conditions. The optimizer filters the shared join by the disjunction of the blocks' conditions
    /// (SharedConsumerFilters) and moves into its tables what they have in common, so the fact table is read and joined
    /// once instead of once per block. A join of one block alone stays as it was bound.
    let private shareJoinCores (t: SqlTranslation) (plan: LogicalPlan) : LogicalPlan =
        let replacements = Dictionary<LogicalPlan, LogicalPlan>(HashIdentity.Reference)
        for uses in t.JoinCores.Values do
            if uses.Count >= 2 then
                let first = uses.[0]
                // Each table joins on all its equalities with the tables before it, so none is left over; should one
                // be, it filters the join as `build` would.
                let core, cycle = joinGreedy t first.Tables first.Keys
                let shared = LogicalPlan.Shared(t.NextShared(), (if cycle.IsEmpty then core else LogicalPlan.Filter(core, conjoin cycle)))
                let columnsOf (u: SqlJoinCore) = u.Tables |> List.collect (snd >> List.collect (fun r -> r.Columns |> List.map (fun c -> c.Internal)))
                for u in uses do
                    // The same tables in the same order: the columns match by position.
                    let source =
                        if obj.ReferenceEquals(u, first) then shared
                        else LogicalPlan.Project(shared, List.map2 (fun mine theirs -> mine, col theirs) (columnsOf u) (columnsOf first))
                    replacements.[u.Bound] <- if u.Filters.IsEmpty then source else LogicalPlan.Filter(source, conjoin u.Filters)
        if replacements.Count = 0 then
            plan
        else
            // A common table expression's plan sits under each of its references: rewritten once.
            let rewritten = Dictionary<LogicalPlan, LogicalPlan>(HashIdentity.Reference)
            let rec swap (p: LogicalPlan) =
                match replacements.TryGetValue p with
                | true, replacement -> replacement
                | _ ->
                    match rewritten.TryGetValue p with
                    | true, done' -> done'
                    | _ ->
                        let r = LogicalPlanOps.mapInputs swap p
                        rewritten.[p] <- r
                        r
            swap plan

    /// Translates a query to an IR plan: parsed, bound, its columns named as the query names them (a name given twice
    /// takes `_1`, `_2` suffixes), its subqueries replaced by joins. For an engine that does not run window
    /// frames, a window that has no other form is refused.
    let rec translate (catalog: ISqlCatalog) (supportsAssertions: bool) (runsWindowFrames: bool) (text: string) : SqlPlan =
        translateParsed catalog supportsAssertions runsWindowFrames "" (fun _ -> None) (fun _ plan -> struct (plan, [||])) (readOnlyDict []) text (SqlParser.parseQuery SqlDialect.Standard text)

    /// `translate` of a text already parsed, the names of its columns marked with `marker` (see SqlTranslation.Fresh); `listTable` makes the table of a
    /// list worth one; `files` are those the text reads as tables, opened, by where they stand in it.
    and translateParsed (catalog: ISqlCatalog) (supportsAssertions: bool) (runsWindowFrames: bool) (marker: string) (listTable: SqlListParameter -> ILogicalTableSource option)
        (optimize: SourceBinding array -> LogicalPlan -> struct (LogicalPlan * int array)) (files: IReadOnlyDictionary<int, ILogicalTableSource>) (text: string) (query: SqlQuery) : SqlPlan =
        let t = SqlTranslation(text, catalog, supportsAssertions, runsWindowFrames, marker, listTable, optimize, Files = files)
        // (Of a query in parentheses alone its own is the query's.)
        let rec isOrdered (q: SqlQuery) =
            not q.OrderBy.IsEmpty || (match q.Body with SqlQueryBody.Nested inner -> isOrdered inner | _ -> false)
        let bound = bindQuery t { Ctes = []; Outer = None; Barred = []; Later = []; Defining = None } query
        LogicalPlanOps.expectDepth bound.Plan
        let seen = Dictionary<string, int>(StringComparer.OrdinalIgnoreCase)
        let names =
            bound.Columns
            |> List.map (fun c ->
                match seen.TryGetValue c.Name with
                | true, n ->
                    seen.[c.Name] <- n + 1
                    $"{c.Name}_{n}"
                | _ ->
                    seen.[c.Name] <- 1
                    c.Name)
        let plan = LogicalPlan.Project(bound.Plan, List.map2 (fun name (c: SqlOutput) -> name, col c.Internal) names bound.Columns)
        let options: Passes.Decorrelation.Options = { Fresh = t.Fresh; SupportsAssertions = supportsAssertions; CanonicalSlot = Passes.Decorrelation.slotsAlike (fun () -> t.Sources) }
        match Passes.Decorrelation.tryPlan options (unshareSelectingBranches (shareJoinCores t plan)) with
        | Ok plan ->
            let plan, sources = PlannedTables.expand true (unshareSingle plan) t.Sources
            { Plan = unshareSingle plan; Sources = sources; Columns = List.map2 (fun name (c: SqlOutput) -> name, c.Type) names bound.Columns; InAnyOrder = not (isOrdered query) }
        | Error reason -> raise (SqlException($"This subquery is not supported: {reason}", text, query.Span, None))
