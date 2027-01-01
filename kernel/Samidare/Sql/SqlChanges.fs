namespace Kaminari.Samidare.Sql

open System
open Kaminari.Samidare.IR

/// What a statement that changes a table gives as the number of its rows.
type internal SqlCounted =
    | Nothing = 0
    /// The rows written.
    | Written = 1
    /// The rows with a value in the last column, SqlChanges.Mark, which is none of the table's. Of a table in an added catalog: all there are, each updated.
    | Marked = 2
    /// The rows that are no longer there. Of a table in an added catalog: all there are, each taken away.
    | Removed = 3

/// What ALTER TABLE changes of a table of an added catalog: none of its rows is written again. Columns by their names there.
[<RequireQualifiedAccess; NoEquality; NoComparison>]
type internal SqlOutsideAlteration =
    | AddColumn of name: string * LogicalType * comment: string option * SqlColumnPlace option
    | DropColumn of name: string
    | RenameColumn of name: string * after: string
    | ColumnType of name: string * LogicalType
    | DropNotNull of name: string
    /// The default as the table keeps it; None: it has none any more.
    | Default of name: string * text: string option
    | Comment of name: string * text: string
    | Move of name: string * SqlColumnPlace
    | AddConstraint of name: string * check: string
    | DropConstraint of name: string * ifExists: bool
    /// None: the table is clustered no more.
    | ClusterBy of SqlName list
    | SetProperties of (SqlIdentifier * string) list
    | UnsetProperties of SqlIdentifier list * ifExists: bool

/// What a statement does to a table of an added catalog, which writes it.
[<NoEquality; NoComparison>]
type internal SqlOutsideChange =
    { Target: SqlOutsideTarget
      /// Whether the table is made, in the place of one where there is such.
      Creates: bool
      /// Whether the statement says so: OR REPLACE.
      Replaces: bool
      Options: SqlTableOptions
      /// The table's columns that the statement gives no value for; of an UPDATE those alone that follow from the others.
      Left: string list
      /// What an UPDATE or a DELETE says of the rows it takes, and a MERGE of those that meet, as it is written.
      Condition: string
      /// What an ALTER TABLE changes, and nothing else of this is said then.
      Alteration: SqlOutsideAlteration option }

/// A table as a statement leaves it.
[<NoEquality; NoComparison>]
type internal SqlChange =
    { Name: string
      Columns: SqlTableColumn list
      /// Its rows; None: it has none. Of a table in an added catalog that an UPDATE or a DELETE changes: the rows taken alone, each with its place (SqlChanges.File, SqlChanges.Row), behind the values an UPDATE gives it.
      Rows: PlannedTable option
      /// Whether they come behind those there are.
      Appends: bool
      Counted: SqlCounted
      /// Where the statement names the table.
      Span: SqlSpan
      /// None: a table of this catalog's own.
      Outside: SqlOutsideChange option }

/// An UPDATE of some of a table's rows in two steps, so that only the batches with such a row are written again.
[<NoEquality; NoComparison>]
type internal SqlUpdate =
    { Name: string
      /// The numbers of the rows it takes, from 0, in the one column.
      Taken: PlannedTable
      /// What it makes of rows of the table that have one column more, SqlChanges.Mark: whether the row is taken. They come in the order of those.
      Changed: ILogicalTableSource -> SqlChange }

/// Statements that change the tables and views of a catalog, each as a query over the rows there are: what it gives are the rows there will be.
module internal SqlChanges =

    /// Names no text can write: of the table that is changed, of the rows it is given, of a column that tells the rows a statement takes, and of their numbers in the table.
    [<Literal>]
    let private Target = "\002target"
    [<Literal>]
    let private Source = "\002source"
    [<Literal>]
    let Mark = "\002mark"
    [<Literal>]
    let Number = "\002number"
    /// The place of a row of a table in an added catalog: the index of its file, and its number there.
    [<Literal>]
    let File = "\002file"
    [<Literal>]
    let Row = "\002row"
    /// Before the name of a column that follows from others: whether a row that MERGE gives has no value for it, and it is to be worked out.
    [<Literal>]
    let Unset = "\002unset."

    /// What the mark of a merged row says.
    [<Literal>]
    let Updated = 1
    [<Literal>]
    let Deleted = 2
    [<Literal>]
    let Inserted = 3
    /// Of a row that meets none of the source's (WHEN NOT MATCHED BY SOURCE).
    [<Literal>]
    let AloneUpdated = 4
    [<Literal>]
    let AloneDeleted = 5

    let private fail (text: string) (span: SqlSpan) reason hint = raise (SqlException(reason, text, span, Some hint))
    let private quoted (span: SqlSpan) (name: string) : SqlIdentifier = { Text = name; Quoted = true; Span = span }
    let private node (span: SqlSpan) kind : SqlExpr = { Kind = kind; Span = span }
    let private column (span: SqlSpan) (path: string list) = node span (SqlExprKind.Column(path |> List.map (quoted span)))
    let private literal (span: SqlSpan) (value: SqlLiteral) = node span (SqlExprKind.Literal value)
    /// A value as one of a column.
    let private toColumn (span: SqlSpan) (c: SqlTableColumn) (e: SqlExpr) = node span (SqlExprKind.ToColumn(e, c.Type, c.Name))
    let private nullOf (span: SqlSpan) (t: LogicalType) = node span (SqlExprKind.ToColumn(literal span SqlLiteral.Null, t, ""))
    let private numberOf (span: SqlSpan) (n: int) = literal span (SqlLiteral.Integer(string n))
    let private named (span: SqlSpan) (name: string) (e: SqlExpr) = SqlSelectItem.Expr(e, Some(quoted span name))
    let private case (span: SqlSpan) whens otherwise = node span (SqlExprKind.Case(None, whens, otherwise))
    let private noReads: SqlReads = { Files = []; Tables = [] }

    let private queryOf (span: SqlSpan) (body: SqlQueryBody) : SqlQuery =
        { With = []; Recursive = false; Body = body; OrderBy = []; Limit = None; Ties = false; Offset = None; Span = span }

    let private select (span: SqlSpan) (items: SqlSelectItem list) (from: SqlTableRef) (where: SqlExpr option) : SqlQuery =
        queryOf span (
            SqlQueryBody.Select
                { Distinct = false; DistinctOn = []; Items = items; From = [ from ]; Where = where; GroupBy = []; Having = None; Windows = []; Qualify = None; Span = span })

    let private every (span: SqlSpan) = SqlSelectItem.Wildcard(None, SqlStarChanges.None, span)
    let private tableAs (span: SqlSpan) (name: string) (alias: SqlIdentifier) = SqlTableRef.Table([ quoted span name ], None, Some { Name = alias; Columns = [] }, span)

    /// A query behind the common table expressions of its statement.
    let private behind (target: SqlTarget) (query: SqlQuery) : SqlQuery =
        if target.With.IsEmpty then query else { query with With = target.With @ query.With; Recursive = target.Recursive || query.Recursive }

    /// A query with the names written for its columns.
    let private renamed (q: SqlNamedQuery) : SqlQuery =
        if q.Columns.IsEmpty then q.Query
        else select q.Query.Span [ every q.Query.Span ] (SqlTableRef.Derived(q.Query, Some { Name = q.Name; Columns = q.Columns }, q.Query.Span)) None

    let private same (a: string) (b: string) = String.Equals(a, b, StringComparison.OrdinalIgnoreCase)

    // ----------------------------------------------------------------------------------------------------------
    // Tables and columns by name
    // ----------------------------------------------------------------------------------------------------------

    let private unknown (catalog: SqlCatalog) text (name: SqlIdentifier) (what: string) =
        let hint =
            match SqlNames.suggest name.Text (catalog :> ISqlCatalog).TableNames with
            | Some near -> $"Did you mean {near}?"
            | None -> if what = "view" then "CREATE VIEW makes one." else "CREATE TABLE makes one."
        fail text name.Span $"Unknown {what} {name.Text}" hint

    let private ofProgram text (name: SqlIdentifier) =
        fail text name.Span $"{name.Text} was added by the program, and SQL only reads it" $"A table of SQL's own is a copy: CREATE TABLE {name.Text}_copy AS SELECT * FROM {name.Text}."

    let private isCatalog text (name: SqlIdentifier) =
        fail text name.Span $"{name.Text} is a catalog that the program added" $"Give the table another name. The catalog's own are read as {name.Text}.sales, and in the program catalog.Remove(\"{name.Text}\") takes it away."

    /// The table a statement changes.
    let private made (catalog: SqlCatalog) text (name: SqlIdentifier) : string * SqlTableColumn list * ILogicalTableSource =
        match catalog.Find name with
        | [ (registered, SqlTable.Made(columns, source)) ] -> registered, columns, source
        | (_, SqlTable.View _) :: _ -> fail text name.Span $"{name.Text} is a view, which has no rows of its own" "Change the table it reads."
        | (_, SqlTable.Given _) :: _ -> ofProgram text name
        | (_, SqlTable.Catalog _) :: _ -> isCatalog text name
        | _ -> unknown catalog text name "table"

    /// Whether CREATE goes on, where there may be something of the name: a table in the place of a table, a view in that of a view.
    let private canMake (catalog: SqlCatalog) text (name: SqlIdentifier) (existing: SqlExisting) (isView: bool) : bool =
        match catalog.Find { name with Quoted = false }, existing with
        | [], _ -> true
        | (_, SqlTable.Catalog _) :: _, _ -> isCatalog text name
        | _, SqlExisting.Kept -> false
        | (_, SqlTable.Given _) :: _, SqlExisting.Replaced -> ofProgram text name
        | (_, table) :: _, _ ->
            let isOther = (match table with SqlTable.View _ -> true | _ -> false) <> isView
            let what, kind = match table with SqlTable.View _ -> "view", "VIEW" | _ -> "table", "TABLE"
            if isOther then fail text name.Span $"There is a {what} {name.Text}, and tables and views share their names" $"Take it away first: DROP {kind} {name.Text}."
            elif existing = SqlExisting.Replaced then true
            else fail text name.Span $"There is a {what} {name.Text}" $"CREATE OR REPLACE {kind} puts this one in its place, CREATE {kind} IF NOT EXISTS leaves that one."

    let private tryColumn (columns: SqlTableColumn list) (name: SqlIdentifier) = columns |> List.tryFind (fun c -> same c.Name name.Text)

    let private columnOf text (table: string) (columns: SqlTableColumn list) (name: SqlIdentifier) : SqlTableColumn =
        match tryColumn columns name with
        | Some found -> found
        | None ->
            let names = columns |> List.map _.Name
            let hint = match SqlNames.suggest name.Text names with Some near -> $"Did you mean {near}?" | None -> $"""Its columns: {String.Join(", ", names)}."""
            fail text name.Span $"The table {table} has no column {name.Text}" hint

    /// The columns with one at a place among them; the place by the names the table has.
    let private placed text table (columns: SqlTableColumn list) (c: SqlTableColumn) (place: SqlColumnPlace option) : SqlTableColumn list * SqlColumnPlace option =
        let others = columns |> List.filter (fun other -> other.Name <> c.Name)
        match place with
        | None -> others @ [ c ], None
        | Some SqlColumnPlace.First -> c :: others, place
        | Some(SqlColumnPlace.After name) ->
            let before = columnOf text table columns name
            if before.Name = c.Name then columns, place
            else
                let at = others |> List.findIndex (fun other -> other.Name = before.Name)
                List.insertAt (at + 1) c others, Some(SqlColumnPlace.After { name with Text = before.Name })

    // ----------------------------------------------------------------------------------------------------------
    // Values of columns
    // ----------------------------------------------------------------------------------------------------------

    /// A DEFAULT: a function without parameters, which keeps the functions it was made with; now() and random() are of each statement.
    let private defaultValue (reading: SqlReading) text (name: SqlIdentifier) (t: LogicalType) (e: SqlExpr) : SqlFunction =
        let body = node e.Span (SqlExprKind.ToColumn(e, t, name.Text))
        try SqlDefinedFunctions.ofDefinition reading text { Name = name; Replaces = false; Parameters = []; Returns = None; Body = body }
        with :? SqlException as refused ->
            fail text refused.Span $"The DEFAULT of {name.Text} is a value worked out without a row: {refused.Reason}" "It is made of values and functions: 0, 'open', now()."

    let private writtenIn (text: string) (e: SqlExpr) = text.Substring(e.Span.Start, e.Span.Length)
    let private writtenType (text: string) (t: SqlTypeName) = text.Substring(t.Span.Start, t.Span.Length)

    let private defined (reading: SqlReading) text (c: SqlColumnDefinition) : SqlTableColumn =
        let t = SqlDefinedFunctions.typeNamed text c.Type
        { Name = c.Name.Text; Type = t; NotNull = c.NotNull; Default = c.Default |> Option.map (defaultValue reading text c.Name t); DefaultText = c.Default |> Option.map (writtenIn text); Comment = c.Comment; Generated = false }

    /// What a column has where no value is given.
    let private defaultOf (reading: SqlReading) (span: SqlSpan) (c: SqlTableColumn) : SqlExpr =
        match c.Default with
        | None -> nullOf span c.Type
        | Some value ->
            let name = $"\002{c.Name}"
            reading.AddFunction(name, value)
            let call = { Name = [ quoted span name ]; Distinct = false; Star = false; Arguments = []; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None }
            // (Cast: the column may have been given another type since.)
            toColumn span c (node span (SqlExprKind.Function call))

    /// A value written for a column, which may be DEFAULT.
    let private given (reading: SqlReading) text (c: SqlTableColumn) (e: SqlExpr) : SqlExpr =
        match e.Kind with
        | SqlExprKind.Column [ { Text = word; Quoted = false } ] when same word "DEFAULT" ->
            if c.Generated then
                raise (SqlException($"The column {c.Name} is worked out of the row's others, and has no DEFAULT", text, e.Span, Some "Leave it out, and it is: INSERT INTO t (a, b) names the others."))
            defaultOf reading e.Span c
        | _ -> toColumn e.Span c e

    /// The values SET gives, by their columns' names as the table has them.
    let private assigned (reading: SqlReading) text table (columns: SqlTableColumn list) (set: SqlAssignments) : Map<string, SqlExpr> =
        set
        |> List.map (fun (name, e) ->
            let c = columnOf text table columns name
            if SqlCalls.containsAggregate e then
                fail text e.Span "SET takes a value of the row, and an aggregate is one of many rows" "Write it as a query: SET a = (SELECT max(b) FROM t)."
            c.Name, given reading text c e)
        |> Map.ofList

    /// The values of an INSERT for the columns it names, in the order of the table's columns.
    let private inserted (reading: SqlReading) text (span: SqlSpan) (columns: SqlTableColumn list) (taken: SqlTableColumn list) (values: SqlExpr list) : SqlExpr list =
        if values.Length <> taken.Length then
            let names = taken |> List.map _.Name |> String.concat ", "
            let plural n = if n = 1 then "" else "s"
            fail text span $"{values.Length} value{plural values.Length} for {taken.Length} column{plural taken.Length}: {names}" "Name the columns the values are for, INSERT INTO t (a, b); the others get their DEFAULT, or NULL."
        let byName = List.map2 (fun (c: SqlTableColumn) value -> c.Name, given reading text c value) taken values |> Map.ofList
        columns |> List.map (fun c -> byName |> Map.tryFind c.Name |> Option.defaultWith (fun () -> defaultOf reading span c))

    let private takenBy text table (columns: SqlTableColumn list) (names: SqlInsertColumns) =
        match names with
        | SqlInsertColumns.Named names -> names |> List.map (columnOf text table columns)
        | _ -> columns

    // ----------------------------------------------------------------------------------------------------------
    // Statements
    // ----------------------------------------------------------------------------------------------------------

    /// The table in an added catalog that a statement changes, and its columns.
    let private lookedUp (reading: SqlReading) : SqlOutsideTarget * SqlTableColumn list =
        match reading.Target with
        | Some({ Columns = Some columns } as target) -> target, columns
        | _ -> failwith "[Samidare Bug] The table of another catalog was not looked up."

    let private insert (reading: SqlReading) text reads (target: SqlTarget) (names: SqlInsertColumns) (query: SqlQuery) : SqlChange =
        let table, columns =
            if target.Within.IsEmpty then
                let table, columns, _ = made reading.Catalog text target.Table
                table, columns
            else
                let outside, columns = lookedUp reading
                outside.Name, columns
        let change (taken: SqlTableColumn list) rows =
            let outside =
                if target.Within.IsEmpty then None
                else
                    let left = columns |> List.filter (fun c -> taken |> List.forall (fun given -> given.Name <> c.Name)) |> List.map _.Name
                    Some { Target = reading.Target.Value; Creates = false; Replaces = false; Options = SqlTableOptions.None; Left = left; Condition = ""; Alteration = None }
            { Name = table; Columns = columns; Rows = Some rows; Appends = true; Counted = SqlCounted.Written; Span = target.Table.Span; Outside = outside }
        let columnNames (span: SqlSpan) = columns |> List.map (fun c -> quoted span c.Name)
        let query = behind target query
        match query.Body with
        // (Each value by itself: those of a column need no type in common.)
        | SqlQueryBody.Values(rows, span) when query.OrderBy.IsEmpty && query.Limit.IsNone && query.Offset.IsNone ->
            if names = SqlInsertColumns.ByName then fail text span "VALUES has no names for BY NAME to go by" "Name the columns: INSERT INTO t (a, b) VALUES (1, 2)."
            let isDefault = (rows = [ [] ])
            let taken = if isDefault then [] else takenBy text table columns names
            let rows =
                rows
                |> List.map (fun row ->
                    let place = match row with [] -> span | first :: _ -> SqlSpan.Cover(first.Span, (List.last row).Span)
                    inserted reading text place columns taken row)
            let values = SqlTableRef.Derived({ query with Body = SqlQueryBody.Values(rows, span); With = []; Recursive = false }, Some { Name = target.Table; Columns = columnNames span }, span)
            let whole = { select span [ every span ] values None with With = query.With; Recursive = query.Recursive }
            change taken (reading.Plan(text, whole, reads))
        | _ ->
            let rows = reading.Plan(text, query, reads)
            let span = query.Span
            let fields = rows.Schema.ColumnNames
            let taken =
                if names = SqlInsertColumns.ByName then fields |> List.map (fun name -> columnOf text table columns { quoted span name with Quoted = false })
                else takenBy text table columns names
            reading.Add(Source, rows)
            let values = inserted reading text span columns taken (fields |> List.map (fun name -> column span [ name ]))
            let ordered = List.map2 (fun (c: SqlTableColumn) value -> named span c.Name value) columns values
            change taken (reading.Plan(text, select span ordered (tableAs span Source (quoted span Source)) None, noReads))

    /// The rows `from` gives of the table, those with a mark changed, and the mark behind them.
    let private updated (reading: SqlReading) text reads (target: SqlTarget) (set: SqlAssignments) (from: SqlTableRef) : SqlChange =
        let table, columns, _ = made reading.Catalog text target.Table
        let span = target.Table.Span
        let values = assigned reading text table columns set
        let mark = column span [ Mark ]
        let items =
            columns
            |> List.map (fun c ->
                let old = column span [ c.Name ]
                named span c.Name (match values.TryFind c.Name with Some value -> case span [ mark, value ] (Some old) | None -> old))
        let changed = select span (items @ [ named span Mark mark ]) from None
        { Name = table; Columns = columns; Rows = Some(reading.Plan(text, behind target changed, reads)); Appends = false; Counted = SqlCounted.Marked; Span = span; Outside = None }

    let private update (reading: SqlReading) text reads (target: SqlTarget) (set: SqlAssignments) (where: SqlExpr option) : SqlChange =
        let _, _, source = made reading.Catalog text target.Table
        let span = target.Table.Span
        reading.Add(Target, source)
        // (Whether a row is taken is asked once: random() in the condition is the same for all its columns.)
        let isTaken = match where with None -> literal span (SqlLiteral.Boolean true) | Some condition -> case span [ condition, literal span (SqlLiteral.Boolean true) ] None
        let marked = select span [ every span; named span Mark isTaken ] (tableAs span Target target.Name) None
        updated reading text reads target set (SqlTableRef.Derived(marked, Some { Name = target.Name; Columns = [] }, span))

    /// An UPDATE in two steps, or None where it is one query (`change`): of every row, or with common table expressions, whose rows both steps might read, and not the same ones.
    let tryUpdate (numbered: ILogicalTableSource -> ILogicalTableSource) (reading: SqlReading) (text: string) (reads: SqlReads) (statement: SqlStatement) : SqlUpdate option =
        match statement with
        | SqlStatement.Update(target, set, Some condition) when target.With.IsEmpty && target.Within.IsEmpty ->
            let table, _, source = made reading.Catalog text target.Table
            let span = target.Table.Span
            let from = tableAs span Target target.Name
            reading.Add(Target, numbered source)
            let taken = reading.Plan(text, select span [ named span Number (column span [ Number ]) ] from (Some condition), reads)
            let changed (marked: ILogicalTableSource) =
                reading.Add(Target, marked)
                let change = updated reading text reads target set from
                { change with Rows = change.Rows |> Option.map (fun rows -> PlannedTable(rows.Name, rows.Schema, rows.Plan, rows.Sources, false)) }
            Some { Name = table; Taken = taken; Changed = changed }
        | _ -> None

    let private delete (reading: SqlReading) text reads (target: SqlTarget) (where: SqlExpr option) : SqlChange =
        let table, columns, source = made reading.Catalog text target.Table
        let span = target.Table.Span
        let rows =
            where
            |> Option.map (fun condition ->
                reading.Add(Target, source)
                // (A row stays where the condition is null, too.)
                let stays = node condition.Span (SqlExprKind.IsDistinctFrom(condition, literal condition.Span (SqlLiteral.Boolean true), false))
                reading.Plan(text, behind target (select span [ every span ] (tableAs span Target target.Name) (Some stays)), reads))
        { Name = table; Columns = columns; Rows = rows; Appends = false; Counted = SqlCounted.Removed; Span = span; Outside = None }

    /// An UPDATE, or without `set` a DELETE, of a table in an added catalog: the rows it takes, and nothing of the others.
    let private changeOutside (reading: SqlReading) text reads (target: SqlTarget) (set: SqlAssignments option) (where: SqlExpr option) : SqlChange =
        let table, columns = lookedUp reading
        let span = target.Table.Span
        let values = match set with Some set -> assigned reading text table.Name columns set | None -> Map.empty
        let given = if set.IsSome then columns |> List.map (fun c -> named span c.Name (values |> Map.tryFind c.Name |> Option.defaultValue (column span [ c.Name ]))) else []
        let rows =
            // (That all rows go is known without reading any.)
            if set.IsNone && where.IsNone then None
            else
                reading.Add(Target, table.Rows.Invoke())
                // (Without an alias its columns are lake.t.a too.)
                let from = SqlTableRef.Table((if target.Alias.IsNone then target.Within else []) @ [ quoted span Target ], None, Some { Name = target.Name; Columns = [] }, span)
                let places = [ File; Row ] |> List.map (fun place -> named span place (column span [ place ]))
                Some(reading.Plan(text, behind target (select span (given @ places) from where), reads))
        let outside =
            { Target = table; Creates = false; Replaces = false; Options = SqlTableOptions.None
              Left = (if set.IsSome then columns |> List.filter (fun c -> c.Generated && not (values.ContainsKey c.Name)) |> List.map _.Name else [])
              Condition = (match where with Some condition -> writtenIn text condition | None -> "true")
              Alteration = None }
        { Name = table.Name; Columns = columns; Rows = rows; Appends = false; Counted = (if set.IsSome then SqlCounted.Marked else SqlCounted.Removed); Span = span; Outside = Some outside }

    /// The condition by which a query of changeOutside takes rows of its table, over that table's columns; None: it hangs on more than one row's values, or is another each time it is asked.
    let conditionOf (rows: PlannedTable) : ScalarExpr option =
        let rec isOfRow (e: ScalarExpr) = (match e with ScalarExpr.Subquery _ -> false | _ -> true) && (ScalarExprOps.children e |> List.forall isOfRow)
        let rec conditions (plan: LogicalPlan) : (ScalarExpr list * Map<string, ScalarExpr>) option =
            match plan with
            | LogicalPlan.Scan _ -> Some([], Map.empty)
            | LogicalPlan.Project(input, items) ->
                conditions input |> Option.map (fun (taken, known) -> taken, items |> List.map (fun (name, e) -> name, ScalarExprOps.substitute known.TryFind e) |> Map.ofList)
            | LogicalPlan.Filter(input, condition) -> conditions input |> Option.map (fun (taken, known) -> ScalarExprOps.substitute known.TryFind condition :: taken, known)
            | _ -> None
        if rows.Sources.Length <> 1 then None
        else
            match conditions rows.Plan with
            | Some(first :: others, _) when first :: others |> List.forall (fun e -> isOfRow e && not (ScalarExprOps.containsCallback e)) ->
                Some(others |> List.fold (fun all e -> ScalarExpr.Binary(BinaryOp.And, all, e)) first)
            | _ -> None

    let private alter (reading: SqlReading) text reads (name: SqlIdentifier) (alteration: SqlAlteration) : SqlChange option =
        let catalog = reading.Catalog
        let table, columns, source = made catalog text name
        let span = name.Span
        let find = columnOf text table columns
        let old (c: SqlTableColumn) = c, column span [ c.Name ]
        /// The table with these columns, each with its values of the rows there are.
        let with' (columns: (SqlTableColumn * SqlExpr) list) =
            reading.Add(Target, source)
            let items = columns |> List.map (fun (c, value) -> named span c.Name value)
            let rows = reading.Plan(text, select span items (tableAs span Target name) None, reads)
            Some { Name = table; Columns = List.map fst columns; Rows = Some rows; Appends = false; Counted = SqlCounted.Nothing; Span = span; Outside = None }
        let replaced (changed: SqlTableColumn) (by: SqlTableColumn * SqlExpr) = with' (columns |> List.map (fun c -> if c.Name = changed.Name then by else old c))
        match alteration with
        | SqlAlteration.AddColumn(written, ifNotExists, place) ->
            match tryColumn columns written.Name with
            | Some _ when ifNotExists -> None
            | Some _ -> fail text written.Name.Span $"The table {table} has a column {written.Name.Text}" "ADD COLUMN IF NOT EXISTS leaves it."
            | None ->
                let c = defined reading text written
                let all, _ = placed text table columns c place
                with' (all |> List.map (fun other -> if other.Name = c.Name then c, defaultOf reading written.Name.Span c else old other))
        | SqlAlteration.Comment(written, comment) ->
            let c = find written
            replaced c ({ c with Comment = Some comment }, column span [ c.Name ])
        | SqlAlteration.Move(written, place) -> with' (fst (placed text table columns (find written) (Some place)) |> List.map old)
        | SqlAlteration.AddConstraint _
        | SqlAlteration.DropConstraint _ -> failwith "[Samidare Bug] A table held here has no constraints."
        | SqlAlteration.DropColumn(written, ifExists) ->
            match tryColumn columns written with
            | None when ifExists -> None
            | _ ->
                let dropped = find written
                match columns |> List.filter (fun c -> c.Name <> dropped.Name) with
                | [] -> fail text written.Span $"{dropped.Name} is the only column of {table}" $"DROP TABLE {table} takes the table away."
                | left -> with' (left |> List.map old)
        | SqlAlteration.RenameColumn(before, after) ->
            let c = find before
            match tryColumn columns after with
            | Some other when other.Name <> c.Name -> fail text after.Span $"The table {table} has a column {other.Name}" "Rename or drop that one first."
            | _ -> replaced c ({ c with Name = after.Text }, column span [ c.Name ])
        | SqlAlteration.RenameTable _ -> failwith "[Samidare Bug] A new name changes no rows."
        | SqlAlteration.ClusterBy(_, at) -> fail text at "CLUSTER BY is of tables in a lakehouse" $"{table} is held in memory, where a query reads all of it."
        | SqlAlteration.SetProperties _
        | SqlAlteration.UnsetProperties _ -> fail text span "Properties are of tables in a lakehouse" $"{table} is held in memory, and has none."
        | SqlAlteration.ColumnType(written, typeName, by) ->
            let c = find written
            let changed = { c with Type = SqlDefinedFunctions.typeNamed text typeName }
            let value = by |> Option.defaultValue (column typeName.Span [ c.Name ])
            if c.Default.IsSome then
                // (It is cast where it is used: whether it can be is told now.)
                try reading.Plan(text, queryOf span (SqlQueryBody.Values([ [ defaultOf reading typeName.Span changed ] ], span)), noReads) |> ignore
                with :? SqlException as refused -> fail text typeName.Span $"The DEFAULT of {c.Name} is no {SqlTypes.display changed.Type}: {refused.Reason}" $"Take it away first: ALTER TABLE {table} ALTER COLUMN {c.Name} DROP DEFAULT."
            replaced c (changed, toColumn typeName.Span changed value)
        | SqlAlteration.NotNull(written, isSet) ->
            let c = find written
            replaced c ({ c with NotNull = isSet }, column span [ c.Name ])
        | SqlAlteration.Default(written, value) ->
            let c = find written
            replaced c ({ c with Default = value |> Option.map (defaultValue reading text written c.Type); DefaultText = value |> Option.map (writtenIn text) }, column span [ c.Name ])

    /// A DEFAULT as Spark's text, which the log of a Delta table keeps: a constant, or the time of a write.
    let rec private sparkText text (e: SqlExpr) : string =
        let quoted (s: string) = "'" + s.Replace("\\", "\\\\").Replace("'", "\\'") + "'"
        match e.Kind with
        | SqlExprKind.Literal(SqlLiteral.Integer digits | SqlLiteral.Decimal digits | SqlLiteral.Float digits) -> digits
        | SqlExprKind.Literal(SqlLiteral.String s) -> quoted s
        | SqlExprKind.Literal(SqlLiteral.Boolean b) -> if b then "true" else "false"
        | SqlExprKind.Literal SqlLiteral.Null -> "NULL"
        | SqlExprKind.Literal(SqlLiteral.Typed("DATE", day)) -> "DATE " + quoted day
        | SqlExprKind.Literal(SqlLiteral.Typed("TIMESTAMP", time)) -> "TIMESTAMP_NTZ " + quoted time
        | SqlExprKind.Unary(SqlUnaryOp.Negate, ({ Kind = SqlExprKind.Literal(SqlLiteral.Integer _ | SqlLiteral.Decimal _ | SqlLiteral.Float _) } as number)) -> "-" + sparkText text number
        | SqlExprKind.Column [ { Text = word; Quoted = false } ] when same word "current_date" -> "current_date()"
        | SqlExprKind.Column [ { Text = word; Quoted = false } ] when same word "current_timestamp" -> "current_timestamp()"
        | SqlExprKind.Function { Name = [ name ]; Arguments = []; Star = false; Over = None } when same name.Text "now" || same name.Text "current_timestamp" -> "current_timestamp()"
        | SqlExprKind.Function { Name = [ name ]; Arguments = []; Star = false; Over = None } when same name.Text "current_date" -> "current_date()"
        | _ -> fail text e.Span "A DEFAULT of a table in a lakehouse is a constant, current_date or current_timestamp" "The table keeps it for all engines that write it, each of which works it out. Give other values in the INSERT."

    /// The same as `canMake`, of a table in an added catalog.
    let private canMakeOutside text (span: SqlSpan) (target: SqlOutsideTarget) (existing: SqlExisting) : bool =
        match target.Columns, existing with
        | None, _ -> true
        | Some _, SqlExisting.Kept -> false
        | Some _, SqlExisting.Replaced -> true
        | Some _, SqlExisting.Fails ->
            fail text span $"There is a table {target.Name}" "CREATE OR REPLACE TABLE puts this one in its place, for all who read it (its versions stay readable until they are vacuumed); CREATE TABLE IF NOT EXISTS leaves it."

    let private alterOutside (reading: SqlReading) text (name: SqlName) (alteration: SqlAlteration) : SqlChange option =
        let target, columns = lookedUp reading
        let table = target.Name
        let find = columnOf text table columns
        let change (span: SqlSpan) what =
            Some
                { Name = table; Columns = columns; Rows = None; Appends = false; Counted = SqlCounted.Nothing; Span = span
                  Outside = Some { Target = target; Creates = false; Replaces = false; Options = SqlTableOptions.None; Left = []; Condition = ""; Alteration = Some what } }
        match alteration with
        | SqlAlteration.AddColumn(written, ifNotExists, place) ->
            match tryColumn columns written.Name with
            | Some _ when ifNotExists -> None
            | Some _ -> fail text written.Name.Span $"The table {table} has a column {written.Name.Text}" "ADD COLUMN IF NOT EXISTS leaves it."
            | None ->
                let c = written.Name.Text
                let place = match place with Some(SqlColumnPlace.After before) -> Some(SqlColumnPlace.After { before with Text = (find before).Name }) | _ -> place
                if written.NotNull then
                    fail text written.Name.Span $"A column that is added to {table} has no values in the rows there are, and cannot be NOT NULL" "Leave NOT NULL out. A table made anew may have it: CREATE OR REPLACE TABLE."
                match written.Default with
                | Some value ->
                    fail text value.Span $"The rows there are in {table} would not get the DEFAULT: a column that is added is NULL in them"
                        $"Say so in steps: ALTER TABLE {table} ADD COLUMN {c} {writtenType text written.Type}; ALTER TABLE {table} ALTER COLUMN {c} SET DEFAULT {writtenIn text value}; and for the rows there are UPDATE {table} SET {c} = DEFAULT."
                | None -> change written.Name.Span (SqlOutsideAlteration.AddColumn(c, SqlDefinedFunctions.typeNamed text written.Type, written.Comment, place))
        | SqlAlteration.DropColumn(written, ifExists) ->
            match tryColumn columns written with
            | None when ifExists -> None
            | _ -> change written.Span (SqlOutsideAlteration.DropColumn (find written).Name)
        | SqlAlteration.RenameColumn(before, after) ->
            let c = find before
            match tryColumn columns after with
            | Some other when other.Name <> c.Name -> fail text after.Span $"The table {table} has a column {other.Name}" "Rename or drop that one first."
            | Some other when other.Name = after.Text -> None
            | Some _ -> fail text after.Span $"{c.Name} and {after.Text} are one name to those who read {table}: case does not tell names apart there" "Rename it in two steps, by way of another name."
            | None -> change before.Span (SqlOutsideAlteration.RenameColumn(c.Name, after.Text))
        | SqlAlteration.RenameTable after ->
            fail text after.Span $"The name of {table} is that of its directory, and others read it there" "To have it under another name, CREATE TABLE ... AS SELECT copies it."
        | SqlAlteration.ColumnType(written, typeName, by) ->
            let c = find written
            match by with
            | Some value ->
                fail text value.Span $"The rows of {table} are not written again by ALTER TABLE" $"UPDATE {table} SET {c.Name} = ... does that, or a column of another type: ADD COLUMN, UPDATE, DROP COLUMN."
            | None -> change written.Span (SqlOutsideAlteration.ColumnType(c.Name, SqlDefinedFunctions.typeNamed text typeName))
        | SqlAlteration.NotNull(written, isSet) ->
            let c = find written
            if isSet then
                fail text written.Span $"A column of a table in a lakehouse is NOT NULL from its first version on, or not at all" $"Look for rows without a value: SELECT count(*) FROM {table} WHERE {c.Name} IS NULL. CREATE OR REPLACE TABLE may declare it."
            if c.NotNull then change written.Span (SqlOutsideAlteration.DropNotNull c.Name) else None
        | SqlAlteration.Default(written, value) ->
            let c = find written
            value |> Option.iter (fun value -> defaultValue reading text written c.Type value |> ignore)
            change written.Span (SqlOutsideAlteration.Default(c.Name, value |> Option.map (sparkText text)))
        | SqlAlteration.Comment(written, comment) ->
            let c = find written
            if c.Comment = Some comment then None else change written.Span (SqlOutsideAlteration.Comment(c.Name, comment))
        | SqlAlteration.Move(written, place) ->
            let c = find written
            let all, place = placed text table columns c (Some place)
            if (all |> List.map _.Name) = (columns |> List.map _.Name) then None else change written.Span (SqlOutsideAlteration.Move(c.Name, place.Value))
        | SqlAlteration.AddConstraint(name, check, span) -> change span (SqlOutsideAlteration.AddConstraint(name.Text, check))
        | SqlAlteration.DropConstraint(name, ifExists) -> change name.Span (SqlOutsideAlteration.DropConstraint(name.Text, ifExists))
        | SqlAlteration.ClusterBy(by, span) -> change span (SqlOutsideAlteration.ClusterBy by)
        | SqlAlteration.SetProperties properties -> change (SqlNameText.span name) (SqlOutsideAlteration.SetProperties properties)
        | SqlAlteration.UnsetProperties(names, ifExists) -> change (SqlNameText.span name) (SqlOutsideAlteration.UnsetProperties(names, ifExists))

    let private createAs (reading: SqlReading) text reads (q: SqlNamedQuery) (withData: bool) : SqlChange =
        let rows = reading.Plan(text, renamed q, reads)
        let columns = rows.Schema.Fields |> List.map (fun f -> { Name = f.Name; Type = f.DataType; NotNull = false; Default = None; DefaultText = None; Comment = None; Generated = false })
        for c in columns do
            if SqlTypes.isNull c.Type then fail text q.Name.Span $"The column {c.Name} is NULL alone, which has no type" $"Give it one: CAST(NULL AS INTEGER) AS {c.Name}."
        { Name = q.Name.Text; Columns = columns; Rows = (if withData then Some rows else None); Appends = false; Counted = SqlCounted.Written; Span = q.Name.Span; Outside = None }

    /// Whether a MERGE updates rows that meet the source's: each may meet one alone then.
    let updatesMatched (merge: SqlMerge) =
        merge.Clauses |> List.exists (fun c -> c.Match = SqlMergeMatch.Matched && (match c.Action with SqlMergeAction.Update _ | SqlMergeAction.UpdateAll -> true | _ -> false))

    /// The rows a MERGE meets the table with: they are read once, whatever gives them.
    let sourceOf (reading: SqlReading) (text: string) (reads: SqlReads) (merge: SqlMerge) : PlannedTable =
        if merge.Target.Within.IsEmpty then made reading.Catalog text merge.Target.Table |> ignore
        let span = merge.Source.Span
        reading.Plan(text, behind merge.Target (select span [ every span ] merge.Source None), reads)

    /// A MERGE whose source was read: the table's columns, the number of the table's row each is of (null: a new one) and its mark, what was done with it (null: nothing).
    /// A row of the table that several of the source meet is there once for each of them. Of a table in an added catalog those rows alone are given that something is done with (and all that meet, where each may
    /// meet one alone): behind the columns an Unset for each that follows from others, the mark, and the place, which a new row has none of. `numbered` gives a table's rows their numbers, from 0, in a column `Number`.
    let merged (numbered: ILogicalTableSource -> ILogicalTableSource) (reading: SqlReading) (text: string) (reads: SqlReads) (merge: SqlMerge) (read: ILogicalTableSource) : SqlChange =
        let isOutside = not merge.Target.Within.IsEmpty
        let table, columns, source =
            if isOutside then
                let outside, columns = lookedUp reading
                outside.Name, columns, outside.Rows.Invoke()
            else
                let table, columns, source = made reading.Catalog text merge.Target.Table
                table, columns, numbered source
        let span = merge.Target.Table.Span
        reading.Add(Target, source)
        reading.Add(Source, read)
        /// The columns that tell a row of the table.
        let places = if isOutside then [ File, LogicalTypes.Int32; Row, LogicalTypes.Int64 ] else [ Number, LogicalTypes.UInt32 ]
        /// Those that follow from others: a clause need not give them.
        let following = if isOutside then columns |> List.filter _.Generated |> List.map _.Name else []
        let target = merge.Target.Name
        let fields = read.Schema.ColumnNames
        /// What a column is where the clause gives nothing for it.
        let none (c: SqlTableColumn) = nullOf span c.Type
        /// The source's column of each of the table's, for `*`, and the names of those it has.
        let bySource (place: SqlSpan) (otherwise: SqlTableColumn -> SqlExpr) : SqlExpr list * Set<string> =
            columns
            |> List.map (fun c ->
                match fields |> List.filter (same c.Name) with
                | [ field ] -> toColumn place c (node place (SqlExprKind.Column [ merge.SourceName; quoted place field ])), Some c.Name
                | [] when List.contains c.Name following -> otherwise c, None
                | [] -> fail text place $"The source has no column {c.Name}, and * takes every column of {table} from it" $"Name the columns: UPDATE SET a = {merge.SourceName.Text}.a, INSERT (a) VALUES ({merge.SourceName.Text}.a)."
                | _ -> fail text place $"The source has more than one column {c.Name}, case aside" "Name the columns in the place of *.")
            |> List.unzip
            |> fun (values, given) -> values, given |> List.choose id |> Set.ofList
        let old (c: SqlTableColumn) = node span (SqlExprKind.Column [ target; quoted span c.Name ])
        /// The values of a clause, and the names of the columns it gives one for.
        let valuesOf (clause: SqlMergeClause) : (SqlExpr list * Set<string>) option =
            match clause.Action with
            | SqlMergeAction.UpdateAll -> Some(bySource clause.Span old)
            | SqlMergeAction.InsertAll -> Some(bySource clause.Span none)
            | SqlMergeAction.Update set ->
                let values = assigned reading text table columns set
                Some(columns |> List.map (fun c -> values |> Map.tryFind c.Name |> Option.defaultValue (old c)), values.Keys |> Set.ofSeq)
            | SqlMergeAction.Insert(names, values) ->
                let taken = takenBy text table columns names
                Some(inserted reading text clause.Span columns taken values, taken |> List.map _.Name |> Set.ofList)
            | SqlMergeAction.Delete
            | SqlMergeAction.Nothing -> None
        let isTrue = literal span (SqlLiteral.Boolean true)
        let bool value = literal span (SqlLiteral.Boolean value)
        let clauses = merge.Clauses |> List.map (fun c -> c, c.Condition |> Option.defaultValue isTrue, valuesOf c)
        /// The rows of `from`, each by the first clause of a kind whose condition it meets; `old`: what it is where there is none.
        let rows (kind: SqlMergeMatch) (from: SqlTableRef) (place: string * LogicalType -> SqlExpr) (isWhole: bool) (old: SqlTableColumn -> SqlExpr) : SqlQueryBody =
            let clauses = clauses |> List.filter (fun (c, _, _) -> c.Match = kind)
            let updated, deleted = if kind = SqlMergeMatch.NotMatchedBySource then AloneUpdated, AloneDeleted else Updated, Deleted
            let mark =
                clauses
                |> List.map (fun (c, condition, _) ->
                    condition,
                    match c.Action with
                    | SqlMergeAction.Nothing -> literal span SqlLiteral.Null
                    | SqlMergeAction.Delete -> numberOf span deleted
                    | SqlMergeAction.Insert _
                    | SqlMergeAction.InsertAll -> numberOf span Inserted
                    | _ -> numberOf span updated)
            let choose (whens: (SqlExpr * SqlExpr) list) (otherwise: SqlExpr) = if whens.IsEmpty then otherwise else case span whens (Some otherwise)
            let items =
                columns
                |> List.mapi (fun i c ->
                    let old = old c
                    named span c.Name (choose (clauses |> List.map (fun (_, condition, values) -> condition, (match values with Some(values, _) -> values.[i] | None -> old))) old))
            let marked = node span (SqlExprKind.ToColumn(choose mark (literal span SqlLiteral.Null), LogicalTypes.Int32, ""))
            let places = places |> List.map (fun (name, t) -> named span name (place (name, t)))
            if not isOutside then (select span (items @ places @ [ named span Mark marked ]) from None).Body
            else
                let unset =
                    following
                    |> List.map (fun name ->
                        let isUnset = clauses |> List.map (fun (_, condition, values) -> condition, bool (match values with Some(_, given) -> not (given.Contains name) | None -> false))
                        named span (Unset + name) (choose isUnset (bool false)))
                let all = select span (items @ unset @ [ named span Mark marked ] @ places) from None
                if isWhole then all.Body
                else
                    // (The mark is worked out once: random() in a condition is the same for all it decides.)
                    let isMarked = node span (SqlExprKind.IsNull(column span [ Mark ], true))
                    (select span [ every span ] (SqlTableRef.Derived(all, Some { Name = quoted span Source; Columns = [] }, span)) (Some isMarked)).Body
        let table' =
            if isOutside && merge.Target.Alias.IsNone then SqlTableRef.Table(merge.Target.Within @ [ quoted span Target ], None, Some { Name = target; Columns = [] }, span)
            else tableAs span Target target
        let source = tableAs span Source merge.SourceName
        let join left right kind = SqlTableRef.Join(left, right, kind, SqlJoinCondition.On merge.On, span)
        let there (name: string, _) = node span (SqlExprKind.Column [ target; quoted span name ])
        let missing (_, t: LogicalType) = nullOf span t
        let union left right = SqlQueryBody.SetOperation(SqlSetOp.Union, true, left, right, span)
        let has kind = merge.Clauses |> List.exists (fun c -> c.Match = kind)
        let matched = fun () -> rows SqlMergeMatch.Matched (join table' source SqlJoinKind.Inner) there (updatesMatched merge) old
        // (Of these rows alone their own side's columns are read: the other has none.)
        let alone = fun () -> rows SqlMergeMatch.NotMatchedBySource (join table' source SqlJoinKind.Anti) there false old
        let added = fun () -> rows SqlMergeMatch.NotMatched (join source table' SqlJoinKind.Anti) missing false none
        // (The rows of a table held here come all, those of another that something may be done with.)
        let all =
            [ if not isOutside || has SqlMergeMatch.Matched then matched ()
              if not isOutside || has SqlMergeMatch.NotMatchedBySource then alone ()
              if has SqlMergeMatch.NotMatched then added () ]
            |> List.reduce union
        let outside =
            if not isOutside then None
            else
                let given = clauses |> List.choose (fun (_, _, values) -> values |> Option.map snd) |> Set.unionMany
                Some
                    { Target = reading.Target.Value; Creates = false; Replaces = false; Options = SqlTableOptions.None
                      Left = following |> List.filter (given.Contains >> not); Condition = writtenIn text merge.On; Alteration = None }
        { Name = table; Columns = columns; Rows = Some(reading.Plan(text, behind merge.Target (queryOf span all), reads)); Appends = false; Counted = SqlCounted.Marked; Span = span; Outside = outside }

    /// What a statement other than COPY and MERGE makes of a table; None: what it changes is changed already, or there is nothing to do.
    let change (reading: SqlReading) (text: string) (reads: SqlReads) (statement: SqlStatement) : SqlChange option =
        let catalog = reading.Catalog
        let drop (name: SqlIdentifier) ifExists isView =
            let what, kind = if isView then "view", "VIEW" else "table", "TABLE"
            match catalog.Find name with
            | [] when ifExists -> ()
            | [] -> unknown catalog text name what
            | (_, SqlTable.Given _) :: _ -> fail text name.Span $"{name.Text} was added by the program, which takes it away too" $"In the program: catalog.Remove(\"{name.Text}\")."
            | (_, SqlTable.Catalog _) :: _ -> isCatalog text name
            | (registered, table) :: _ ->
                if (match table with SqlTable.View _ -> true | _ -> false) <> isView then
                    let other = if isView then "TABLE" else "VIEW"
                    fail text name.Span $"{registered} is a {other.ToLowerInvariant()}, no {what}" $"Write DROP {other} {registered}."
                catalog.Unregister registered |> ignore
            None
        match statement with
        | SqlStatement.CreateFunction _
        | SqlStatement.DropFunction _ ->
            SqlDefinedFunctions.run catalog text statement
            None
        | SqlStatement.CreateTable(_ :: _ :: _ as name, existing, written, options) ->
            let target = reading.Target.Value
            let span = SqlNameText.span name
            if not (canMakeOutside text span target existing) then None
            else
                let columns = written |> List.map (fun c -> { defined reading text c with DefaultText = c.Default |> Option.map (sparkText text) })
                let outside = { Target = target; Creates = true; Replaces = (existing = SqlExisting.Replaced); Options = options; Left = []; Condition = ""; Alteration = None }
                Some { Name = target.Name; Columns = columns; Rows = None; Appends = false; Counted = SqlCounted.Nothing; Span = span; Outside = Some outside }
        | SqlStatement.CreateTableAs({ Within = _ :: _ } as q, withData) ->
            let target = reading.Target.Value
            let span = SqlNameText.span (q.Within @ [ q.Name ])
            if not (canMakeOutside text span target q.Existing) then None
            else
                let outside = { Target = target; Creates = true; Replaces = (q.Existing = SqlExisting.Replaced); Options = q.Options; Left = []; Condition = ""; Alteration = None }
                Some { createAs reading text reads q withData with Name = target.Name; Span = span; Outside = Some outside }
        | SqlStatement.CreateTable(name, existing, written, _) ->
            let name = name.Head
            if not (canMake catalog text name existing false) then None
            else Some { Name = name.Text; Columns = written |> List.map (defined reading text); Rows = None; Appends = false; Counted = SqlCounted.Nothing; Span = name.Span; Outside = None }
        | SqlStatement.CreateTableAs(q, withData) -> if canMake catalog text q.Name q.Existing false then Some(createAs reading text reads q withData) else None
        | SqlStatement.CreateView q ->
            if canMake catalog text q.Name q.Existing true then
                let view = { Name = q.Name.Text; Text = text; Query = renamed q; Reads = reads }
                reading.Defining <- Some q.Name
                reading.Plan(text, view.Query, reads) |> ignore
                catalog.Unregister q.Name.Text |> ignore
                catalog.Put(q.Name.Text, SqlTable.View view)
            None
        | SqlStatement.DropTable(name, ifExists) -> drop name ifExists false
        | SqlStatement.DropView(name, ifExists) -> drop name ifExists true
        | SqlStatement.Insert(target, names, query) -> Some(insert reading text reads target names query)
        | SqlStatement.Update({ Within = _ :: _ } as target, set, where) -> Some(changeOutside reading text reads target (Some set) where)
        | SqlStatement.Delete({ Within = _ :: _ } as target, where) -> Some(changeOutside reading text reads target None where)
        | SqlStatement.Update(target, set, where) -> Some(update reading text reads target set where)
        | SqlStatement.Delete(target, where) -> Some(delete reading text reads target where)
        | SqlStatement.Alter(_ :: _ :: _ as name, _, alteration) ->
            // (None of this name, where the statement says IF EXISTS.)
            if reading.Target.Value.Columns.IsNone then None else alterOutside reading text name alteration
        | SqlStatement.Alter([ name ], ifExists, _) when ifExists && (catalog.Find name).IsEmpty -> None
        | SqlStatement.Alter([ name ], _, SqlAlteration.RenameTable after) ->
            let table, columns, source = made catalog text name
            match catalog.Find { after with Quoted = false } with
            | (_, SqlTable.Catalog _) :: _ -> isCatalog text after
            | (other, _) :: _ when other <> table -> fail text after.Span $"There is a table or a view {other}" "Rename it or take it away first."
            | _ ->
                catalog.Unregister table |> ignore
                catalog.Put(after.Text, SqlTable.Made(columns, source))
                None
        | SqlStatement.Alter(name, _, alteration) -> alter reading text reads name.Head alteration
        // (The files it is of are those whose rows a DELETE of the same condition would take.)
        | SqlStatement.Upkeep(name, SqlUpkeep.Optimize(Some _ as where, _, _)) ->
            let target = { Table = List.last name; Within = List.take (name.Length - 1) name; Alias = None; With = []; Recursive = false }
            Some(changeOutside reading text reads target None where)
        | SqlStatement.Upkeep(name, _) ->
            let target, columns = lookedUp reading
            let outside = { Target = target; Creates = false; Replaces = false; Options = SqlTableOptions.None; Left = []; Condition = ""; Alteration = None }
            Some { Name = target.Name; Columns = columns; Rows = None; Appends = false; Counted = SqlCounted.Nothing; Span = SqlNameText.span name; Outside = Some outside }
        | SqlStatement.Copy _
        | SqlStatement.Merge _
        | SqlStatement.Query _
        | SqlStatement.ShowTables _
        | SqlStatement.Describe _
        | SqlStatement.ShowProperties _
        | SqlStatement.Tell _
        | SqlStatement.Explain _ -> failwith "[Samidare Bug] The statement is not one of a table alone."
