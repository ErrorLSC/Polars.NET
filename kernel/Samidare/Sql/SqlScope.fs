namespace Kaminari.Samidare.Sql

open System
open System.Collections.Generic
open System.Runtime.CompilerServices
open System.Threading
open System.Threading.Tasks
open Kaminari.Samidare.IR

/// A value a function of the catalog takes.
type SqlFunctionParameter =
    { /// None: it takes a value of any type, as it is.
      Type: LogicalType option
      /// The names its numbers go by, or those of its items where it is a list, where they are an enum's: it takes them as texts too.
      Names: EnumMapping option }

/// A function of the catalog as a query sees it: the values it takes, and its call. (How it is computed is the expression's to say: by .NET code, or by an expression of SQL's.)
[<NoEquality; NoComparison>]
type SqlFunction =
    { Parameters: SqlFunctionParameter list
      /// Whether it goes from row to row of a window with a state, its first parameter, and is called with OVER.
      Scans: bool
      /// Its value and that one's type for arguments with theirs, which are the parameters' types, or other decimals; or why there is none for such, and what to do instead.
      Call: (ScalarExpr * LogicalType) list -> Result<ScalarExpr * LogicalType, string * string option> }

/// Where a query's tables and functions come from.
type ISqlCatalog =
    /// The tables a one-part name may refer to: one, none, or several when only case tells registered names apart
    /// (an unquoted part ignores case, a quoted one matches exactly).
    abstract FindTables: name: SqlIdentifier -> (string * ILogicalTableSource) list
    /// The time zone of the queries over it (an IANA name, or UTC): the days and hours of instants (TIMESTAMPTZ) are those of its clocks, and a time
    /// without a zone beside one is what they show.
    abstract TimeZone: string
    /// The names tables are registered under (for a suggestion when a name finds none).
    abstract TableNames: string list
    /// The function of a name, in any case.
    abstract FindFunction: name: string -> SqlFunction option
    /// The names functions are registered under (for a suggestion).
    abstract FunctionNames: string list

/// A table or a view cannot be read: why, and what to do. The query that names it says where.
exception internal SqlTableUnreadable of reason: string * hint: string option

/// A column of a table that SQL made.
[<NoEquality; NoComparison>]
type internal SqlTableColumn =
    { Name: string
      Type: LogicalType
      NotNull: bool
      /// What a row has that is given no value: a function without parameters; None: null.
      Default: SqlFunction option
      /// The same as it was written.
      DefaultText: string option
      Comment: string option
      /// Whether the table works its value out of the row's others (a generated column of a Delta table).
      Generated: bool }

/// A catalog added to another: the tables in it, by names whose first part is the name it was added under. Each fails with SqlTableUnreadable where there is none such.
type internal ITableCatalog =
    /// A table, by one of its versions where that is said, with the IO to find it, and to look it up where it lies outside; within planning that is under way (TableAsk) it is looked up by who plans.
    abstract FindAsync: table: SqlTableRead * async: bool * cancellationToken: CancellationToken -> ValueTask<ILogicalTableSource>
    /// The tables of the catalog, or of a part of it, each with its kind.
    abstract ListAsync: name: SqlName * async: bool * cancellationToken: CancellationToken -> ValueTask<struct (string * string) array>
    /// The columns of a table that SQL made, with their defaults; None for another.
    abstract ColumnsOf: name: SqlName -> SqlTableColumn list option
    /// The properties of a table that was read, in order; None for one that has none to have.
    abstract PropertiesOf: name: SqlName -> struct (string * string) array option
    /// What is told of a table's files and log, as it is now.
    abstract TellAsync: name: SqlName * told: SqlTold * async: bool * cancellationToken: CancellationToken -> ValueTask<ILogicalTableSource>
    /// Whether a table of this name is known of without IO.
    abstract Knows: table: string -> bool

/// The table of an added catalog that a statement makes or changes, as the catalog found it.
[<NoEquality; NoComparison>]
type internal SqlOutsideTarget =
    { /// Its name as messages show it.
      Name: string
      /// None: there is no such table.
      Columns: SqlTableColumn list option
      /// Its rows, for a statement that changes some of them: behind the columns the file each is in, and its number there (SqlChanges.File, SqlChanges.Row).
      Rows: System.Func<ILogicalTableSource>
      /// What the catalog knows it by.
      Handle: obj }

/// What a name of several parts was found to be, before a text is bound.
[<RequireQualifiedAccess; NoEquality; NoComparison>]
type internal SqlOutside =
    | Found of ILogicalTableSource
    | Unreadable of reason: string * hint: string option

/// The tables of names of several parts. Fails with SqlTableUnreadable.
type internal IQualifiedTables =
    abstract Find: table: SqlTableRead -> ILogicalTableSource
    /// The name by which a table of an added catalog is read that has this one there, where that is known without IO.
    abstract With: table: string -> string option

/// A query whose text is bound each time it is read.
[<NoEquality; NoComparison>]
type internal SqlView = { Name: string; Text: string; Query: SqlQuery; Reads: SqlReads }

/// What a name of a catalog stands for.
[<RequireQualifiedAccess; NoEquality; NoComparison>]
type internal SqlTable =
    /// Added by the program: SQL reads it alone.
    | Given of ILogicalTableSource
    /// Made by SQL, which may change it.
    | Made of SqlTableColumn list * ILogicalTableSource
    | View of SqlView
    /// Added by the program, with tables of its own.
    | Catalog of ITableCatalog

/// Tables and functions registered by name.
type SqlCatalog() =
    let tables = ResizeArray<string * SqlTable>()
    let functions = System.Collections.Generic.Dictionary<string, SqlFunction>(StringComparer.OrdinalIgnoreCase)
    let mutable zone = "UTC"
    let mutable version = 0L
    let changed () = version <- version + 1L

    /// Another number after each change of the tables or functions.
    member internal _.Version = version

    /// Registers a table under a name; a name registered again (exactly) is replaced.
    member this.Register(name: string, source: ILogicalTableSource) = this.Put(name, SqlTable.Given source)

    member internal _.Put(name: string, table: SqlTable) =
        if String.IsNullOrEmpty name then invalidArg (nameof name) "A table needs a name."
        changed ()
        match tables.FindIndex(fun (n, _) -> n = name) with
        | -1 -> tables.Add((name, table))
        | i -> tables.[i] <- (name, table)

    /// What is registered under a name, as `FindTables` finds it.
    member internal _.Find(name: SqlIdentifier) : (string * SqlTable) list =
        [ for registered, table in tables do
              if (if name.Quoted then registered = name.Text else String.Equals(registered, name.Text, StringComparison.OrdinalIgnoreCase)) then
                  registered, table ]

    /// Whether a name is taken, in any case.
    member internal _.Has(name: string) : bool = tables.Exists(fun (n, _) -> String.Equals(n, name, StringComparison.OrdinalIgnoreCase))

    /// Puts a table that SQL made in the place of what has the name of it, in any case.
    member internal this.PutMade(name: string, columns: SqlTableColumn list, rows: ILogicalTableSource) =
        this.Unregister name |> ignore
        this.Put(name, SqlTable.Made(columns, rows))

    /// What there is, in the order of the names.
    member internal _.Listed : struct (string * SqlTable) array = [| for name, table in tables -> struct (name, table) |] |> Array.sortWith (fun (struct (a, _)) (struct (b, _)) -> String.CompareOrdinal(a, b))

    /// The rows of the tables that SQL made.
    member internal _.MadeRows : ILogicalTableSource seq = tables |> Seq.choose (fun (_, table) -> match table with SqlTable.Made(_, rows) -> Some rows | _ -> None)

    /// The rows of the table of this name, as it is registered, that SQL made.
    member internal _.MadeRowsOf(name: string) : ILogicalTableSource option =
        tables |> Seq.tryPick (fun (n, table) -> match table with SqlTable.Made(_, rows) when n = name -> Some rows | _ -> None)

    /// The view of a name, if there is one.
    member internal _.ViewOf(name: string) : SqlView option =
        tables |> Seq.tryPick (fun (n, table) -> match table with SqlTable.View view when String.Equals(n, name, StringComparison.OrdinalIgnoreCase) -> Some view | _ -> None)

    /// What the program added under a name, if there is such.
    member internal _.GivenOf(name: string) : ILogicalTableSource option =
        tables |> Seq.tryPick (fun (n, table) -> match table with SqlTable.Given source when String.Equals(n, name, StringComparison.OrdinalIgnoreCase) -> Some source | _ -> None)

    /// The catalog added under a name, if there is such.
    member internal this.CatalogOf(name: SqlIdentifier) : ITableCatalog option =
        match this.Find name with
        | [ _, SqlTable.Catalog catalog ] -> Some catalog
        | _ -> None

    /// The columns of the table of a name that SQL made, here or in an added catalog.
    member internal this.ColumnsOf(name: SqlName) : SqlTableColumn list option =
        match this.Find name.Head, name.Tail with
        | [ _, SqlTable.Made(columns, _) ], [] -> Some columns
        | [ _, SqlTable.Catalog catalog ], _ :: _ -> catalog.ColumnsOf name
        | _ -> None

    member internal this.PropertiesOf(name: SqlName) : struct (string * string) array option =
        match this.Find name.Head, name.Tail with
        | [ _, SqlTable.Catalog catalog ], _ :: _ -> catalog.PropertiesOf name
        | _ -> None

    /// Removes the tables of a name, ignoring case; whether there was one.
    member _.Unregister(name: string) : bool =
        changed ()
        tables.RemoveAll(fun (n, _) -> String.Equals(n, name, StringComparison.OrdinalIgnoreCase)) > 0

    /// Registers a function; whether there was none of its name, ignoring case.
    member _.RegisterFunction(name: string, called: SqlFunction) : bool =
        changed ()
        functions.TryAdd(name, called)

    /// Registers a function in the place of one of its name.
    member _.ReplaceFunction(name: string, called: SqlFunction) =
        changed ()
        functions.[name] <- called

    /// The functions there are now, but the one of this name.
    member internal _.FunctionsBeside(name: string) : ISqlCatalog =
        let others = SqlCatalog(TimeZone = zone)
        for KeyValue(registered, called) in functions do
            if not (String.Equals(registered, name, StringComparison.OrdinalIgnoreCase)) then others.RegisterFunction(registered, called) |> ignore
        others

    /// Removes a function; whether there was one.
    member _.UnregisterFunction(name: string) : bool =
        changed ()
        functions.Remove name

    member _.TimeZone with get () = zone and set value = zone <- value

    interface ISqlCatalog with
        member _.FindFunction name =
            match functions.TryGetValue name with
            | true, found -> Some found
            | _ -> None

        member _.FunctionNames = List.ofSeq functions.Keys

        member this.TimeZone = this.TimeZone

        member _.TableNames = tables |> Seq.map fst |> List.ofSeq

        /// (A view is bound by what reads the catalog for a statement: SqlReading.)
        member this.FindTables(name: SqlIdentifier) =
            this.Find name
            |> List.choose (fun (registered, table) ->
                match table with
                | SqlTable.Given source
                | SqlTable.Made(_, source) -> Some(registered, source)
                | SqlTable.View _
                | SqlTable.Catalog _ -> None)

/// A column a name can reach: its name as defined, the IR column holding it, its type.
type internal SqlColumn =
    { Name: string
      Internal: string
      Type: LogicalType
      /// The field of the struct the IR column holds that it is; None: the whole column. (An item and its number are the two fields of one struct.)
      Field: string option
      /// Whether an unqualified name reaches it (false for a USING key's second occurrence).
      Unqualified: bool }

/// A relation's columns by their names: every name of a query is looked for among them, so of many an index is made, once for a list of columns.
type internal SqlColumnIndex private (columns: SqlColumn list) =
    /// The columns looked through one by one before an index is worth it.
    static let fewColumns = 16
    static let known = ConditionalWeakTable<obj, SqlColumnIndex>()
    static let make = ConditionalWeakTable<obj, SqlColumnIndex>.CreateValueCallback(fun columns -> SqlColumnIndex(unbox<SqlColumn list> columns))
    static let rec isMoreThan (most: int) (columns: SqlColumn list) =
        match columns with
        | [] -> false
        | _ :: rest -> most = 0 || isMoreThan (most - 1) rest

    let by (comparer: IEqualityComparer<string>) =
        lazy
            (let found = Dictionary<string, ResizeArray<SqlColumn>>(comparer)
             for column in columns do
                 match found.TryGetValue column.Name with
                 | true, those -> those.Add column
                 | _ -> found.[column.Name] <- ResizeArray [ column ]
             found)

    let ignoringCase = by StringComparer.OrdinalIgnoreCase
    let alike = by Kaminari.Sazanami.Arrow.TypeSystem.ArrowNames.Alike
    let held = lazy (columns |> Seq.map _.Internal |> HashSet)

    member private _.IgnoringCase: Dictionary<string, ResizeArray<SqlColumn>> = ignoringCase.Value
    member private _.Alike: Dictionary<string, ResizeArray<SqlColumn>> = alike.Value
    member private _.Held: HashSet<string> = held.Value

    static member private Of(columns: SqlColumn list) : SqlColumnIndex = known.GetValue(box columns, make)

    /// The columns `isNamed` says have a name, in order: `isAlike` of it but for case and underscores, else but for case.
    static member Named(columns: SqlColumn list, name: string, isAlike: bool, isNamed: string -> bool) : SqlColumn list =
        if isMoreThan fewColumns columns then
            let index: SqlColumnIndex = SqlColumnIndex.Of columns
            match (if isAlike then index.Alike else index.IgnoringCase).TryGetValue name with
            | true, those -> [ for c in those do if isNamed c.Name then c ]
            | _ -> []
        else
            columns |> List.filter (fun c -> isNamed c.Name)

    /// Whether an IR column holds one of the columns.
    static member Holds(columns: SqlColumn list, column: string) : bool =
        if isMoreThan fewColumns columns then
            let index: SqlColumnIndex = SqlColumnIndex.Of columns
            index.Held.Contains column
        else columns |> List.exists (fun c -> c.Internal = column)

/// A FROM item as names see it: its name (the alias, or the table's name; None for a derived table without an alias)
/// and its columns.
type internal SqlRelation =
    { Name: SqlIdentifier option
      /// The parts before its name, by which its columns are named too: `lake.sales.id`. None behind an alias.
      Within: SqlIdentifier list
      Columns: SqlColumn list
      /// Whether its name alone names its first column too, where no column has that name: `SELECT g FROM generate_series(1, 3) g`, as PostgreSQL has it.
      IsItem: bool }

    /// Every part of its name.
    member this.Path: SqlIdentifier list = this.Within @ Option.toList this.Name

/// The relations a name is resolved in, and the scope of the query around (a subquery's correlation): with the IR scope
/// number the subquery's OuterColumns carry.
type internal SqlScope =
    { Relations: SqlRelation list
      Outer: (SqlScope * int) option }

    static member Empty = { Relations = []; Outer = None }

/// Where a column name led.
[<RequireQualifiedAccess>]
type internal SqlResolution =
    /// The column; `outer` = the subquery scopes it was reached through, innermost first (empty: this query's own); `fields` = the
    /// names behind the column's, the fields read of the struct it holds (`s.a.b`).
    | Found of SqlColumn * outer: int list * fields: SqlIdentifier list
    | Ambiguous of candidates: string list
    /// No such column: the names that were in reach (for a suggestion), or no such table qualifier.
    | NotFound of inReach: Lazy<string list>
    | NoRelation of qualifier: string
    /// The name before the last is no table but a column, which has no such field (`column` holds a struct, or another value).
    | NoField of column: SqlColumn * field: SqlIdentifier

module internal SqlNames =

    /// Whether a name as written matches a defined name: exactly when quoted, ignoring case otherwise.
    let matches (written: SqlIdentifier) (defined: string) =
        if written.Quoted then written.Text = defined else String.Equals(written.Text, defined, StringComparison.OrdinalIgnoreCase)

    /// A relation's and column's name as messages show them.
    let qualified (relation: SqlRelation) (column: SqlColumn) =
        match relation.Path with
        | [] -> column.Name
        | path -> $"{SqlNameText.shown path}.{column.Name}"

    /// The relations of a name of several parts that these begin with, whole (`lake.gold.sales`) or from a later part on (`gold.sales`), and how many of the parts it is. The longest
    /// counts, and a whole name before a part of one: several are ambiguous. (Its last part alone names a relation as any other's name does.)
    let within (relations: SqlRelation list) (name: SqlName) : (SqlRelation * int) list =
        let found =
            [ for relation in relations do
                  let path = relation.Path
                  for length in 2 .. min path.Length name.Length do
                      if List.forall2 (fun part (own: SqlIdentifier) -> matches part own.Text) (List.take length name) (List.skip (path.Length - length) path) then
                          relation, struct (length, length = path.Length) ]
        match found with
        | [] -> []
        | _ ->
            let best = found |> List.map snd |> List.max
            [ for relation, rank in found do
                  if rank = best then
                      let struct (length, _) = rank
                      relation, length ]

    /// The field of a struct a name as written means: its name as defined and its type; several where only case tells them apart.
    let fieldsNamed (written: SqlIdentifier) (t: LogicalType) : (string * LogicalType) list =
        match SqlTypes.classify t with
        | SqlTypeClass.Struct fields -> fields |> List.filter (fst >> matches written)
        | _ -> []

    /// Whether an unquoted name is a defined one but for case and underscores: `shop_id` for the member ShopId of a LINQ query's rows.
    let private isAlike (written: SqlIdentifier) (defined: string) =
        not written.Quoted && Kaminari.Sazanami.Arrow.TypeSystem.ArrowNames.AreAlike(written.Text, defined)

    /// The columns of a relation that have a name as written; `alike`: that it is but for case and underscores.
    let private named (alike: bool) (written: SqlIdentifier) (columns: SqlColumn list) =
        SqlColumnIndex.Named(columns, written.Text, alike, (if alike then isAlike written else matches written))

    /// A name's column, columns told by `named`.
    let rec private resolveIn (alike: bool) (scope: SqlScope) (name: SqlName) (outer: int list) : SqlResolution =
        let ofColumn (column: SqlIdentifier) (fields: SqlIdentifier list) =
            let hits =
                [ for relation in scope.Relations do
                      for c in named alike column relation.Columns do
                          if c.Unqualified then relation, c ]
            match hits with
            | [ _, c ] -> SqlResolution.Found(c, outer, fields)
            | [] ->
              // (No two tables of a FROM have one name.)
              match scope.Relations |> List.tryFind (fun r -> r.IsItem && r.Columns.Head.Unqualified && matches column r.Name.Value.Text) with
              | Some item -> SqlResolution.Found(item.Columns.Head, outer, fields)
              | None -> SqlResolution.NotFound(lazy [ for r in scope.Relations do for c in r.Columns do if c.Unqualified then c.Name ])
            | many -> SqlResolution.Ambiguous(many |> List.map (fun (r, c) -> qualified r c))
        let inRelation (relation: SqlRelation) (column: SqlIdentifier) (fields: SqlIdentifier list) =
            match named alike column relation.Columns with
            | [ c ] -> SqlResolution.Found(c, outer, fields)
            | [] -> SqlResolution.NotFound(lazy (relation.Columns |> List.map _.Name))
            | many -> SqlResolution.Ambiguous(many |> List.map (qualified relation))
        let ofRelation (qualifier: SqlIdentifier) (column: SqlIdentifier) (fields: SqlIdentifier list) =
            let relations = scope.Relations |> List.filter (fun r -> r.Name |> Option.exists (fun n -> matches qualifier n.Text))
            match relations with
            | [] -> SqlResolution.NoRelation qualifier.Text
            | [ relation ] -> inRelation relation column fields
            | many -> SqlResolution.Ambiguous(many |> List.map (fun r -> SqlNameText.shown r.Path + "." + column.Text))
        // What a name leads to where the first field it reads is one of the column's.
        let withField (found: SqlResolution) =
            match found with
            | SqlResolution.Found(c, _, field :: _) when (fieldsNamed field c.Type).IsEmpty && not (SqlTypes.isJson c.Type) -> SqlResolution.NoField(c, field)
            | _ -> found
        // By the first part as a table, or as a column.
        let byParts () =
            match name with
            | [] -> SqlResolution.NotFound(lazy [])
            | [ column ] -> ofColumn column []
            // `x.a`: the column a of the table x, else the field a of the column x.
            | first :: second :: rest ->
                match withField (ofRelation first second rest) with
                | (SqlResolution.Found _ | SqlResolution.Ambiguous _) as column -> column
                | noColumn ->
                    match withField (ofColumn first (second :: rest)) with
                    | SqlResolution.NotFound _ -> noColumn
                    // (A column that is no struct, beside a table of its name or a column of one: the name was the table's.)
                    | SqlResolution.NoField _ when not noColumn.IsNoRelation -> noColumn
                    | field -> field
        let local =
            // `lake.sales.id`: the table of the longest name comes first.
            match within scope.Relations name with
            | (_, length) :: _ :: _ as several when name.Length > length ->
                SqlResolution.Ambiguous(several |> List.map (fun (r, _) -> SqlNameText.shown (r.Path @ List.skip length name)))
            | [ relation, length ] when name.Length > length ->
                let rest = List.skip length name
                match withField (inRelation relation rest.Head rest.Tail) with
                | (SqlResolution.Found _ | SqlResolution.Ambiguous _) as column -> column
                | noColumn ->
                    match byParts () with
                    | (SqlResolution.Found _ | SqlResolution.Ambiguous _) as other -> other
                    | _ -> noColumn
            | _ -> byParts ()
        match local, scope.Outer with
        | (SqlResolution.NotFound _ | SqlResolution.NoRelation _ | SqlResolution.NoField _), Some(parent, subquery) ->
            match resolveIn alike parent name (outer @ [ subquery ]) with
            | SqlResolution.Found _ as found -> found
            | SqlResolution.Ambiguous _ as ambiguous -> ambiguous
            | _ -> local
        | _ -> local

    /// Resolves a column name in a scope, then in the scopes around it.
    let resolve (scope: SqlScope) (name: SqlName) = resolveIn false scope name []

    /// `resolve`, and for a name that finds nothing so, in no scope, the one column it is but for underscores. A SELECT item of the very name comes
    /// before such a column: whoever looks for one asks `resolve` first.
    let reach (scope: SqlScope) (name: SqlName) =
        match resolve scope name with
        | SqlResolution.Found _
        | SqlResolution.Ambiguous _ as known -> known
        | unknown ->
            match resolveIn true scope name [] with
            | SqlResolution.Found _ as found -> found
            | _ -> unknown

    /// The columns of the table a name alone names, innermost first, where nothing else has it: its row.
    let rec rowOf (scope: SqlScope) (name: SqlIdentifier) : SqlRelation option =
        match scope.Relations |> List.filter (fun r -> not r.IsItem && r.Name |> Option.exists (fun n -> matches name n.Text)), scope.Outer with
        | [ relation ], _ -> Some relation
        | [], Some(parent, _) -> rowOf parent name
        | _ -> None

    /// The one of `fields` a member called `name` is read from: of its name, else but for case, else but for underscores.
    let fieldFor (name: string) (fields: string list) : string option =
        let one (isIt: string -> bool) = match fields |> List.filter isIt with [ found ] -> Some found | _ -> None
        one ((=) name)
        |> Option.orElseWith (fun () -> one (fun n -> String.Equals(n, name, StringComparison.OrdinalIgnoreCase)))
        |> Option.orElseWith (fun () -> one (fun n -> Kaminari.Sazanami.Arrow.TypeSystem.ArrowNames.AreAlike(n, name)))

    /// The edit distance of two names, ignoring case.
    let distance (a: string) (b: string) =
        let a, b = a.ToUpperInvariant(), b.ToUpperInvariant()
        let d = Array2D.zeroCreate (a.Length + 1) (b.Length + 1)
        for i in 0 .. a.Length do d.[i, 0] <- i
        for j in 0 .. b.Length do d.[0, j] <- j
        for i in 1 .. a.Length do
            for j in 1 .. b.Length do
                let cost = if a.[i - 1] = b.[j - 1] then 0 else 1
                d.[i, j] <- min (min (d.[i - 1, j] + 1) (d.[i, j - 1] + 1)) (d.[i - 1, j - 1] + cost)
        d.[a.Length, b.Length]

    /// The name in reach closest to a misspelt one, if one is close.
    let suggest (written: string) (inReach: string list) =
        let limit = max 1 (written.Length / 3)
        inReach
        |> List.distinct
        |> List.map (fun n -> n, distance written n)
        |> List.filter (fun (_, d) -> d <= limit)
        |> List.sortBy snd
        |> List.tryHead
        |> Option.map fst
