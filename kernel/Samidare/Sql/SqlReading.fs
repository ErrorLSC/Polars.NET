namespace Kaminari.Samidare.Sql

open System
open System.Collections.Generic
open Kaminari.Samidare.IR

/// A catalog as one statement reads it: its views as tables, each bound when it is named, and beside the catalog's what the statement reads by names no text can write.
/// `plan` makes a table of a query of a text.
type internal SqlReading(catalog: SqlCatalog, plan: ISqlCatalog -> string -> SqlQuery -> SqlReads -> PlannedTable) =
    let tables = Dictionary<string, ILogicalTableSource>()
    let functions = Dictionary<string, SqlFunction>()
    let views = Dictionary<string, ILogicalTableSource>()

    let tablesFound = Dictionary<string, struct (SqlIdentifier * SqlTable)>()
    let functionsFound = Dictionary<string, SqlFunction>()
    let outsideFound = ResizeArray<SqlOutside>()

    let found (name: SqlIdentifier) (registered: string) (table: SqlTable) =
        tablesFound.[registered] <- struct ({ name with Text = registered; Quoted = true }, table)

    member _.Catalog = catalog

    /// What the names of several parts that the statement reads were found to be, by the names as they are written.
    member val Outside: IReadOnlyDictionary<string, SqlOutside> = readOnlyDict [] with get, set

    /// The table in an added catalog that the statement makes or changes.
    member val Target: SqlOutsideTarget option = None with get, set

    /// What tells whether the names read so far stand for the same in the catalog.
    member _.IsSame() : Func<bool> =
        let version = ref catalog.Version
        let tables, functions = Seq.toArray tablesFound.Values, Seq.toArray functionsFound
        // (A table of another catalog that can no longer be read: this text is bound again, and says so at its own place.)
        let isRead (table: SqlOutside) =
            match table with
            | SqlOutside.Found(:? PlannedTable as planned) when not (isNull planned.Live) -> (try planned.Live.Now |> ignore; true with :? SqlException -> false)
            | _ -> true
        let outside = Seq.toArray outsideFound
        Func<bool>(fun () ->
            outside |> Array.forall isRead &&
            let now = catalog.Version
            version.Value = now
            || (let isSame =
                    tables |> Array.forall (fun (struct (name, table)) -> match catalog.Find name with [ (_, found) ] -> obj.ReferenceEquals(found, table) | _ -> false)
                    && functions |> Array.forall (fun (KeyValue(name, called)) -> match (catalog :> ISqlCatalog).FindFunction name with Some found -> obj.ReferenceEquals(found, called) | None -> false)
                if isSame then version.Value <- now
                isSame))

    /// The view that is made: no query it reads may read it.
    member val Defining: SqlIdentifier option = None with get, set

    member this.Plan(text: string, query: SqlQuery, reads: SqlReads) : PlannedTable = plan this text query reads

    member _.Add(name: string, table: ILogicalTableSource) = tables.[name] <- table
    member _.AddFunction(name: string, called: SqlFunction) = functions.[name] <- called

    member private this.View(view: SqlView) : ILogicalTableSource =
        match views.TryGetValue view.Name with
        | true, bound -> bound
        | _ ->
            let bound =
                try this.Plan(view.Text, view.Query, view.Reads)
                with :? SqlException as e ->
                    let hint = e.Suggestion |> Option.defaultValue $"CREATE OR REPLACE VIEW {view.Name} AS ... gives it another query, DROP VIEW {view.Name} takes it away."
                    raise (SqlTableUnreadable($"The view {view.Name} cannot be read: {e.Reason}", Some hint))
            views.[view.Name] <- bound
            bound

    interface ISqlCatalog with
        member _.TimeZone = catalog.TimeZone
        member _.TableNames = (catalog :> ISqlCatalog).TableNames
        member _.FunctionNames = (catalog :> ISqlCatalog).FunctionNames

        member _.FindFunction name =
            match functions.TryGetValue name with
            | true, own -> Some own
            | _ ->
                let found = (catalog :> ISqlCatalog).FindFunction name
                found |> Option.iter (fun called -> functionsFound.[name] <- called)
                found

        member this.FindTables name =
            match tables.TryGetValue name.Text with
            | true, own -> [ name.Text, own ]
            | _ ->
                match this.Defining with
                | Some made when String.Equals(made.Text, name.Text, StringComparison.OrdinalIgnoreCase) -> raise (SqlTableUnreadable($"The view {made.Text} reads itself", Some "A query that goes on from its own rows is written WITH RECURSIVE."))
                | _ ->
                    catalog.Find name
                    |> List.map (fun (registered, table) ->
                        found name registered table
                        match table with
                        | SqlTable.Given source -> registered, TableAsk.Latest source
                        | SqlTable.Made(_, source) -> registered, source
                        | SqlTable.View view -> registered, this.View view
                        | SqlTable.Catalog _ -> raise (SqlTableUnreadable($"{registered} is a catalog, no table", Some $"Name a table of it: {registered}.sales. SHOW TABLES FROM {registered} lists them.")))

    interface IQualifiedTables with
        member _.With table =
            catalog.Listed |> Array.tryPick (fun (struct (registered, known)) -> match known with SqlTable.Catalog other when other.Knows table -> Some $"{registered}.{table}" | _ -> None)

        member this.Find read =
            let name = read.Name
            match tables.TryGetValue (List.last name).Text with
            | true, own -> own
            | _ ->
            let head = name.Head
            match catalog.Find head with
            | [ registered, (SqlTable.Catalog _ as table) ] ->
                found head registered table
                match this.Outside.[read.Written] with
                | SqlOutside.Found source as outside ->
                    outsideFound.Add outside
                    let latest = try TableAsk.Latest source with :? SqlException as e -> raise (SqlTableUnreadable(e.Reason, e.Suggestion))
                    if latest :? MissingTable then raise (SqlTableUnreadable($"Unknown table {read.Shown}", None))
                    latest
                | SqlOutside.Unreadable(reason, hint) -> raise (SqlTableUnreadable(reason, hint))
            | (registered, _) :: _ -> raise (SqlTableUnreadable($"{registered} is a table, no catalog", Some "A name of several parts begins with a catalog that the program added: lake.sales."))
            | [] ->
                let hint =
                    SqlNames.suggest head.Text [ for struct (registered, table) in catalog.Listed do match table with SqlTable.Catalog _ -> registered | _ -> () ]
                    |> Option.map (fun near -> $"Did you mean {near}?")
                    |> Option.defaultValue "The program adds it: catalog.Add(\"lake\", Lakehouse.Delta(directory))."
                raise (SqlTableUnreadable($"Unknown catalog {head.Text}", Some hint))
