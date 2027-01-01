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
    let read = HashSet<ILogicalTableSource>(HashIdentity.Reference)

    member _.Catalog = catalog

    /// The view that is made: no query it reads may read it.
    member val Defining: SqlIdentifier option = None with get, set

    /// The tables made by SQL that were read.
    member _.Read: IReadOnlyCollection<ILogicalTableSource> = read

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
                    raise (SqlViewUnreadable($"The view {view.Name} cannot be read: {e.Reason}", Some hint))
            views.[view.Name] <- bound
            bound

    interface ISqlCatalog with
        member _.TimeZone = catalog.TimeZone
        member _.TableNames = (catalog :> ISqlCatalog).TableNames
        member _.FunctionNames = (catalog :> ISqlCatalog).FunctionNames

        member _.FindFunction name =
            match functions.TryGetValue name with
            | true, own -> Some own
            | _ -> (catalog :> ISqlCatalog).FindFunction name

        member this.FindTables name =
            match tables.TryGetValue name.Text with
            | true, own -> [ name.Text, own ]
            | _ ->
                match this.Defining with
                | Some made when String.Equals(made.Text, name.Text, StringComparison.OrdinalIgnoreCase) -> raise (SqlViewUnreadable($"The view {made.Text} reads itself", Some "A query that goes on from its own rows is written WITH RECURSIVE."))
                | _ ->
                    catalog.Find name
                    |> List.map (fun (registered, table) ->
                        match table with
                        | SqlTable.Given source -> registered, source
                        | SqlTable.Made(_, source) ->
                            read.Add source |> ignore
                            registered, source
                        | SqlTable.View view -> registered, this.View view)
