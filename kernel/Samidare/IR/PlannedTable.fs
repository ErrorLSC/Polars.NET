namespace Kaminari.Samidare.IR

open System.Collections.Generic

/// A table that is the rows of a plan (a SQL query, a view, files under the names of a row type's members): no backend reads it. The front ends write its
/// plan where a query scans it, before they optimize the whole (PlannedTables.expand), so that a filter over it reaches the tables beneath.
[<Sealed>]
type PlannedTable internal (name: string, schema: LogicalSchema, plan: LogicalPlan, sources: SourceBinding array, inAnyOrder: bool) =
    /// The plan, whose columns are the schema's, not optimized.
    member _.Plan = plan
    /// What its Scan slots read: no planned table is among them.
    member _.Sources = sources
    /// Whether its rows, read by no other query, may come in any order: those of a SQL query without an ORDER BY.
    member _.InAnyOrder = inAnyOrder
    member _.Name = name
    member _.Schema = schema

    interface ILogicalTableSource with
        member _.Name = name
        member _.Schema = schema

module internal PlannedTables =

    let private isPlanned (binding: SourceBinding) =
        match binding with
        | SourceBinding.Table(:? PlannedTable) -> true
        | _ -> false

    let holds (sources: SourceBinding array) = Array.exists isPlanned sources

    /// `expand`, the sources given being those `plan` reads alone whether planned tables are among them or not.
    let own (shares: bool) (plan: LogicalPlan) (sources: SourceBinding array) : LogicalPlan * SourceBinding array =
        let scans = Dictionary<int, int>()
        let mutable lastShared = 0
        plan
        |> LogicalPlanOps.rewriteNested (fun node ->
            match node with
            | LogicalPlan.Scan(LogicalPlanSource.Slot slot, _) ->
                scans.[slot] <- (match scans.TryGetValue slot with | true, n -> n + 1 | _ -> 1)
            | LogicalPlan.Shared(id, _) -> lastShared <- max lastShared id
            | _ -> ()
            None)
        |> ignore
        let read = ResizeArray<SourceBinding>()
        let slots = Dictionary<obj, int>(HashIdentity.Reference)
        let slotOf (binding: SourceBinding) =
            let identity =
                match binding with
                | SourceBinding.Table table -> box table
                | SourceBinding.InMemory(rows, _) -> box rows
            match slots.TryGetValue identity with
            | true, slot -> slot
            | _ ->
                slots.[identity] <- read.Count
                read.Add binding
                read.Count - 1
        let nextShared () =
            lastShared <- lastShared + 1
            lastShared
        let bodies = Dictionary<int, LogicalPlan>()
        let bodyOf (slot: int) (table: PlannedTable) =
            match bodies.TryGetValue slot with
            | true, body -> body
            | _ ->
                let ids = Dictionary<int, int>()
                let body =
                    table.Plan
                    |> LogicalPlanOps.rewriteNested (function
                        | LogicalPlan.Scan(LogicalPlanSource.Slot own, schema) -> Some(LogicalPlan.Scan(LogicalPlanSource.Slot(slotOf table.Sources.[own]), schema))
                        | LogicalPlan.Shared(_, input) when not shares -> Some input
                        | LogicalPlan.Shared(id, input) ->
                            match ids.TryGetValue id with
                            | true, known -> Some(LogicalPlan.Shared(known, input))
                            | _ ->
                                ids.[id] <- nextShared ()
                                Some(LogicalPlan.Shared(ids.[id], input))
                        | _ -> None)
                let body = if shares && scans.[slot] > 1 then LogicalPlan.Shared(nextShared (), body) else body
                bodies.[slot] <- body
                body
        let expanded =
            plan
            |> LogicalPlanOps.rewriteNested (function
                | LogicalPlan.Scan(LogicalPlanSource.Slot slot, schema) ->
                    match sources.[slot] with
                    | SourceBinding.Table(:? PlannedTable as table) -> Some(bodyOf slot table)
                    | other -> Some(LogicalPlan.Scan(LogicalPlanSource.Slot(slotOf other), schema))
                | _ -> None)
        expanded, read.ToArray()

    /// `plan` with the plans of the planned tables among `sources` in the place of their scans, and the sources it then reads, each once.
    /// With `shares` the plan of a table scanned at several places is one Shared plan, and the Shared nodes within the tables' plans stay,
    /// under ids of their own; without, the plan is written at each place and theirs are unwrapped, for a front end that finds what repeats itself.
    let expand (shares: bool) (plan: LogicalPlan) (sources: SourceBinding array) : LogicalPlan * SourceBinding array =
        if not (holds sources) then plan, sources else own shares plan sources

    /// The table of a plan over `sources`, planned tables among them or not.
    let table (name: string) (schema: LogicalSchema) (plan: LogicalPlan) (sources: SourceBinding array) (inAnyOrder: bool) : PlannedTable =
        let plan, sources = expand true plan sources
        PlannedTable(name, schema, plan, sources, inAnyOrder)
