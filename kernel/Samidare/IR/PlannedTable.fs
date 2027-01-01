namespace Kaminari.Samidare.IR

open System
open System.Collections.Generic

/// A table that is the rows of a plan (a SQL query, a view, files under the names of a row type's members): no backend reads it. The front ends write its
/// plan where a query scans it, before they optimize the whole (PlannedTables.expand), so that a filter over it reaches the tables beneath.
[<Sealed>]
type PlannedTable internal (name: string, schema: LogicalSchema, plan: LogicalPlan, sources: SourceBinding array, inAnyOrder: bool, live: LiveTable) =
    internal new(name, schema, plan, sources, inAnyOrder) = PlannedTable(name, schema, plan, sources, inAnyOrder, null)
    /// The plan, whose columns are the schema's, not optimized.
    member _.Plan = plan
    /// What its Scan slots read: no planned table is among them.
    member _.Sources = sources
    /// Whether its rows, read by no other query, may come in any order: those of a SQL query without an ORDER BY.
    member _.InAnyOrder = inAnyOrder
    member _.Name = name
    member _.Schema = schema
    /// What makes the plan again where the tables it reads are others; null: it is always this one.
    member internal _.Live: LiveTable = live
    /// The table as it is now: this one, where nothing it reads was changed. What keeps a planned table to read it later asks for this each time.
    member internal this.Latest: PlannedTable = if isNull live then this else live.Latest
    member internal _.With(live: LiveTable) = PlannedTable(name, schema, plan, sources, inAnyOrder, live)

    interface ILogicalTableSource with
        member _.Name = name
        member _.Schema = schema

/// A statement over tables that may change: its plan, made again when it is asked for after they did. They did where `isSame`, what the plan hangs on beside other
/// statements, says so, or where one of the live tables asked for their `Latest` while it was made is another now.
and [<Sealed; AllowNullLiteral>] LiveTable private (again: Func<struct (ILogicalTableSource * Func<bool>)>) =
    /// What is asked for on this thread: every statement is looked at once for it, however many read it.
    [<ThreadStatic; DefaultValue>]
    static val mutable private asked: Dictionary<LiveTable, PlannedTable>

    /// The live tables read for the plan that is being made on this thread.
    [<ThreadStatic; DefaultValue>]
    static val mutable private read: HashSet<PlannedTable>

    [<VolatileField>]
    let mutable made: LiveMade = null

    /// (Two threads may do so at once: either plan is right.)
    member private this.Make(plan: Func<struct (ILogicalTableSource * Func<bool>)>) : ILogicalTableSource =
        let outer = LiveTable.read
        let own = HashSet<PlannedTable>(HashIdentity.Reference)
        LiveTable.read <- own
        try
            match plan.Invoke() with
            | struct (:? PlannedTable as table, isSame) when not (isNull isSame) || own.Count > 0 ->
                let table = table.With this
                made <- LiveMade(table, isSame, Seq.toArray own)
                table
            | struct (other, _) -> other
        finally
            LiveTable.read <- outer

    /// `get`, once for what is asked for on this thread. One that is asked for while it is worked out reads itself.
    member private this.Once(get: unit -> ILogicalTableSource) : ILogicalTableSource =
        let isFirst = isNull LiveTable.asked
        if isFirst then LiveTable.asked <- Dictionary<LiveTable, PlannedTable>(HashIdentity.Reference)
        let asked = LiveTable.asked
        try
            match asked.TryGetValue this with
            | true, known when isNull (box known) ->
                raise (InvalidOperationException "A query reads itself: it was added to a catalog under the name of a table that it reads. Keep that table under another name, or add the query's rows as they are now: query.ToDataFrame().")
            | true, known -> known
            | _ ->
                asked.[this] <- Unchecked.defaultof<PlannedTable>
                let mutable isDone = false
                try
                    let table = get ()
                    match table with
                    | :? PlannedTable as planned -> asked.[this] <- planned
                    | _ -> asked.Remove this |> ignore
                    isDone <- true
                    table
                finally
                    if not isDone then asked.Remove this |> ignore
        finally
            if isFirst then LiveTable.asked <- null

    member private this.Now: PlannedTable =
        this.Once(fun () ->
            let known = made
            let isCurrent =
                not (isNull known)
                && (isNull known.IsSame || known.IsSame.Invoke())
                && known.Read |> Array.forall (fun (table: PlannedTable) -> obj.ReferenceEquals((table.Live: LiveTable).Now, table))
            if isCurrent then known.Table else this.Make again)
        :?> PlannedTable

    member this.Latest: PlannedTable =
        let table = this.Now
        if not (isNull LiveTable.read) then LiveTable.read.Add table |> ignore
        table

    /// The table of a statement whose plan `first` makes now and `again` later, each with what tells whether the plan is still the same.
    static member Of(first: Func<struct (ILogicalTableSource * Func<bool>)>, again: Func<struct (ILogicalTableSource * Func<bool>)>) : ILogicalTableSource =
        let live = LiveTable again
        live.Once(fun () -> live.Make first)

    /// That of what hangs on other live tables alone; no live one where it reads none.
    static member Of(made: Func<ILogicalTableSource>) : ILogicalTableSource =
        let plan = Func<_>(fun () -> struct (made.Invoke(), null))
        LiveTable.Of(plan, plan)

/// A plan as it was made: what tells whether it is still the same, and the live tables it read.
and [<Sealed; AllowNullLiteral>] internal LiveMade(table: PlannedTable, isSame: Func<bool>, read: PlannedTable array) =
    member _.Table: PlannedTable = table
    member _.IsSame: Func<bool> = isSame
    member _.Read: PlannedTable array = read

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
