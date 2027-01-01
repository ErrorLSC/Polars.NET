namespace Kaminari.Samidare.IR

open System
open System.Collections.Generic
open System.Threading
open System.Threading.Tasks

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
    member internal this.Latest: PlannedTable = if isNull live then this else TableAsk.Note(live, live.Now) :?> PlannedTable
    member internal _.With(live: LiveTable) = PlannedTable(name, schema, plan, sources, inAnyOrder, live)

    interface ILogicalTableSource with
        member _.Name = name
        member _.Schema = schema

/// What a table of it is may change from one time it is asked for to the next.
and [<AllowNullLiteral>] internal ILiveTable =
    /// The table as it is now, the same object where nothing changed.
    abstract Now: ILogicalTableSource

/// A table whose rows lie outside of the process (files): what there is of them is looked up, with IO, apart from the planning that asks for it (TableAsk.ToLook).
and [<AbstractClass>] OutsideTable() =
    /// The table as it was when it was looked up last.
    abstract Known: ILogicalTableSource
    /// Looks it up: `Known` is another object then where it is another table.
    abstract LookAsync: async: bool * cancellationToken: CancellationToken -> ValueTask

    /// What keeps the table to read it later asks for this each time.
    member internal this.Latest: ILogicalTableSource = TableAsk.Note(this, (this :> ILiveTable).Now)

    interface ILiveTable with
        member this.Now = TableAsk.Seen this

    interface ILogicalTableSource with
        member this.Name = this.Known.Name
        member this.Schema = this.Known.Schema

/// What an outside table is known as where there is none: before it was looked up, and after it was taken away. Whoever reads the table says so in its own words.
and [<Sealed>] internal MissingTable private () =
    static member val Instance: ILogicalTableSource = MissingTable()

    interface ILogicalTableSource with
        member _.Name = "missing"
        member _.Schema = { Fields = [] }

/// What is asked for together, on one thread at a time: a plan, and the tables it reads, each of which is one table for all of it.
and [<Sealed; AllowNullLiteral>] TableAsk() =
    [<ThreadStatic; DefaultValue>]
    static val mutable private current: TableAsk

    /// The live tables read for the plan that is being made on this thread, as they were.
    [<ThreadStatic; DefaultValue>]
    static val mutable private read: Dictionary<ILiveTable, ILogicalTableSource>

    let looked = Dictionary<OutsideTable, ILogicalTableSource>(HashIdentity.Reference)
    let toLook = Dictionary<OutsideTable, ILogicalTableSource>(HashIdentity.Reference) // as they were read

    /// The statements asked for, each looked at once however many read it; null: it is being worked out.
    member val internal Statements: Dictionary<LiveTable, PlannedTable> = Dictionary<LiveTable, PlannedTable>(HashIdentity.Reference)

    static member IsUnderWay: bool = not (isNull TableAsk.current)

    /// Whether tables were read that were not looked up for this.
    member _.HasToLook: bool = toLook.Count > 0

    /// What `plan` gives, its tables those this was asked for.
    member this.Run(plan: Func<'T>) : 'T =
        let outer = TableAsk.current
        TableAsk.current <- this
        this.Statements.Clear()
        try plan.Invoke() finally TableAsk.current <- outer

    /// The tables read that were not looked up yet.
    member _.ToLook: OutsideTable array = Seq.toArray toLook.Keys

    /// A table was looked up, and is the one it is now for all that is asked; whether that is another than was read.
    member _.Looked(table: OutsideTable) : bool =
        let known = table.Known
        looked.[table] <- known
        let isOther = not (obj.ReferenceEquals(known, toLook.[table]))
        toLook.Remove table |> ignore
        isOther

    static member internal Within(get: unit -> 'T) : 'T =
        if TableAsk.IsUnderWay then get () else TableAsk().Run(Func<'T> get)

    static member internal Current: TableAsk = TableAsk.current

    static member internal Seen(table: OutsideTable) : ILogicalTableSource =
        match TableAsk.current with
        | null -> table.Known
        | ask -> ask.Look table

    member private _.Look(table: OutsideTable) : ILogicalTableSource =
        match looked.TryGetValue table with
        | true, known -> known
        | _ ->
            match toLook.TryGetValue table with
            | true, known -> known
            | _ ->
                let known = table.Known
                toLook.[table] <- known
                known

    /// Notes what was read of a live table for the plan being made.
    static member internal Note(live: ILiveTable, table: ILogicalTableSource) : ILogicalTableSource =
        if not (isNull TableAsk.read) then TableAsk.read.[live] <- table
        table

    /// What `make` gives, and the live tables read for it.
    static member internal Reading(make: unit -> 'T) : struct ('T * struct (ILiveTable * ILogicalTableSource) array) =
        let outer = TableAsk.read
        let own = Dictionary<ILiveTable, ILogicalTableSource>(HashIdentity.Reference)
        TableAsk.read <- own
        try
            let made = make ()
            struct (made, [| for KeyValue(live, table) in own -> struct (live, table) |])
        finally
            TableAsk.read <- outer

    /// A table as it is now; what is no live one is always itself.
    static member Latest(table: ILogicalTableSource) : ILogicalTableSource =
        match table with
        | :? PlannedTable as planned -> planned.Latest
        | :? OutsideTable as outside -> outside.Latest
        | other -> other

/// A statement over tables that may change: its plan, made again when it is asked for after they did. They did where `isSame`, what the plan hangs on beside other
/// live tables, says so, or where one of those asked for their `Latest` while it was made is another now.
and [<Sealed; AllowNullLiteral>] LiveTable private (again: Func<struct (ILogicalTableSource * Func<bool>)>) =
    [<VolatileField>]
    let mutable made: LiveMade = null

    /// (Two threads may do so at once: either plan is right.)
    member private this.Make(plan: Func<struct (ILogicalTableSource * Func<bool>)>) : ILogicalTableSource =
        let struct (struct (table, isSame), read) = TableAsk.Reading(fun () -> plan.Invoke())
        if isNull isSame && read.Length = 0 then table
        else
            let planned =
                match table with
                | :? PlannedTable as planned -> planned
                | _ -> PlannedTable(table.Name, table.Schema, LogicalPlan.Scan(LogicalPlanSource.Slot 0, table.Schema), [| SourceBinding.Table table |], false)
            let live = planned.With this
            made <- LiveMade(live, isSame, read)
            live

    /// `get`, once for what is asked for. One that is asked for while it is worked out reads itself.
    member private this.Once(get: unit -> ILogicalTableSource) : ILogicalTableSource =
        TableAsk.Within(fun () ->
            let asked = TableAsk.Current.Statements
            match asked.TryGetValue this with
            | true, known when isNull (box known) ->
                raise (InvalidOperationException "A query reads itself: it was added to a catalog under the name of a table that it reads. Keep that table under another name, or add the query's rows as they are now: query.ToDataFrame().")
            | true, known -> known :> ILogicalTableSource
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
                    if not isDone then asked.Remove this |> ignore)

    member internal this.Now: ILogicalTableSource =
        this.Once(fun () ->
            let known = made
            let isCurrent =
                not (isNull known)
                && (isNull known.IsSame || known.IsSame.Invoke())
                && known.Read |> Array.forall (fun (struct (live: ILiveTable, table)) -> obj.ReferenceEquals(live.Now, table))
            if isCurrent then known.Table :> ILogicalTableSource else this.Make again)

    interface ILiveTable with
        member this.Now = this.Now

    /// The table of a statement whose plan `first` makes now and `again` later, each with what tells whether the plan is still the same.
    static member Of(first: Func<struct (ILogicalTableSource * Func<bool>)>, again: Func<struct (ILogicalTableSource * Func<bool>)>) : ILogicalTableSource =
        let live = LiveTable again
        live.Once(fun () -> live.Make first)

    /// That of what hangs on other live tables alone; no live one where it reads none.
    static member Of(made: Func<ILogicalTableSource>) : ILogicalTableSource =
        let plan = Func<_>(fun () -> struct (made.Invoke(), null))
        LiveTable.Of(plan, plan)

/// A plan as it was made: what tells whether it is still the same, and the live tables it read, as they were.
and [<Sealed; AllowNullLiteral>] internal LiveMade(table: PlannedTable, isSame: Func<bool>, read: struct (ILiveTable * ILogicalTableSource) array) =
    member _.Table: PlannedTable = table
    member _.IsSame: Func<bool> = isSame
    member _.Read: struct (ILiveTable * ILogicalTableSource) array = read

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
