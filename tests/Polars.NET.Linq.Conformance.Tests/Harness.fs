namespace Polars.NET.Linq.Conformance.Tests

open System
open System.Collections.Generic
open System.IO
open System.Threading
open Xunit
open Kaminari.Inazuma
open Kaminari.Sazanami.Buffers
open Kaminari.Sazanami.Data.Building
open Polars.NET.Core.Enums
open Polars.NET.Core.Wrappers
open Kaminari.Samidare.IR
open Polars.NET.Core.Linq.Backend

/// A result relation: column names and rows of boxed values (null for a null).
type ResultTable = { Columns: string list; Rows: obj list list }

/// An execution engine for the LINQ IR. The conformance suite runs every plan on every engine; a new backend
/// joins the suite by implementing this and adding itself to `Engines.all`. Sources are in-memory .NET arrays
/// (SourceBinding.InMemory), which any engine can read, or make batches of (`InMemoryBatches`). What an engine runs
/// must be right; a plan it refuses (UnsupportedPlanException) must be on its list (`Refusals`).
type IIrEngine =
    abstract Name: string
    abstract Execute: plan: LogicalPlan * sources: SourceBinding array -> ResultTable

/// A result frame's columns and rows.
module ResultTable =
    let ofFrame (df: Polars.FSharp.DataFrame) : ResultTable =
        let columns = df.ColumnNames |> List.ofSeq
        { Columns = columns
          Rows = [ for r in 0 .. int df.Height - 1 -> [ for c in 0 .. columns.Length - 1 -> df.[r, c] ] ] }

/// The Polars backend: lowers the plan and collects it.
type PolarsEngine() =
    interface IIrEngine with
        member _.Name = "Polars"

        member _.Execute(plan, sources) =
            let handle = PolarsWrapper.LazyCollect(PolarsPhysicalLowerer.LowerPlan(sources, plan), PlEngine.Auto)
            use df = new Polars.FSharp.DataFrame(handle)
            ResultTable.ofFrame df

/// Rows of .NET objects as Arrow batches.
type InMemoryBatches =
    static member Of<'T>(rows: Array) : Apache.Arrow.RecordBatch =
        use builder = new ArrowRowBuilder<'T>()
        builder.AppendRange(ReadOnlySpan(rows :?> 'T array))
        builder.ExportBatch()

/// The managed engine (Inazuma), over the tables as Arrow batches.
type InazumaEngine() =
    /// The plan's rows, the tables saying the orders `said` of their rows (by slot; an empty one says none), and those of
    /// the slots `inOrder` read with their order checked: as a plan runs that the optimizer took a Sort out of by them.
    static member Run(plan: LogicalPlan, sources: SourceBinding array, said: (string * Kaminari.Sazanami.Ordering.SortKey) list array, inOrder: int list) : ResultTable =
        InazumaEngine.Run(plan, sources, said, inOrder, null)

    /// The same with the engine's options: null for those it has of itself, with which it merges joins, makes groups as
    /// the rows come and leaves a Sort out wherever it can.
    static member Run(plan: LogicalPlan, sources: SourceBinding array, said: (string * Kaminari.Sazanami.Ordering.SortKey) list array, inOrder: int list, options: EngineOptions) : ResultTable =
            let batches =
                [| for source in sources ->
                       match source with
                       | SourceBinding.InMemory(rows, rowType) ->
                           typeof<InMemoryBatches>.GetMethod("Of").MakeGenericMethod(rowType).Invoke(null, [| rows |]) :?> Apache.Arrow.RecordBatch
                       | SourceBinding.Table source -> invalidOp $"The table {source.Name} is not in memory." |]
            try
                let tables =
                    batches
                    |> Array.mapi (fun slot b ->
                        let order = if slot < said.Length then said[slot] |> List.map (fun (column, key) -> struct (column, key)) |> Array.ofList else [||]
                        SourceBinding.Table(MemoryBatchSource("table", b.Schema, [| b |], order, DeclaredOrder.Check)))
                let query = CompiledQuery.Create(plan, tables, options, inOrder)
                use stream = query.Execute()
                let rec rows () =
                    match stream.ReadNextRecordBatch CancellationToken.None with
                    | null -> []
                    | batch ->
                        use batch = batch
                        use df = Polars.FSharp.DataFrame.FromArrow batch
                        let first = (ResultTable.ofFrame df).Rows
                        first @ rows ()
                { Columns = [ for f in query.Schema.FieldsList -> f.Name ]; Rows = rows () }
            finally
                for b in batches do
                    b.Dispose()

    interface IIrEngine with
        member _.Name = "Inazuma"
        member _.Execute(plan, sources) = InazumaEngine.Run(plan, sources, [||], [])

    /// The plan with every Sort it has run: no join merged and no groups made as the rows come, for which the engine,
    /// left to itself, leaves out the Sorts of rows that come in their order (as the optimizer's pass takes them out).
    static member RunEverySort(plan: LogicalPlan, sources: SourceBinding array) : ResultTable =
        InazumaEngine.Run(plan, sources, [||], [], EngineOptions(Merge = Nullable false, Group = Nullable false))

module Engines =
    let all: IIrEngine list = [ PolarsEngine(); InazumaEngine() ]

/// The plans an engine is known to refuse (`inazuma-refused.tsv`: a plan's test and hash, then the reasons): a plan
/// refused that is not listed fails, and so does one listed that runs, so the list only gets shorter. To write it anew,
/// run the whole suite with INAZUMA_REFUSED_OUT naming a file: the refusals go there and none fails; sort it into place.
module Refusals =
    let private listed =
        lazy
            (File.ReadLines(Path.Combine(AppContext.BaseDirectory, "inazuma-refused.tsv"))
             |> Seq.map (fun line -> line.Substring(0, line.LastIndexOf '\t'))
             |> HashSet)

    let private out = Environment.GetEnvironmentVariable "INAZUMA_REFUSED_OUT"
    let private writing = obj ()

    let private key (plan: LogicalPlan) =
        let test = match NativeLeakTracking.Context with null -> "" | context -> context.Invoke()
        let hash = Security.Cryptography.SHA256.HashData(Text.Encoding.UTF8.GetBytes(LogicalPlanOps.formatPlan plan))
        $"{test}\t{Convert.ToHexString(hash, 0, 6)}"

    /// What running a plan gives, or None where the engine refuses it and is known to.
    let run (engine: IIrEngine) (plan: LogicalPlan) (sources: SourceBinding array) : ResultTable option =
        try
            let result = engine.Execute(plan, sources)
            if engine :? InazumaEngine && isNull out && listed.Value.Contains(key plan) then
                Assert.Fail $"{engine.Name} runs a plan listed as refused: take '{key plan}' off inazuma-refused.tsv."
            Some result
        with :? UnsupportedPlanException as e ->
            let reasons = e.Parts |> Seq.map (fun p -> p.ReplaceLineEndings " ") |> String.concat "; "
            // The hash tells the plan; the reasons are for reading.
            let reasons = if reasons.Length > 300 then reasons.Substring(0, 300) + " ..." else reasons
            let line = $"{key plan}\t{reasons}"
            if not (isNull out) then lock writing (fun () -> File.AppendAllLines(out, [ line ]))
            elif not (listed.Value.Contains(key plan)) then Assert.Fail $"{engine.Name} refuses a plan not listed in inazuma-refused.tsv:\n{line}"
            None

/// The in-memory tables a plan reads, each scanned through its slot.
type Tables() =
    let sources = ResizeArray<SourceBinding>()

    /// A Scan of a table of rows; its columns are the element type's public properties, in declaration order.
    member _.Scan<'T>(rows: 'T array) : LogicalPlan =
        let slot = sources.Count
        sources.Add(SourceBinding.InMemory(rows :> Array, typeof<'T>))
        let fields =
            typeof<'T>.GetProperties()
            |> Array.map (fun p -> p.Name, LogicalTypes.tryOfClrType p.PropertyType |> Option.defaultValue LogicalType.Unknown)
        LogicalPlan.Scan(LogicalPlanSource.Slot slot, LogicalSchema.OfFields fields)

    member _.Sources = sources.ToArray()

/// Builders for terse plans.
[<AutoOpen>]
module Ir =
    let col name = ScalarExpr.Column name
    let i64 (v: int64) = ScalarExpr.Literal(LiteralValue.Int64 v)
    let str (v: string) = ScalarExpr.Literal(LiteralValue.String v)
    let bool (v: bool) = ScalarExpr.Literal(LiteralValue.Bool v)
    let nullBool = ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Boolean)
    let bin op l r = ScalarExpr.Binary(op, l, r)
    let not' e = ScalarExpr.Unary(UnaryOp.Not, e)
    let agg kind e = ScalarExpr.Aggregation(kind, Some e, false)
    let len = ScalarExpr.Aggregation(AggKind.Len, None, false)
    let fn f args =
        let returns = match f with ScalarFunction.StrContains -> LogicalTypes.Boolean | _ -> LogicalType.Unknown
        ScalarExpr.Function(f, args, returns)
    let project input (cols: (string * ScalarExpr) list) = LogicalPlan.Project(input, cols)
    let filter input pred = LogicalPlan.Filter(input, pred)
    let asc e = { SortOrder.Expr = e; Descending = false; NullsLast = false }

    /// A nullable int64 value, for expected rows and row types.
    let n (v: int64) = Nullable v
    let nul: Nullable<int64> = Nullable()

module Conformance =
    /// Subqueries are replaced by joins before a plan reaches an engine (no engine evaluates one): the
    /// Decorrelation pass is part of every frontend's compilation, so the suite runs it first.
    let decorrelate (plan: LogicalPlan) : Result<LogicalPlan, string> =
        let mutable n = 0
        let fresh (hint: string) =
            n <- n + 1
            $"__sq{n}_{hint}"
        Kaminari.Samidare.IR.Passes.Decorrelation.tryPlan { Fresh = fresh; SupportsAssertions = true; CanonicalSlot = id } plan

    /// Then the plan's types are resolved (EnumResolution), as every frontend's compilation does: enum columns, .NET
    /// conversions, and casts of text to temporal types become what engines run.
    let private prepare (plan: LogicalPlan) : LogicalPlan =
        match decorrelate plan with
        | Ok p -> Kaminari.Samidare.PlanOptimizer.ResolveEnums p
        | Error reason -> failwithf "Decorrelation refused the plan: %s\n%s" reason (LogicalPlanOps.formatPlan plan)

    /// Integral values compare as int64 and floating values as double: the contract fixes a value's kind
    /// (integer, floating, string, bool), not its width.
    let private normalize (v: obj) : obj =
        match v with
        | null -> null
        | :? sbyte | :? int16 | :? int32 | :? int64 | :? byte | :? uint16 | :? uint32 | :? uint64 -> box (Convert.ToInt64 v)
        | :? single | :? double -> box (Convert.ToDouble v)
        | other -> other

    let private normalizeRows (rows: obj list list) = rows |> List.map (List.map normalize)

    let private sortRows (rows: obj list list) =
        rows |> List.sortBy (fun r -> r |> List.map (fun v -> if isNull v then "\u0000" else string v) |> String.concat "\u0001")

    /// Runs the plan as written and after the logical optimizer on every engine, and checks the result: the
    /// backend must implement each node's semantics, and the passes must preserve them.
    let private run (ordered: bool) (tables: Tables) (plan: LogicalPlan) (expected: obj list list) =
        let expected = normalizeRows expected
        let plan = prepare plan
        for engine in Engines.all do
            for label, p in [ "as written", plan; "optimized", LogicalOptimizer.optimize plan ] do
              match Refusals.run engine p tables.Sources with
              | None -> ()
              | Some result ->
                let actual = result.Rows |> normalizeRows
                let e, a = if ordered then expected, actual else sortRows expected, sortRows actual
                // Object.Equals, not F# `=`: a boxed NaN equals NaN (F# equality follows IEEE, NaN <> NaN).
                let sameRow (x: obj list) (y: obj list) = x.Length = y.Length && List.forall2 (fun (u: obj) v -> Object.Equals(u, v)) x y
                if not (e.Length = a.Length && List.forall2 sameRow e a) then
                    Assert.Fail(sprintf "%s (%s):\nexpected %A\nactual   %A\nplan %s" engine.Name label e a (LogicalPlanOps.formatPlan p))

    /// The rows, in this order.
    let rowsInOrder tables plan expected = run true tables plan expected

    /// The rows, in any order.
    let rowsInAnyOrder tables plan expected = run false tables plan expected

    /// The column names of the result.
    let columns (tables: Tables) (plan: LogicalPlan) (expected: string list) =
        let plan = prepare plan
        for engine in Engines.all do
            Refusals.run engine plan tables.Sources |> Option.iter (fun result -> Assert.Equal<string list>(expected, result.Columns))

    /// Running the plan raises the exception `'E` with this message, on every engine.
    let raises<'E when 'E :> exn> (tables: Tables) (plan: LogicalPlan) (message: string) =
        let plan = prepare plan
        for engine in Engines.all do
            let mutable refused = false
            let ex = Record.Exception(fun () -> refused <- (Refusals.run engine plan tables.Sources).IsNone)
            if not refused then Assert.Equal(message, (Assert.IsType<'E> ex).Message)

    /// Running the plan raises the exception `'E` on every engine, with the message that engine words it in.
    let raisesEach<'E when 'E :> exn> (tables: Tables) (plan: LogicalPlan) (message: IIrEngine -> string) =
        let plan = prepare plan
        for engine in Engines.all do
            let mutable refused = false
            let ex = Record.Exception(fun () -> refused <- (Refusals.run engine plan tables.Sources).IsNone)
            if not refused then Assert.Equal(message engine, (Assert.IsType<'E> ex).Message)

    /// The Decorrelation pass reports the plan's subquery shape as unsupported (the frontend evaluates it otherwise).
    let unsupported (plan: LogicalPlan) =
        match decorrelate plan with
        | Error _ -> ()
        | Ok p -> Assert.Fail(sprintf "expected an unsupported subquery, got:\n%s" (LogicalPlanOps.formatPlan p))
