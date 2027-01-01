namespace Kaminari.Samidare.IR

open System

/// Translation-time capability queries answered by the execution backend.
/// Lets the frontend decide between native pushdown and managed fallback without referencing the backend.
type IBackendCapabilities =
    /// Whether the backend's native regex engine reads the .NET pattern (inline flags already applied) as .NET does.
    abstract IsRegexPatternSupported: pattern: string -> bool
    /// Whether the backend writes dates and times by the .NET custom format under the named culture as .NET does
    /// (ScalarFunction.DtToText).
    abstract IsDateTextSupported: format: string * culture: string -> bool
    /// Whether the backend can evaluate ScalarFunction.AssertCount (fail the query while it runs).
    abstract SupportsAssertions: bool
    /// Whether the backend runs windows as the IR has them: frames, ranks by the window's order, shifts over nulls. The
    /// SQL front end refuses what has no other form (WindowFrames) for one that does not, which writes
    /// that form as it lowers the plan.
    abstract RunsWindowFrames: bool
    /// Whether the backend computes this repeated subplan once by itself, and better than beneath a shared
    /// computation the plan declares. Common subplan sharing leaves such a subplan, with everything inside it, alone.
    abstract SharesRepeatedSubplanItself: subplan: LogicalPlan -> bool
    /// Whether the backend, where a plan leans on the order a source says its rows come in (ISourceOrdering), has the
    /// source check that order as it reads. Only for such a backend is a Sort taken out by what a source says: the
    /// plan then comes with the slots of the sources to check.
    abstract ChecksSourceOrder: bool
    /// Whether the backend counts the distinct values of all rows, or of groups by numbers, best as the rows of a grouping by them, whose groups its
    /// threads make apart. Only for such a backend are they written so (GroupingRewrites.distinctsByGrouping).
    abstract CountsDistinctByGrouping: bool
    /// Whether the backend computes a subplan that the optimized plan holds twice, the columns named differently, twice: such plans are then written
    /// with it shared (RepeatedSubplans).
    abstract RepeatsSubplans: bool
    /// Whether the backend groups, joins and partitions rows faster by a number than by strings that numbers can stand for. Only for such a backend are
    /// strings of small tables numbered (NumberedStrings).
    abstract GroupsFasterByNumbers: bool
    /// Whether the backend has a type of its own for enums (LogicalType.Enum), whose values are in the order of its categories. For
    /// one that has not, an enum the query makes is its member's name, as those of a column of names are (EnumResolution).
    abstract HasEnumType: bool
    /// Whether .NET code in a plan is called back from native code, row by row: the user is then warned of it.
    abstract CallsBack: bool
    /// Whether the type is of the backend's own library, whose methods are never user-defined functions.
    abstract IsEngineType: declaring: System.Type -> bool

/// Binds backend-native runtime objects (frames, compiled queryables) as opaque table sources.
type ISourceBinder =
    /// Returns an opaque table source when the value is a backend-native object, otherwise None.
    /// In-memory collections are not handled here: the frontend binds them symbolically as LogicalPlanSource.InMemory.
    abstract TryBindExternalSource: value: obj -> ILogicalTableSource option

/// Services an execution backend provides to the frontend during IR construction.
type IQueryBackend =
    inherit IBackendCapabilities
    inherit ISourceBinder
    /// The exception that reports a query stage the client evaluation policy does not allow to run on the client.
    abstract CreatePushdownFailure: stage: string * expressionText: string * unsupportedFeature: string -> exn

/// An outer row a nested compilation reads: inside a subquery, a lambda parameter of the enclosing query named
/// `Name` reads the row the subquery with `Scope` is evaluated for, translated in `Context` (the enclosing
/// translation context, boxed: its type is defined after this one) over `Schema`.
type internal OuterBinding = { Name: string; Scope: int; Context: obj; Schema: LogicalSchema }

/// What the translation of one expression node depends on besides the node: the translation context, the split hints
/// of the projection and the scope's switches and outer rows, all compared by reference (the objects are not changed,
/// only replaced).
[<Struct; CustomEquality; NoComparison>]
type internal TranslationKey =
    {
        Context: obj
        Expression: obj
        Hints: obj
        Outer: obj
        Switches: int
    }

    member private this.Same(o: TranslationKey) =
        obj.ReferenceEquals(this.Context, o.Context)
        && obj.ReferenceEquals(this.Expression, o.Expression)
        && obj.ReferenceEquals(this.Hints, o.Hints)
        && obj.ReferenceEquals(this.Outer, o.Outer)
        && this.Switches = o.Switches

    override this.Equals(other: obj) =
        match other with
        | :? TranslationKey as o -> this.Same o
        | _ -> false

    override this.GetHashCode() =
        let id (o: obj) = System.Runtime.CompilerServices.RuntimeHelpers.GetHashCode o
        HashCode.Combine(id this.Context, id this.Expression, id this.Hints, id this.Outer, this.Switches)

    interface IEquatable<TranslationKey> with
        member this.Equals(o: TranslationKey) = this.Same o

/// The state one compilation shares with the translators it runs: the backend, the diagnostics collected
/// while translating (the full-fallback reason, the UDFs pushed down) and per-projection translation hints.
///
/// Every entry point that translates expressions opens a scope with `CompilationScope.Enter` and reads the
/// diagnostics from it when done. Compilations nest (a subquery grafted into its outer query compiles while
/// the outer one is compiling): each opens its own scope, so nothing leaks between them, and an outer
/// compilation that wants a nested one's diagnostics takes them with `Absorb`. The innermost open scope is
/// found through a thread-local reference, because translators are deeply recursive functions sharing one
/// evaluator signature.
[<AllowNullLiteral>]
type internal CompilationScope private (backend: IQueryBackend, enclosing: CompilationScope) =
    [<ThreadStatic; DefaultValue>]
    static val mutable private current: CompilationScope

    let udfs = ResizeArray<string>()
    let mutable counter = 0

    member _.Backend = backend

    /// Why the query needs the full LINQ-to-Objects fallback, when a stage recorded it.
    member val FallbackReason: string option = None with get, set

    /// Whether LINQ-to-Objects takes over only for steps over the groups the query gives (GroupSteps): the plan ends at
    /// the GroupBy, whose groups are made in memory in any case, so the client evaluation policy has nothing to refuse. The
    /// same for steps over the elements of Chunk and AggregateBy.
    member val StepsOverGroups = false with get, set

    /// Whether an expression over a group may run whole as a callback over the group's elements (the last resort, after the
    /// forms the engine runs).
    member val WholeGroupCallbacks = false with get, set

    /// Highest index read per (target, separator) for the `s.Split(sep)[i]` accesses of the projection
    /// being translated, so that every access splits into the same number of parts.
    member val SplitIndexHints: Map<string * string, int> option = None with get, set

    /// Whether translation evaluated part of the query against its data (an uncorrelated subquery folded
    /// into a constant), which ties the result to the data read at compile time.
    member val EvaluatedAtCompile = false with get, set

    /// Conditions under which the expression being translated runs in C# (the left side of `&&`, the test of a
    /// `?:` branch, ...), each with the translation context (boxed) it was translated in. A UDF translated under
    /// guards of its own context is only invoked where they all hold, as C# short-circuit evaluation would.
    member val UdfGuards: (obj * ScalarExpr) list = [] with get, set

    /// UDFs pushed down to the backend, in the order first recorded.
    member _.Udfs: string list = List.ofSeq udfs

    member _.RecordUdf(description: string) =
        if not (udfs.Contains description) then
            udfs.Add description

    /// Records .NET code called on each row, `text` of the method `name`, and warns of it where that is a callback.
    member this.RecordCall(name: string, text: string, description: string) =
        if backend.CallsBack then
            Kaminari.Sazanami.Data.Udf.ArrowUdfBatchAdapter.WarnUdfDetected(name, text)

        this.RecordUdf description

    /// Takes the diagnostics of a compilation nested in this one; its fallback reason, when it has one,
    /// is the more specific.
    member this.Absorb(fallbackReason: string option, nestedUdfs: string list, evaluatedAtCompile: bool) =
        this.FallbackReason <- fallbackReason |> Option.orElse this.FallbackReason
        this.EvaluatedAtCompile <- this.EvaluatedAtCompile || evaluatedAtCompile
        for udf in nestedUdfs do
            this.RecordUdf udf

    /// The outermost scope this one is nested in (itself for a root compilation).
    member this.Root: CompilationScope = if isNull enclosing then this else enclosing.Root

    /// A number unique within the root compilation, which nested compilations share; a recompilation of the same
    /// query draws the same numbers (subquery scopes, fresh column names).
    member this.NextId() : int =
        let root = this.Root
        root.Bump()

    member private _.Bump() : int =
        counter <- counter + 1
        counter

    /// A fresh column name with a hint, unique within the root compilation.
    member this.FreshName(hint: string) : string = $"__sq{this.NextId()}_{hint}"

    /// The outer rows this compilation reads (set while a subquery's sequence compiles in a nested scope).
    member val OuterBindings: OuterBinding list = [] with get, set

    /// The binding of a lambda parameter of an enclosing query, here or in an enclosing compilation.
    member this.TryFindOuterBinding(name: string) : OuterBinding option =
        match this.OuterBindings |> List.tryFind (fun b -> b.Name = name) with
        | Some b -> Some b
        | None when isNull enclosing -> None
        | None -> enclosing.TryFindOuterBinding name

    /// Whether this compilation or an enclosing one reads outer rows: its plan is then not cached (it depends on
    /// the enclosing query's row and scope numbers).
    member this.ReadsOuterRows: bool =
        not this.OuterBindings.IsEmpty || (not (isNull enclosing) && enclosing.ReadsOuterRows)

    /// Whether the expression being translated may hold subqueries: set by the stages that replace them with the
    /// Decorrelation pass right after translating (elsewhere a subquery is not translated).
    member val AllowSubqueries = false with get, set

    /// Translations of expression nodes already made in this compilation (ExprTranslator.tryTranslateToScalar): a node
    /// in several places (an Expression instance an expression builder reuses) is translated once, into one object.
    member val Translations = System.Collections.Generic.Dictionary<TranslationKey, ScalarExpr>() with get

    /// What has no translation there: a method tries several ways, each of them its arguments anew, so a chain of calls over such a part would be tried
    /// some times as often a call more.
    member val Untranslated = System.Collections.Generic.HashSet<TranslationKey>() with get

    /// Whether a translation may be reused (TranslatesAlike), by node object.
    member val Reusable = System.Collections.Generic.Dictionary<ScalarExpr, bool>(HashIdentity.Reference) with get

    /// The key of the translation of `expression` in `context` here and now.
    member this.TranslationKeyOf(context: obj, expression: obj) : TranslationKey =
        {
            Context = context
            Expression = expression
            Hints = box this.SplitIndexHints
            Outer = box this.OuterBindings
            Switches = (if this.AllowSubqueries then 1 else 0) ||| (if this.WholeGroupCallbacks then 2 else 0)
        }

    /// Resolves a sequence expression into a plan over this compilation's sources (set by the compilation entry).
    member val ResolveSequence: (System.Linq.Expressions.Expression -> LogicalPlan option) option = None with get, set

    /// Whether the elements of a sequence expression may be missing (an outer join's other side; set by the compilation
    /// entry, MissingRows).
    member val ElementsMayBeMissing: (System.Linq.Expressions.Expression -> bool) option = None with get, set

    /// Whether the elements of `sequence` may be missing (ElementsMayBeMissing); false where the compilation does not say.
    member this.MayMissElementsOf(sequence: System.Linq.Expressions.Expression) : bool =
        this.ElementsMayBeMissing |> Option.exists (fun mayBe -> mayBe sequence)

    /// The plan of the rows a lambda being translated reads, by the name of its parameter (set by StageContext.makeCtx).
    member val RowPlans = System.Collections.Generic.Dictionary<string, LogicalPlan>() with get

    /// The sources of this compilation as registered so far (set by the compilation entry): which slots read one table.
    member val Sources: (unit -> SourceBinding array) option = None with get, set

    /// The innermost open scope. Throws if translation runs outside any scope.
    static member Current: CompilationScope =
        match CompilationScope.current with
        | null ->
            invalidOp
                "[Samidare Bug] Expression translation ran outside a compilation scope. The translation entry point must call CompilationScope.Enter."
        | scope -> scope

    /// The innermost open scope, if any.
    static member TryCurrent: CompilationScope option = Option.ofObj CompilationScope.current

    /// Opens a scope for the current thread until it is disposed, which reopens the enclosing one.
    static member Enter(backend: IQueryBackend) : CompilationScope =
        let scope = new CompilationScope(backend, CompilationScope.current)
        CompilationScope.current <- scope
        scope

    interface IDisposable with
        member _.Dispose() = CompilationScope.current <- enclosing
