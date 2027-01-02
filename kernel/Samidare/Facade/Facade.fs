namespace Kaminari.Samidare

open System
open Kaminari.Samidare.IR
open Kaminari.Samidare.IR.Passes
open System.Linq.Expressions

/// The IR's operations for C# callers: schema and type inference, formatting, JSON types. Part of Samidare's facade:
/// public for other assemblies, with no compatibility promise; signatures shaped for C# (no F# options, functions or
/// sets; nulls for absent values).
[<AbstractClass; Sealed>]
type IrOps =
    /// The expression as text (diagnostics, error messages).
    static member Format(expr: ScalarExpr) : string = LogicalPlanOps.formatScalar expr

    /// The plan as an indented tree of text (diagnostics, explain output).
    static member Format(plan: LogicalPlan) : string = LogicalPlanOps.formatPlan plan

    /// The columns (names and types) a plan yields.
    static member InferSchema(plan: LogicalPlan) : LogicalSchema = SchemaInference.inferPlanSchema plan

    /// Whether a plan reads the clock (ScalarFunction.Now).
    static member ReadsClock(plan: LogicalPlan) : bool = ClockReads.inPlan plan

    /// A plan as it is at an instant, for a backend to run: the instant in the place of each reading of the clock, and what is known by it worked out.
    static member AtTime(plan: LogicalPlan, now: DateTimeOffset) : LogicalPlan = ClockReads.at now plan

    /// The suffix of a join's right column whose name the left side has, when the join gives none.
    static member DefaultRightSuffix : string = LinqConstants.DefaultRightSuffix

    /// The names of the right side's key columns a join does not output, merged into the left's (IR/SEMANTICS.md, Joins and keys).
    static member CoalescedRightKeys(how: JoinKind, coalesce: JoinKeyCoalescing, leftOn: ScalarExpr list, rightOn: ScalarExpr list) : string array =
        SchemaInference.coalescedRightKeys how coalesce leftOn rightOn |> Set.toArray

    /// The type of an expression over `schema` (Unknown where the IR cannot tell).
    static member InferType(schema: LogicalSchema, expr: ScalarExpr) : LogicalType = SchemaInference.inferScalarType schema expr

    /// The JSON decoding schema of a .NET type, or null when it has none.
    static member TryInferJsonType(t: Type) : JsonDataType =
        match JsonDataTypeInference.tryInfer t with
        | Some json -> json
        | None -> Unchecked.defaultof<_>

/// The optimizer's passes and entry points for C# callers (part of Samidare's facade; see IrOps).
[<AbstractClass; Sealed>]
type PlanOptimizer =
    /// The plan with its windows in forms an engine without window frames runs (WindowFrames): the same plan where it has
    /// none to change. Fails with NotSupportedException where a window has no such form.
    static member ExpandWindowFrames(plan: LogicalPlan) : LogicalPlan =
        let expanded = WindowFrames.expand plan
        if obj.ReferenceEquals(expanded, plan) then plan
        else
            // The joins it wrote keep an order only where somebody reads it.
            GroupOrderRelaxation.applyCollectingUnorderedJoins
                Kaminari.Samidare.Config.SamidareConfig.AllowUnstableOrdering
                Kaminari.Samidare.Config.SamidareConfig.CollectColumnStatistics
                expanded
            |> fst

    /// Enum conversions resolved in a plan: every IR plan goes through this before a backend lowers it.
    static member ResolveEnums(plan: LogicalPlan) : LogicalPlan = EnumResolution.resolvePlan plan

    /// Enum conversions resolved in an expression over `schema` (aggregations taken per group).
    static member ResolveEnums(schema: LogicalSchema, expr: ScalarExpr) : ScalarExpr = EnumResolution.resolveScalar schema expr

    /// Enum conversions resolved in a value assigned to a column of `columnType` (an enum constant takes the column's
    /// representation).
    static member ResolveEnumAssignment(schema: LogicalSchema, columnType: LogicalType, expr: ScalarExpr) : ScalarExpr =
        EnumResolution.resolveAssignment schema columnType expr

    /// The plan a scalar terminal collects, prepared for a backend: enum conversions resolved in `backend`'s compilation
    /// scope (a checked sum asserts by its capabilities), the plan's rows freed from an order its terminal does not read
    /// and, with column statistics on, the joins that frees reordered.
    static member PrepareScalarPlan(backend: IQueryBackend, sources: SourceBinding array, plan: LogicalPlan) : LogicalPlan =
        use _scope = CompilationScope.Enter backend
        let resolved = EnumResolution.resolvePlan plan |> RaisingGuards.ofPlan
        if Kaminari.Samidare.Config.SamidareConfig.CollectColumnStatistics then
            // The freed joins can be reordered too, now that nothing observes their order.
            let relaxed, unorderedJoins = GroupOrderRelaxation.applyCollectingUnorderedJoins false true resolved
            JoinReordering.apply sources unorderedJoins relaxed
        else
            GroupOrderRelaxation.apply resolved

/// The passes of a complete query's plan, those of both frontends.
module internal QueryPlans =

    /// How many texts were translated, to mark the columns of each.
    let mutable translations = 0

    /// `plan` optimized, and the slots of the sources whose said order it leans on, where the backend has them check it.
    /// With `repeats` a subplan the plan holds more than once is one shared by its readers: LINQ writes a query out wherever it is used, where a text says
    /// what it names (WITH). With `rowsAlone` its rows are asked for in any order: its joins may build whichever side. With `looseTies` rows a Sort
    /// leaves tied may come in any order.
    let private optimizeWith (rowsAlone: bool) (looseTies: bool) (repeats: bool) (backend: IQueryBackend) (sources: SourceBinding array) (plan: LogicalPlan) : struct (LogicalPlan * int array) =
        LogicalPlanOps.expectDepth plan
        // The SQL frontend shares a common table expression's plan among its references; their filters move down to it
        // first (a shared plan is a barrier to pushdown), constant ones drop the branches of unions they empty, and the
        // shared plan is filtered by what its references read. What decorrelation wrote twice, to join it by row
        // number, is shared then, its filters in place. The rest of the optimization comes after.
        let resolved =
            // (By what the backend has, also where no compilation is under way.)
            use _scope = if CompilationScope.TryCurrent.IsNone then CompilationScope.Enter backend else null
            EnumResolution.resolvePlan plan
        let prepared =
            RaisingGuards.ofPlan resolved
            // (Before what the sums' arguments have in common is made a column.)
            |> OptimizerProbe.watched "SumsShared" GroupingRewrites.shareSums
            |> CommonSubexpressions.apply
            |> (if repeats then OptimizerProbe.watchedBy "CommonSubplanSharing" OptimizerProbe.sharesMore (CommonSubplanSharing.apply backend sources) else id)
            |> FilterNullSimplification.apply
            |> PredicatePushdown.apply
            |> ConstantFilterFolding.apply
            |> CommonSubplanSharing.applyToNumbered backend sources
            |> SharedConsumerFilters.apply
        let unstable = looseTies || Kaminari.Samidare.Config.SamidareConfig.AllowUnstableOrdering
        let statistics = Kaminari.Samidare.Config.SamidareConfig.CollectColumnStatistics
        let optimized, inOrder =
            LogicalOptimizer.complete rowsAlone unstable statistics backend.ChecksSourceOrder sources prepared
        let optimized = if backend.CountsDistinctByGrouping then OptimizerProbe.watched "DistinctsByGrouping" (GroupingRewrites.distinctsByGrouping sources) optimized else optimized
        let optimized = if backend.GroupsFasterByNumbers then OptimizerProbe.watched "NumberedStrings" (NumberedStrings.apply sources) optimized else optimized
        let optimized =
            if not backend.RepeatsSubplans then optimized
            else
                let sharedReads byKeys = OptimizerProbe.watched "SharedReads" (SharedReads.apply byKeys sources)
                // Behind all others: what is still the same then is what every reader wants.
                let repeated = OptimizerProbe.watched "RepeatedSubplans" RepeatedSubplans.apply
                let once = optimized |> sharedReads false |> repeated
                // Plans that are the same joins and all come before the table they read: of what these leave there are fewer rows to keep than of what the keys of one join leave.
                let byKeys = sharedReads true once
                let once = if obj.ReferenceEquals(byKeys, once) then once else repeated byKeys
                OptimizerProbe.watched "SharedApart" (SharedReads.apart sources) once
        struct (OptimizerProbe.tellCompleted sources optimized, Array.ofList inOrder)

    /// `optimizeWith`, the plan's rows in their order.
    let optimize (repeats: bool) (backend: IQueryBackend) (sources: SourceBinding array) (plan: LogicalPlan) : struct (LogicalPlan * int array) =
        optimizeWith false false repeats backend sources plan

    let private rowsOf (looseTies: bool) (repeats: bool) (backend: IQueryBackend) (sources: SourceBinding array) (plan: LogicalPlan) : struct (LogicalPlan * int array) =
        LogicalPlanOps.expectDepth plan
        let struct (optimized, inOrder) = optimizeWith true looseTies repeats backend sources (GroupOrderRelaxation.applyToRowsAlone plan)
        struct (GroupOrderRelaxation.applyToRowsAlone optimized, inOrder)

    /// `optimizeWith`, the plan's rows in any order.
    /// (Not for a plan whose own last Sort is asked for: it is one nothing observes.)
    let optimizeRows (repeats: bool) (backend: IQueryBackend) (sources: SourceBinding array) (plan: LogicalPlan) : struct (LogicalPlan * int array) =
        rowsOf false repeats backend sources plan

    /// A SQL query's plan: its rows in their order where an ORDER BY says one, else in any; those an ORDER BY leaves tied in any too (LINQ's OrderBy is stable, SQL's is not).
    let optimizeSql (inAnyOrder: bool) (backend: IQueryBackend) (sources: SourceBinding array) (plan: LogicalPlan) : struct (LogicalPlan * int array) =
        (if inAnyOrder then rowsOf true else optimizeWith false true) false backend sources plan

/// The LINQ frontend for C# backends: compiling a query's expression into an optimized pipeline, translating a lone
/// expression (part of Samidare's facade; see IrOps).
[<AbstractClass; Sealed>]
type QueryCompiler =
    /// Inlines a composed query that roots the operator chain as a constant (`Constant(o.Where(..)).Select(..)`, built by
    /// re-rooting a captured subquery or by hand) as its own expression, repeatedly. Its operators are then compiled with
    /// the chain; the stage parser stops at a constant and would read only the root table.
    static member private InlineComposedRoot(e: Expression) : Expression =
        match e with
        | :? ConstantExpression as c ->
            match c.Value with
            | :? IInternalQueryExplainable as q ->
                match (q :?> System.Linq.IQueryable).Expression with
                | :? ConstantExpression as own when obj.ReferenceEquals(own.Value, q) -> e
                | composed when c.Type.IsAssignableFrom composed.Type -> QueryCompiler.InlineComposedRoot composed
                | composed -> Expression.Convert(QueryCompiler.InlineComposedRoot composed, c.Type) :> Expression
            | _ -> e
        | :? MethodCallExpression as mc when mc.Arguments.Count > 0 && isNull mc.Object ->
            let source = QueryCompiler.InlineComposedRoot mc.Arguments.[0]
            if obj.ReferenceEquals(source, mc.Arguments.[0]) then e
            else mc.Update(null, Seq.append [ source ] (Seq.skip 1 mc.Arguments)) :> Expression
        | _ -> e

    /// Inlines every composed query constant within the expression (a query built on a root and embedded as a value, as F#
    /// quotations and expression builders embed one: `rows.SelectMany(r => Constant(o.Where(..)).Where(..).Take(1))`) as its
    /// own expression, the form of the same query written in place. The stage parser stops at a constant and would read
    /// only its root table, dropping the operators of the query it stands for. Roots stay constants.
    static member private InlineComposedConstants(e: Expression) : Expression =
        { new ExpressionVisitor() with
            override this.VisitConstant(node: ConstantExpression) =
                match node.Value with
                | :? IInternalQueryExplainable as q ->
                    match (q :?> System.Linq.IQueryable).Expression with
                    | :? ConstantExpression as own when obj.ReferenceEquals(own.Value, q) -> node :> Expression
                    | _ ->
                        // As that query compiles itself: an F# query after F#'s rewrites.
                        let inlined = this.Visit q.CompiledExpression
                        // A constant typed as the query class itself (`Expression.Constant(query)`) stands where an IQueryable
                        // is taken: the chain takes its place as it is, a conversion to the class would hide it.
                        if node.Type.IsAssignableFrom inlined.Type || not node.Type.IsInterface then inlined
                        else Expression.Convert(inlined, node.Type) :> Expression
                | _ -> node :> Expression }.Visit e

    /// Compiles a query's pipeline to optimized IR for `backend`, reusing the cached compilation of an identical query
    /// (same expression shape, parameter values, root tables' schemas and configuration) when one exists, bound to this
    /// query's own roots. `effectiveExpr` is the query's expression after any language-specific rewrite; `targetType` is
    /// the query's element type. The pipeline carries its own fallback and UDF diagnostics. With `mergeDiagnostics`
    /// (this query is grafted into an outer one being compiled), the outer compilation also takes them. With `rowsAlone` nobody reads the order of its rows.
    static member Compile
        (backend: IQueryBackend, root: ILogicalTableSource, targetType: Type, effectiveExpr: Expression, mergeDiagnostics: bool, rowsAlone: bool)
        : CompiledPipeline =
        // Rows of a group that the elements hold and nothing lists, as lists, where the engine then runs the whole query.
        let listed = if mergeDiagnostics then None else GroupSteps.tryListRows effectiveExpr
        match listed |> Option.map (fun listed -> QueryCompiler.CompileAsWritten(backend, root, targetType, listed, false, rowsAlone)) with
        | Some pipeline when pipeline.Compiled.Residual = ClientResidual.None && not pipeline.StepsOverGroups && pipeline.Udfs.IsEmpty -> pipeline
        | _ -> QueryCompiler.CompileAsWritten(backend, root, targetType, effectiveExpr, mergeDiagnostics, rowsAlone)

    static member private CompileAsWritten
        (backend: IQueryBackend, root: ILogicalTableSource, targetType: Type, effectiveExpr: Expression, mergeDiagnostics: bool, rowsAlone: bool)
        : CompiledPipeline =
        let effectiveExpr, isGrouping = QueryCompiler.InlineComposedRoot effectiveExpr |> QueryCompiler.InlineComposedConstants |> sliceUnderChunks |> GroupSteps.selectLast
        let effectiveExpr = ParameterNames.apart effectiveExpr
        use _schemas = PlanSchemaCache.Enter()
        let rootBinding = SourceBinding.Table root

        // The cache key covers composed query constants (query values embedded in the expression, such as a subquery)
        // by their full expression; compilation itself keeps resolving them as values (see
        // QueryPlanCache.InlineComposedQueries). With the cache disabled no key is computed.
        let keyed =
            if QueryPlanCache.Enabled then
                let keyExpr = QueryPlanCache.InlineComposedQueries effectiveExpr
                let keyExtraction = PartialEvaluator.extract keyExpr
                Some(keyExpr, keyExtraction)
            else
                None

        // A subquery's sequence reading the enclosing query's row compiles for that row (its scope numbers and
        // columns): it is not cached.
        let readsOuterRows = CompilationScope.TryCurrent |> Option.exists (fun s -> s.ReadsOuterRows)
        let probe =
            keyed
            |> Option.filter (fun _ -> not readsOuterRows)
            |> Option.bind (fun (_, keyExtraction) ->
                QueryPlanCache.TryCreateProbe(backend, targetType, keyExtraction.NormalizedExpression, keyExtraction.Parameters, mergeDiagnostics, rowsAlone))

        let pipeline =
            match probe |> Option.bind QueryPlanCache.TryGetBound with
            | Some cached -> cached
            | None ->
                let extraction =
                    match keyed with
                    | Some(keyExpr, keyExtraction) when obj.ReferenceEquals(keyExpr, effectiveExpr) -> keyExtraction
                    | _ -> PartialEvaluator.extract effectiveExpr
                let bound = PartialEvaluator.substituteExtracted extraction.NormalizedExpression extraction.Parameters |> ValueWindows.inlined |> conditionsAsWhere |> lengthsAsCounts |> tupleCreationsAsNew |> builtMembersRead |> rowContainsAsAny |> subqueryKeysAsColumns |> nestedSelectManyFlattened |> correlatedGroupStepsAsPairs |> carriedGroupsAsRows
                let stages = flattenStages bound []
                use scope = CompilationScope.Enter backend
                let compiled = TreeBuilder.buildCompiledQuery rootBinding root.Schema isGrouping stages
                // A table that is a plan is that plan from here on. (A plan for grafting keeps no Shared nodes.)
                let isPlanned = PlannedTables.holds compiled.Sources
                let compiled =
                    if isPlanned then
                        let plan, sources = PlannedTables.expand (not mergeDiagnostics) compiled.Plan compiled.Sources
                        { compiled with Plan = plan; Sources = sources }
                    else
                        compiled
                if (isGrouping || scope.StepsOverGroups) && compiled.Residual = ClientResidual.LinqToObjects then
                    match GroupSteps.tryFindQueryPerGroup bound with
                    | Some query ->
                        scope.StepsOverGroups <- false
                        scope.FallbackReason <-
                            if not isGrouping then
                                Some $"A step over the elements of Chunk or AggregateBy would run the query {query} once for each of them. Join the tables first."
                            else
                            Some $"A step over the groups would run the query {query} once for each group. Select what it reads of the groups first: .Select(g => new {{ g.Key, Count = g.Count() }}), in query syntax 'select new {{ g.Key, Count = g.Count() }} into g'."
                    | None -> ()
                // A query run whole in .NET without a reason of its own: a known shape within it tells why (Contains of a row
                // equal by reference, in a selection as in a predicate).
                if compiled.Residual = ClientResidual.LinqToObjects && scope.FallbackReason.IsNone then
                    scope.FallbackReason <- expressionAdvice bound
                let struct (plan, inOrder) =
                    // A grafted plan is optimized with the query it joins: optimized on its own, it would
                    // no longer equal another reference to the same query in that query.
                    // (Short-circuit evaluation for the nodes that may fail the query comes before anything is reordered: SEMANTICS.md, Guards.)
                    if mergeDiagnostics then struct (EnumResolution.resolvePlan compiled.Plan |> RaisingGuards.ofPlan, [||])
                    else Depth.guarded (fun () -> (if rowsAlone then QueryPlans.optimizeRows else QueryPlans.optimize) true scope.Backend compiled.Sources compiled.Plan)
                let pipeline =
                    {
                        Compiled =
                            { compiled with
                                Plan = plan
                                InOrder = inOrder }
                        // Groups chosen in the engine: the plan's rows are those to group, as without the steps that chose them.
                        Stages =
                            match compiled.Residual with
                            | ClientResidual.None when isGrouping -> GroupSteps.split stages |> Option.map fst |> Option.defaultValue stages
                            | _ -> stages
                        FallbackDiagnostic = scope.FallbackReason
                        StepsOverGroups = scope.StepsOverGroups
                        Udfs = scope.Udfs
                        EvaluatedAtCompile = scope.EvaluatedAtCompile
                    }
                probe |> Option.iter (fun p -> QueryPlanCache.Offer(p, pipeline, isGrouping))
                pipeline

        // The column its rows are read by where they carry their presence; in a plan grafted into another query, a name
        // of that query's (a cached plan's names are another compilation's).
        let presence () =
            if mergeDiagnostics then CompilationScope.TryCurrent |> Option.map (fun outer -> outer.FreshName "presence")
            else Some Kaminari.Sazanami.Data.Mapping.RowPresence.Column
        let pipeline = { pipeline with Compiled = TreeBuilder.rootPresence presence pipeline.Compiled }
        if mergeDiagnostics then
            CompilationScope.TryCurrent
            |> Option.iter (fun outer -> outer.Absorb(pipeline.FallbackDiagnostic, pipeline.Udfs, pipeline.EvaluatedAtCompile))
        pipeline

    /// A lone LINQ expression (outside a query pipeline: a merge condition, a key selector) as an IR expression over
    /// `schema` (the columns it reads), its enum conversions resolved and its raising nodes guarded (RaisingGuards), all
    /// in `backend`'s compilation scope; null when it does not translate.
    static member TryTranslateScalar(backend: IQueryBackend, context: TranslationContext, schema: LogicalSchema, expr: Expression) : ScalarExpr =
        use _scope = CompilationScope.Enter backend
        match tryTranslateToScalar context (PartialEvaluator.foldClosed expr) with
        | Some translated -> EnumResolution.resolveScalar schema translated |> RaisingGuards.ofExpr
        | None -> Unchecked.defaultof<_>

    /// Like TryTranslateScalar, for an expression whose value is stored into a column of `columnType` (an enum constant
    /// takes the column's representation).
    static member TryTranslateAssignment
        (backend: IQueryBackend, context: TranslationContext, schema: LogicalSchema, columnType: LogicalType, expr: Expression)
        : ScalarExpr =
        use _scope = CompilationScope.Enter backend
        match tryTranslateToScalar context (PartialEvaluator.foldClosed expr) with
        | Some translated -> EnumResolution.resolveAssignment schema columnType translated |> RaisingGuards.ofExpr
        | None -> Unchecked.defaultof<_>

    /// The members a constructor's arguments become, in its parameters' order, where it keeps each argument in the member of
    /// its name (a record's: `new Pair(x.K, x.T)`); null where it computes them or takes others.
    static member TryConstructorMembers(constructor': Reflection.ConstructorInfo) : string array =
        let members = RowExpressions.membersOfParameters constructor'
        if members.Length > 0 && Array.forall Option.isSome members && ConstructorMembers.keepsArguments constructor' = Some true then
            members |> Array.map (fun m -> m.Value.Name)
        else
            null

    /// The value of an expression that reads no query data (a captured variable, a closure), evaluated now.
    static member TryEvaluate(expr: Expression, [<Runtime.InteropServices.Out>] value: byref<obj>) : bool =
        match PartialEvaluator.tryEvaluate expr with
        | Some v ->
            value <- v
            true
        | None -> false

    /// The constant queryable a query's operator chain starts from, and its type; false when there is none.
    static member TryFindRootQueryable(expr: Expression, [<Runtime.InteropServices.Out>] root: byref<Expression>, [<Runtime.InteropServices.Out>] rootType: byref<Type>) : bool =
        match tryFindRootQueryable expr with
        | Some(r, t) ->
            root <- r
            rootType <- t
            true
        | None -> false

    /// The query as a frame: its elements' members alone, without the column their rows are read by (RowPresence).
    static member WithoutRowPresence(compiled: CompiledLogicalQuery) : CompiledLogicalQuery = TreeBuilder.rootPresence (fun () -> None) compiled

    /// Whether an element `selector` gives for an element of `sequence` may be missing (CompiledLogicalQuery.RowsMayBeMissing).
    static member MaySelectMissing(sequence: Expression, selector: LambdaExpression) : bool = MissingRows.maySelect sequence selector

    /// What the last of `stages` selects as `memberName` reads first of an element an outer join may leave missing, a
    /// member that cannot hold null (`k.Id`), and its type; false where it reads none (MissingRows.missingMemberRead).
    static member TryFindMissingMemberRead(stages: LinqStage list, memberName: string, [<Runtime.InteropServices.Out>] read: byref<string>, [<Runtime.InteropServices.Out>] readType: byref<Type>) : bool =
        match MissingRows.missingMemberRead stages memberName with
        | Some(text, t) ->
            read <- text
            readType <- t
            true
        | None -> false

    /// Whether a query's element type is a group (IGrouping, or what a GroupJoin yields).
    static member IsGroupingType(t: Type) : bool = isGroupingType t

    /// The plan with the entities of the join scopes still in effect over its rows packed into struct columns, so the
    /// rows materialize as `rowType`.
    static member PackRow(rowShape: RowShape, plan: LogicalPlan, rowType: Type) : RowPacking = EntityPacking.packRow rowShape plan rowType

    /// Enforces the client evaluation policy on a compiled query (`stage` names the step for messages): a full
    /// LINQ-to-Objects fallback or client predicates warn or throw as SamidareConfig.ClientEvaluationPolicy says, with the pipeline's own reason for the
    /// fallback when it recorded one.
    /// `expressionText` is called only for a message.
    static member EnforcePipelinePolicy
        (backend: IQueryBackend, stage: string, requiresClientFallback: bool, fallbackReason: string option, residual: ClientResidual, expressionText: Func<string>)
        : unit =
        enforcePipelinePolicy backend stage requiresClientFallback fallbackReason (ClientResidualOps.filters residual) (lazy (expressionText.Invoke()))

    /// A scalar LINQ terminal (Count, Any, First, Sum, ...) planned for `backend`: what to run and how its outcome
    /// becomes the result.
    static member PlanScalar<'TResult>(backend: IQueryBackend, provider: System.Linq.IQueryProvider, expr: Expression) : PlannedScalar<'TResult> =
        ScalarPlanner.plan<'TResult> backend provider (ParameterNames.apart expr)

    /// Whether a method is a scalar LINQ terminal the scalar planner plans.
    static member IsScalarReductionMethod(m: Reflection.MethodInfo) : bool = ScalarPlanner.isScalarReductionMethod m

    /// Whether an expression is a call of such a method of Queryable's.
    static member IsScalarTerminal(expr: Expression) : bool =
        match expr with
        | :? MethodCallExpression as call -> call.Method.DeclaringType = typeof<System.Linq.Queryable> && ScalarPlanner.isScalarReductionMethod call.Method
        | _ -> false

    /// The expression with its sorts by text given an ordinal comparer (the engine's order of text), for a step that runs
    /// on the client.
    static member OrderTextOrdinally(expr: Expression) : Expression = TextOrder.makeOrdinal expr

    /// Whether an expression reads no lambda parameter it does not declare: it has one value.
    static member ReadsNoParameter(expr: Expression) : bool = (ExpressionPatterns.freeParameters expr).IsEmpty

    /// A query over groups with its selections that keep the group moved behind the steps after them (GroupSteps.selectLast):
    /// the steps before them can run in the engine. So are the steps that take chunks by their position moved before the
    /// Chunk. Any other query as it is.
    static member SelectGroupsLast(expr: Expression) : Expression = sliceUnderChunks expr |> GroupSteps.selectLast |> fst

    /// Whether a query has a step whose elements are made on the client, of rows (Chunk, AggregateBy).
    static member ReadsMadeElements(expr: Expression) : bool = readsMadeElements expr

    /// An F# query expression's tree rewritten for translation (quotations, curried closures, AnonymousObject tuples,
    /// nested SelectMany chains); any other tree as it is.
    static member RewriteFSharpQuery(expr: Expression) : Expression =
        if FSharpAst.needsRewrite expr then FSharpAst.rewrite expr else expr

    /// The same of a query whose language nobody said: a tree C# wrote stays as it is.
    static member RewriteWhereFSharp(expr: Expression) : Expression =
        if FSharpAst.isWrittenInFSharp expr then QueryCompiler.RewriteFSharpQuery expr else expr

    /// The query with each sequence that a method or a delegate of the caller's is given of a row or a group (`F(g.Select(x => x.Price))`) collected into an
    /// array, which is a value: for a backend that calls it itself.
    static member CollectGivenSequences(expr: Expression) : Expression =
        let collected (arguments: System.Collections.ObjectModel.ReadOnlyCollection<Expression>) (parameters: Reflection.ParameterInfo array) =
            [| for argument, parameter in Seq.zip arguments parameters do
                   let isLazy =
                       match (ExpressionPatterns.unwrap argument).Type with
                       | t when t.IsGenericType ->
                           let t = t.GetGenericTypeDefinition()
                           t = typedefof<System.Collections.Generic.IEnumerable<_>> || t = typedefof<System.Linq.IOrderedEnumerable<_>> || t = typedefof<System.Linq.IGrouping<_, _>>
                       | _ -> false
                   match Kaminari.Sazanami.Data.Udf.UserFunctions.ItemOf parameter.ParameterType with
                   | null -> argument
                   | item when isLazy && parameter.ParameterType.IsInterface && not (ExpressionPatterns.freeParameters argument).IsEmpty ->
                       Expression.Call(typeof<System.Linq.Enumerable>, "ToArray", [| item |], argument) :> Expression
                   | _ -> argument |]
        { new ExpressionVisitor() with
            override _.VisitMethodCall call =
                match base.VisitMethodCall call with
                | :? MethodCallExpression as call when OperatorAndUdfTranslator.isUsersMethod call.Method -> call.Update(call.Object, collected call.Arguments (call.Method.GetParameters()))
                | other -> other
            override _.VisitInvocation call =
                match base.VisitInvocation call with
                | :? InvocationExpression as call when not (call.Expression :? LambdaExpression) ->
                    call.Update(call.Expression, collected call.Arguments (call.Expression.Type.GetMethod("Invoke").GetParameters()))
                | other -> other
        }.Visit expr

    /// The query with LINQ's folds by a function of the caller's (Aggregate over a group, AggregateBy) as folds of lists: for a backend that runs these.
    static member FoldLists(expr: Expression) : Expression = Folds.rewrite expr

    /// `rows.Aggregate(..)`, the end of a query, as a query of one row, or of none where there are no rows; and what it gives then (null: LINQ fails, as nothing begins the fold).
    static member FoldOfAllRows(call: MethodCallExpression) : struct (Expression * Func<obj>) =
        struct (Folds.ofAllRows call, (if call.Arguments.Count = 2 then null else Func<obj>(fun () -> (Folds.ofNoRows call).Value)))

    /// Whether a stage is applied after the native plan is collected (shuffle, chunk, ...), so that the plan's rows are not
    /// yet the query's.
    static member IsPostCollect(stage: LinqStage) : bool = LinqStageTraits.isPostCollect stage

    /// The expression with its closure variables and local computations (everything that reads no query data)
    /// evaluated into constants.
    static member EvaluateCapturedValues(expr: Expression) : Expression = PartialEvaluator.eval expr

    /// The expression under its quotes and conversions.
    static member Unwrap(expr: Expression) : Expression = ExpressionPatterns.unwrap expr

/// A Spark expression bound to the IR (SqlFrontend.BindSparkExpression).
[<Sealed>]
type BoundSparkExpression(expr: ScalarExpr, valueType: LogicalType, columns: string array) =
    /// The value, its raising nodes guarded (RaisingGuards).
    member _.Expr = expr
    /// The value's type (Spark's: an instant for TIMESTAMP, a timestamp without a zone for TIMESTAMP_NTZ).
    member _.Type = valueType
    /// The columns it reads, as the table defines them, in the order first read.
    member _.Columns = columns

/// Column statistics from a sample of a source's rows (part of Samidare's facade; see IrOps).
[<AbstractClass; Sealed>]
type SampledStatistics =
    /// What `sample` says, its numbers and dates as doubles; with `range`, the least and the greatest value where they are
    /// known, which a sample may miss, and with `nulls` the share of nulls where that is.
    static member internal Of(sample: Kaminari.Sazanami.Statistics.ColumnSample, range: struct (LiteralValue * LiteralValue) voption, nulls: Nullable<float>) : ColumnStatistics =
        let literal (value: obj) =
            match value with
            | :? float as number -> LiteralValue.Float64 number
            | text -> LiteralValue.String(string text)
        let least, greatest =
            match range, sample.Numbers with
            | ValueSome(struct (low, high)), _ -> Some low, Some high
            | _, [||] -> None, None
            | _, numbers -> Some(LiteralValue.Float64 numbers[0]), Some(LiteralValue.Float64 numbers[numbers.Length - 1])
        let nullFraction = if nulls.HasValue then nulls.Value else sample.NullFraction
        // Shares of all rows: of the values as many as the sample has, of nulls as there are.
        let ofAll = if sample.NullFraction < 1.0 then (1.0 - nullFraction) / (1.0 - sample.NullFraction) else 1.0
        {
            NullFraction = Some nullFraction
            DistinctCount = Some sample.Distinct
            Min = least
            Max = greatest
            FrequentValues = [ for struct (value, share) in sample.Frequent -> literal value, share * ofAll ]
            Histogram = if sample.Numbers.Length = 0 then None else Some sample.Numbers
            Origin = if sample.IsWhole then StatisticsOrigin.Exact else StatisticsOrigin.Sampled
        }

/// The order the rows of a query's plan are known to come in, by the plan and by what its sources say of their rows
/// (ISourceOrdering): the optimizer's own rules (KnownOrder), for an engine to choose by (part of Samidare's facade;
/// see IrOps). An engine that leans on an order has the source it comes from check it as it reads.
[<Sealed>]
type internal RowOrders(sources: SourceBinding array) =
    // The nodes themselves: equal plans are not one node.
    let kept = System.Collections.Generic.HashSet<LogicalPlan>(HashIdentity.Reference)
    let leftOut = System.Collections.Generic.HashSet<LogicalPlan>(HashIdentity.Reference)

    let facts =
        {
            SourceOrder = KnownOrder.saidBy sources
            StableSorts = not Kaminari.Samidare.Config.SamidareConfig.AllowUnstableOrdering
            UnorderedJoinsKeepLeft = false
            KeepsOrder = kept.Contains
            LeftOut = leftOut.Contains
        }

    /// The facts without what the sources say: what the plan alone tells (and what `Keeps` and `LeavesOut` were told).
    let alone = { facts with SourceOrder = fun _ -> [] }

    /// Tells that `node`, which states no order, gives its rows in the one it would state if it maintained order, as
    /// the caller runs it (a Join it merges of its inputs; a GroupBy it groups as the rows come, in the order of its
    /// keys): what `Of` and `Merge` say of the nodes above it follows. The node itself is meant, not one equal to it,
    /// and only once it is certain to be run so: an order said of rows that do not come in it gives wrong rows.
    member _.Keeps(node: LogicalPlan) : unit = kept.Add node |> ignore

    /// Tells that the caller leaves `sort` out, its rows coming in its order already (`Sorted`): the node itself, as
    /// `Keeps` means it. From then on the order of its rows is its input's, and what leans on it leans on what that
    /// one rests on: `Merge`, `Grouping` and `Sorted` give the source's slot for a node above it, where they gave
    /// none while the Sort was taken to sort.
    member _.LeavesOut(sort: LogicalPlan) : unit = leftOut.Add sort |> ignore

    /// The column of `input` a join key of it is in the order of (KnownOrder.keyColumn: the column, or it cast to a
    /// wider integer type); null for any other key.
    member _.KeyColumn(input: LogicalPlan, key: ScalarExpr) : string =
        KnownOrder.keyColumn (SchemaInference.inferPlanSchema input) key |> Option.toObj

    /// The columns the rows of `plan` are sorted by, the first one first; empty when no order is known.
    member _.Of(plan: LogicalPlan) : ColumnOrder list = KnownOrder.ofPlan facts plan

    /// The slot of the source whose said order that of `plan` may come from, to be read with it checked by whoever
    /// leans on `Of plan`; -1 where no source's does.
    member _.Source(plan: LogicalPlan) : int =
        match KnownOrder.orderSource plan with
        | ValueSome slot when not (KnownOrder.saidBy sources (LogicalPlanSource.Slot slot)).IsEmpty -> slot
        | _ -> -1

    /// The keys a merge of the inputs of `join` reads them by, in the order it reads them; empty when the node is not
    /// one to merge. It is when it is a Join of kind Inner, Left, Semi or Anti whose keys are all columns (or columns
    /// cast to wider integers: KnownOrder.keyColumn, which the keys are named by), with both inputs known to come in the
    /// same order of the same pairs of keys (KnownOrder.mergeKeys, over `Of` each input, a column of an order read as
    /// the key it is known to equal: KnownOrder.equalColumns).
    ///
    /// With them, for each input, the slot of the source whose said order the pairing leans on, to be read with it
    /// checked by whoever merges; -1 where the input's plan alone gives the order (a Sort of its own), and for both
    /// when the result is empty. An input whose order needs what a source says, with no such source found, is not
    /// merged.
    member this.Merge(join: LogicalPlan, [<Runtime.InteropServices.Out>] leftSlot: byref<int>, [<Runtime.InteropServices.Out>] rightSlot: byref<int>) : MergeKey[] =
        leftSlot <- -1
        rightSlot <- -1
        match join with
        | LogicalPlan.Join(left, right, leftOn, rightOn, (JoinKind.Inner | JoinKind.Left | JoinKind.Semi | JoinKind.Anti), _, _, _, _) when not leftOn.IsEmpty ->
            match KnownOrder.keyColumns (SchemaInference.inferPlanSchema left) leftOn, KnownOrder.keyColumns (SchemaInference.inferPlanSchema right) rightOn with
            | Some leftKeys, Some rightKeys ->
                let struct (keys, leftLeaned, rightLeaned) = this.Paired(left, right, leftKeys, rightKeys)
                leftSlot <- leftLeaned
                rightSlot <- rightLeaned
                keys
            | _ -> [||]
        | _ -> [||]

    /// `Merge` by these columns of the two inputs, pair by pair: the keys, and the slots leaned on.
    member private this.Paired(left: LogicalPlan, right: LogicalPlan, leftKeys: string list, rightKeys: string list) : struct (MergeKey[] * int * int) =
        // Each side's order, and what its plan alone gives of it, in the names of the join's keys.
        let named (side: LogicalPlan) (sideKeys: string list) =
            let classes = KnownOrder.equalColumns side
            KnownOrder.inTermsOf sideKeys classes (this.Of side), KnownOrder.inTermsOf sideKeys classes (KnownOrder.ofPlan alone side)
        let (leftKnown, leftAlone), (rightKnown, rightAlone) = named left leftKeys, named right rightKeys
        let keys = KnownOrder.mergeKeys leftKeys rightKeys leftKnown rightKnown
        // The source a side's order is leaned on: none (-1) when the side's plan gives the keys' order with no
        // source saying one; ValueNone when it takes a source's say and none is found.
        let leanedOn (side: LogicalPlan) (known: ColumnOrder list) (byPlan: ColumnOrder list) : int voption =
            if List.truncate keys.Length byPlan = List.truncate keys.Length known then ValueSome -1
            else
                match this.Source side with
                | -1 -> ValueNone
                | slot -> ValueSome slot
        if keys.IsEmpty then struct ([||], -1, -1)
        else
            match leanedOn left leftKnown leftAlone, leanedOn right rightKnown rightAlone with
            | ValueSome leftLeaned, ValueSome rightLeaned -> struct (Array.ofList keys, leftLeaned, rightLeaned)
            | _ -> struct ([||], -1, -1)

    /// The keys a merge of the inputs of an as-of join reads them by, as `Merge` gives those of a Join: some of its `by` keys,
    /// or none, in the order both inputs come sorted by them, and the `on` key behind them. Empty where the inputs are not
    /// both known to come in such an order, or the `on` keys are no columns; a `by` key that is none is just not among them.
    member this.MergeNearest(join: LogicalPlan, [<Runtime.InteropServices.Out>] leftSlot: byref<int>, [<Runtime.InteropServices.Out>] rightSlot: byref<int>) : MergeKey[] =
        leftSlot <- -1
        rightSlot <- -1
        match join with
        | LogicalPlan.JoinAsOf(left, right, spec) ->
            let leftColumn, rightColumn = KnownOrder.keyColumn (SchemaInference.inferPlanSchema left), KnownOrder.keyColumn (SchemaInference.inferPlanSchema right)
            match leftColumn spec.LeftOn, rightColumn spec.RightOn with
            | Some leftOn, Some rightOn ->
                let by = List.zip spec.LeftBy spec.RightBy |> List.choose (fun (l, r) -> Option.map2 (fun l r -> l, r) (leftColumn l) (rightColumn r))
                if by |> List.exists (fun (l, r) -> l = leftOn || r = rightOn) then [||]
                else
                    // The keys before the on key in the left side's order: the right one is to come by their partners.
                    let known = KnownOrder.inTermsOf (leftOn :: List.map fst by) (KnownOrder.equalColumns left) (this.Of left)
                    let before = known |> List.takeWhile (fun o -> o.Column <> leftOn) |> List.map (fun o -> o.Column)
                    if before.Length = known.Length then [||]
                    else
                        let leading = by |> List.filter (fun (l, _) -> List.contains l before)
                        let struct (keys, leftLeaned, rightLeaned) = this.Paired(left, right, List.map fst leading @ [ leftOn ], List.map snd leading @ [ rightOn ])
                        leftSlot <- leftLeaned
                        rightSlot <- rightLeaned
                        keys
            | _ -> [||]
        | _ -> [||]

    /// The order one input of `join` is to come in to be merged with the other one as that comes (KnownOrder.facing): what a
    /// Sort of it would have to say, which may be had by reading it from its end (`Turned`). `right` says which input. Empty
    /// for a node that is no Join `Merge` looks at, or whose inputs are not both known to come in an order of its keys.
    member this.Facing(join: LogicalPlan, right: bool) : SortOrder list =
        match join with
        | LogicalPlan.Join(leftInput, rightInput, leftOn, rightOn, (JoinKind.Inner | JoinKind.Left | JoinKind.Semi | JoinKind.Anti), _, _, _, _) when not leftOn.IsEmpty ->
            match KnownOrder.keyColumns (SchemaInference.inferPlanSchema leftInput) leftOn, KnownOrder.keyColumns (SchemaInference.inferPlanSchema rightInput) rightOn with
            | Some leftKeys, Some rightKeys ->
                let named (side: LogicalPlan) (sideKeys: string list) = KnownOrder.inTermsOf sideKeys (KnownOrder.equalColumns side) (this.Of side)
                let leftKnown, rightKnown = named leftInput leftKeys, named rightInput rightKeys
                if right then KnownOrder.facing leftKeys rightKeys leftKnown rightKnown else KnownOrder.facing rightKeys leftKeys rightKnown leftKnown
            | _ -> []
        | _ -> []

    /// The columns the rows a GroupBy reads are known to come sorted by, where that puts the rows of each group
    /// together: its keys, in the order of the rows (not the one they are written in), with the direction and the
    /// nulls' end of each. Empty when the node is not one to group as its rows come: it is when it is a GroupBy whose
    /// keys are all columns (under an alias or not) and exactly they lead the known order of its input
    /// (KnownOrder.groupingOrder over `Of` the input, a column of the order read as the key it is known to equal).
    ///
    /// With them the slot of the source whose said order that leans on, to be read with it checked by whoever groups
    /// so; -1 where the input's plan alone gives the order, and when the result is empty. An input whose order needs
    /// what a source says, with no such source found, is not grouped so.
    member this.Grouping(groupBy: LogicalPlan, [<Runtime.InteropServices.Out>] slot: byref<int>) : ColumnOrder[] =
        slot <- -1
        match groupBy with
        | LogicalPlan.GroupBy(input, keys, _, _, _) when not keys.IsEmpty ->
            match KnownOrder.columnsOf keys with
            | Some names ->
                let classes = KnownOrder.equalColumns input
                let leading (known: ColumnOrder list) = KnownOrder.groupingOrder names (KnownOrder.inTermsOf names classes known)
                let known, byPlan = leading (this.Of input), leading (KnownOrder.ofPlan alone input)
                if known.IsEmpty then [||]
                elif byPlan = known then Array.ofList known
                else
                    match this.Source input with
                    | -1 -> [||]
                    | leaned ->
                        slot <- leaned
                        Array.ofList known
            | None -> [||]
        | _ -> [||]

    /// Whether the rows a Sort reads are known to come in its order already (KnownOrder.knownPrefix of `Of` its input,
    /// over all its orderings): it then gives them as they come. With it the slot of the source whose said order
    /// that leans on, to be read with it checked by whoever leaves the sort out; -1 where the input's plan alone gives
    /// the order (with what `Keeps` was told). False where a source's say is needed and no such source is found, and
    /// for a node that is no Sort.
    member this.Sorted(sort: LogicalPlan, [<Runtime.InteropServices.Out>] slot: byref<int>) : bool =
        slot <- -1
        match sort with
        | LogicalPlan.Sort(input, orderings) ->
            let inOrder (known: ColumnOrder list) = KnownOrder.knownPrefix known orderings = orderings.Length
            if not (inOrder (this.Of input)) then false
            elif inOrder (KnownOrder.ofPlan alone input) then true
            else
                match this.Source input with
                | -1 -> false
                | leaned ->
                    slot <- leaned
                    true
        | _ -> false

    /// How many leading keys of the known order of the rows a Sort reads are to be turned round for the Sort's own
    /// (KnownOrder.turnedPrefix of `Of` its input): the caller then reads the rows from the last to the first, turns each
    /// run of rows equal in the Sort's first so many keys back, and has the rows the Sort gives. 0: they are not in such an
    /// order. With it the slot of the source whose said order that leans on, as `Sorted` gives it.
    member this.Turned(sort: LogicalPlan, [<Runtime.InteropServices.Out>] slot: byref<int>) : int =
        slot <- -1
        match sort with
        | LogicalPlan.Sort(input, orderings) ->
            match KnownOrder.turnedPrefix (this.Of input) orderings with
            | 0 -> 0
            | keys when KnownOrder.turnedPrefix (KnownOrder.ofPlan alone input) orderings = keys -> keys
            | keys ->
                match this.Source input with
                | -1 -> 0
                | leaned ->
                    slot <- leaned
                    keys
        | _ -> 0

/// How many rows the nodes of a query's plan give, estimated from what its sources say of themselves (part of Samidare's
/// facade; see IrOps). For choices that change no result.
[<Sealed>]
type RowEstimates(sources: SourceBinding array) =
    let estimates = JoinReordering.sourceEstimates sources

    /// The rows of `plan`, about.
    member _.Rows(plan: LogicalPlan) : float = fst (JoinReordering.estimate estimates plan)

    /// Looks a whole plan through for what its joins tell of one another, before the rows of any part of it are asked for.
    member _.Read(plan: LogicalPlan) : unit = JoinReordering.findByChance estimates plan

    /// Whether every table beneath `plan` says how many rows it has: else a guess is among what they are estimated by.
    member _.Knows(plan: LogicalPlan) : bool = JoinReordering.knowsRows sources plan

    /// How many different keys the rows of `plan` have in `columns`, about, by what the sources say of each: not more than there are rows. A column nothing is
    /// known of (null: no column) counts as one value.
    member this.Keys(plan: LogicalPlan, columns: string array) : float =
        let distinct = columns |> Array.sumBy (fun column -> if isNull column then 0.0 else JoinReordering.distinctCount estimates plan column |> Option.map (max 1.0 >> log) |> Option.defaultValue 0.0)
        min (exp distinct) (this.Rows plan)

/// An option written in a text, of COPY or of a function that reads files: its name as it is shown and what it is given.
[<Sealed>]
type internal SqlOptionText(option: Kaminari.Samidare.Sql.SqlOption, name: string, text: string) =
    member _.Name = name
    member _.Span = option.Name.Span
    member _.Values = Array.ofList option.Values
    /// What it is given by names: `{'id': 'VARCHAR'}`.
    member _.Fields = option.Fields |> List.map (fun (name, value) -> struct (name, value)) |> Array.ofList
    /// What is wrong with it, behind its name, with a suggestion or null.
    member _.Wrong(what: string, [<System.Runtime.InteropServices.Optional; System.Runtime.InteropServices.DefaultParameterValue(null: string)>] suggestion: string) = Kaminari.Samidare.Sql.SqlException($"{name} {what}", text, option.Name.Span, Option.ofObj suggestion)

/// Files a text reads as a table: `'path'` or `read_csv('path', header := false)`. What the options mean is the reader's.
[<Sealed>]
type internal SqlFilesText(files: Kaminari.Samidare.Sql.SqlFiles, text: string) =
    /// Where they stand in the text.
    member _.Span = files.Span
    /// The function's name in lower case; null for a path alone.
    member _.Function = files.Function |> Option.map (fun name -> name.Text.ToLowerInvariant()) |> Option.toObj
    member _.Paths = Array.ofList files.Paths
    member _.Options = files.Options |> List.map (fun o -> SqlOptionText(o, o.Name.Text.ToLowerInvariant(), text)) |> Array.ofList
    /// The same for the same files read alike.
    member _.Key = Kaminari.Samidare.Sql.SqlFormat.files files
    /// What is wrong at a place of the text, with a suggestion or null.
    member _.Error(span: Kaminari.Samidare.Sql.SqlSpan, reason: string, suggestion: string) = Kaminari.Samidare.Sql.SqlException(reason, text, span, Option.ofObj suggestion)
    /// The Arrow type a value names as CAST does: `DECIMAL(10, 2)`.
    member this.TypeOf(value: Kaminari.Samidare.Sql.SqlOptionValue) : Apache.Arrow.Types.IArrowType =
        let read =
            try Kaminari.Samidare.Sql.SqlTypes.ofTypeName (Kaminari.Samidare.Sql.SqlParser.parseType value.Text)
            with :? Kaminari.Samidare.Sql.SqlException -> None
        match read |> Option.bind LogicalTypes.tryArrow with
        | Some t -> t
        | None -> raise (this.Error(value.Span, $"There is no type '{value.Text}'", "The types are those of CAST: INTEGER, BIGINT, DOUBLE, DECIMAL(10, 2), VARCHAR, DATE, TIMESTAMP, ..."))

/// A query or a statement as its text is read, before its names are looked up: the files it reads as tables are opened in between. `text` may hold others around it.
[<Sealed>]
type internal SqlStatementText(text: string, statement: Kaminari.Samidare.Sql.SqlStatement, span: Kaminari.Samidare.Sql.SqlSpan, line: int, reads: Kaminari.Samidare.Sql.SqlReads) =
    member _.Text = text
    /// Where it stands in the text.
    member _.Span = span
    /// The line it begins in, from 1.
    member _.Line = line
    member _.Statement = statement
    member _.GivesRows = statement.GivesRows
    /// The rows it reads: of a query, of COPY, of what is described.
    member _.Query =
        match statement with
        | Kaminari.Samidare.Sql.SqlStatement.Query query
        | Kaminari.Samidare.Sql.SqlStatement.ShowProperties(_, _, query)
        | Kaminari.Samidare.Sql.SqlStatement.Describe(_, query) -> Some query
        | Kaminari.Samidare.Sql.SqlStatement.Copy copy -> Some copy.Query
        | _ -> None
    member _.ShowsTables = (match statement with Kaminari.Samidare.Sql.SqlStatement.ShowTables _ -> true | _ -> false)
    /// The catalog whose tables are shown: `SHOW TABLES FROM lake`.
    member _.ShownFrom = (match statement with Kaminari.Samidare.Sql.SqlStatement.ShowTables from -> from | _ -> None)
    /// What is told of a table in an added catalog, by what reads its files and its log.
    member _.Told = (match statement with Kaminari.Samidare.Sql.SqlStatement.Tell(name, told) -> Some(struct (name, told)) | _ -> None)
    /// The upkeep of a table in an added catalog.
    member _.Upkeep = (match statement with Kaminari.Samidare.Sql.SqlStatement.Upkeep(_, upkeep) -> Some upkeep | _ -> None)
    member _.Describes = (match statement with Kaminari.Samidare.Sql.SqlStatement.Describe _ -> true | _ -> false)
    member _.ShowsProperties = (match statement with Kaminari.Samidare.Sql.SqlStatement.ShowProperties _ -> true | _ -> false)
    /// The statement whose plan is asked for.
    member _.Explained =
        match statement with
        | Kaminari.Samidare.Sql.SqlStatement.Explain(explained, place) -> Some(SqlStatementText(text, explained, place, line, reads))
        | _ -> None
    member _.IsCopy = (match statement with Kaminari.Samidare.Sql.SqlStatement.Copy _ -> true | _ -> false)
    member _.Merge = (match statement with Kaminari.Samidare.Sql.SqlStatement.Merge merge -> Some merge | _ -> None)
    member _.Reads = reads
    /// The table it makes or changes, where that is in an added catalog.
    member _.Outside = statement.Outside
    /// Whether it makes a table.
    member _.Creates =
        let rec creates (statement: Kaminari.Samidare.Sql.SqlStatement) =
            match statement with
            | Kaminari.Samidare.Sql.SqlStatement.CreateTable _
            | Kaminari.Samidare.Sql.SqlStatement.CreateTableAs _ -> true
            | Kaminari.Samidare.Sql.SqlStatement.Explain(explained, _) -> creates explained
            | _ -> false
        creates statement
    /// Whether it is an ALTER TABLE that does nothing where there is no such table.
    member _.AltersIfExists = (match statement with Kaminari.Samidare.Sql.SqlStatement.Alter(_, ifExists, _) -> ifExists | _ -> false)
    /// What is wrong at a place of the text, with a suggestion or null.
    member _.Error(span: Kaminari.Samidare.Sql.SqlSpan, reason: string, suggestion: string) = Kaminari.Samidare.Sql.SqlException(reason, text, span, Option.ofObj suggestion)

/// A `COPY ... TO` read (SqlFrontend.Copy): the rows, the path, and the options, whose meaning is the writer's.
[<Sealed>]
type internal SqlCopyStatement(rows: PlannedTable, copy: Kaminari.Samidare.Sql.SqlCopy, text: string) =
    member _.Rows = rows
    member _.Path = copy.Path
    member _.PathSpan = copy.PathSpan
    member _.Options = copy.Options |> List.map (fun o -> SqlOptionText(o, o.Name.Text.ToUpperInvariant(), text)) |> Array.ofList
    /// What is wrong at a place of the text, with a suggestion or null.
    member _.Error(span: Kaminari.Samidare.Sql.SqlSpan, reason: string, suggestion: string) = Kaminari.Samidare.Sql.SqlException(reason, text, span, Option.ofObj suggestion)

/// The SQL frontend for C# backends (part of Samidare's facade; see IrOps).
[<AbstractClass; Sealed>]
type SqlFrontend =
    /// The optimized IR plan of a SQL query over the catalog's tables for `backend`, and the sources its Scan slots
    /// read: the SQL frontend's plan optimized as a LINQ query's is. With them, the slots of the sources whose said
    /// order (ISourceOrdering) the plan leans on, for a backend that has sources check it (ChecksSourceOrder; none for
    /// another): it gives the query's rows only where those sources are read with their order checked.
    static member Plan(catalog: Kaminari.Samidare.Sql.ISqlCatalog, backend: IQueryBackend, text: string) : struct (LogicalPlan * SourceBinding array * int array) =
        // Each pass infers schemas of the nodes it meets: once per node for the whole translation, as a LINQ compile does.
        Depth.guarded (fun () ->
        use _schemas = PlanSchemaCache.Enter()
        let sql =
            Kaminari.Samidare.Sql.SqlParser.parseQuery Kaminari.Samidare.Sql.SqlDialect.Standard text
            |> Kaminari.Samidare.Sql.SqlQueries.translateParsed catalog backend.SupportsAssertions backend.RunsWindowFrames "" (fun _ -> None) (QueryPlans.optimizeRows false backend) (readOnlyDict []) text
        let struct (optimized, inOrder) = QueryPlans.optimizeSql sql.InAnyOrder backend sql.Sources sql.Plan
        struct (optimized, sql.Sources, inOrder))

    /// Reads the text of a query, or of a statement that is run: its names are not looked up yet. Its `@name`s are `parameters`, found ignoring case, and `holes` the
    /// places of an interpolated text with the values they stand for. Fails with SqlException where the text is no such statement, or names a parameter not
    /// given, and with ArgumentException for a parameter the text does not name, one given twice, or a value of a type SQL has none for.
    static member internal Read
        (text: string, isRun: bool, holes: Kaminari.Samidare.Sql.SqlHole array, parameters: System.Collections.Generic.IReadOnlyList<struct (string * obj)>) : SqlStatementText =
        Depth.guarded (fun () ->
            if isRun then
                let statement, reads = Kaminari.Samidare.Sql.SqlParameters.parseStatement text holes parameters
                SqlStatementText(text, statement, { Start = 0; Length = text.Length }, 1, reads)
            else
                let rows, reads = Kaminari.Samidare.Sql.SqlParameters.parse text holes parameters
                SqlStatementText(text, rows, { Start = 0; Length = text.Length }, 1, reads))

    /// Reads the statements of a text, as `Read` reads one; the parameters are of all of them together.
    static member internal ReadAll
        (text: string, holes: Kaminari.Samidare.Sql.SqlHole array, parameters: System.Collections.Generic.IReadOnlyList<struct (string * obj)>) : SqlStatementText array =
        Depth.guarded (fun () ->
            // (The lines are counted once, from one statement to the next.)
            let mutable line, counted = 1, 0
            [| for part in Kaminari.Samidare.Sql.SqlParameters.parseAll text holes parameters do
                   line <- line + text.AsSpan(counted, part.Span.Start - counted).Count '\n'
                   counted <- part.Span.Start
                   SqlStatementText(text, part.Statement, part.Span, line, part.Reads) |])

    /// The catalog as one statement reads it. `opened`: the files that texts read, its own and those of the views it reads, as tables. `outside`: what the names of several parts
    /// that they read were found to be, by the names as written (SqlTableRead.Written). `listTable` makes a table of one column of many values
    /// given as a list (an array of string, int, int64 or DateOnly, or of their nullable forms), or null where it makes none.
    static member internal Reading
        (catalog: Kaminari.Samidare.Sql.SqlCatalog, backend: IQueryBackend, opened: System.Collections.Generic.IReadOnlyDictionary<Kaminari.Samidare.Sql.SqlFiles, ILogicalTableSource>,
         outside: System.Collections.Generic.IReadOnlyDictionary<string, Kaminari.Samidare.Sql.SqlOutside>, listTable: System.Func<System.Array, ILogicalTableSource>) : Kaminari.Samidare.Sql.SqlReading =
        let tableOf (list: Kaminari.Samidare.Sql.SqlListParameter) =
            if list.Values.Length < Kaminari.Samidare.Sql.SqlParameters.LongList then None
            else
                match listTable.Invoke list.Values with
                | table when isNull (box table) -> None
                | table -> Some table
        let plan (catalog: Kaminari.Samidare.Sql.ISqlCatalog) text (query: Kaminari.Samidare.Sql.SqlQuery) (reads: Kaminari.Samidare.Sql.SqlReads) =
            let marker = $"{System.Threading.Interlocked.Increment(&QueryPlans.translations)}."
            let files = reads.Files |> Seq.map (fun read -> read.Span.Start, TableAsk.Latest opened.[read]) |> readOnlyDict
            Depth.guarded (fun () ->
                use _schemas = PlanSchemaCache.Enter()
                let sql = query |> Kaminari.Samidare.Sql.SqlQueries.translateParsed catalog backend.SupportsAssertions backend.RunsWindowFrames marker tableOf (QueryPlans.optimizeRows false backend) files text
                PlannedTables.table "query" (SqlFrontend.WithNullability(sql.Plan, sql.Columns)) sql.Plan sql.Sources sql.InAnyOrder)
        Kaminari.Samidare.Sql.SqlReading(catalog, plan, Outside = outside)

    /// A SQL query over the catalog's tables, or that of a `COPY`, as a table of its rows: its names and types resolved, not optimized. Fails with SqlException where the text is not a query over these tables.
    static member internal Table(reading: Kaminari.Samidare.Sql.SqlReading, statement: SqlStatementText) : PlannedTable = reading.Plan(statement.Text, statement.Query.Value, statement.Reads)

    /// A DEFAULT that is known as an expression, without a function of a text's.
    static member internal Constant(value: ScalarExpr, t: LogicalType) : Kaminari.Samidare.Sql.SqlFunction =
        { Parameters = []; Scans = false; Call = fun _ -> Ok(value, t) }

    /// The rows of a `COPY ... TO`, where they go and the options written; otherwise as `Table`.
    static member internal Copy(reading: Kaminari.Samidare.Sql.SqlReading, statement: SqlStatementText) : SqlCopyStatement =
        match statement.Statement with
        | Kaminari.Samidare.Sql.SqlStatement.Copy copy -> SqlCopyStatement(SqlFrontend.Table(reading, statement), copy, statement.Text)
        | _ -> invalidOp "[Samidare Bug] The statement is no COPY."

    /// What a statement that is neither COPY nor MERGE makes of a table, or null: what it changes of the catalog is changed then. Fails with SqlException where it cannot, and changes nothing.
    static member internal Change(reading: Kaminari.Samidare.Sql.SqlReading, statement: SqlStatementText) : Kaminari.Samidare.Sql.SqlChange option =
        Depth.guarded (fun () -> Kaminari.Samidare.Sql.SqlChanges.change reading statement.Text statement.Reads statement.Statement)

    /// What there is in the catalog, by name: a table SQL made (TABLE), a view (VIEW), or what the program added (ADDED; with tables of its own: CATALOG).
    static member internal Listed(catalog: Kaminari.Samidare.Sql.SqlCatalog) : struct (string * string) array =
        catalog.Listed
        |> Array.map (fun (struct (name, table)) ->
            match table with
            | Kaminari.Samidare.Sql.SqlTable.Made _ -> struct (name, "TABLE")
            | Kaminari.Samidare.Sql.SqlTable.View _ -> struct (name, "VIEW")
            | Kaminari.Samidare.Sql.SqlTable.Given _ -> struct (name, "ADDED")
            | Kaminari.Samidare.Sql.SqlTable.Catalog _ -> struct (name, "CATALOG"))

    /// The columns that DESCRIBE tells of: each name, its type, whether it may hold a null, its DEFAULT as it was written, and its comment, or null.
    static member internal Described(reading: Kaminari.Samidare.Sql.SqlReading, statement: SqlStatementText) : struct (string * string * bool * string * string) array =
        // (Read in any case: what is no table is told so, and a table of another catalog is asked for again once it is another.)
        let fields = SqlFrontend.Table(reading, statement).Schema.Fields
        match statement.Statement with
        | Kaminari.Samidare.Sql.SqlStatement.Describe(Some name, _) -> reading.Catalog.ColumnsOf name
        | _ -> None
        |> function
            | Some columns -> [| for c in columns -> struct (c.Name, Kaminari.Samidare.Sql.SqlTypes.display c.Type, not c.NotNull, Option.toObj c.DefaultText, Option.toObj c.Comment) |]
            | None -> [| for f in fields -> struct (f.Name, Kaminari.Samidare.Sql.SqlTypes.display f.DataType, f.Nullable, null, null) |]

    /// The properties that SHOW TBLPROPERTIES tells of, each with its value.
    static member internal Properties(reading: Kaminari.Samidare.Sql.SqlReading, statement: SqlStatementText) : struct (string * string) array =
        SqlFrontend.Table(reading, statement) |> ignore
        match statement.Statement with
        | Kaminari.Samidare.Sql.SqlStatement.ShowProperties(name, key, _) ->
            let shown = Kaminari.Samidare.Sql.SqlNameText.shown name
            match reading.Catalog.PropertiesOf name, key with
            | None, _ -> raise (statement.Error(Kaminari.Samidare.Sql.SqlNameText.span name, $"{shown} has no properties", "They are of tables in a lakehouse: SHOW TBLPROPERTIES lake.sales."))
            | Some all, None -> all
            | Some all, Some key ->
                match all |> Array.filter (fun struct (own, _) -> String.Equals(own, key.Text, StringComparison.OrdinalIgnoreCase)) with
                | [||] ->
                    let hint = Kaminari.Samidare.Sql.SqlNames.suggest key.Text (all |> Array.map (fun struct (own, _) -> own) |> List.ofArray) |> Option.map (fun near -> $"Did you mean {near}?")
                    raise (statement.Error(key.Span, $"{shown} has no property {key.Text}", Option.toObj hint))
                | found -> found
        | _ -> invalidOp "[Samidare Bug] The statement shows no properties."

    /// The rows that a MERGE meets its table with, and with those, read, what it makes of the table (SqlChanges.merged).
    static member internal MergeSource(reading: Kaminari.Samidare.Sql.SqlReading, statement: SqlStatementText) : PlannedTable =
        Depth.guarded (fun () -> Kaminari.Samidare.Sql.SqlChanges.sourceOf reading statement.Text statement.Reads statement.Merge.Value)

    static member internal Merge(reading: Kaminari.Samidare.Sql.SqlReading, statement: SqlStatementText, source: ILogicalTableSource) : Kaminari.Samidare.Sql.SqlChange =
        Depth.guarded (fun () -> Kaminari.Samidare.Sql.SqlChanges.merged SqlFrontend.Numbered reading statement.Text statement.Reads statement.Merge.Value source)

    /// The condition by which a DELETE of a table in an added catalog takes rows, over that table's columns (SqlChanges.conditionOf); null where there is none of each row alone.
    static member internal ConditionOf(rows: PlannedTable) : ScalarExpr = Depth.guarded (fun () -> Kaminari.Samidare.Sql.SqlChanges.conditionOf rows |> Option.defaultValue Unchecked.defaultof<_>)

    /// An UPDATE in two steps (SqlChanges.tryUpdate); None: it is none, or one of a single query, which `Change` gives.
    static member internal TryUpdate(reading: Kaminari.Samidare.Sql.SqlReading, statement: SqlStatementText) : Kaminari.Samidare.Sql.SqlUpdate option =
        Depth.guarded (fun () -> Kaminari.Samidare.Sql.SqlChanges.tryUpdate SqlFrontend.Numbered reading statement.Text statement.Reads statement.Statement)

    /// The second step of an UPDATE, over rows that are marked.
    static member internal Changed(update: Kaminari.Samidare.Sql.SqlUpdate, marked: ILogicalTableSource) : Kaminari.Samidare.Sql.SqlChange = Depth.guarded (fun () -> update.Changed marked)

    /// A table with the numbers of its rows, from 0, in a column more.
    static member private Numbered(table: ILogicalTableSource) : ILogicalTableSource =
        SqlFrontend.Table(table.Name, LogicalPlan.WithRowIndex(LogicalPlan.Scan(LogicalPlanSource.Slot 0, table.Schema), Kaminari.Samidare.Sql.SqlChanges.Number, None), [| SourceBinding.Table table |])

    /// The function of a catalog that calls `target`. Fails with ArgumentException where SQL has a function of this name itself, or the engine does not call such a one.
    static member internal Function(name: string, target: Delegate) : Kaminari.Samidare.Sql.SqlFunction =
        if Kaminari.Samidare.Sql.SqlExpressions.isOwnName name then
            raise (ArgumentException($"SQL has a '{name}' of its own, which no other hides: give the function another name.", nameof name))
        match Kaminari.Samidare.Sql.SqlUserFunctions.ofDelegate name target with
        | Ok made -> made
        | Error refusal -> raise (ArgumentException($"The engine cannot call the function for '{name}': {refusal}.", nameof target))

    /// The order a text says as an ORDER BY's items, each a column of `schema` alone.
    /// Fails with SqlException where it is not that.
    static member internal Order(schema: LogicalSchema, text: string) : ColumnOrder list =
        Kaminari.Samidare.Sql.SqlParser.parseOrder text
        |> List.map (fun item ->
            let fail reason hint = raise (Kaminari.Samidare.Sql.SqlException(reason, text, item.Span, hint))
            match item.Expr.Kind with
            | Kaminari.Samidare.Sql.SqlExprKind.Column [ name ] ->
                match schema.Fields |> List.filter (fun f -> Kaminari.Samidare.Sql.SqlNames.matches name f.Name) with
                | [ field ] ->
                    let order = Kaminari.Samidare.Sql.SqlQueries.sortOrder item (ScalarExpr.Column field.Name)
                    { Column = field.Name; Descending = order.Descending; NullsLast = ValueSome order.NullsLast }
                | [] -> fail $"Unknown column {name.Text}" (Kaminari.Samidare.Sql.SqlNames.suggest name.Text schema.ColumnNames |> Option.map (fun n -> $"Did you mean {n}?"))
                | _ -> fail $"The column name {name.Text} is ambiguous" (Some "Quote it to match one exactly.")
            | _ -> fail "The order rows are stored in is said by columns alone" (Some "Write their names: day, id DESC."))

    /// The rows of `plan` over `sources` as a table.
    static member Table(name: string, plan: LogicalPlan, sources: SourceBinding array) : PlannedTable =
        Depth.guarded (fun () ->
            use _schemas = PlanSchemaCache.Enter()
            let columns = (SchemaInference.inferPlanSchema plan).Fields |> List.map (fun f -> f.Name, f.DataType)
            PlannedTables.table name (SqlFrontend.WithNullability(plan, columns)) plan sources false)

    /// The columns of `plan` as a schema that says which of them are never null: what an inferred schema says of that no query may lean on.
    static member private WithNullability(plan: LogicalPlan, columns: (string * LogicalType) list) : LogicalSchema =
        let never = NeverNull().Columns plan
        { Fields = columns |> List.map (fun (name, t) -> { Name = name; DataType = t; Nullable = not (never.Contains name) }) }

    /// A planned table's plan optimized for `backend`, as `Plan` optimizes a query's, and the slots of its sources whose said order it leans on.
    static member Optimize(table: PlannedTable, backend: IQueryBackend) : struct (LogicalPlan * int array) =
        Depth.guarded (fun () ->
            use _schemas = PlanSchemaCache.Enter()
            QueryPlans.optimizeSql table.InAnyOrder backend table.Sources table.Plan)

    /// A Spark SQL expression as Delta stores it (a CHECK constraint, a generated column, a column default) bound over
    /// the table's columns with Spark 4's ANSI semantics. TIMESTAMP values are read on the wall clock of
    /// `sessionTimeZone` (an IANA name); `now` is the write's time (current_date(), current_timestamp() in a default).
    /// Fails with SqlException where the text is not an expression this profile supports or `use` allows.
    static member BindSparkExpression
        (text: string, columns: struct (string * LogicalType) seq, ``use``: Kaminari.Samidare.Sql.SparkExpressionUse, sessionTimeZone: string, now: DateTimeOffset)
        : BoundSparkExpression =
        if isNull text then nullArg (nameof text)
        let zone =
            match TimeZoneInfo.TryFindSystemTimeZoneById sessionTimeZone with
            | true, zone -> zone
            | _ -> invalidArg (nameof sessionTimeZone) $"Unknown time zone '{sessionTimeZone}': give an IANA name such as UTC or America/Los_Angeles."
        let columns = columns |> Seq.map (fun struct (name, t) -> name, t) |> List.ofSeq
        let v, read = Kaminari.Samidare.Sql.SparkExpressions.bind' text columns ``use`` zone now
        BoundSparkExpression(v.Expr, v.Type, Array.ofList read)

    /// A type's name as Spark writes it (INT, DECIMAL(4,2), TIMESTAMP_NTZ), for messages.
    static member SparkTypeName(t: LogicalType) : string = Kaminari.Samidare.Sql.SparkExpressions.display t

    /// A type's name as SQL writes it (INTEGER, DECIMAL(4, 2)), for messages.
    static member internal SqlTypeName(t: LogicalType) : string = Kaminari.Samidare.Sql.SqlTypes.display t

    /// Schemas inferred once per plan node until the returned scope is disposed (wrap a lowering that infers them).
    static member EnterSchemaCache() : IDisposable = PlanSchemaCache.Enter()
