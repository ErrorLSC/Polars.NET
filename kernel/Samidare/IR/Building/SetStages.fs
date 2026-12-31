namespace Kaminari.Samidare.IR

open System
open System.Reflection
open System.Linq.Expressions
open Kaminari.Samidare
open Kaminari.Samidare.IR.TransparentScopes
open Kaminari.Samidare.IR.ProjectionExtraction
open Kaminari.Samidare.IR.GroupJoinPlanning
open Kaminari.Samidare.IR.StageContext
open Kaminari.Sazanami.Marshalling

/// Set and sequence-combining stages: set operations, concatenation, zips, unpivot and explode.
/// Each handler compiles one stage onto the query state and continues with the remaining stages.
module internal SetStages =

    /// The rows with a column for each member of their element, one the query did not assign holding its type's default. None
    /// when a default cannot be expressed.
    let private withEveryMember (elementType: Type) (plan: LogicalPlan) : LogicalPlan option =
        let defaultOf (t: Type) : ScalarExpr option =
            let logical = LogicalTypes.tryOfClrType t
            if not t.IsValueType || not (isNull (Nullable.GetUnderlyingType t)) then
                logical |> Option.map (fun lt -> ScalarExpr.Literal(LiteralValue.Null lt))
            else
                match LiteralValue.TryOfObject(Activator.CreateInstance t), logical with
                | Some lit, Some lt -> Some(ScalarExpr.Cast(ScalarExpr.Literal lit, lt, false))
                | _ -> None
        let present = (SchemaInference.inferPlanSchema plan).ColumnNames |> Set.ofList
        let projections =
            ClrTypeHelper.GetModelProperties elementType
            |> List.ofArray
            |> List.map (fun (p: PropertyInfo) ->
                if present.Contains p.Name then Some(p.Name, ScalarExpr.Column p.Name)
                else defaultOf p.PropertyType |> Option.map (fun d -> p.Name, d))
        if projections |> List.forall Option.isSome then Some(LogicalPlan.Project(plan, projections |> List.map Option.get)) else None

    /// The rows of single values in a column named as that of `other`, so that the steps after a union find it in both sides.
    let private namedAs (other: LogicalPlan) (plan: LogicalPlan) : LogicalPlan =
        match (SchemaInference.inferPlanSchema other).ColumnNames, (SchemaInference.inferPlanSchema plan).ColumnNames with
        | [ name ], [ own ] when name <> own -> LogicalPlan.Project(plan, [ name, ScalarExpr.Column own ])
        | _ -> plan

    /// Gives two sides of a set operation the same columns when their element is an object whose members the
    /// sides assign differently (`new P { A = .. }` and `new P { B = .. }`): each side gets every member of the
    /// element, an unassigned one holding its type's default, as C# object initialization leaves it. Without this
    /// the sides would be matched by position. Scalar elements, and sides with the same columns, are left as they
    /// are. None when a default cannot be expressed.
    let private alignMembers (elementType: Type) (left: LogicalPlan) (right: LogicalPlan) : (LogicalPlan * LogicalPlan) option =
        let leftCols = (SchemaInference.inferPlanSchema left).ColumnNames
        let rightCols = (SchemaInference.inferPlanSchema right).ColumnNames
        if Set.ofList leftCols = Set.ofList rightCols || isNull elementType || ClrTypeHelper.IsSupportedSimpleType elementType then
            Some(left, namedAs left right)
        else
            let names = ClrTypeHelper.GetModelProperties elementType |> Array.map _.Name |> Set.ofArray
            if not (List.forall names.Contains leftCols && List.forall names.Contains rightCols) then
                Some(left, right)
            else
                match withEveryMember elementType left, withEveryMember elementType right with
                | Some l, Some r -> Some(l, r)
                | _ -> None

    /// Gives both sides the presence marker one side's rows carry (a join's side projected whole, ColumnResolver.presenceName),
    /// true on the side whose rows are all there, under the first side's name. Rows with several markers are left as they are.
    let private alignPresence (left: LogicalPlan) (right: LogicalPlan) : LogicalPlan * LogicalPlan =
        let markers plan = (SchemaInference.inferPlanSchema plan).ColumnNames |> List.filter ColumnResolver.isPresenceColumn
        let present plan name = LogicalPlan.WithColumns(plan, [ name, ScalarExpr.Literal(LiteralValue.Bool true) ])
        match markers left, markers right with
        | [ l ], [] -> left, present right l
        | [], [ r ] -> present left r, right
        | [ l ], [ r ] when l <> r ->
            let columns = (SchemaInference.inferPlanSchema right).ColumnNames
            left, LogicalPlan.Project(right, columns |> List.map (fun c -> (if c = r then l else c), ScalarExpr.Column c))
        | _ -> left, right

    let private elementTypeOf (sequence: Expression) : Type =
        ClrTypeHelper.TryGetEnumerableElementType sequence.Type

    /// The second operand's plan beside this side's, over the same columns. The entities of this side's rows become
    /// struct columns, as the other's are.
    let private combined (env: StageEnv) (state: CompiledLogicalQuery) (rowShape: RowShape) (secondExpr: Expression) : (LogicalPlan * LogicalPlan * RowShape) option =
        let columns plan = (SchemaInference.inferPlanSchema plan).ColumnNames
        env.ResolveSequence secondExpr
        |> Option.bind (fun second ->
            if not rowShape.HasPathScopes then
                Some(state.Plan, second, rowShape)
            else
                match EntityPacking.packRow rowShape state.Plan (elementTypeOf secondExpr) with
                | RowPacking.Packed plan when columns plan = columns second -> Some(plan, second, RowShape.Empty)
                | _ -> None)
        |> Option.map (fun (first, second, shape) ->
            let first, second = alignPresence first second
            first, second, shape)
        |> Option.bind (fun (first, second, shape) ->
            alignMembers (elementTypeOf secondExpr) first second |> Option.map (fun (first, second) -> first, second, shape))

    /// IntersectBy and ExceptBy: the first row of each key that is, or is not, among the keys of the other sequence.
    let private setOpByKeys (how: JoinKind) (rowShape: RowShape) (plan: LogicalPlan) (key: LambdaExpression) (keys: LogicalPlan) : LogicalPlan option =
        let row = key.Parameters.[0]
        let columns = (SchemaInference.inferPlanSchema plan).ColumnNames
        let others = (SchemaInference.inferPlanSchema keys).ColumnNames
        let whole = ExpressionPatterns.unwrap key.Body :? ParameterExpression
        // An entity of the row (`r => r.B`) is one struct column: the other side's entities are packed alike.
        let packed =
            if whole then None
            else
                EntityPacking.tryPackRow keys key.Body.Type
                |> Option.map (fun entity -> let name = CompilationScope.Current.FreshName "by" in LogicalPlan.Project(keys, [ name, entity ]), name)
        let keys = packed |> Option.map fst |> Option.defaultValue keys
        // The other side's columns: the members of a key of several, the packed entity, the element's own columns when the
        // key is the element, or the one of a single value.
        let otherKeys =
            match tryExtractMemberBindings key.Body, packed with
            | Some members, _ when members |> List.forall (fun (name, _) -> List.contains name others) -> Some(List.map fst members)
            | None, Some(_, name) -> Some [ name ]
            | None, None when whole && not (ClrTypeHelper.IsSupportedSimpleType row.Type) ->
                if columns |> List.forall (fun c -> List.contains c others) then Some columns else None
            | None, None when others.Length = 1 -> Some others
            | _ -> None
        match otherKeys, tryKeyColumns (makeCtx rowShape row.Type row.Name plan) plan key with
        | Some otherKeys, Some(keyed, names) when otherKeys.Length = names.Length ->
            let joined =
                LogicalPlan.Join(keyed, keys, names |> List.map ScalarExpr.Column, otherKeys |> List.map ScalarExpr.Column, how, None, JoinKeyCoalescing.Default, true, true)
            let distinct = LogicalPlan.Distinct(joined, Some(List.distinct names), DistinctKeep.First, true)
            Some(if obj.ReferenceEquals(keyed, plan) then distinct else LogicalPlan.Project(distinct, columns |> List.map (fun c -> c, ScalarExpr.Column c)))
        | _ -> None

    /// Intersect / Except (and their By forms).
    let setOp (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (methodInfo: MethodInfo) (secondExpr: Expression) (key1Opt: LambdaExpression option) (key2Opt: LambdaExpression option) : CompiledLogicalQuery =
        match
            (match key1Opt with
             | None -> combined env state rowShape secondExpr
             | Some _ -> env.ResolveSequence secondExpr |> Option.map (fun rightPlan -> state.Plan, rightPlan, rowShape))
        with
        | None -> continueWith (fallback state) rowShape tail
        | Some(leftPlan, rightPlan, rowShape) when key1Opt.IsSome && key2Opt.IsNone ->
            let how = if methodInfo.Name.StartsWith "Intersect" then JoinKind.Semi else JoinKind.Anti
            match setOpByKeys how rowShape leftPlan key1Opt.Value rightPlan with
            | Some plan -> continueWith { state with Plan = plan } rowShape tail
            | None -> continueWith (fallback state) rowShape tail
        | Some(leftPlan, rightPlan, rowShape) ->
            let state = { state with Plan = leftPlan }
            let how =
                if methodInfo.Name.StartsWith "Intersect" then
                    JoinKind.Semi
                else
                    JoinKind.Anti

            let leftCols = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
            let rightCols = (SchemaInference.inferPlanSchema rightPlan).ColumnNames

            let keysOpt =
                match key1Opt, key2Opt with
                | Some k1, Some k2 ->
                    let p1 = k1.Parameters.[0]
                    let p2 = k2.Parameters.[0]
                    let ctx1 = PipelineStageParser.createContextWithScopeAndCols rowShape p1.Type leftCols p1.Name
                    let ctx2 = PipelineStageParser.createContextWithScopeAndCols RowShape.Empty p2.Type rightCols p2.Name
                    match ExprTranslator.tryTranslateToScalar ctx1 k1.Body, ExprTranslator.tryTranslateToScalar ctx2 k2.Body with
                    | Some lk, Some rk -> Some([ lk ], [ rk ])
                    | _ -> None
                | None, None ->
                    if leftCols.Length = rightCols.Length && leftCols.Length > 0 then
                        Some(leftCols |> List.map ScalarExpr.Column, rightCols |> List.map ScalarExpr.Column)
                    else
                        Some(leftCols |> List.map ScalarExpr.Column, leftCols |> List.map ScalarExpr.Column)
                | _ -> None

            // LINQ set operations return distinct elements: Intersect/Except by the whole element, the By forms
            // by key, keeping the first element of each key in source order.
            let dedupSubset (leftOn: ScalarExpr list) : string list option option =
                match key1Opt with
                | None -> Some None
                | Some _ ->
                    let cols = leftOn |> List.choose (function ScalarExpr.Column c -> Some c | _ -> None)
                    if cols.Length = leftOn.Length then Some(Some cols) else None

            match keysOpt with
            | Some(leftOn, rightOn) ->
                match dedupSubset leftOn with
                | Some subset ->
                    let joined = LogicalPlan.Join(state.Plan, rightPlan, leftOn, rightOn, how, None, JoinKeyCoalescing.Default, true, true)
                    continueWith { state with Plan = LogicalPlan.Distinct(joined, subset, DistinctKeep.First, true) } rowShape tail
                | None ->
                    continueWith (fallback state) rowShape tail
            | None ->
                continueWith (fallback state) rowShape tail

    /// Union (and UnionBy).
    let union (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (secondExpr: Expression) (keyLambdaOpt: LambdaExpression option) : CompiledLogicalQuery =
        match combined env state rowShape secondExpr with
        | Some(leftPlan, otherPlan, rowShape) ->
            let both = LogicalPlan.Union(leftPlan, otherPlan, isAll = true)
            match (match keyLambdaOpt with
                   | None -> Some(LogicalPlan.Distinct(both, None, DistinctKeep.First, true))
                   | Some key -> RowStages.distinctRows rowShape both key) with
            | Some distinct -> continueWith { state with Plan = distinct } rowShape tail
            | None ->
                continueWith (fallback state) rowShape tail
        | None ->
            continueWith (fallback state) rowShape tail

    /// Concat.
    let concat (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (secondExpr: Expression) : CompiledLogicalQuery =
        match combined env state rowShape secondExpr with
        | Some(leftPlan, otherPlan, rowShape) ->
            continueWith { state with Plan = LogicalPlan.Union(leftPlan, otherPlan, isAll = true) } rowShape tail
        | None ->
            continueWith (fallback state) rowShape tail

    /// Append.
    let append (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (elemExpr: Expression) : CompiledLogicalQuery =
        match PartialEvaluator.tryEvaluate elemExpr with
        | Some elem when not (isNull elem) ->
            match SourceResolver.singleRowPlan env.Sources elem (elem.GetType()) with
            | Some otherPlan ->
                let rows, other = alignPresence state.Plan (namedAs state.Plan otherPlan)
                continueWith { state with Plan = LogicalPlan.Union(rows, other, isAll = true) } rowShape tail
            | None ->
                continueWith (fallback state) rowShape tail
        | _ ->
            continueWith (fallback state) rowShape tail

    /// Prepend.
    let prepend (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (elemExpr: Expression) : CompiledLogicalQuery =
        match PartialEvaluator.tryEvaluate elemExpr with
        | Some elem when not (isNull elem) ->
            match SourceResolver.singleRowPlan env.Sources elem (elem.GetType()) with
            | Some otherPlan ->
                let rows, other = alignPresence state.Plan (namedAs state.Plan otherPlan)
                continueWith { state with Plan = LogicalPlan.Union(other, rows, isAll = true) } rowShape tail
            | None ->
                continueWith (fallback state) rowShape tail
        | _ ->
            continueWith (fallback state) rowShape tail

    /// The rows of one for DefaultIfEmpty, or none where `rows` has some: the element `value` (null for none) in the columns
    /// of `rows`. None when its members are not these columns.
    let private defaultRow (env: StageEnv) (elementType: Type) (rows: LogicalPlan) (value: obj) : LogicalPlan option =
        let columns = (SchemaInference.inferPlanSchema rows).ColumnNames
        let value = if isNull value && elementType.IsValueType then Activator.CreateInstance elementType else value
        let isValue = ClrTypeHelper.IsSupportedSimpleType elementType
        let count = CompilationScope.Current.FreshName "rows"
        // One row over the first of the rows: their count, and what the caller makes of each column. The first value of a
        // column without rows is a null of the column's type.
        let nullOf (c: string) = ScalarExpr.Aggregation(AggKind.First, Some(ScalarExpr.Column c), false)
        let counted (values: (string * ScalarExpr) list) =
            LogicalPlan.Project(LogicalPlan.Limit(rows, 0L, 1u), (count, ScalarExpr.Aggregation(AggKind.Len, None, false)) :: values)
        let whereEmpty (row: LogicalPlan) (column: string -> ScalarExpr) =
            let isEmpty = ScalarExpr.Binary(BinaryOp.Eq, ScalarExpr.Column count, ScalarExpr.Literal(LiteralValue.Int64 0L))
            LogicalPlan.Project(LogicalPlan.Filter(row, isEmpty), columns |> List.map (fun c -> c, column c))
        let literal (t: Type) (v: obj) =
            if isNull v then Some None
            elif (ClrTypeHelper.UnwrapCoreType t).IsEnum then None
            else ScalarExprOps.tryToLiteral v t |> Option.map Some
        if isNull value then
            Some(whereEmpty (counted (columns |> List.map (fun c -> c, nullOf c))) ScalarExpr.Column)
        elif isValue && columns.Length <> 1 then
            None
        else
            let members =
                if isValue then
                    [ columns.Head, literal elementType value ]
                else
                    [ for p in ClrTypeHelper.GetModelProperties elementType -> p.Name, literal p.PropertyType (p.GetValue value)
                      if elementType.IsValueType && typeof<System.Runtime.CompilerServices.ITuple>.IsAssignableFrom elementType then
                          for f in elementType.GetFields(BindingFlags.Public ||| BindingFlags.Instance) -> f.Name, literal f.FieldType (f.GetValue value) ]
            // A member without a column would be lost. A column without a member (the table has more) is read by no one; the
            // rows' presence marker says the element is there.
            let given = Map.ofList members
            let present = ScalarExpr.Literal(LiteralValue.Bool true)
            let extra = columns |> List.filter (given.ContainsKey >> not)
            if members |> List.exists (fun (name, _) -> not (List.contains name columns)) then
                None
            elif members |> List.forall (snd >> Option.isSome) then
                let valueOf c =
                    if ColumnResolver.isPresenceColumn c then present
                    else given.TryFind c |> Option.bind Option.get |> Option.defaultWith (fun () -> nullOf c)
                Some(whereEmpty (counted (columns |> List.map (fun c -> c, valueOf c))) ScalarExpr.Column)
            else
                // A value that is no literal (an enum, a list, a nested object) comes from a table of the one element.
                SourceResolver.singleRowPlan env.Sources value elementType
                |> Option.bind (fun row ->
                    let made = (SchemaInference.inferPlanSchema row).ColumnNames
                    if not isValue && Set.ofList made <> Set.ofList (List.map fst members) then
                        None
                    else
                        let empty = counted (extra |> List.map (fun c -> c, if ColumnResolver.isPresenceColumn c then present else nullOf c))
                        let joined = LogicalPlan.Join(row, empty, [], [], JoinKind.Cross, None, JoinKeyCoalescing.Default, false, true)
                        Some(whereEmpty joined (fun c -> ScalarExpr.Column(if isValue then made.Head else c))))

    /// DefaultIfEmpty: the rows, and after them the default element where there are none.
    let defaultIfEmpty (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (elementType: Type) (valueOpt: Expression option) : CompiledLogicalQuery =
        // The entities of the rows become struct columns, as the default element's are.
        let rowsOpt =
            match (if rowShape.HasPathScopes then EntityPacking.packRow rowShape state.Plan elementType else RowPacking.NotNeeded) with
            | RowPacking.Packed plan -> Some(plan, RowShape.Empty)
            | RowPacking.NotNeeded -> Some(state.Plan, rowShape)
            | RowPacking.Unresolvable _ -> None
        let valueIsKnown, value =
            match valueOpt with
            | None -> true, null
            | Some e ->
                match PartialEvaluator.tryEvaluate e with
                | Some v -> true, v
                | None -> false, null
        rowsOpt
        |> Option.filter (fun _ -> valueIsKnown)
        |> Option.bind (fun (rows, shape) ->
            // A member the query did not assign (`new P { A = .. }`) has no column yet.
            let rows =
                let columns = (SchemaInference.inferPlanSchema rows).ColumnNames |> Set.ofList
                let members = if ClrTypeHelper.IsSupportedSimpleType elementType then Set.empty else ClrTypeHelper.GetModelProperties elementType |> Array.map _.Name |> Set.ofArray
                if not (isNull value) && Set.isProperSubset columns members then withEveryMember elementType rows
                // No element (null) of an entity none of whose members tells it: the rows carry a presence marker, null in
                // the default row (ColumnResolver.presenceName).
                elif isNull value && EntityPacking.isUntold elementType && not (columns |> Set.exists ColumnResolver.isPresenceColumn) then
                    Some(LogicalPlan.WithColumns(rows, [ ColumnResolver.presenceName (), ScalarExpr.Literal(LiteralValue.Bool true) ]))
                else Some rows
            rows
            |> Option.bind (fun rows -> defaultRow env elementType rows value |> Option.map (fun row -> LogicalPlan.Union(rows, row, isAll = true), shape)))
        |> function
            | Some(plan, shape) -> continueWith { state with Plan = plan } shape tail
            | None ->
                CompilationScope.Current.FallbackReason <-
                    Some "The value of DefaultIfEmpty is not known before the query runs, or does not give the members of the element."
                continueWith (fallback state) rowShape tail

    /// A SelectMany over a list of the row (`x => x.Tags.Where(..)`): a row for each element, in a column of its own, over which
    /// the list's Where and Select run; a list without elements gives no row.
    let explode (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (colLam: LambdaExpression) (resSelOpt: LambdaExpression option) : CompiledLogicalQuery =
        let columns = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
        let row = colLam.Parameters.[0]
        let item = CompilationScope.Current.FreshName "item"
        let replace (parameter: ParameterExpression) (value: Expression) (body: Expression) =
            { new ExpressionVisitor() with
                override _.VisitParameter p = if obj.ReferenceEquals(p, parameter) then value else p }.Visit body
        // A method that gives null for a sequence fails, as reading its items does in .NET.
        let isByCall = PipelineStageParser.isGivenByCall colLam || row.Name = "__held"
        let there (list: ScalarExpr) =
            if not isByCall then
                list
            else
                let none = { Kind = QueryErrorKind.InvalidOperation; Message = "A method that gives the items of a SelectMany gave null, or was not called for a null it has no room for: give an empty sequence for no items." }
                let count = ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, list), ScalarExpr.Literal(LiteralValue.Int64 0L), ScalarExpr.Literal(LiteralValue.Int64 1L))
                ScalarExpr.Function(ScalarFunction.AssertCount { Min = 1L; Max = None; TooFew = none; TooMany = none }, [ count; list; ScalarExprOps.unguarded ], LogicalType.Unknown)
        // The rows with an element each, and the element's value once the operators above the list ran over it.
        let rec rowsOf (sequence: Expression) : (CompiledLogicalQuery * Expression) option =
            match ExpressionPatterns.unwrap sequence with
            | MethodCall(m, null, [ source ]) when m.Name = "AsEnumerable" || m.Name = "ToList" || m.Name = "ToArray" -> rowsOf source
            | MethodCall(m, null, [ source; StripQuotes(:? LambdaExpression as l) ]) when m.DeclaringType = typeof<System.Linq.Enumerable> && m.Name = "Select" && l.Parameters.Count = 1 ->
                rowsOf source |> Option.map (fun (rows, value) -> rows, replace l.Parameters.[0] value l.Body)
            | MethodCall(m, null, [ source; StripQuotes(:? LambdaExpression as l) ]) when m.DeclaringType = typeof<System.Linq.Enumerable> && m.Name = "Where" && l.Parameters.Count = 1 ->
                rowsOf source
                |> Option.bind (fun (rows, value) ->
                    RowStages.tryFilter rows rowShape (Expression.Lambda(replace l.Parameters.[0] value l.Body, row))
                    |> Option.map (fun plan -> { rows with Plan = plan }, value))
            | text when text.Type = typeof<string> ->
                CompilationScope.Current.FallbackReason <-
                    Some $"{text} is text, not a list: a SelectMany over it would give its characters. Select a list column, or split the text in .NET after AsEnumerable()."
                None
            | list ->
                let elementType = ClrTypeHelper.TryGetEnumerableElementType list.Type
                if isNull elementType then
                    None
                else
                    ExprTranslator.tryTranslateToScalar (StageContext.makeCtx rowShape row.Type row.Name state.Plan) list
                    |> Option.map (ListTranslator.asElements list.Type >> there)
                    |> Option.map (fun elements ->
                        let plan = LogicalPlan.Explode(LogicalPlan.WithColumns(state.Plan, [ item, elements ]), [ item ], false, false)
                        { state with Plan = plan }, Expression.Parameter(elementType, $"__key_col_{item}") :> Expression)
            | _ -> None
        let exploded =
            rowsOf colLam.Body
            |> Option.bind (fun (rows, value) ->
                let result =
                    match resSelOpt with
                    | Some result -> Expression.Lambda(result.Body |> replace result.Parameters.[0] row |> replace result.Parameters.[1] value, row)
                    | None -> Expression.Lambda(value, row)
                match result.Body with
                // The items themselves, objects: a column for each member.
                | ColumnResolver.ObjectColumn column ->
                    let fields =
                        [ for m in Kaminari.Sazanami.Data.Building.RowLayout.Members result.Body.Type ->
                              m.Name, ScalarExpr.Function(ScalarFunction.StructFieldByName, [ ScalarExpr.Column column; ScalarExpr.Literal(LiteralValue.String m.Name) ], LogicalType.Unknown) ]
                    Some(LogicalPlan.Project(rows.Plan, fields), RowShape.Empty)
                | _ -> RowStages.tryProject rows rowShape columns result)
        match exploded with
        | Some(plan, shape) -> continueWith { state with Plan = plan } shape tail
        // What a method of the caller's gives of rows of another query (the matches of a join): a value of the row first, which a projection makes, then its items.
        | None when PipelineStageParser.isGivenByCall colLam ->
            let rec call (e: Expression) =
                match ExpressionPatterns.unwrap e with
                | :? MethodCallExpression as step when step.Method.DeclaringType = typeof<System.Linq.Enumerable> -> call step.Arguments.[0]
                | given -> given
            let given = call colLam.Body
            // (Of a type that says it is a list: a sequence in a row is taken for the matches of a join.)
            let list = if given.Type.IsInterface then Expression.Call(typeof<System.Linq.Enumerable>, "ToArray", [| ClrTypeHelper.TryGetEnumerableElementType given.Type |], given) :> Expression else given
            let holding = HeldRow.make false [ row; list ]
            let held = Expression.Parameter(holding.Type, "__held")
            let outer = HeldRow.read held 0 row.Type
            let items =
                { new ExpressionVisitor() with
                    override _.Visit node = if obj.ReferenceEquals(node, given) then HeldRow.read held 1 list.Type else base.Visit node
                    override _.VisitParameter p = if obj.ReferenceEquals(p, row) then outer else p }.Visit colLam.Body
            let result = resSelOpt |> Option.map (fun r -> Expression.Lambda(replace r.Parameters.[0] outer r.Body, held, r.Parameters.[1]))
            continueWith state rowShape (LinqStage.Project(Expression.Lambda(holding, row)) :: LinqStage.Explode(Expression.Lambda(items, held), result) :: tail)
        | None -> continueWith (fallback state) rowShape tail

    /// A SelectMany over an array written out (`x => new[] { new { M = "jan", V = x.Jan }, new { M = "feb", V = x.Feb } }`): each row once for
    /// each item of it, in their order. The row made with each of the items is a projection; what differs from one to the other are the cells
    /// of an Unpivot, what does not its index. Where a row is no projection of its own, the array is taken apart as any list is.
    let unpivot (env: StageEnv) (continueWith: StageContinuation) (state: CompiledLogicalQuery) (rowShape: RowShape) (tail: LinqStage list) (colLam: LambdaExpression) (resSelOpt: LambdaExpression option) : CompiledLogicalQuery =
        let columns = (SchemaInference.inferPlanSchema state.Plan).ColumnNames
        let row = colLam.Parameters.[0]
        // The parameters replaced, and members read of an item written out the values they were given.
        let resultWith (item: Expression) =
            match resSelOpt with
            | None -> Expression.Lambda(item, row)
            | Some result ->
                let visitor =
                    { new ExpressionVisitor() with
                        override _.VisitParameter p =
                            if obj.ReferenceEquals(p, result.Parameters.[0]) then row
                            elif obj.ReferenceEquals(p, result.Parameters.[1]) then item
                            else p
                        override this.VisitMember node =
                            let target = this.Visit node.Expression
                            let given =
                                if isNull target then None
                                else tryExtractMemberBindings (ExpressionPatterns.unwrap target) |> Option.bind (List.tryFind (fun (name, _) -> name = node.Member.Name))
                            match given with
                            | Some(_, value) when value.Type = node.Type -> value
                            | Some(_, value) -> Expression.Convert(value, node.Type)
                            | None -> node.Update target }
                Expression.Lambda(visitor.Visit result.Body, row)
        /// The columns of a projection of these rows, each as an expression over them.
        let columnsOf (plan: LogicalPlan) : (string * ScalarExpr) list option =
            let same (p: LogicalPlan) = obj.ReferenceEquals(p, state.Plan)
            let beside (computed: (string * ScalarExpr) list) =
                (columns |> List.filter (fun c -> computed |> List.forall (fun (name, _) -> name <> c)) |> List.map (fun c -> c, ScalarExpr.Column c)) @ computed
            match plan with
            | p when same p -> Some(beside [])
            | LogicalPlan.WithColumns(p, computed) when same p -> Some(beside computed)
            | LogicalPlan.Project(p, projections) when same p -> Some projections
            | LogicalPlan.Project(LogicalPlan.WithColumns(p, computed), projections) when same p ->
                let known = Map.ofList (beside computed)
                Some(projections |> List.map (fun (name, e) -> name, ScalarExprOps.substitute known.TryFind e))
            | _ -> None
        let items =
            match ExpressionPatterns.unwrap colLam.Body with
            | :? NewArrayExpression as array -> List.ofSeq array.Expressions
            | _ -> []
        let rows =
            items
            |> List.map (fun item ->
                RowStages.tryProject state rowShape columns (resultWith item)
                |> Option.bind (fun (plan, shape) -> columnsOf plan |> Option.map (fun made -> made, shape)))
        // The columns of the rows, each with its value for every item, and the shape they have.
        let made : ((string * ScalarExpr list) list * RowShape) option =
            if rows.IsEmpty || rows |> List.exists Option.isNone then None
            else
                let rows = rows |> List.map Option.get
                let first, shape = rows.Head
                if rows |> List.forall (fun (_, s) -> s.IsEmpty) then
                    let names = first |> List.map fst
                    if rows |> List.forall (fun (columns, _) -> List.map fst columns = names) then
                        Some(first |> List.mapi (fun i (name, _) -> name, rows |> List.map (fun (columns, _) -> snd columns.[i])), RowShape.Empty)
                    else None
                else
                    // The columns go by names of their own for each item: a member's are those its shape names.
                    let keys (s: RowShape) = s.Entries |> List.map fst
                    if rows |> List.exists (fun (_, s) -> keys s <> keys shape || s.CompositeKeys <> shape.CompositeKeys) then None
                    else
                        let known = rows |> List.map (fun (columns, s) -> Map.ofList columns, Map.ofList s.Entries)
                        let valuesOf key = known |> List.map (fun (columns, entries) -> Map.tryFind (Map.find key entries) columns)
                        let entries = shape.Entries |> List.map (fun (key, _) -> key, valuesOf key)
                        if entries |> List.exists (snd >> List.exists Option.isNone) then None
                        else
                            let entries = entries |> List.map (fun (key, values) -> key, values |> List.map Option.get)
                            let named =
                                entries
                                |> List.map snd
                                |> List.distinct
                                |> List.map (fun values ->
                                    match values.Head with
                                    | ScalarExpr.Column c when values |> List.forall ((=) values.Head) -> c, values
                                    | _ -> CompilationScope.Current.FreshName "cell", values)
                            let columnOf = Map.ofList entries
                            let nameOf values = named |> List.find (fun (_, other) -> other = values) |> fst
                            Some(named, shape.Moved(fun (key, _) -> nameOf columnOf.[key]))
        /// Items that hold values of other rows (`orders.Count(o => o.Customer == c.Id)`): each such value in a selection of its own beneath,
        /// beside the row, and the items over the rows with them. A result that holds one is a selection of its own above.
        let withQueriedFirst () : LinqStage list option =
            let isQueried (e: Expression) = SubqueryPatterns.containsSubquery e
            let valuesOf (item: Expression) = tryExtractMemberBindings (ExpressionPatterns.unwrap item) |> Option.map (List.map snd) |> Option.defaultValue [ item ]
            match items |> List.collect valuesOf |> List.filter isQueried, resSelOpt with
            | [], Some result when isQueried result.Body ->
                let outer, item = result.Parameters.[0], result.Parameters.[1]
                let both = HeldRow.make false [ outer; item ]
                let row = Expression.Parameter(both.Type, "__with_item")
                let result = Expression.Lambda(inlineRows [ HeldRow.read row 0 outer.Type; HeldRow.read row 1 item.Type ] result, row)
                Some [ LinqStage.Unpivot(colLam, Some(Expression.Lambda(both, outer, item))); LinqStage.Project result ]
            | [], _ -> None
            | queried, _ ->
                // A selection for as many as a row has items for, beside the row before it: of its own, for the values are of other queries.
                let selections, last, places =
                    ((([], row, (fun (r: Expression) -> r)), Map.empty) , List.indexed queried |> List.chunkBySize (HeldRow.MaxItems - 1))
                    ||> List.fold (fun ((selections, before: ParameterExpression, own: Expression -> Expression), places: Map<int, Expression -> Expression>) chunk ->
                        let ofRow (body: Expression) =
                            { new ExpressionVisitor() with override _.VisitParameter p = if obj.ReferenceEquals(p, row) then own before else p }.Visit body
                        let made = HeldRow.make false ((before :> Expression) :: (chunk |> List.map (snd >> ofRow)))
                        let beneath (r: Expression) = HeldRow.read r 0 before.Type
                        let places = places |> Map.map (fun _ place -> beneath >> place)
                        let places = (places, List.indexed chunk) ||> List.fold (fun places (at, (i, value)) -> places.Add(i, fun r -> HeldRow.read r (at + 1) value.Type))
                        (selections @ [ LinqStage.Project(Expression.Lambda(made, before)) ], Expression.Parameter(made.Type, "__with_values"), beneath >> own), places)
                    |> fun ((selections, last, own), places) -> selections, last, places.Add(-1, own)
                let own = places.[-1] last
                let over =
                    { new ExpressionVisitor() with
                        override _.Visit node =
                            match (if isNull node then None else queried |> List.tryFindIndex (fun value -> obj.ReferenceEquals(value, node))) with
                            | Some i -> places.[i] last
                            | None -> base.Visit node
                        override _.VisitParameter p = if obj.ReferenceEquals(p, row) then own else p }.Visit colLam.Body
                let result = resSelOpt |> Option.map (fun r -> Expression.Lambda(inlineRows [ own; r.Parameters.[1] ] r, last, r.Parameters.[1]))
                Some(selections @ [ LinqStage.Unpivot(Expression.Lambda(over, last), result) ])
        match made with
        | None ->
            match withQueriedFirst () with
            | Some stages -> continueWith state rowShape (stages @ tail)
            | None -> explode env continueWith state rowShape tail colLam resSelOpt
        | Some(columns, shape) ->
            let isSame (_, values: ScalarExpr list) = values |> List.forall ((=) values.Head)
            let index, cells =
                match columns |> List.partition isSame with
                // Items all alike: a row for each of them nonetheless.
                | first :: index, [] -> index, [ first ]
                | split -> split
            let beneath = System.Collections.Generic.List<string * ScalarExpr>()
            for name, values in index do
                beneath.Add(name, values.Head)
            let cell (value: ScalarExpr) =
                match value with
                | ScalarExpr.Literal _ -> value
                | _ ->
                    match beneath |> Seq.tryFind (fun (_, other) -> other = value) with
                    | Some(name, _) -> ScalarExpr.Column name
                    | None ->
                        let name = CompilationScope.Current.FreshName "cell"
                        beneath.Add(name, value)
                        ScalarExpr.Column name
            let cells = cells |> List.map (fun (name, values) -> name, values |> List.map cell)
            let unpivoted = LogicalPlan.Unpivot(LogicalPlan.Project(state.Plan, List.ofSeq beneath), List.map fst index, cells)
            let names = columns |> List.map fst
            let plan = if names = (List.map fst index @ List.map fst cells) then unpivoted else LogicalPlan.Project(unpivoted, names |> List.map (fun n -> n, ScalarExpr.Column n))
            continueWith { state with Plan = plan } shape tail
