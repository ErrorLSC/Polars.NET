namespace Kaminari.Samidare.IR

open System
open System.Reflection
open System.Linq
open System.Linq.Expressions
open Kaminari.Samidare
open Kaminari.Sazanami.Marshalling

/// Extraction of key and projection expressions from selector lambdas.
module internal ProjectionExtraction =

    /// Extracts a sequence of key ScalarExprs from a key selector lambda (supporting scalar columns or anonymous key objects).
    let tryExtractKeyScalars (ctx: TranslationContext) (keyLambda: LambdaExpression) : ScalarExpr list option =
        match tryExtractMemberBindings keyLambda.Body with
        | Some bindings ->
            let exprs =
                bindings
                |> List.choose (fun (_, e) -> ExprTranslator.tryTranslateToScalar ctx e)
            if exprs.Length = bindings.Length then
                Some exprs
            else
                None
        | None ->
            match ExprTranslator.tryTranslateToScalar ctx keyLambda.Body with
            | Some key -> Some [ key ]
            // A whole anonymous object as the key (`sq => sq`): one key per member, in declaration order, as the
            // anonymous object expression on the other side lists them.
            | None when EntityPacking.isAnonymousType keyLambda.Body.Type ->
                let members =
                    keyLambda.Body.Type.GetProperties()
                    |> Array.toList
                    |> List.map (fun p -> ExprTranslator.tryTranslateToScalar ctx (Expression.Property(keyLambda.Body, p)))
                if members |> List.forall Option.isSome then Some(members |> List.map Option.get) else None
            | None -> None

    /// The key of a DistinctBy, a UnionBy or another By operator as columns of the rows, one for each member of a key of
    /// several: those it reads, or columns added to the plan for what it computes. None when it does not translate.
    let tryKeyColumns (ctx: TranslationContext) (plan: LogicalPlan) (keyLambda: LambdaExpression) : (LogicalPlan * string list) option =
        let columns = (SchemaInference.inferPlanSchema plan).ColumnNames
        let keys =
            match ExpressionPatterns.unwrap keyLambda.Body with
            // The element itself, when it is an object: all its columns.
            | :? ParameterExpression as p when not (ClrTypeHelper.IsSupportedSimpleType p.Type) -> Some(columns |> List.map ScalarExpr.Column)
            | body ->
                let parts = tryExtractMemberBindings body |> Option.map (List.map snd) |> Option.defaultValue [ keyLambda.Body ]
                // A whole entity of the row is one value.
                let translated = parts |> List.map (EntityPacking.tryTranslateMember ctx plan)
                if translated |> List.forall Option.isSome then Some(translated |> List.map Option.get) else None
        keys
        |> Option.filter (fun keys -> not keys.IsEmpty && not (keys |> List.exists ScalarExprOps.dependsOnOtherRows))
        |> Option.map (fun keys ->
            let named = keys |> List.map (function ScalarExpr.Column c when List.contains c columns -> c, None | key -> CompilationScope.Current.FreshName "by", Some key)
            let computed = named |> List.choose (fun (name, key) -> key |> Option.map (fun key -> name, key))
            (if computed.IsEmpty then plan else LogicalPlan.WithColumns(plan, computed)), named |> List.map fst)

    /// Whether a selector's body is the whole element a subquery gives (`x => orders.First(o => o.Id == x.Id)`).
    let isSubqueryElement (body: Expression) =
        EntityPacking.holdsEntities body && SubqueryPatterns.containsSubquery body && (tryExtractMemberBindings (ExpressionPatterns.unwrap body)).IsNone

    let private isOptionOfObject (t: Type) =
        t.IsGenericType && t.GetGenericTypeDefinition() = typedefof<option<_>> && not (ClrTypeHelper.IsScalarType t)

    /// Extracts projection bindings (name * ScalarExpr) from a projection LambdaExpression.
    /// Whole entities among the members (a join scope, or the row parameter itself) become struct columns.
    let extractProjections (ctx: TranslationContext) (plan: LogicalPlan) (body: Expression) : (string * ScalarExpr) list option =
        // (The groups a GroupBy of a row's list gives are read by the steps behind it alone: rows hold no IGrouping.)
        let holdsGroups (e: Expression) = ClrTypeHelper.TryGetEnumerableElementType e.Type |> Option.ofObj |> Option.exists ListOperators.isGroup
        match tryExtractMemberBindings (ExpressionPatterns.unwrap body) with
        | None when holdsGroups body && managedEngine () -> None
        | Some bindings when managedEngine () && bindings |> List.exists (snd >> holdsGroups) -> None
        | Some bindings ->
            let splitMaxMap =
                bindings
                |> List.choose (fun (_, argExpr) ->
                    match argExpr with
                    | SplitIndexAccess(target, sep, idx) -> Some((target.ToString(), sep), idx)
                    | _ -> None)
                |> List.groupBy fst
                |> List.map (fun (k, g) -> k, g |> List.map snd |> List.max)
                |> Map.ofList

            let scope = CompilationScope.Current
            scope.SplitIndexHints <- if splitMaxMap.IsEmpty then None else Some splitMaxMap
            try
                let exprOpts =
                    bindings
                    |> List.map (fun (name, expr) ->
                        name, expr, EntityPacking.tryTranslateMember ctx plan expr)
                let failed = exprOpts |> List.filter (fun (_, _, opt) -> opt.IsNone)
                if failed.IsEmpty then
                    Some(exprOpts |> List.map (fun (name, _, opt) -> name, opt.Value))
                else
                    let reasons = failed |> List.map (fun (n, e, _) -> $"{n} = {e} ({e.GetType().Name})")
                    // A stage that knew why the binding fails said so first (a row holding a join's group, grouped whole).
                    if scope.FallbackReason.IsNone then
                        scope.FallbackReason <- Some("Failed projection bindings: " + String.concat "; " reasons)
                    None
            finally
                scope.SplitIndexHints <- None
        | None ->
            let unwrappedBody = ExpressionPatterns.unwrap body
            // The members of an entity that is one value, a struct: the row is the entity, not a row that holds it.
            let membersOf (entity: ScalarExpr) =
                [ for p in ClrTypeHelper.GetModelProperties unwrappedBody.Type ->
                      p.Name, ScalarExpr.Function(ScalarFunction.StructFieldByName, [ entity; ScalarExpr.Literal(LiteralValue.String p.Name) ], LogicalType.Unknown) ]
            // An F# option is one value, not an object with members.
            let isEntity =
                let t = unwrappedBody.Type
                EntityPacking.holdsEntities unwrappedBody
                && not (t.IsGenericType && (t.GetGenericTypeDefinition() = typedefof<option<_>> || t.GetGenericTypeDefinition() = typedefof<voption<_>>))
            let held = if isEntity then ColumnResolver.tryHeldEntity ctx unwrappedBody else None
            // An entity none of whose members tells it keeps its presence: the struct's, null where it is missing.
            let withPresence (entity: ScalarExpr) =
                let presence = ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNotNull, entity), ScalarExpr.Literal(LiteralValue.Bool true), ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Boolean))
                membersOf entity @ [ ColumnResolver.presenceName (), presence ]
            match unwrappedBody with
            | _ when held.IsSome && EntityPacking.isUntold unwrappedBody.Type -> Some(withPresence held.Value)
            | _ when held.IsSome -> Some(membersOf held.Value)
            | MemberAccess _ as ma when not (ClrTypeHelper.IsScalarType ma.Type) && (ColumnResolver.tryResolveColumnNameWithContext ctx ma).IsNone ->
                let entityProps = ma.Type.GetProperties(BindingFlags.Public ||| BindingFlags.Instance)
                let matchedProjs =
                    entityProps
                    |> Array.choose (fun prop ->
                        let propAccess = Expression.Property(ma, prop) :> Expression
                        match ColumnResolver.tryResolveColumnNameWithContext ctx propAccess with
                        | Some physCol -> Some(prop.Name, ScalarExpr.Column physCol)
                        | None -> None)
                    |> Array.toList
                if not matchedProjs.IsEmpty then
                    // A side that may be missing keeps its presence marker: the rows are the entity, there or not.
                    match ColumnResolver.tryResolveEntityNullTarget ctx ma with
                    | Some(ScalarExpr.Column marker) when ColumnResolver.isPresenceColumn marker && not (matchedProjs |> List.exists (fst >> (=) marker)) ->
                        Some(matchedProjs @ [ marker, ScalarExpr.Column marker ])
                    | _ -> Some matchedProjs
                else
                    None
            // An object taken out of a list (`x.L[0]`, `x.L.First()`): its struct's fields, and whether it is there where none
            // of its members tells (a list may hold a null).
            | _ when isEntity && ListTranslator.isTakenFromList unwrappedBody && not (Array.isEmpty (ClrTypeHelper.GetModelProperties unwrappedBody.Type)) ->
                let element = ExprTranslator.tryTranslateToScalar ctx unwrappedBody
                if EntityPacking.hasTellingMember unwrappedBody.Type then element |> Option.map membersOf else element |> Option.map withPresence
            // A list written out of objects: one list column of their structs.
            | _ when (ListTranslator.tryObjectListLiteral unwrappedBody).IsSome ->
                EntityPacking.tryTranslateMember ctx plan unwrappedBody |> Option.map (fun s -> [ "value", s ])
            // The whole element of a subquery: the row would be one struct column, not the element's members.
            | _ when isSubqueryElement body -> None
            // No entity (`(Line)null`): rows without members, missing by their presence marker.
            | :? ConstantExpression as c when isNull c.Value && EntityPacking.isEntityType c.Type ->
                Some [ ColumnResolver.presenceName (), ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Boolean) ]
            // A choice of entities (`p == null ? null : p.Item`): one struct, null where no entity is chosen. Its members where
            // their nulls tell that (a member that is never null, EntityPacking.hasTellingMember); else its presence too.
            | _ when isEntity && EntityPacking.isChoice unwrappedBody ->
                let held = EntityPacking.tryTranslateMember ctx plan unwrappedBody
                if EntityPacking.hasTellingMember unwrappedBody.Type then held |> Option.map membersOf else held |> Option.map withPresence
            // An F# option of an object (`if .. then Some { .. } else None`): one struct column, null for None, which the rows are
            // read from whole.
            | _ when isOptionOfObject unwrappedBody.Type ->
                EntityPacking.tryTranslateMember ctx plan unwrappedBody |> Option.map (fun s -> [ "value", s ])
            | _ ->
                // The body itself, not its unwrapped form: a conversion such as (int)e is part of the value.
                ExprTranslator.tryTranslateToScalar ctx body
                |> Option.map (fun s ->
                    let colName =
                        match s with
                        | ScalarExpr.Column col -> col
                        | _ ->
                            match ctx with
                            | TranslationContext.Scalar(_, physCol) -> physCol
                            | _ -> "value"
                    [ (colName, s) ])

    let tryExtractJoinProjections
        (ctx: TranslationContext)
        (plan: LogicalPlan)
        (pLeft: ParameterExpression)
        (pRight: ParameterExpression)
        (leftCols: string list)
        (rightCols: string list)
        (uniqueSuffix: string)
        (invertSides: bool)
        (body: Expression)
        : (string * ScalarExpr) list option =
        let firstParam, secondParam, firstCols, secondCols, secondSuffix =
            if invertSides then
                pRight, pLeft, rightCols, leftCols, LinqConstants.DefaultLeftSuffix
            else
                pLeft, pRight, leftCols, rightCols, uniqueSuffix

        let firstColSet = Set.ofList firstCols
        let unwrapped = ExpressionPatterns.unwrap body
        match unwrapped with
        | :? ParameterExpression as p when p.Name = firstParam.Name ->
            Some(firstCols |> List.map (fun c -> c, ScalarExpr.Column c))
        | :? ParameterExpression as p when p.Name = secondParam.Name ->
            Some(secondCols |> List.map (fun c ->
                let physCol = if firstColSet.Contains c then c + secondSuffix else c
                c, ScalarExpr.Column physCol))
        | _ ->
            extractProjections ctx plan unwrapped
