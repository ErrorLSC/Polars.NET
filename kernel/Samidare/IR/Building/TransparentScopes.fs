namespace Kaminari.Samidare.IR

open System
open System.Linq.Expressions
open Kaminari.Samidare
open Kaminari.Sazanami.Marshalling

/// Scope rules for transparent identifiers: which join result selectors keep the joined entities as
/// flat columns, and how their members and the rows of `let` projections map to join scopes.
module internal TransparentScopes =

    /// Checks whether a two-parameter Join result selector merely packages parameters into a transparent identifier/tuple.
    let private isTransparentJoinResSelector (resSel: LambdaExpression) : bool =
        match tryExtractMemberBindings resSel.Body with
        // An element held whole (HeldElements) is a row of its own, one struct column.
        | Some bindings when resSel.Parameters.Count >= 2 && not (HeldElements.isHolderType resSel.ReturnType) ->
            let p1, p2 = resSel.Parameters.[0].Name, resSel.Parameters.[1].Name

            let rec isTransparentArg (e: Expression) =
                match ExpressionPatterns.unwrap e with
                // A single value is an argument as any other, unless the row is one that keeps its sides.
                | :? ParameterExpression as p ->
                    (p.Name = p1 || p.Name = p2)
                    && (not (ClrTypeHelper.IsSupportedSimpleType p.Type) || EntityPacking.isTransparentRowType resSel.ReturnType || isTupleOrAnonType resSel.ReturnType)
                | MemberAccess(target, m) when isNavigationMember m && not (HeldElements.isHolder (ExpressionPatterns.unwrap target)) -> isTransparentArg target
                | :? NewExpression as ne when isTupleOrAnonType ne.Type ->
                    ne.Arguments |> Seq.forall isTransparentArg
                | _ -> false

            bindings |> List.forall (fun (_, expr) -> isTransparentArg expr)
        | _ -> false

    /// Active pattern categorizing an optional Join/Unpivot result selector into transparent (or absent) vs concrete.
    let (|TransparentOrNoResSelector|ConcreteResSelector|) (resSelOpt: LambdaExpression option) =
        match resSelOpt with
        | Some resSel when not (isTransparentJoinResSelector resSel) -> ConcreteResSelector resSel
        // A record made of the sides is no row of query syntax: the steps after it read its members, which become columns.
        | Some resSel when not (EntityPacking.isTransparentRowType resSel.ReturnType || isTupleOrAnonType resSel.ReturnType) && (tryExtractMemberBindings resSel.Body).IsSome ->
            ConcreteResSelector resSel
        // A pair of single values (`(a, b) => new { a, b }`) has no members to keep: its columns are the values.
        | Some resSel when resSel.Parameters |> Seq.forall (fun p -> Kaminari.Sazanami.Marshalling.ClrTypeHelper.IsScalarType p.Type) -> ConcreteResSelector resSel
        | _ -> TransparentOrNoResSelector

    /// Registers the names a two-parameter result selector gives the joined sides as scopes: its parameters,
    /// which may differ from the key selectors', and the members a transparent selector binds them to
    /// (`new { E = x, D = y }`), so that `t.D.Name` resolves to the right side's column. `leftScope` is None
    /// when the left side is itself a transparent identifier rather than one entity.
    let aliasResultSelectorScopes
        (leftScope: string option)
        (rightScope: string)
        (resSelOpt: LambdaExpression option)
        (rowShape: RowShape)
        : RowShape =
        let copyScope (fromScope: string) (toScope: string) (m: RowShape) = m.Alias(RowScope.Named fromScope, RowScope.Named toScope)

        match resSelOpt with
        | Some resSel when resSel.Parameters.Count >= 2 ->
            let pLeft, pRight = resSel.Parameters.[0].Name, resSel.Parameters.[1].Name
            let withParams =
                match leftScope with
                | Some l -> rowShape |> copyScope l pLeft |> copyScope rightScope pRight
                | None -> rowShape |> copyScope rightScope pRight

            match tryExtractMemberBindings resSel.Body with
            | Some bindings ->
                bindings
                |> List.fold (fun acc (memberName, expr) ->
                    match ExpressionPatterns.unwrap expr with
                    | :? ParameterExpression as p when p.Name = pRight -> copyScope pRight memberName acc
                    | :? ParameterExpression as p when p.Name = pLeft && leftScope.IsSome -> copyScope pLeft memberName acc
                    | _ -> acc) withParams
            | None -> withParams
        | _ -> rowShape

    /// Scopes of a transparent `let` projection (`x => new { x, f = ... }`), which keeps the row's columns and
    /// appends the computed ones: a member bound to the row parameter becomes a scope over the row's columns,
    /// and a member bound to an existing scope under another name aliases it.
    let registerLetScopes
        (rowShape: RowShape)
        (plan: LogicalPlan)
        (lam: LambdaExpression)
        : RowShape =
        match tryExtractMemberBindings lam.Body with
        | Some bindings when EntityPacking.isAnonymousType lam.ReturnType ->
            let rowParam = lam.Parameters.[0]
            let rowCols = (SchemaInference.inferPlanSchema plan).ColumnNames

            bindings
            |> List.fold (fun acc (memberName, expr) ->
                match ExpressionPatterns.unwrap expr with
                | :? ParameterExpression as p when p.Name = rowParam.Name && rowShape.IsEmpty && not (isTupleOrAnonType p.Type) ->
                    rowCols |> List.fold (fun (m: RowShape) c -> m.Add(RowScope.Named memberName, c, c)) acc
                | e when not rowShape.IsEmpty ->
                    match ColumnResolver.tryExtractScopeName e with
                    | Some scope when scope <> memberName ->
                        rowShape.Members(RowScope.Named scope)
                        |> List.fold (fun (m: RowShape) (c, phys) -> m.Add(RowScope.Named memberName, c, phys)) acc
                    | _ -> acc
                | _ -> acc) rowShape
        | _ -> rowShape

    /// The shape of a join's result row. A result selector binding the sides to members (a transparent
    /// identifier) places each side's entity, or the left side's previous row, under its member's path;
    /// without a selector the row is the left side's and keeps its scopes. `updated` is the map after the
    /// join registered both sides (`leftScope` only when the left side was one entity, i.e. `preJoin` held
    /// no row path scopes).
    let joinResultScopes
        (preJoin: RowShape)
        (updated: RowShape)
        (leftScope: string)
        (rightScope: string)
        (resSelOpt: LambdaExpression option)
        : RowShape =
        match resSelOpt with
        | Some resSel when resSel.Parameters.Count >= 2 ->
            let entries scope = updated.Members(RowScope.Named scope)
            let leftSide = if EntityPacking.hasRowPathScopes preJoin then RowSide.Row else RowSide.Entity(entries leftScope)
            let sides = [ resSel.Parameters.[0].Name, leftSide; resSel.Parameters.[1].Name, RowSide.Entity(entries rightScope) ]

            // An object of computed values (F# nests a `let` after the seventh member of a row) is no scope: the stages that
            // read it are given a selection of its values (JoinStages.keepsRowPaths).
            tryExtractMemberBindings resSel.Body
            |> Option.map (List.filter (fun (_, value) -> not (EntityPacking.isCompositeValue value)))
            |> Option.bind (EntityPacking.tryReshapeRow updated sides)
            |> Option.defaultWith (fun () -> updated.WithoutPathScopes)
        | _ -> updated

    /// Rows a client predicate cannot receive from the native plan: System tuples, which the materializer
    /// reads by position and suffix conventions. Anonymous types and F# AnonymousObject rows, transparent
    /// identifiers included, materialize once their scope entities are packed (EntityPacking.packRow).
    let isUnmaterializableClientRow (t: Type) =
        isTupleOrAnonType t && not (EntityPacking.isTransparentRowType t)
