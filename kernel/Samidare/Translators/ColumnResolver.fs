namespace Kaminari.Samidare

open Kaminari.Samidare.IR
open System
open System.Linq
open System.Reflection
open System.Linq.Expressions
open Kaminari.Sazanami.Marshalling

[<AutoOpen>]
module internal ColumnResolver =

    // =========================================================================
    // 1. Column & Parameter Identifiers
    // =========================================================================

    /// Transparently unwraps .Value on tuple components: pair.Outer.Value.DeptName
    /// Returns Some true for Item1/Outer, Some false for Item2/Inner, None otherwise.
    let rec internal isTupleAccess (pairParam: string) (e: Expression) : bool option =
        match unwrap e with
        | :? MemberExpression as me ->
            match unwrap me.Expression with
            | :? ParameterExpression as p when p.Name = pairParam ->
                let mName = me.Member.Name

                if mName = "Item1" || mName = "Outer" then Some true
                elif mName = "Item2" || mName = "Inner" then Some false
                else None
            | other -> isTupleAccess pairParam other
        | _ -> None

    let rec private tryExtractGroupingCarrierMember (e: Expression) : string option =
        match unwrap e with
        | :? ParameterExpression as p when
            isGroupingType p.Type ->
            Some p.Name
        | MemberAccess(_, m) when
            (match m with
             | :? PropertyInfo as p ->
                 isGroupingType p.PropertyType
             | :? FieldInfo as f ->
                 isGroupingType f.FieldType
             | _ -> false) ->
            Some m.Name
        | MemberAccess(inner, nextM) when isNavigationMember nextM ->
            tryExtractGroupingCarrierMember inner
        | _ -> None

    let rec internal tryExtractScopeName (expr: Expression) : string option =
        match unwrap expr with
        | :? ParameterExpression as p ->
            let name = p.Name
            if not (isNull name) && not (name.StartsWith "<>") && not (name.Contains "TransparentIdentifier") && not (name.StartsWith "_arg") && not (name.StartsWith "tupled") then
                Some name
            else
                None
        | MemberAccess(target, m) ->
            let name = m.Name
            if not (name.StartsWith "<>") && not (name.Contains "TransparentIdentifier") && not (name.StartsWith "Item") && name <> "Fst" && name <> "Snd" then
                Some name
            else
                tryExtractScopeName target
        | MethodCall(m, _, [ arg ]) when m.Name = "Fst" || m.Name = "Snd" || m.Name = "fst" || m.Name = "snd" ->
            tryExtractScopeName arg
        | _ -> None

    /// The scope `expr` names in `rowShape`: a parameter the shape has a scope of (a join's result selector registers its
    /// parameters, F#'s `_arg4` too, which tryExtractScopeName passes over as a compiler's name), else tryExtractScopeName's.
    let internal tryScopeNameIn (rowShape: RowShape) (expr: Expression) : string option =
        match unwrap expr with
        | :? ParameterExpression as p when not (isNull p.Name) && rowShape.HasScope(RowScope.Named p.Name) -> Some p.Name
        | _ -> tryExtractScopeName expr

    /// The column of member `memberName` of the entity at `entityExpr`'s path in a transparent row, whose
    /// parameter is `rowParam`. The path identifies the entity exactly, also where member names repeat
    /// (F# rows are Item1..ItemN at every level).
    let internal tryRowPathColumn
        (rowShape: RowShape)
        (rowParam: string)
        (entityExpr: Expression)
        (memberName: string)
        : string option =
        tryMemberPath rowParam entityExpr
        |> Option.bind (fun path -> rowShape.TryResolve(RowScope.Path path, memberName))

    let private isHeldType (t: Type) =
        not (ClrTypeHelper.IsScalarType t) && not (typeof<System.Collections.IEnumerable>.IsAssignableFrom t)

    /// A row held whole in the one column of its plan, a struct named `value` (a tuple, or a Nullable of a struct, a method
    /// returns and the rows keep as one value, `(int, int)?`): the row's parameter is that column. Not a row of the object's
    /// own columns, which are named as its members.
    let internal tryRowHeldWhole (ctx: TranslationContext) (expr: Expression) : ScalarExpr option =
        match ctx, unwrap expr with
        | TranslationContext.EntityWithCols(row, [ "value" ]), (:? ParameterExpression as p) when p.Name = row && isHeldType p.Type ->
            let t = match Nullable.GetUnderlyingType p.Type with null -> p.Type | u -> u
            let isTuple = t.IsGenericType && typeof<System.Runtime.CompilerServices.ITuple>.IsAssignableFrom t && t.Namespace = "System"
            if (isTuple || t <> p.Type) && t.GetMember("value", BindingFlags.Public ||| BindingFlags.Instance).Length = 0 then Some(ScalarExpr.Column "value") else None
        | _ -> None

    /// An entity a row holds in a struct column (`x.o` of `new { o, Week = 9 }` rows read as a table: a join's other side, a
    /// subquery's source), or one inside such an entity. Its members are the struct's fields: looked up by name, `x.o.Week`
    /// would be the row's own `Week`.
    let rec internal tryHeldEntity (ctx: TranslationContext) (expr: Expression) : ScalarExpr option =
        match unwrap expr with
        | :? ParameterExpression when (tryRowHeldWhole ctx expr).IsSome -> tryRowHeldWhole ctx expr
        // The value of an F# option of an object is the object, held in the same column.
        | MemberAccess(target, m) when not (isNull target) && isNullableValue m && isHeldType target.Type -> tryHeldEntity ctx target
        | MemberAccess(target, m) as e when not (isNull target) && isHeldType e.Type ->
            match tryHeldEntity ctx target with
            | Some parent ->
                Some(ScalarExpr.Function(ScalarFunction.StructFieldByName, [ parent; ScalarExpr.Literal(LiteralValue.String m.Name) ], LogicalType.Unknown))
            | None when isTupleOrAnonType m.DeclaringType ->
                match ctx with
                // A row known without its columns and without a shape: its columns are its members.
                | TranslationContext.Entity row ->
                    match unwrap target with
                    | :? ParameterExpression as p when p.Name = row -> Some(ScalarExpr.Column m.Name)
                    | _ -> None
                | TranslationContext.EntityWithCols(row, cols) ->
                    match unwrap target with
                    | :? ParameterExpression as p when p.Name = row && List.contains m.Name cols -> Some(ScalarExpr.Column m.Name)
                    | _ -> None
                | TranslationContext.ScopedEntity(rows, rowShape, _) ->
                    let byPath = rows |> List.tryPick (fun row -> tryRowPathColumn rowShape row target m.Name)
                    let byName () =
                        match unwrap target with
                        | :? ParameterExpression as p -> rowShape.TryResolve(RowScope.Named p.Name, m.Name)
                        | _ -> None
                    byPath |> Option.orElseWith byName |> Option.map ScalarExpr.Column
                | _ -> None
            | None ->
                match ctx, unwrap target with
                // A record made of entities (`new Pair(customer, order)`): each is a column of its row.
                | TranslationContext.EntityWithCols(row, cols), (:? ParameterExpression as p) when p.Name = row && List.contains m.Name cols -> Some(ScalarExpr.Column m.Name)
                | TranslationContext.Entity row, (:? ParameterExpression as p) when p.Name = row -> Some(ScalarExpr.Column m.Name)
                // A record of entities on a side of a join (`(z, r) => new Row(z, r.A)`): the struct column of that side.
                // Matched by type alone, `r.A` would be the other side's entity of its type.
                | TranslationContext.ScopedEntity(_, rowShape, _), (:? ParameterExpression as p) -> rowShape.TryResolve(RowScope.Named p.Name, m.Name) |> Option.map ScalarExpr.Column
                | _ -> None
        | _ -> None

    /// A column given by name (`__key_col_..`) that holds an object: an item of a list of them.
    let internal (|ObjectColumn|_|) (expr: Expression) : string option =
        match unwrap expr with
        | :? ParameterExpression as p when not (isNull p.Name) && p.Name.StartsWith "__key_col_" && Kaminari.Sazanami.Data.Udf.UserFunctions.IsRecord p.Type -> Some(p.Name.Substring 10)
        | _ -> None

    /// The column of lists that a member of the row, of type `IEnumerable<T>`, stands for: one of its name in the rows' plan that holds lists.
    let private tryListColumn (ctx: TranslationContext) (inner: Expression) (m: MemberInfo) : string option =
        let rec rootOf (e: Expression) =
            match unwrap e with
            | :? ParameterExpression as p -> Some p.Name
            | MemberAccess(next, m) when isNavigationMember m -> rootOf next
            | _ -> None
        let memberType = match m with :? PropertyInfo as p -> p.PropertyType | :? FieldInfo as f -> f.FieldType | _ -> typeof<obj>
        if not (memberType.IsGenericType && memberType.GetGenericTypeDefinition() = typedefof<seq<_>>) then
            None
        else
            match rootOf inner, CompilationScope.TryCurrent with
            | Some root, Some scope when not (isNull root) ->
                match scope.RowPlans.TryGetValue root with
                | true, plan ->
                    let column =
                        match ctx with
                        | TranslationContext.ScopedEntity(rowParam :: _, rowShape, _) -> tryRowPathColumn rowShape rowParam inner m.Name |> Option.defaultValue m.Name
                        | _ -> m.Name
                    (SchemaInference.inferPlanSchema plan).Fields
                    |> Seq.tryFind (fun f -> f.Name = column && (LogicalTypes.tryItem f.DataType).IsSome)
                    |> Option.map _.Name
                | _ -> None
            | _ -> None

    /// Resolves the underlying physical column name using a strongly-typed TranslationContext.
    let rec internal tryResolveColumnNameWithContext (ctx: TranslationContext) (expr: Expression) : string option =
        if not ctx.AllowsColumnMemberLookup then
            None
        else
            match expr with
            | :? ParameterExpression as p when
                not (isNull p.Name) && p.Name.StartsWith "__key_col_"
                ->
                Some(p.Name.Substring 10)

            | MemberAccess(ObjectColumn _, _) -> None
            | MemberAccess(inner, _) when not (isNull inner) && (tryHeldEntity ctx inner).IsSome -> None

            | MemberAccess(inner, m) when isNullableValue m ->
                tryResolveColumnNameWithContext ctx inner

            // A sequence of values a `let` made (`let tags = x.Tags.Where(..)`) is a column of lists; the matches of a join, of the same type, are none.
            | MemberAccess(inner, m) when isNavigationMember m && (tryListColumn ctx inner m).IsSome -> tryListColumn ctx inner m

            | MemberAccess(_, m) when isNavigationMember m || isNullableHasValue m -> None

            | MemberAccess(MemberAccess(inner, k), itemProp) when
                k.Name = "Key" && (tryExtractGroupingCarrierMember inner).IsSome ->
                let rec isRootedInParam (e: Expression) =
                    match unwrap e with
                    | :? ParameterExpression as p -> isSyntheticScopeParam ctx.ContainsParam p
                    | MemberAccess(nextInner, _) -> isRootedInParam nextInner
                    | _ -> false

                if isRootedInParam inner then
                    let itemIdx =
                        if itemProp.Name = "Item1" || itemProp.Name = "Fst" then 0
                        elif itemProp.Name = "Item2" || itemProp.Name = "Snd" then 1
                        elif itemProp.Name.StartsWith "Item" then
                            match Int32.TryParse(itemProp.Name.Substring 4) with
                            | true, i -> i - 1
                            | _ -> -1
                        else -1

                    match ctx with
                    | TranslationContext.EntityWithCols(_, cols)
                    | TranslationContext.ScopedEntity(_, _, cols) ->
                        if itemIdx >= 0 && itemIdx < cols.Length then
                            Some cols.[itemIdx]
                        elif cols |> List.contains itemProp.Name then
                            Some itemProp.Name
                        else
                            Some itemProp.Name
                    | TranslationContext.TupleJoin(_, leftCols, _)
                    | TranslationContext.BinaryJoin(_, _, leftCols, _) ->
                        if leftCols.Contains itemProp.Name then
                            Some itemProp.Name
                        elif itemIdx >= 0 && itemIdx < leftCols.Count then
                            let sorted = leftCols |> Set.toList
                            Some sorted.[itemIdx]
                        else
                            Some itemProp.Name
                    | _ ->
                        Some itemProp.Name
                else
                    None

            | MemberAccess(inner, m) when m.Name = "Key" && (tryExtractGroupingCarrierMember inner).IsSome ->
                let rec isRootedInParam (e: Expression) =
                    match unwrap e with
                    | :? ParameterExpression as p -> isSyntheticScopeParam ctx.ContainsParam p
                    | MemberAccess(nextInner, _) -> isRootedInParam nextInner
                    | _ -> false

                if isRootedInParam inner then
                    match ctx with
                    | TranslationContext.EntityWithCols(_, cols)
                    | TranslationContext.ScopedEntity(_, _, cols) when not cols.IsEmpty ->
                        Some cols.[0]
                    | _ ->
                        tryExtractGroupingCarrierMember inner
                else
                    None

            | MemberAccess(inner, m) ->
                if
                    ClrTypeHelper.IsScalarType inner.Type
                    || inner.Type = typeof<string>
                    || ClrTypeHelper.IsTemporalType inner.Type
                then
                    None
                else
                    let rec isRootedIn (targetName: string) (e: Expression) =
                        if String.IsNullOrEmpty targetName then
                            false
                        else
                            match unwrap e with
                            | :? ParameterExpression as p -> p.Name = targetName
                            | MemberAccess(nextInner, nextM) when isNavigationMember nextM ->
                                isRootedIn targetName nextInner
                            | _ -> false

                    match ctx with
                    | TranslationContext.Merge(target, source, suffix) ->
                        if isRootedIn target inner then Some m.Name
                        elif isRootedIn source inner then Some(m.Name + suffix)
                        else None

                    | TranslationContext.BinaryJoin(leftParam, rightParam, leftCols, rightSuffix) ->
                        if isRootedIn leftParam inner then
                            Some m.Name
                        elif isRootedIn rightParam inner then
                            if leftCols.Contains m.Name then
                                Some(m.Name + rightSuffix)
                            else
                                Some m.Name
                        else
                            None

                    | TranslationContext.TupleJoin(pairParam, leftCols, rightSuffix) ->
                        match isTupleAccess pairParam inner with
                        | Some true -> Some m.Name

                        | Some false ->
                            if leftCols.Contains m.Name then
                                Some(m.Name + rightSuffix)
                            else
                                Some m.Name

                        | None ->
                            if leftCols.Contains m.Name then
                                Some m.Name
                            else
                                Some(m.Name + rightSuffix)

                    | TranslationContext.ScopedEntity(rowParam :: _, rowShape, _) when
                        (tryRowPathColumn rowShape rowParam inner m.Name).IsSome
                        ->
                        tryRowPathColumn rowShape rowParam inner m.Name

                    | TranslationContext.ScopedEntity(_, rowShape, fallbackCols) ->
                        let rec isRootedInParamOrClosure (e: Expression) =
                            match unwrap e with
                            | :? ParameterExpression as p ->
                                isSyntheticScopeParam ctx.ContainsParam p
                            // Allow transparent navigation through intermediate scope / Nullable<T>.Value
                            | MemberAccess(nextInner, nextM) when isNavigationMember nextM ->
                                isRootedInParamOrClosure nextInner
                            | _ -> false

                        if isRootedInParamOrClosure inner then
                            let scopeOpt = tryExtractScopeName inner
                            match scopeOpt with
                            | Some scope ->
                                match rowShape.TryResolve(RowScope.Named scope, m.Name) with
                                | Some physicalCol -> Some physicalCol
                                | None ->
                                    match rowShape.TryResolve(RowScope.Unqualified, m.Name) with
                                    | Some physicalCol -> Some physicalCol
                                    | None ->
                                        // A path the shape does not know: a column that has the name would be another's.
                                        if rowShape.HasPathScopes then
                                            None
                                        elif List.contains m.Name fallbackCols then
                                            Some m.Name
                                        else
                                            fallbackCols
                                            |> List.tryFind (fun c -> String.Equals(c, m.Name, StringComparison.OrdinalIgnoreCase))
                            | None ->
                                match rowShape.TryResolve(RowScope.Unqualified, m.Name) with
                                | Some physicalCol -> Some physicalCol
                                | None ->
                                    // A path the shape does not know: a column that has the name would be another's.
                                    if rowShape.HasPathScopes then
                                        None
                                    elif List.contains m.Name fallbackCols then
                                        Some m.Name
                                    else
                                        fallbackCols
                                        |> List.tryFind (fun c -> String.Equals(c, m.Name, StringComparison.OrdinalIgnoreCase))
                        else
                            None

                    | TranslationContext.EntityWithCols(_, cols) ->
                        let rec isRootedInParamOrClosure (e: Expression) =
                            match unwrap e with
                            | :? ParameterExpression as p ->
                                isSyntheticScopeParam ctx.ContainsParam p
                            // Allow transparent navigation through intermediate scope / Nullable<T>.Value
                            | MemberAccess(nextInner, nextM) when isNavigationMember nextM ->
                                isRootedInParamOrClosure nextInner
                            | _ -> false

                        if isRootedInParamOrClosure inner then
                            if not cols.IsEmpty && List.contains m.Name cols then
                                Some m.Name
                            else
                                let itemIdx =
                                    if m.Name = "Item1" || m.Name = "Fst" then 0
                                    elif m.Name = "Item2" || m.Name = "Snd" then 1
                                    elif m.Name.StartsWith "Item" then
                                        match Int32.TryParse(m.Name.Substring 4) with
                                        | true, i -> i - 1
                                        | _ -> -1
                                    else -1

                                if itemIdx >= 0 && itemIdx < cols.Length then
                                    Some cols.[itemIdx]
                                else
                                    cols |> List.tryFind (fun c -> String.Equals(c, m.Name, StringComparison.OrdinalIgnoreCase))
                        else
                            None

                    | _ ->
                        let rec isRootedInParamOrClosure (e: Expression) =
                            match unwrap e with
                            | :? ParameterExpression as p ->
                                isSyntheticScopeParam ctx.ContainsParam p
                            // Allow transparent navigation through intermediate scope / Nullable<T>.Value
                            | MemberAccess(nextInner, nextM) when isNavigationMember nextM ->
                                isRootedInParamOrClosure nextInner
                            | _ -> false

                        if isRootedInParamOrClosure inner then Some m.Name else None

            | _ -> None

    /// A presence marker: a literal true a join adds to a side it may leave out whose entity no member tells (every member
    /// may be null), so null exactly where the side is missing. It moves with the side's columns as one of its scope's
    /// members, and its name says what it is; it is never a member of the entity.
    let internal presenceName () = CompilationScope.Current.FreshName "presence"

    let internal isPresenceColumn (column: string) =
        column.StartsWith("__sq", StringComparison.Ordinal) && column.EndsWith("_presence", StringComparison.Ordinal)

    /// Whether one of `columns` holds a value: true, or null where none does (IsNull of it tells a row of nulls).
    let private holdsAny (columns: string list) : ScalarExpr =
        let any =
            columns
            |> List.map (fun c -> ScalarExpr.Unary(UnaryOp.IsNotNull, ScalarExpr.Column c))
            |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.Or, a, b))
        ScalarExpr.Conditional(any, ScalarExpr.Literal(LiteralValue.Bool true), ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Boolean))

    /// What is null exactly where an entity of `entityType`, whose members are `columns`, is missing: the column of its
    /// first member of a non-nullable value type (`columnOf` a member's column), or else whether any of its columns holds
    /// a value (an entity whose members may all be null is missing where all of them are, as documented). Never one
    /// column of several picked by name or order: that one may be null in an entity that is there.
    let internal presenceProbe (entityType: Type) (columnOf: string -> string option) (columns: string list) : ScalarExpr option =
        let t = if isNull entityType then null else match Nullable.GetUnderlyingType entityType with null -> entityType | u -> u
        let nonNullable =
            if isNull t || ClrTypeHelper.IsScalarType t then None
            else
                t.GetProperties(BindingFlags.Public ||| BindingFlags.Instance)
                |> Array.tryPick (fun prop ->
                    if prop.PropertyType.IsValueType && isNull (Nullable.GetUnderlyingType prop.PropertyType) then columnOf prop.Name else None)
        match nonNullable, List.distinct columns with
        | Some c, _ -> Some(ScalarExpr.Column c)
        | None, [] -> None
        | None, [ c ] -> Some(ScalarExpr.Column c)
        | None, cs -> Some(holdsAny cs)

    /// The row parameter of a single-entity lambda as a null target (`x.HasValue` / `x != null` on a row of
    /// `T?` or a class): a null row reads as nulls in all its columns, so one non-nullable value member's column
    /// is the row's presence. None for a scalar row or when every member may be null.
    let private tryResolveRowParamNullTarget (ctx: TranslationContext) (cleanE: Expression) : ScalarExpr option =
        let rowParamCols =
            match ctx, cleanE with
            | TranslationContext.Entity name, (:? ParameterExpression as p) when p.Name = name -> Some None
            | TranslationContext.EntityWithCols(name, cols), (:? ParameterExpression as p) when p.Name = name -> Some(Some(Set.ofList cols))
            // A row of a tuple's members (a Tuple a method returns): its columns are named as them.
            | TranslationContext.TupleJoin(name, cols, _), (:? ParameterExpression as p) when p.Name = name -> Some(Some cols)
            | _ -> None
        match tryRowHeldWhole ctx cleanE with
        // A row held whole in one struct column is there where the struct is.
        | Some whole -> Some whole
        | None ->
            match rowParamCols with
            // Rows that carry their presence (a join's side projected whole, its marker kept).
            | Some(Some cols) when cols |> Set.exists isPresenceColumn -> Some(ScalarExpr.Column(cols |> Seq.find isPresenceColumn))
            | Some cols ->
                let t = match Nullable.GetUnderlyingType cleanE.Type with null -> cleanE.Type | u -> u
                if ClrTypeHelper.IsScalarType t then
                    None
                else
                    t.GetProperties(BindingFlags.Public ||| BindingFlags.Instance)
                    |> Array.tryFind (fun prop ->
                        prop.PropertyType.IsValueType
                        && isNull (Nullable.GetUnderlyingType prop.PropertyType)
                        && (cols |> Option.forall (fun c -> c.Contains prop.Name)))
                    |> Option.map (fun prop -> ScalarExpr.Column prop.Name)
            | None -> None

    let internal tryResolveEntityNullTarget (ctx: TranslationContext) (expr: Expression) : ScalarExpr option =
        let cleanE = unwrap expr
        match tryResolveRowParamNullTarget ctx cleanE with
        | Some probe -> Some probe
        | None ->
            // The entity's path in the row identifies its scope exactly; its name only when names are unique.
            let pathScopeOpt =
                match ctx with
                | TranslationContext.ScopedEntity(rowParam :: _, rowShape, _) ->
                    tryMemberPath rowParam cleanE
                    |> Option.filter (fun path -> not path.IsEmpty)
                    |> Option.map RowScope.Path
                    |> Option.filter rowShape.HasScope
                | _ -> None
            let scopeOpt = pathScopeOpt |> Option.orElseWith (fun () -> tryExtractScopeName cleanE |> Option.map RowScope.Named)
            let isBuiltInPlace =
                match ctx, pathScopeOpt with
                | TranslationContext.ScopedEntity(_, rowShape, _), Some(RowScope.Path path) -> rowShape.IsComposite path
                | _ -> false
            // A row of entities (a join's, the missing side of the next one): there is one where any of its columns holds a
            // value. One column alone may be null in a row that is there.
            let rowProbe =
                match ctx with
                | TranslationContext.ScopedEntity(rowParam :: _, rowShape, _) when isTupleOrAnonType cleanE.Type && not isBuiltInPlace ->
                    tryMemberPath rowParam cleanE
                    |> Option.bind (fun path ->
                        let columns =
                            rowShape.PathEntries
                            |> List.choose (fun ((p, _), column) ->
                                if p.Length >= path.Length && List.take path.Length p = path then Some column else None)
                            |> List.distinct
                        if columns.IsEmpty then
                            None
                        else
                            let holdsAny =
                                columns
                                |> List.map (fun c -> ScalarExpr.Unary(UnaryOp.IsNotNull, ScalarExpr.Column c))
                                |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.Or, a, b))
                            Some(
                                ScalarExpr.Conditional(
                                    holdsAny,
                                    ScalarExpr.Literal(LiteralValue.Bool true),
                                    ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Boolean))))
                | _ -> None
            match scopeOpt with
            | _ when rowProbe.IsSome -> rowProbe
            // `let key = new { .. }` is never null, whatever its members hold.
            | Some _ when isBuiltInPlace -> Some(ScalarExpr.Literal(LiteralValue.Bool true))
            | Some scope ->
                let findColInRowShape (rowShape: RowShape) =
                    // A Nullable<struct> entity is probed through its struct's members (not HasValue / Value).
                    let entityType =
                        if isNull cleanE.Type then null
                        else match Nullable.GetUnderlyingType cleanE.Type with null -> cleanE.Type | u -> u
                    let nonNullablePropCol =
                        if not (isNull entityType) && not (ClrTypeHelper.IsScalarType entityType) then
                            entityType.GetProperties(BindingFlags.Public ||| BindingFlags.Instance)
                            |> Array.tryPick (fun prop ->
                                if prop.PropertyType.IsValueType && isNull (Nullable.GetUnderlyingType prop.PropertyType) then
                                    rowShape.TryResolve(scope, prop.Name)
                                    |> Option.orElseWith (fun () -> rowShape.TryResolve(RowScope.Unqualified, prop.Name))
                                    |> Option.orElseWith (fun () ->
                                        rowShape.Entries |> List.tryPick (fun ((_, c), pCol) -> if c = prop.Name then Some pCol else None))
                                else
                                    None)
                        else
                            None
                    let members = rowShape.Members scope
                    match members |> List.tryFind (fst >> isPresenceColumn), nonNullablePropCol with
                    | Some(_, marker), _ -> Some(ScalarExpr.Column marker)
                    | None, Some col -> Some(ScalarExpr.Column col)
                    | None, None -> presenceProbe null (fun _ -> None) (members |> List.map snd)

                match ctx with
                | TranslationContext.ScopedEntity(_, rowShape, _) ->
                    findColInRowShape rowShape
                | TranslationContext.BinaryJoin(leftParam, rightParam, leftCols, rightSuffix) ->
                    let members =
                        let t = match Nullable.GetUnderlyingType cleanE.Type with null -> cleanE.Type | u -> u
                        if ClrTypeHelper.IsScalarType t then [] else t.GetProperties(BindingFlags.Public ||| BindingFlags.Instance) |> Array.map _.Name |> List.ofArray
                    // A member of the right side shares its name with a left column under the suffix.
                    let side (columnOf: string -> string option) = presenceProbe cleanE.Type columnOf (members |> List.choose columnOf)
                    if scope = RowScope.Named leftParam then side (fun m -> if Set.contains m leftCols then Some m else None)
                    elif scope = RowScope.Named rightParam then side (fun m -> Some(if Set.contains m leftCols then m + rightSuffix else m))
                    else None
                | TranslationContext.Merge(target, source, suffix) ->
                    if scope = RowScope.Named target then Some(ScalarExpr.Column "")
                    elif scope = RowScope.Named source then Some(ScalarExpr.Column suffix)
                    else None
                | _ -> None
            | None -> None

    /// Struct of an element's columns, for a value that is a whole row (g.ToList(), g.Distinct(), a subquery's First(), ...).
    /// Built only when every property of the element type is a column of the input plan: a projection's
    /// anonymous type qualifies, a join's pair of entities (transparent identifier) does not. Rows that carry their
    /// presence (a join's side projected whole) are null where their marker is.
    let tryWholeRowStruct (elemType: Type) (cols: string list) : ScalarExpr option =
        let props = ClrTypeHelper.GetModelProperties elemType
        let available = set cols

        if props.Length > 0 && props |> Array.forall (fun p -> available.Contains p.Name) then
            // Each field by its name: a computed column may take the column's place.
            let colExprs = props |> Array.map (fun p -> ScalarExpr.Alias(ScalarExpr.Column p.Name, p.Name)) |> Array.toList
            let packed = ScalarExpr.Function(ScalarFunction.AsStruct, colExprs, LogicalType.Unknown)
            match cols |> List.tryFind isPresenceColumn with
            | Some marker ->
                Some(ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, ScalarExpr.Column marker), ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Null), packed))
            | None -> Some packed
        else
            None
