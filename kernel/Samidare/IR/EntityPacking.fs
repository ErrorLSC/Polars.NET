namespace Kaminari.Samidare.IR

open System
open System.Collections
open System.Linq.Expressions
open System.Runtime.CompilerServices
open Kaminari.Samidare
open Kaminari.Sazanami.Marshalling

/// How the rows of a plan must be reshaped before they are materialized as a given element type.
[<RequireQualifiedAccess>]
type RowPacking =
    /// The plan's columns are the element's members.
    | NotNeeded
    /// The plan with the element's entity members packed into struct columns.
    | Packed of LogicalPlan
    /// An entity member (named) has no columns in the plan: the rows cannot be materialized natively.
    | Unresolvable of members: string list

/// How a parameter of a projection or join result selector stands for the current row's columns.
[<RequireQualifiedAccess>]
type internal RowSide =
    /// The previous transparent row, whose entities are the path scopes of the row shape.
    | Row
    /// One entity, as (member, physical column) pairs.
    | Entity of (string * string) list

/// A row of a group beside values of its group, for the clauses after it: a transparent identifier like those of query
/// syntax (types are told to be one by their name), for more members than a tuple has. Only lambdas are written over it.
[<AllowNullLiteral>]
type internal GroupTransparentIdentifier<'T1, 'T2, 'T3, 'T4, 'T5, 'T6, 'T7, 'T8, 'T9, 'T10, 'T11, 'T12, 'T13, 'T14, 'T15, 'T16, 'T17>() =
    member val Item1 = Unchecked.defaultof<'T1> with get, set
    member val Item2 = Unchecked.defaultof<'T2> with get, set
    member val Item3 = Unchecked.defaultof<'T3> with get, set
    member val Item4 = Unchecked.defaultof<'T4> with get, set
    member val Item5 = Unchecked.defaultof<'T5> with get, set
    member val Item6 = Unchecked.defaultof<'T6> with get, set
    member val Item7 = Unchecked.defaultof<'T7> with get, set
    member val Item8 = Unchecked.defaultof<'T8> with get, set
    member val Item9 = Unchecked.defaultof<'T9> with get, set
    member val Item10 = Unchecked.defaultof<'T10> with get, set
    member val Item11 = Unchecked.defaultof<'T11> with get, set
    member val Item12 = Unchecked.defaultof<'T12> with get, set
    member val Item13 = Unchecked.defaultof<'T13> with get, set
    member val Item14 = Unchecked.defaultof<'T14> with get, set
    member val Item15 = Unchecked.defaultof<'T15> with get, set
    member val Item16 = Unchecked.defaultof<'T16> with get, set
    member val Item17 = Unchecked.defaultof<'T17> with get, set

/// Materializes whole entities held in flat columns as struct columns.
///
/// A transparent join (`(x, y) => new { x, y }`) keeps both entities as flat columns and records, in the
/// row shape (RowShape), which physical column holds each (scope, member). Reading a whole entity, either as a member of
/// a projection or as a member of the materialized element, needs its columns packed into one struct column
/// named after the member; the row materializer turns that struct back into the entity. The same applies to
/// the row parameter of a single-table projection (`x => new { x, x.Name }`).
module internal EntityPacking =

    /// Physical columns of `plan` that an outer join fills with nulls for unmatched rows.
    /// Conservative: below an operator it does not follow, no column is reported.
    let rec nullExtendedColumns (plan: LogicalPlan) : Set<string> =
        let joined (left: LogicalPlan) (right: LogicalPlan) (suffix: string) =
            let leftNames = (SchemaInference.inferPlanSchema left).ColumnNames |> Set.ofList
            let rename (c: string) = if leftNames.Contains c then c + suffix else c
            let rightNames = (SchemaInference.inferPlanSchema right).ColumnNames |> List.map rename |> Set.ofList
            leftNames, rightNames, nullExtendedColumns left, nullExtendedColumns right |> Set.map rename

        match plan with
        | LogicalPlan.Join(left, right, _, _, how, suffixOpt, _, _, joinOrdered) ->
            let leftNames, rightNames, leftExt, rightExt =
                joined left right (defaultArg suffixOpt LinqConstants.DefaultRightSuffix)

            match how with
            | JoinKind.Semi
            | JoinKind.Anti -> leftExt
            | JoinKind.Left -> Set.union leftExt rightNames
            | JoinKind.Full -> Set.union leftNames rightNames
            | JoinKind.Inner
            | JoinKind.Cross -> Set.union leftExt rightExt
        | LogicalPlan.JoinAsOf(left, right, spec) ->
            let leftNames, rightNames, leftExt, rightExt =
                joined left right (defaultArg spec.Suffix LinqConstants.DefaultRightSuffix)
            match spec.How with
            | AsofKind.Semi
            | AsofKind.Anti -> leftExt
            | AsofKind.Inner -> Set.union leftExt rightExt
            | AsofKind.Left -> Set.union leftExt rightNames
            | AsofKind.Right -> Set.union leftNames rightExt
            | AsofKind.Full -> Set.union leftNames rightNames
        | LogicalPlan.Lateral(left, _, right, keepsUnmatched, suffixOpt) ->
            let _, rightNames, leftExt, rightExt =
                joined left right (defaultArg suffixOpt LinqConstants.DefaultRightSuffix)
            Set.union leftExt (if keepsUnmatched then rightNames else rightExt)
        | LogicalPlan.Filter(input, _)
        | LogicalPlan.Sort(input, _)
        | LogicalPlan.Limit(input, _, _)
        | LogicalPlan.Distinct(input, _, _, _)
        | LogicalPlan.Reverse input
        | LogicalPlan.SkipLast(input, _)
        | LogicalPlan.Shared(_, input)
        | LogicalPlan.WithRowIndex(input, _, _) -> nullExtendedColumns input
        | LogicalPlan.WithColumns(input, cols) ->
            Set.difference (nullExtendedColumns input) (cols |> List.map fst |> Set.ofList)
        | LogicalPlan.Project(input, projs) ->
            let inner = nullExtendedColumns input
            projs
            |> List.choose (fun (name, e) ->
                match e with
                | ScalarExpr.Column c when inner.Contains c -> Some name
                | _ -> None)
            |> Set.ofList
        | LogicalPlan.Rename(input, existing, newNames) ->
            let renames = List.zip existing newNames |> Map.ofList
            nullExtendedColumns input |> Set.map (fun c -> renames.TryFind c |> Option.defaultValue c)
        | LogicalPlan.Union(left, right, _) ->
            // The row of DefaultIfEmpty() (SetStages.defaultIfEmpty) has no element.
            let isMissingRow =
                match right with
                | LogicalPlan.Project(LogicalPlan.Filter(LogicalPlan.Project(LogicalPlan.Limit(_, 0L, 1u), _ :: row), _), _) ->
                    row |> List.forall (function column, ScalarExpr.Aggregation(AggKind.First, Some(ScalarExpr.Column c), _) -> c = column | _ -> false)
                | _ -> false
            if isMissingRow then (SchemaInference.inferPlanSchema left).ColumnNames |> Set.ofList
            else Set.union (nullExtendedColumns left) (nullExtendedColumns right)
        | _ -> Set.empty

    /// A field of an object as the integer its member is: the engine counts in types of its own, and a struct of another type is
    /// no key or row beside one of this.
    let private ofDeclaredType (schema: LogicalSchema) (declared: Type) (value: ScalarExpr) : ScalarExpr =
        match LogicalTypes.tryOfClrType declared with
        | Some integer when integer = LogicalTypes.Int32 || integer = LogicalTypes.Int64 ->
            let actual = SchemaInference.inferScalarType schema value
            if actual <> integer && List.contains actual [ LogicalTypes.Int32; LogicalTypes.Int64; LogicalTypes.UInt32; LogicalType.Unknown ] then ScalarExpr.Cast(value, integer, false)
            else value
        | _ -> value

    /// A struct of the given (field, physical column) pairs of an entity of the given type, each field the integer its
    /// member is (a count read from a grouping's results is the engine's). When every column comes from the
    /// null-extended side of an outer join, an unmatched row has no entity there, so the struct is null rather than an
    /// instance whose members are all null.
    let private packColumns (cols: Lazy<LogicalSchema>) (entityType: Type) (nullExtended: Lazy<Set<string>>) (fields: (string * string) list) : ScalarExpr =
        // (Each member's attributes are looked up once, not for every field.)
        let members = System.Collections.Generic.Dictionary<string, System.Reflection.PropertyInfo>()
        for p in ClrTypeHelper.GetModelProperties entityType do
            members.TryAdd(p.Name, p) |> ignore
            members.TryAdd(ClrTypeHelper.GetSerializedName p, p) |> ignore
        let field (name: string) (phys: string) =
            match members.TryGetValue name with
            | true, prop -> ofDeclaredType cols.Value prop.PropertyType (ScalarExpr.Column phys)
            | _ -> ScalarExpr.Column phys
        let structExpr =
            ScalarExpr.Function(
                ScalarFunction.AsStruct,
                fields |> List.map (fun (name, phys) -> ScalarExpr.Alias(field name phys, name)),
                LogicalType.Unknown
            )

        let physCols = fields |> List.map snd

        if physCols |> List.forall nullExtended.Value.Contains then
            let allNull =
                physCols
                |> List.map (fun c -> ScalarExpr.Unary(UnaryOp.IsNull, ScalarExpr.Column c))
                |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.And, a, b))
            ScalarExpr.Conditional(allNull, ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Null), structExpr)
        else
            structExpr

    let private isCollectionType (t: Type) =
        t <> typeof<string> && typeof<IEnumerable>.IsAssignableFrom t

    /// A type materialized from several columns (or one struct column): not a scalar, collection or tuple.
    /// Classifying a type takes reflection and the builder asks for every member of every row shape at every
    /// join, so the answer is kept per type.
    let private entityTypes = System.Collections.Concurrent.ConcurrentDictionary<Type, bool>()

    let isEntityType (t: Type) =
        entityTypes.GetOrAdd(t, fun t ->
            not (ClrTypeHelper.IsScalarType t) && not (isCollectionType t) && not (isTupleOrAnonType t))

    /// A C# anonymous type (including query-syntax transparent identifiers) or an F# anonymous record.
    let isAnonymousType (t: Type) =
        not (isNull t.Name)
        && t.Name.Contains "AnonymousType"
        && t.IsDefined(typeof<CompilerGeneratedAttribute>, false)

    /// The row type F# queries use for tuples, anonymous records and `let`: members Item1..ItemN, which the
    /// materializer reads by position.
    let private isFSharpAnonymousObject (t: Type) =
        not (isNull t.FullName)
        && t.FullName.StartsWith("Microsoft.FSharp.Linq.RuntimeHelpers.AnonymousObject", StringComparison.Ordinal)

    /// System.Tuple / System.ValueTuple of up to seven elements (eight and more nest the rest in `Rest`).
    let private isSystemTuple (t: Type) =
        t.IsGenericType
        && not (isNull t.FullName)
        && (t.FullName.StartsWith("System.Tuple`", StringComparison.Ordinal)
            || t.FullName.StartsWith("System.ValueTuple`", StringComparison.Ordinal))
        && t.GetGenericArguments().Length < 8

    /// A row type whose members may hold whole entities: anonymous types, F# AnonymousObject and System tuples.
    /// Their entity members are packed into struct columns named after the member (Item1..ItemN for tuples).
    let private transparentRowTypes = System.Collections.Concurrent.ConcurrentDictionary<Type, bool>()

    let isTransparentRowType (t: Type) =
        transparentRowTypes.GetOrAdd(t, fun t -> isAnonymousType t || isFSharpAnonymousObject t || isSystemTuple t || t.Name.StartsWith("GroupTransparentIdentifier`", StringComparison.Ordinal))

    /// The members of a row: Item1..ItemN for a System tuple (fields of a ValueTuple), otherwise the model
    /// properties.
    let private rowMembers (t: Type) : string array =
        if isSystemTuple t then
            Array.init (t.GetGenericArguments().Length) (fun i -> $"Item{i + 1}")
        else
            ClrTypeHelper.GetModelProperties t |> Array.map (fun p -> p.Name)

    let private isRowElementType (t: Type) = isEntityType t || isTransparentRowType t

    let rec private isRootedInScope (ctx: TranslationContext) (e: Expression) =
        match ExpressionPatterns.unwrap e with
        | :? ParameterExpression as p -> isSyntheticScopeParam ctx.ContainsParam p
        | MemberAccess(target, _) -> isRootedInScope ctx target
        | _ -> false

    /// Whether an object of the type has a member that is never null (an `int`, a `DateTime`): one whose columns are all
    /// null is no object of it.
    let hasTellingMember (t: Type) =
        ClrTypeHelper.GetModelProperties t |> Array.exists (fun p -> p.PropertyType.IsValueType && isNull (Nullable.GetUnderlyingType p.PropertyType))

    /// An entity none of whose members tells that it is there: every one may be null (strings, `int?`s, other entities).
    /// A side of a join that may leave one out gets a presence marker (ColumnResolver.presenceName).
    let isUntold (t: Type) = isEntityType t && not (hasTellingMember t)

    /// The presence marker of a join scope, if its side has one.
    let private scopePresence (rowShape: RowShape) (scope: RowScope) =
        rowShape.Members scope |> List.tryFind (fst >> ColumnResolver.isPresenceColumn) |> Option.map snd

    /// The (member, physical column) pairs of a join scope, in the entity's property order (its presence marker left out).
    let private scopeFields (rowShape: RowShape) (scope: RowScope) (entityType: Type) =
        let entries = rowShape.Members scope |> List.filter (fst >> ColumnResolver.isPresenceColumn >> not)

        if entries.IsEmpty then
            None
        else
            let props = ClrTypeHelper.GetModelProperties entityType
            let rank (m: string) =
                props
                |> Array.tryFindIndex (fun p -> p.Name = m || ClrTypeHelper.GetSerializedName p = m)
                |> Option.defaultValue Int32.MaxValue
            Some(entries |> List.sortBy (fun (m, _) -> rank m, m))

    /// The rows of a plan whose columns are an entity's members (an IntersectBy's keys, say) as one struct of them, as the
    /// entity is packed beside them. None when the type is no entity or a member has no column.
    let tryPackRow (plan: LogicalPlan) (entityType: Type) : ScalarExpr option =
        let schema = SchemaInference.inferPlanSchema plan
        let available = set schema.ColumnNames
        let props = ClrTypeHelper.GetModelProperties entityType
        if isEntityType entityType && props.Length > 0 && props |> Array.forall (fun p -> available.Contains p.Name) then
            let packed = packColumns (lazy schema) entityType (lazy Set.empty) [ for p in props -> p.Name, p.Name ]
            match schema.ColumnNames |> List.tryFind ColumnResolver.isPresenceColumn with
            // Rows that carry their presence: missing where their marker is null.
            | Some marker ->
                Some(ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, ScalarExpr.Column marker), ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Null), packed))
            | None -> Some packed
        else
            None

    /// Packs an expression that denotes one whole entity: a join scope or a single-table row parameter.
    let private tryPackEntity
        (ctx: TranslationContext)
        (cols: Lazy<LogicalSchema>)
        (nullExtended: Lazy<Set<string>>)
        (e: Expression)
        : ScalarExpr option =
        // The element of a joined sequence may be an anonymous type itself; a transparent identifier has no members of its own.
        let isWhole (fields: (string * string) list) =
            isEntityType e.Type
            || (let members = fields |> List.map fst |> Set.ofList
                rowMembers e.Type |> Array.forall members.Contains)

        if not (isEntityType e.Type || isAnonymousType e.Type || isSystemTuple e.Type) then
            None
        else
            match ctx, e with
            | TranslationContext.ScopedEntity(rowParam :: _, rowShape, _), _ when isRootedInScope ctx e ->
                // The entity's path in the row identifies it exactly; its name does where the row has no paths.
                let fieldsOf (scope: RowScope) = scopeFields rowShape scope e.Type |> Option.map (fun fields -> scope, fields)
                tryMemberPath rowParam e
                |> Option.filter (fun path -> not path.IsEmpty)
                |> Option.bind (RowScope.Path >> fieldsOf)
                |> Option.orElseWith (fun () ->
                    if rowShape.HasPathScopes then None else
                    ColumnResolver.tryScopeNameIn rowShape e |> Option.bind (RowScope.Named >> fieldsOf))
                |> Option.filter (snd >> isWhole)
                |> Option.map (fun (scope, fields) ->
                    match scopePresence rowShape scope with
                    // Missing exactly where its marker is null, whatever its members hold.
                    | Some marker ->
                        ScalarExpr.Conditional(
                            ScalarExpr.Unary(UnaryOp.IsNull, ScalarExpr.Column marker),
                            ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Null),
                            packColumns cols e.Type (lazy Set.empty) fields)
                    | None -> packColumns cols e.Type nullExtended fields)
            | (TranslationContext.Entity p | TranslationContext.EntityWithCols(p, _)), (:? ParameterExpression as pe) when pe.Name = p ->
                let available = set cols.Value.ColumnNames
                let props = ClrTypeHelper.GetModelProperties e.Type

                if props.Length > 0 && props |> Array.forall (fun prop -> available.Contains prop.Name) then
                    Some(packColumns cols e.Type nullExtended [ for prop in props -> prop.Name, prop.Name ])
                else
                    None
            | _ -> None

    /// Whether a member value is an object of plain values built in place (`new { x.A, B = x.B + 1 }`).
    let isCompositeValue (expr: Expression) =
        match ExpressionPatterns.unwrap expr with
        // F# nests the members of a row after the seventh in another.
        | :? NewExpression as ne when isAnonymousType ne.Type || isFSharpAnonymousObject ne.Type ->
            ne.Arguments.Count > 0 && ne.Arguments |> Seq.forall (fun a -> ClrTypeHelper.IsScalarType a.Type)
        // Of captured values and constants only: evaluated before the translation.
        | :? ConstantExpression as c when not (isNull c.Value) && isAnonymousType c.Type ->
            let members = ClrTypeHelper.GetModelProperties c.Type
            members.Length > 0 && members |> Array.forall (fun p -> ClrTypeHelper.IsScalarType p.PropertyType)
        | _ -> false

    /// Whether a constructor takes the members of its type, each by its name: a record's.
    let private takesMembers (constructor': System.Reflection.ConstructorInfo) : bool =
        let members = ClrTypeHelper.GetModelProperties constructor'.DeclaringType
        let parameters = constructor'.GetParameters()
        parameters.Length = members.Length
        && ConstructorMembers.keepsArguments constructor' = Some true
        && Array.forall2 (fun (p: System.Reflection.ParameterInfo) (m: System.Reflection.PropertyInfo option) -> m |> Option.exists (fun m -> m.PropertyType = p.ParameterType)) parameters (membersOfParameters constructor')

    let private isNullConstant (e: Expression) = match ExpressionPatterns.unwrap e with :? ConstantExpression as c -> isNull c.Value | _ -> false

    let private (|ObjectListLiteral|_|) (e: Expression) = ListTranslator.tryObjectListLiteral e

    /// Whether an object a `let` names is there in every row, and of plain members: built in place by a constructor that keeps its arguments (`new Y(x.Id, "a")`), or one
    /// of objects that are (`k ?? new Y(0, "-")`, `k == null ? new Y(0, "-") : k`). The row holds it as its members' values,
    /// each `(value).Member`; an object that may be null is not one (its members' nulls would read as an object of nulls).
    let isObjectAlwaysThere (expr: Expression) : bool =
        let isObject (t: Type) =
            isEntityType t && ClrTypeHelper.GetModelProperties t |> Array.forall (fun p -> ClrTypeHelper.IsScalarType p.PropertyType)
        let same (a: Expression) (b: Expression) = ExpressionEqualityComparer.Instance.Equals(ExpressionPatterns.unwrap a, ExpressionPatterns.unwrap b)
        let rec there (e: Expression) =
            match ExpressionPatterns.unwrap e with
            | :? NewExpression as ne -> not (isNull ne.Constructor) && ne.Arguments.Count > 0
            // An item of a list of objects.
            | ColumnResolver.ObjectColumn _ -> true
            // One built of constants comes evaluated.
            | :? ConstantExpression as c -> not (isNull c.Value)
            | :? BinaryExpression as b when b.NodeType = ExpressionType.Coalesce -> there b.Right
            | :? ConditionalExpression as c ->
                match ExpressionPatterns.unwrap c.Test with
                // The side the test leaves the tested object on is that object, which is there.
                | :? BinaryExpression as t when t.NodeType = ExpressionType.Equal && isNullConstant t.Right ->
                    there c.IfTrue && (there c.IfFalse || same c.IfFalse t.Left)
                | :? BinaryExpression as t when t.NodeType = ExpressionType.NotEqual && isNullConstant t.Right ->
                    (there c.IfTrue || same c.IfTrue t.Left) && there c.IfFalse
                | _ -> there c.IfTrue && there c.IfFalse
            | _ -> false
        let unwrapped = ExpressionPatterns.unwrap expr
        not (isAnonymousType unwrapped.Type) && isObject unwrapped.Type && there unwrapped
        && (match unwrapped with
            | :? NewExpression as ne -> ConstructorMembers.keepsArguments ne.Constructor = Some true
            | _ -> true)

    /// Whether a value is one of two objects, as a condition decides (`k == null ? null : new Y(k.Id)`, `k ?? other`).
    let isChoice (expr: Expression) : bool =
        match ExpressionPatterns.unwrap expr with
        | :? ConditionalExpression as e when not e.Type.IsValueType -> isEntityType e.Type || isTransparentRowType e.Type
        | :? BinaryExpression as e when e.NodeType = ExpressionType.Coalesce -> isEntityType e.Type || isTransparentRowType e.Type
        | _ -> false

    /// Whether a member value is an anonymous object, a record, an object of its setters or a tuple built in place, of plain
    /// values, lists, such objects, and entities the row holds (`new { y }` of a join's side, `let m` of the row).
    let rec private isBuiltInPlace (expr: Expression) : bool =
        let readFromRow (a: Expression) =
            isEntityType a.Type && (match ExpressionPatterns.unwrap a with :? MemberExpression | :? ParameterExpression -> true | _ -> false)
        let ofValues (arguments: Expression seq) =
            arguments |> Seq.forall (fun a -> ClrTypeHelper.IsScalarType a.Type || not (isNull (ClrTypeHelper.TryGetEnumerableElementType a.Type)) || isBuiltInPlace a || isChoice a || readFromRow a)
        match ExpressionPatterns.unwrap expr with
        | :? NewExpression as ne -> ne.Arguments.Count > 0 && (isAnonymousType ne.Type && not (isNull ne.Members) || buildsTuple ne || isEntityType ne.Type && takesMembers ne.Constructor) && ofValues ne.Arguments
        | :? MemberInitExpression as init when init.NewExpression.Arguments.Count = 0 && isEntityType init.Type ->
            init.Bindings.Count = (ClrTypeHelper.GetModelProperties init.Type).Length
            && init.Bindings |> Seq.forall (fun b -> b :? MemberAssignment)
            && init.Bindings |> Seq.map (fun b -> (b :?> MemberAssignment).Expression) |> ofValues
        | :? MethodCallExpression as call -> buildsTuple call && ofValues call.Arguments
        | _ -> false

    /// Packs an entity built in place by a `let`: never null, even where all its members are.
    let private tryPackBuilt (ctx: TranslationContext) (e: Expression) : ScalarExpr option =
        match ctx with
        | TranslationContext.ScopedEntity(rowParam :: _, rowShape, _) when rowShape.HasComposites ->
            tryMemberPath rowParam e
            |> Option.filter rowShape.IsComposite
            |> Option.bind (fun path -> scopeFields rowShape (RowScope.Path path) e.Type)
            |> Option.map (fun fields ->
                ScalarExpr.Function(
                    ScalarFunction.AsStruct,
                    fields |> List.map (fun (name, column) -> ScalarExpr.Alias(ScalarExpr.Column column, name)),
                    LogicalType.Unknown
                ))
        | _ -> None

    /// Translates a member value to (expr, packed), where `packed` tells whether the value is, or contains,
    /// a whole entity packed into a struct; None when it cannot be translated.
    let rec private translate
        (ctx: TranslationContext)
        (cols: Lazy<LogicalSchema>)
        (nullExtended: Lazy<Set<string>>)
        (expr: Expression)
        : (ScalarExpr * bool) option =
        // Unwrapped only to recognize an entity; an ordinary value keeps its conversions.
        let e = ExpressionPatterns.unwrap expr

        // One held in a struct column first: an entity in flat columns is also found by its name alone.
        match tryHeldEntity ctx e |> Option.orElseWith (fun () -> tryPackBuilt ctx e) |> Option.orElseWith (fun () -> tryPackEntity ctx cols nullExtended e) with
        | Some packed -> Some(packed, true)
        | None ->
            match tryPackComposite ctx cols nullExtended e with
            | Some composite -> composite
            | None ->
                match e with
                // An object built in the projection itself (`new { x.A, Key = new { x.B, x.C } }`).
                | _ when isBuiltInPlace e ->
                    let fields =
                        tryExtractMemberBindings e
                        |> Option.defaultValue []
                        |> List.map (fun (name, value) -> translate ctx cols nullExtended value |> Option.map (fun (s, _) -> ScalarExpr.Alias(ofDeclaredType cols.Value value.Type s, name)))
                    if fields |> List.forall Option.isSome then
                        Some(ScalarExpr.Function(ScalarFunction.AsStruct, fields |> List.map Option.get, LogicalType.Unknown), true)
                    else
                        None
                // A list written out of objects (`new[] { new P(x.A), new P(x.B) }`, F#'s `[ { V = x.A }; .. ]`): a list of
                // their structs, a null item a null one. (An empty one is a constant, made in .NET.)
                | ObjectListLiteral(_, (_ :: _ as items)) ->
                    let item (i: Expression) =
                        if isNullConstant i then
                            Some(ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Null))
                        else
                            // An object, or one a row holds in a struct column (`x.Address`), read as that column.
                            let readFromRow = match ExpressionPatterns.unwrap i with :? MemberExpression | :? ParameterExpression -> true | _ -> false
                            translate ctx cols nullExtended i |> Option.filter (fun (_, isObject) -> isObject || readFromRow) |> Option.map fst
                    let translated = items |> List.map item
                    if translated |> List.forall Option.isSome then
                        Some(ScalarExpr.Function(ScalarFunction.ListOf, List.map Option.get translated, LogicalType.Unknown), true)
                    else
                        None
                | _ when isChoice e -> translateChoice ctx cols nullExtended e |> Option.orElseWith (fun () -> ExprTranslator.tryTranslateToScalar ctx expr) |> Option.map (fun s -> s, true)
                // An object the query was given (`k ?? new Y(0, "-")`, evaluated before).
                | :? ConstantExpression as c when not (isNull c.Value) && isEntityType c.Type ->
                    PipelineStageParser.spelledEntity c
                    |> Option.filter isBuiltInPlace
                    |> Option.bind tryExtractMemberBindings
                    |> Option.bind (fun members ->
                        let fields =
                            members
                            |> List.map (fun (name, value) ->
                                let value = value :?> MemberExpression
                                ExprTranslator.tryTranslateToScalar ctx (Expression.Constant((value.Member :?> System.Reflection.PropertyInfo).GetValue c.Value, value.Type))
                                |> Option.map (fun s -> ScalarExpr.Alias(s, name)))
                        if fields |> List.forall Option.isSome then Some(ScalarExpr.Function(ScalarFunction.AsStruct, fields |> List.map Option.get, LogicalType.Unknown), true) else None)
                // A tuple the query was given (`G = (0, "")`, evaluated before): a struct of its items.
                | :? ConstantExpression as c when not (isNull c.Value) && isSystemTuple c.Type && (c.Value :? System.Runtime.CompilerServices.ITuple) ->
                    let items = c.Value :?> System.Runtime.CompilerServices.ITuple
                    let types = c.Type.GetGenericArguments()
                    let fields =
                        [ for i in 0 .. items.Length - 1 ->
                              ExprTranslator.tryTranslateToScalar ctx (Expression.Constant(items.[i], types.[i]))
                              |> Option.map (fun s -> ScalarExpr.Alias(s, $"Item{i + 1}")) ]
                    if fields |> List.forall Option.isSome then Some(ScalarExpr.Function(ScalarFunction.AsStruct, fields |> List.map Option.get, LogicalType.Unknown), true) else None
                | _ -> ExprTranslator.tryTranslateToScalar ctx expr |> Option.map (fun s -> s, false)

    /// One of two objects, each a struct or null.
    and private translateChoice (ctx: TranslationContext) (cols: Lazy<LogicalSchema>) (nullExtended: Lazy<Set<string>>) (e: Expression) : ScalarExpr option =
        let objectOf (e: Expression) =
            if isNullConstant e then Some(ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Null))
            // An object, or an entity a row holds in a struct column (`r.A` of rows of a record of entities), read as that column.
            else
                let readFromRow = match ExpressionPatterns.unwrap e with :? MemberExpression | :? ParameterExpression -> isEntityType e.Type | _ -> false
                translate ctx cols nullExtended e |> Option.filter (fun (_, isObject) -> isObject || readFromRow) |> Option.map fst
        match e with
        | :? ConditionalExpression as c ->
            ExprTranslator.tryTranslateToScalar ctx c.Test
            |> Option.bind (fun test ->
                let where (guard: ScalarExpr) (branch: Expression) = OperatorAndUdfTranslator.withUdfGuard ctx guard (fun () -> objectOf branch)
                Option.map2 (fun a b -> ScalarExpr.Conditional(test, a, b)) (where test c.IfTrue) (where (ScalarExpr.Unary(UnaryOp.Not, test)) c.IfFalse))
        | :? BinaryExpression as b ->
            Option.map2 (fun a other -> ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, a), other, a)) (objectOf b.Left) (objectOf b.Right)
        | _ -> None

    /// A transparent identifier nested in the row (`t` in `new { t, z }` after `new { x, y }`): a struct of its
    /// members when at least one of them is a scope entity. Some None when such a member cannot be translated;
    /// None when it holds no entity and is translated as an ordinary value.
    and private tryPackComposite
        (ctx: TranslationContext)
        (cols: Lazy<LogicalSchema>)
        (nullExtended: Lazy<Set<string>>)
        (e: Expression)
        : (ScalarExpr * bool) option option =
        let isScoped =
            match ctx with
            | TranslationContext.ScopedEntity(_, rowShape, _) -> not rowShape.IsEmpty
            | _ -> false

        if not (isScoped && isTransparentRowType e.Type && isRootedInScope ctx e) then
            None
        else
            let parts =
                rowMembers e.Type
                |> Array.map (fun name -> name, translate ctx cols nullExtended (memberNamed e name))

            if not (parts |> Array.exists (fun (_, r) -> match r with Some(_, true) -> true | _ -> false)) then
                None
            elif parts |> Array.forall (snd >> Option.isSome) then
                let fields = parts |> Array.map (fun (n, r) -> ScalarExpr.Alias(fst r.Value, n)) |> Array.toList
                Some(Some(ScalarExpr.Function(ScalarFunction.AsStruct, fields, LogicalType.Unknown), true))
            else
                Some None

    /// Whether a member value is a whole entity or a transparent row, rather than a column value.
    let holdsEntities (expr: Expression) =
        let t = (ExpressionPatterns.unwrap expr).Type
        isEntityType t || isTransparentRowType t

    let hasRowPathScopes (rowShape: RowShape) = rowShape.HasPathScopes

    /// How the parameter of a projection over the current row stands for its columns: the previous
    /// transparent row when the row has path scopes, otherwise one entity over all the row's columns.
    let rowSideOf (rowShape: RowShape) (rowCols: string list) : RowSide =
        if hasRowPathScopes rowShape then RowSide.Row else RowSide.Entity [ for c in rowCols -> c, c ]

    /// The shape of the row a transparent projection or join result selector builds from `bindings`:
    /// a member bound to one entity holds that entity, a member bound to the previous row (or a part of it)
    /// holds that subtree, and the previous row's path scopes are replaced. Members of other types are
    /// columns. None when a member bound to an entity or a row is not one of `sides`' entities or subtrees.
    let tryReshapeRow
        (rowShape: RowShape)
        (sides: (string * RowSide) list)
        (bindings: (string * Expression) list)
        : RowShape option =
        let previous = rowShape.PathEntries
        let named = rowShape.WithoutPathScopes

        // The entries of an entity or a subtree of the previous row placed at `at` (a member's path in the new row).
        let entriesAt (at: string list) (expr: Expression) =
            sides
            |> List.tryPick (fun (param, side) -> tryMemberPath param expr |> Option.map (fun path -> side, path))
            |> Option.bind (fun (side, path) ->
                match side, path with
                | RowSide.Entity cols, [] -> Some [ for m, phys in cols -> (RowScope.Path at, m), phys ]
                | RowSide.Row, _ ->
                    let moved =
                        previous
                        |> List.choose (fun ((p, m), phys) ->
                            if p.Length >= path.Length && List.take path.Length p = path then
                                Some((RowScope.Path(at @ List.skip path.Length p), m), phys)
                            else
                                None)
                    if moved.IsEmpty then None else Some moved
                | _ -> None)
        let entriesFor (memberName: string) (expr: Expression) = entriesAt [ memberName ] expr

        // An entity built in place stays one at its new path.
        let composites =
            [ for memberName, expr in bindings do
                if holdsEntities expr then
                    match sides |> List.tryPick (fun (param, side) -> tryMemberPath param expr |> Option.map (fun path -> side, path)) with
                    | Some(RowSide.Row, path) ->
                        for p in rowShape.CompositePaths do
                            if p.Length >= path.Length && List.take path.Length p = path then
                                memberName :: List.skip path.Length p
                    | _ -> () ]

        // A value of the previous row passed on is where it was (`new { t.x, t.twice }`).
        let valueOf (expr: Expression) =
            match ExpressionPatterns.unwrap expr with
            // A converted one is another value.
            | MemberAccess(target, m) as value when not (isNull target) && value.Type = expr.Type ->
                sides
                |> List.tryPick (fun (param, side) -> tryMemberPath param target |> Option.map (fun path -> side, path))
                |> Option.bind (fun (side, path) ->
                    match side with
                    | RowSide.Entity cols when path.IsEmpty -> cols |> List.tryPick (fun (member', phys) -> if member' = m.Name then Some phys else None)
                    | RowSide.Row -> rowShape.TryResolve(RowScope.Path path, m.Name)
                    | _ -> None)
            // The element of a sequence of single values, its side's one column (`new { t, count }`).
            | :? ParameterExpression as p when p.Type = expr.Type ->
                sides
                |> List.tryPick (fun (param, side) ->
                    match side with
                    | RowSide.Entity [ (_, phys) ] when param = p.Name -> Some phys
                    | _ -> None)
            | _ -> None

        // An object built in place of entities and values the previous row passes on (`new { y }`, `(x, y)` of a join's
        // sides): each at its path under the member, so the object stays one at materialization.
        let rec builtAt (at: string list) (expr: Expression) =
            match ExpressionPatterns.unwrap expr with
            | :? NewExpression | :? MethodCallExpression as built when isTransparentRowType built.Type ->
                tryExtractMemberBindings built
                |> Option.bind (fun members ->
                    let placed =
                        members
                        |> List.map (fun (name, value) ->
                            if holdsEntities value then entriesAt (at @ [ name ]) value |> Option.orElseWith (fun () -> builtAt (at @ [ name ]) value)
                            else valueOf value |> Option.map (fun phys -> [ (RowScope.Path at, name), phys ]))
                    if not members.IsEmpty && placed |> List.forall Option.isSome then Some(List.collect Option.get placed) else None)
            | _ -> None
        let builtOf (memberName: string) (expr: Expression) = builtAt [ memberName ] expr

        let rec collect acc remaining =
            match remaining with
            | [] -> Some acc
            | (memberName, expr) :: rest when holdsEntities expr ->
                match entriesFor memberName expr |> Option.orElseWith (fun () -> builtOf memberName expr) with
                | Some entries -> collect (entries @ acc) rest
                | None -> None
            | (memberName, expr) :: rest ->
                match valueOf expr with
                | Some phys -> collect (((RowScope.Path [], memberName), phys) :: acc) rest
                | None -> collect acc rest

        collect [] bindings
        |> Option.map (List.fold (fun (m: RowShape) ((scope, memberName), column) -> m.Add(scope, memberName, column)) named)
        |> Option.map (fun shape -> composites |> List.fold (fun (m: RowShape) path -> m.AddComposite(path, m.Members(RowScope.Path path))) shape)

    /// The shape of the rows a group's element selector gives (`group new { x.a, x.b } by ..`, `group x.a by ..`), over the
    /// columns of the rows it reads. `computed` are the members computed into columns of their own.
    let elementShape (rowShape: RowShape) (rowCols: string list) (computed: (string * string) list) (selector: LambdaExpression) : RowShape option =
        let sides = [ selector.Parameters.[0].Name, rowSideOf rowShape rowCols ]
        let withComputed (shape: RowShape) =
            computed |> List.fold (fun (acc: RowShape) (name, column) -> acc.Add(RowScope.Path [], name, column)) shape
        match tryExtractMemberBindings selector.Body with
        | Some bindings ->
            bindings
            |> List.filter (fun (name, _) -> not (computed |> List.exists (fun (c, _) -> c = name)))
            |> tryReshapeRow rowShape sides
            |> Option.map withComputed
        | None when not computed.IsEmpty -> Some(withComputed rowShape.WithoutPathScopes)
        | None when holdsEntities selector.Body ->
            // The element is an entity of the row: what is under its path, from there.
            let element = "<>element"
            tryReshapeRow rowShape sides [ element, selector.Body ]
            |> Option.map (fun shape ->
                shape.PathEntries
                |> List.fold
                    (fun (acc: RowShape) ((path, m), column) ->
                        match path with
                        | first :: rest when first = element -> acc.Add(RowScope.Path rest, m, column)
                        | _ -> acc)
                    shape.WithoutPathScopes)
        | None -> None

    /// Translates a projected member, packing whole entities (a join scope, a transparent identifier holding
    /// scopes, or the row parameter itself) into struct columns.
    let tryTranslateMember (ctx: TranslationContext) (plan: LogicalPlan) (expr: Expression) : ScalarExpr option =
        let cols = lazy (SchemaInference.inferPlanSchema plan)
        let nullExtended = lazy (nullExtendedColumns plan)
        translate ctx cols nullExtended expr |> Option.map fst

    /// Reshapes the rows of `plan`, whose transparent join scopes are `rowShape`, so they materialize as
    /// `rowType`: each member of the element that is (or holds) a scope entity becomes a struct column.
    let packRow (rowShape: RowShape) (plan: LogicalPlan) (rowType: Type) : RowPacking =
        if rowShape.IsEmpty || not (isRowElementType rowType) then
            RowPacking.NotNeeded
        else
            let row = Expression.Parameter(rowType, "<>row")
            let schema = lazy (SchemaInference.inferPlanSchema plan)
            let cols = schema.Value.ColumnNames
            let ctx = TranslationContext.ScopedEntity([ row.Name ], rowShape, cols)
            let nullExtended = lazy (nullExtendedColumns plan)

            let members =
                rowMembers rowType
                |> Array.map (fun name ->
                    let member' = memberNamed row name
                    // A list of objects is no scalar the translator resolves: it is the column the row holds it in.
                    let listed () =
                        let item = ClrTypeHelper.TryGetEnumerableElementType member'.Type
                        if isCollectionType member'.Type && not (isNull item) && not (ClrTypeHelper.IsScalarType item) then rowShape.TryResolve(RowScope.Path [], name) |> Option.map (fun column -> ScalarExpr.Column column, false)
                        else None
                    name, translate ctx schema nullExtended member' |> Option.orElseWith listed)

            // Scope resolution falls back to the member's own name, which need not be a column of the plan.
            let available = set cols
            let isResolved (r: (ScalarExpr * bool) option) =
                match r with
                | Some(expr, _) -> Set.isSubset (ScalarExprOps.collectColumns expr) available
                | None -> false

            if not (members |> Array.exists (fun (_, r) -> match r with Some(_, true) -> true | _ -> false)) then
                RowPacking.NotNeeded
            elif members |> Array.forall (snd >> isResolved) then
                RowPacking.Packed(LogicalPlan.Project(plan, members |> Array.map (fun (n, r) -> n, fst r.Value) |> Array.toList))
            else
                RowPacking.Unresolvable [ for name, r in members do if not (isResolved r) then name ]
