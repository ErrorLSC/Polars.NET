namespace Kaminari.Samidare

open System
open System.Reflection
open System.Linq.Expressions
open Kaminari.Sazanami.Marshalling

[<AutoOpen>]
module internal ScopeNavigation =

    /// Checks if a Type is a compiler-generated or runtime tuple/anonymous/transparent wrapper
    let internal isTupleOrAnonType (t: Type) : bool =
        ClrTypeHelper.IsTupleOrAnonymousType t

    /// Whether `construction` makes one value (`new DateTime(...)`, `new string(...)`, `new Int128(...)`), not a row whose members are its
    /// arguments. F#'s `Nullable(x)` is its argument.
    let internal isValueConstruction (construction: NewExpression) : bool =
        isNull (Nullable.GetUnderlyingType construction.Type) && (ClrTypeHelper.IsScalarType construction.Type || ClrTypeHelper.IsSupportedSimpleType construction.Type)

    /// Checks if a Type is a closed IGrouping<TKey, TElement>.
    let internal isGroupingType (t: Type) : bool =
        not (isNull t) && t.IsGenericType && t.GetGenericTypeDefinition() = typedefof<System.Linq.IGrouping<_, _>>

    /// Checks if a member access is for Nullable<T>.Value or the value of an F# option (a value option's pattern reads Item)
    let internal isNullableValue (m: MemberInfo) : bool =
        not (isNull m)
        && not (isNull m.DeclaringType)
        && (m.Name = "Value" || m.Name = "Item")
        && (let struct (_, kind) = ClrTypeHelper.GetOptionalInfo m.DeclaringType
            if m.Name = "Value" then kind <> OptionalKind.None else kind = OptionalKind.FSharpValueOption)

    /// What a member of an F# option or value option tells of its case: Some true for IsSome, Some false for IsNone.
    let internal optionCaseTest (m: MemberInfo) : bool option =
        if isNull m || isNull m.DeclaringType then
            None
        else
            match ClrTypeHelper.GetOptionalInfo m.DeclaringType, m.Name with
            | struct (_, (OptionalKind.FSharpOption | OptionalKind.FSharpValueOption)), ("IsSome" | "IsValueSome") -> Some true
            | struct (_, (OptionalKind.FSharpOption | OptionalKind.FSharpValueOption)), ("IsNone" | "IsValueNone") -> Some false
            | _ -> None

    /// Checks if a member access is for Nullable<T>.HasValue
    let internal isNullableHasValue (m: MemberInfo) : bool =
        not (isNull m)
        && m.Name = "HasValue"
        && not (isNull m.DeclaringType)
        && Nullable.GetUnderlyingType m.DeclaringType <> null

    /// Checks if a member belongs to F#'s internal AnonymousObject wrapper
    let internal isFSharpAnonymousMember (m: MemberInfo) : bool =
        not (isNull m)
        && not (isNull m.DeclaringType)
        && not (isNull m.DeclaringType.FullName)
        && m.DeclaringType.FullName.Contains "AnonymousObject"
        && m.Name = "Item"

    /// Unified check for whether a member access is a transparent navigation/scope wrapper
    /// (such as Nullable<T>.Value, Roslyn TransparentIdentifier, Zip/Join tuple item,
    /// or F#/C# anonymous scope holder) rather than a physical scalar column.
    let internal isNavigationMember (m: MemberInfo) : bool =
        if isNull m || isNull m.DeclaringType then
            false
        elif isNullableValue m then
            true
        else
            let memberName = m.Name
            // A list (an array, a List<T>, an F# list of numbers, texts, dates.. or of objects, structs) is one column, not a
            // scope to navigate: only objects, groups and other sequences are.
            let isListOfValues (t: Type) =
                let element =
                    if t.IsArray then t.GetElementType()
                    elif t.IsGenericType && (t.GetGenericTypeDefinition() = typedefof<System.Collections.Generic.List<_>> || t.GetGenericTypeDefinition() = typedefof<list<_>>) then
                        t.GetGenericArguments().[0]
                    else null
                not (isNull element)
                && (element = typeof<string> || ClrTypeHelper.IsScalarType element
                    || element <> typeof<obj> && isNull (ClrTypeHelper.TryGetEnumerableElementType element))
            let isNonScalarMember =
                match m with
                | :? PropertyInfo as p -> not (ClrTypeHelper.IsScalarType p.PropertyType) && not (isListOfValues p.PropertyType)
                | :? FieldInfo as f -> not (ClrTypeHelper.IsScalarType f.FieldType) && not (isListOfValues f.FieldType)
                | _ -> false

            memberName.Contains "TransparentIdentifier"
            || memberName.StartsWith "<>h__"
            || (isTupleOrAnonType m.DeclaringType
                || memberName = "First"
                || memberName = "Second"
                || memberName = "Third"
                || memberName = "Rest")
               && isNonScalarMember

    /// Checks if a ParameterExpression belongs to the active query context or a synthetic tuple/transparent scope
    let internal isSyntheticScopeParam (ctxContainsParam: string -> bool) (p: ParameterExpression) : bool =
        not (isNull p)
        && (ctxContainsParam p.Name
            || not (isNull p.Name)
               && (p.Name.StartsWith "_arg"
                   || p.Name.StartsWith "tupled"
                   || p.Name.Contains "TransparentIdentifier"
                   || p.Name.StartsWith "<>h__")
            || isTupleOrAnonType p.Type)

    /// Member path from the parameter `rootName`: Some ["t"; "x"] for root.t.x, Some [] for root itself.
    let rec internal tryMemberPath (rootName: string) (expr: Expression) : string list option =
        match unwrap expr with
        | :? ParameterExpression as p when p.Name = rootName -> Some []
        // The value of an entity that may be missing (`pair.Item1.Value.Id`) is the entity.
        | MemberAccess(target, m) when not (isNull target) && isNullableValue m -> tryMemberPath rootName target
        | MemberAccess(target, m) when not (isNull target) -> tryMemberPath rootName target |> Option.map (fun path -> path @ [ m.Name ])
        | _ -> None

    let (|StructFieldAccess|_|) (expr: Expression) : (Expression * string) option =
        match expr with
        | MemberAccess(target, m) when
            not (isNull target)
            && target.NodeType = ExpressionType.MemberAccess
            && ClrTypeHelper.IsStructType target.Type
            ->
            match target with
            | :? MemberExpression as parentMe when isNavigationMember parentMe.Member ->
                None
            | _ -> Some(target, m.Name)
        | _ -> None

    [<TailCall>]
    let rec internal isTransparentChain (expr: Expression) : bool =
        match expr with
        | null -> false
        | :? ParameterExpression -> true
        | MemberAccess(target, m) when isNavigationMember m ->
            isTransparentChain target
        | _ -> false

    /// Active pattern to strip convert/quote wrappers and resolve root column names,
    /// seamlessly unwrapping F# AnonymousObject tuple chains
    let rec (|ExtractColumnName|_|) (expr: Expression) : string option =
        match expr with
        | null -> None
        | Unary(ExpressionType.Convert, inner)
        | Unary(ExpressionType.ConvertChecked, inner)
        | Unary(ExpressionType.Quote, inner) -> (|ExtractColumnName|_|) inner
        // Direct member: e.Name
        | MemberAccess(p, m) when not (isNull p) && p.NodeType = ExpressionType.Parameter -> Some m.Name
        // Arbitrary F# AnonymousObject / Tuple nesting: tuple.Item1.Name, tuple.Item8.Item1.Name, etc.
        | MemberAccess(target, m) when not (isNull target) && isTransparentChain target -> Some m.Name
        | _ -> None
