namespace Kaminari.Samidare

open System
open System.Collections.Concurrent
open System.Linq
open System.Linq.Expressions
open Microsoft.FSharp.Reflection
open Kaminari.Sazanami.Marshalling
open Kaminari.Samidare.ExpressionPatterns

/// Steps after a selection of objects whose constructor computes their members (ConstructorMembers): the engine would read what
/// the constructor was given. A selection that ends the query is right, as each object is made by its constructor.
/// Values of an F# union (other than an option or a list), and options of options, the engine holds nowhere: a selection
/// or a key of one is refused.
module internal ConstructedRows =

    /// What the engine holds no value of.
    type Unheld =
        /// An F# union other than an option, a value option or a list.
        | Union of union: Type
        /// An option of an option (or of a Nullable): one null stands for both `None` and `Some None`.
        | OptionOfOption of option: Type

    let private unheld = ConcurrentDictionary<Type, Unheld option>()

    let private isGeneric (definition: Type) (t: Type) = t.IsGenericType && t.GetGenericTypeDefinition() = definition

    let private isOption (t: Type) = isGeneric typedefof<option<_>> t || isGeneric typedefof<voption<_>> t

    /// What a value of `t` holds that the engine holds no value of: `t` itself, or one in its members, elements or options.
    let unheldIn (t: Type) : Unheld option =
        // The user's types, and the objects an F# query carries its tuples in between steps (AnonymousObject).
        let isUsers (t: Type) =
            let assembly = t.Assembly.GetName().Name
            t.Namespace = "Microsoft.FSharp.Linq.RuntimeHelpers"
            || not (assembly = "FSharp.Core" || assembly.StartsWith("System", StringComparison.Ordinal) || assembly = "mscorlib")
        let rec find (seen: Type list) (t: Type) : Unheld option =
            if isNull t || List.contains t seen then
                None
            elif isOption t && (isOption t.GenericTypeArguments[0] || not (isNull (Nullable.GetUnderlyingType t.GenericTypeArguments[0]))) then
                Some(OptionOfOption t)
            elif ClrTypeHelper.IsScalarType t then
                None
            else
                let seen = t :: seen
                let within (types: Type seq) = types |> Seq.tryPick (find seen)
                if isOption t || isGeneric typedefof<list<_>> t then
                    within t.GenericTypeArguments
                elif FSharpType.IsUnion(t, Reflection.BindingFlags.Public ||| Reflection.BindingFlags.NonPublic) then
                    Some(Union t)
                elif not (isNull (Nullable.GetUnderlyingType t)) then
                    None
                else
                    match ClrTypeHelper.TryGetEnumerableElementType t with
                    | null when FSharpType.IsTuple t -> within (FSharpType.GetTupleElements t)
                    | null when isUsers t -> within [ for p in ClrTypeHelper.GetModelProperties t -> p.PropertyType ]
                    | null -> None
                    | element -> find seen element
        unheld.GetOrAdd(t, find [])

    /// How the query names a type: `Result`, `Choice`, `Shape`, `string option option`.
    let rec private nameOf (t: Type) =
        if isOption t then
            let kind = if isGeneric typedefof<option<_>> t then "option" else "voption"
            $"{nameOf t.GenericTypeArguments[0]} {kind}"
        elif not (isNull (Nullable.GetUnderlyingType t)) then
            $"Nullable<{nameOf (Nullable.GetUnderlyingType t)}>"
        elif t = typeof<string> then "string"
        elif t = typeof<int> then "int"
        elif t = typeof<int64> then "int64"
        elif t = typeof<float> then "float"
        elif t = typeof<bool> then "bool"
        elif t = typeof<decimal> then "decimal"
        else
            let name = match t.Name.IndexOf '`' with -1 -> t.Name | tick -> t.Name.Substring(0, tick)
            if t.Assembly = typeof<option<int>>.Assembly && name.StartsWith("FSharp", StringComparison.Ordinal) then name.Substring 6 else name

    let private unheldRefusal (what: Unheld) (asKey: bool) =
        LinqStage.Refused(
            match what, asKey with
            | Union union, true ->
                $"A key holding an F# union ({nameOf union}) is not translated: the engine holds no union values. Group by the plain values the union is made of, or insert '.AsSeq()' before the step to run it in .NET."
            | Union union, false ->
                let made = nameOf union
                $"A selection of an F# union ({made}) is not translated: the engine holds no union values. Select a record or the plain values and make the {made} after the query, or insert '.AsSeq()' before the selection to make it in .NET."
            | OptionOfOption option, _ ->
                let place = if asKey then "A key holding" else "A selection of"
                $"{place} an option of an option ({nameOf option}) is not translated: the engine has one null for a value, which would read Some None as None. Where Option.map is given a function that gives an option (x.Address |> Option.map (fun a -> a.Street)), Option.bind gives the inner option. Else select the inner option and whether the outer one is Some (o.IsSome) apart, or insert '.AsSeq()' before the step to run it in .NET.")

    /// A C# array or List<T> a value of `t` compares by reference: itself, or a member of a C# anonymous object or a tuple,
    /// whose Equals compares members by their own. Not inside an entity (a row of the source is compared by its columns,
    /// as documented), nor F#'s records, unions and lists, which compare arrays element by element, as the engine does.
    /// Not a byte[], a binary value.
    let referenceListIn (t: Type) : Type option =
        let comparesMembers (t: Type) =
            (t.Name.Contains "AnonymousType" && t.IsDefined(typeof<System.Runtime.CompilerServices.CompilerGeneratedAttribute>, false))
            || (t.Namespace = "System" && t.IsGenericType && (t.Name.StartsWith("Tuple`", StringComparison.Ordinal) || t.Name.StartsWith("ValueTuple`", StringComparison.Ordinal)))
        let rec find (seen: Type list) (t: Type) : Type option =
            if isNull t || List.contains t seen then None
            elif t.IsArray && t <> typeof<byte[]> then Some t
            elif isGeneric typedefof<System.Collections.Generic.List<_>> t then Some t
            elif not (isNull (Nullable.GetUnderlyingType t)) then find seen (Nullable.GetUnderlyingType t)
            elif ClrTypeHelper.IsScalarType t || not (comparesMembers t) then None
            else
                let seen = t :: seen
                [ for p in ClrTypeHelper.GetModelProperties t -> p.PropertyType ] @ [ for f in t.GetFields() -> f.FieldType ]
                |> List.tryPick (find seen)
        find [] t

    let private referenceListRefusal (what: string) (list: Type) =
        let name = if list.IsArray then $"{list.GetElementType().Name}[]" else $"List<{list.GetGenericArguments().[0].Name}>"
        LinqStage.Refused
            $"{what} holding an array or a List ({name}) is not translated: .NET compares one by reference (every row's is another), the engine by its elements. Use the values themselves (a tuple of them, or string.Join of them), an F# list, or insert '.AsEnumerable()' (F#: '.AsSeq()') before the step to run it in .NET."

    /// The object made by the lambda of a key or a result, if its constructor computes its members.
    let private altering (l: LambdaExpression) = ConstructorMembers.tryAltering l.Body

    let private refusal (made: NewExpression) =
        LinqStage.Refused
            $"The constructor of {made.Type.Name} gives its members other values than its arguments, which the engine does not know. Do the steps before the selection of {made.Type.Name}, or select the plain values."

    /// The stages with the first one refused that reads the members of such objects (a key made of one, or what follows a
    /// selection of them), that keys by a value the engine does not hold (Unheld) or whose selection makes the query's elements of one.
    let refuseAltered (stages: LinqStage list) : LinqStage list =
        let keyLambda =
            function
            | LinqStage.GroupByKey key | LinqStage.GroupByWithResult(key, _) | LinqStage.GroupByWithElementAndResult(key, _, _)
            | LinqStage.GroupByRollup(key, _) | LinqStage.GroupByCube(key, _) | LinqStage.DistinctBy key
            | LinqStage.Join(_, _, key, _, _) | LinqStage.GroupJoin(_, _, key, _, _) | LinqStage.GroupPartitionSlice(key, _, _, _, _) -> Some key
            | _ -> None
        let resultLambda =
            function
            | LinqStage.Project l | LinqStage.Positional("Select", l) | LinqStage.GroupByWithResult(_, l) | LinqStage.GroupByWithElementAndResult(_, _, l)
            | LinqStage.Join(_, _, _, _, Some l) | LinqStage.GroupJoin(_, _, _, _, Some l) | LinqStage.CrossJoin(_, Some l) | LinqStage.Lateral(_, _, _, Some l)
            | LinqStage.Explode(_, Some l) | LinqStage.Unpivot(_, Some l) | LinqStage.Zip(_, Some l) | LinqStage.GroupPartitionSlice(_, _, Some l, _, _) -> Some l
            | _ -> None
        let keepsRows =
            function
            | LinqStage.Take _ | LinqStage.Skip _ | LinqStage.TakeLast _ | LinqStage.SkipLast _ | LinqStage.Reverse | LinqStage.Shuffle | LinqStage.Chunk _ | LinqStage.Cast _ -> true
            | _ -> false
        let elementOf (source: Expression) = ClrTypeHelper.TryGetEnumerableElementType source.Type |> Option.ofObj
        let rec walk (element: Type option) (stages: LinqStage list) =
            match stages with
            | [] -> []
            | stage :: rest ->
                let key, result = keyLambda stage, resultLambda stage
                // What compares elements or keys: a key, Distinct of the elements, a set operation of both sides'.
                let compared =
                    match stage, key with
                    | _, Some k -> Some("A key", k.ReturnType)
                    | LinqStage.Distinct, _ -> element |> Option.map (fun t -> "A Distinct of elements", t)
                    | (LinqStage.Union(other, None) | LinqStage.SetOp(_, other, None, _)), _ -> elementOf other |> Option.map (fun t -> "A set operation of elements", t)
                    | _ -> None
                let element = match result with Some l -> Some l.ReturnType | None -> element
                let returnedUnheld (l: LambdaExpression) = unheldIn l.ReturnType
                // What a selection makes that a later one leaves out (a let's value) is never read.
                let makesResult = rest |> List.forall (fun later -> (resultLambda later).IsNone)
                match compared |> Option.bind (fun (what, t) -> referenceListIn t |> Option.map (fun list -> what, list)) with
                | Some(what, list) -> referenceListRefusal what list :: stage :: rest
                | None ->
                match Option.bind returnedUnheld key, result |> Option.filter (fun _ -> makesResult) |> Option.bind returnedUnheld with
                | Some what, _ -> unheldRefusal what true :: stage :: rest
                | None, Some what -> unheldRefusal what false :: stage :: rest
                | None, None ->
                    match Option.bind altering key, Option.bind altering result with
                    | Some made, _ -> refusal made :: stage :: rest
                    | None, Some made when not (List.forall keepsRows rest) -> refusal made :: stage :: rest
                    | _ -> stage :: walk element rest
        walk None stages

    /// Whether the elements of a query are such objects.
    let rec areElementsOf (source: Expression) : bool =
        match source with
        | MethodCall(m, null, source :: arguments) when m.DeclaringType = typeof<Queryable> ->
            match m.Name, List.tryLast arguments with
            | ("Select" | "SelectMany" | "Join" | "GroupJoin" | "LeftJoin" | "RightJoin" | "Zip" | "GroupBy"), Some(CleanLambda l) -> (altering l).IsSome
            | ("Where" | "OrderBy" | "OrderByDescending" | "ThenBy" | "ThenByDescending" | "Take" | "Skip" | "TakeLast" | "SkipLast" | "TakeWhile" | "SkipWhile" | "Reverse" | "Distinct" | "DistinctBy"), _ -> areElementsOf source
            | _ -> false
        | _ -> false
