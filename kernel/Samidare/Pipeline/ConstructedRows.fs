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
/// Values of an F# union (other than an option or a list) the engine holds nowhere: a selection or a key of one is refused.
module internal ConstructedRows =

    let private unions = ConcurrentDictionary<Type, Type option>()

    /// The F# union other than an option, a value option or a list that a value of `t` holds: `t` itself, or one in its
    /// members, elements or options.
    let unionIn (t: Type) : Type option =
        let isGeneric (definition: Type) (t: Type) = t.IsGenericType && t.GetGenericTypeDefinition() = definition
        // The user's types, and the objects an F# query carries its tuples in between steps (AnonymousObject).
        let isUsers (t: Type) =
            let assembly = t.Assembly.GetName().Name
            t.Namespace = "Microsoft.FSharp.Linq.RuntimeHelpers"
            || not (assembly = "FSharp.Core" || assembly.StartsWith("System", StringComparison.Ordinal) || assembly = "mscorlib")
        let rec find (seen: Type list) (t: Type) : Type option =
            if isNull t || List.contains t seen || ClrTypeHelper.IsScalarType t then
                None
            else
                let seen = t :: seen
                let within (types: Type seq) = types |> Seq.tryPick (find seen)
                if isGeneric typedefof<option<_>> t || isGeneric typedefof<voption<_>> t || isGeneric typedefof<list<_>> t then
                    within t.GenericTypeArguments
                elif FSharpType.IsUnion(t, Reflection.BindingFlags.Public ||| Reflection.BindingFlags.NonPublic) then
                    Some t
                elif not (isNull (Nullable.GetUnderlyingType t)) then
                    None
                else
                    match ClrTypeHelper.TryGetEnumerableElementType t with
                    | null when FSharpType.IsTuple t -> within (FSharpType.GetTupleElements t)
                    | null when isUsers t -> within [ for p in ClrTypeHelper.GetModelProperties t -> p.PropertyType ]
                    | null -> None
                    | element -> find seen element
        unions.GetOrAdd(t, find [])

    /// How the query names a union type: `Result`, `Choice`, `Shape`.
    let private unionName (t: Type) =
        let name = match t.Name.IndexOf '`' with -1 -> t.Name | tick -> t.Name.Substring(0, tick)
        if t.Assembly = typeof<option<int>>.Assembly && name.StartsWith("FSharp", StringComparison.Ordinal) then name.Substring 6 else name

    let private unionRefusal (union: Type) (asKey: bool) =
        let made = unionName union
        LinqStage.Refused(
            if asKey then
                $"A key holding an F# union ({made}) is not translated: the engine holds no union values. Group by the plain values the union is made of, or insert '.AsSeq()' before the step to run it in .NET."
            else
                $"A selection of an F# union ({made}) is not translated: the engine holds no union values. Select a record or the plain values and make the {made} after the query, or insert '.AsSeq()' before the selection to make it in .NET.")

    /// The object made by the lambda of a key or a result, if its constructor computes its members.
    let private altering (l: LambdaExpression) = ConstructorMembers.tryAltering l.Body

    let private refusal (made: NewExpression) =
        LinqStage.Refused
            $"The constructor of {made.Type.Name} gives its members other values than its arguments, which the engine does not know. Do the steps before the selection of {made.Type.Name}, or select the plain values."

    /// The stages with the first one refused that reads the members of such objects (a key made of one, or what follows a
    /// selection of them), that keys by a union or whose selection makes the query's elements of one.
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
            | LinqStage.Explode(_, Some l) | LinqStage.Zip(_, Some l) | LinqStage.GroupPartitionSlice(_, _, Some l, _, _) -> Some l
            | _ -> None
        let keepsRows =
            function
            | LinqStage.Take _ | LinqStage.Skip _ | LinqStage.TakeLast _ | LinqStage.SkipLast _ | LinqStage.Reverse | LinqStage.Shuffle | LinqStage.Chunk _ | LinqStage.Cast _ -> true
            | _ -> false
        let rec walk (stages: LinqStage list) =
            match stages with
            | [] -> []
            | stage :: rest ->
                let key, result = keyLambda stage, resultLambda stage
                let returnedUnion (l: LambdaExpression) = unionIn l.ReturnType
                // A union a selection makes that a later one leaves out (a let's value) is never read.
                let makesResult = rest |> List.forall (fun later -> (resultLambda later).IsNone)
                match Option.bind returnedUnion key, result |> Option.filter (fun _ -> makesResult) |> Option.bind returnedUnion with
                | Some union, _ -> unionRefusal union true :: stage :: rest
                | None, Some union -> unionRefusal union false :: stage :: rest
                | None, None ->
                    match Option.bind altering key, Option.bind altering result with
                    | Some made, _ -> refusal made :: stage :: rest
                    | None, Some made when not (List.forall keepsRows rest) -> refusal made :: stage :: rest
                    | _ -> stage :: walk rest
        walk stages

    /// Whether the elements of a query are such objects.
    let rec areElementsOf (source: Expression) : bool =
        match source with
        | MethodCall(m, null, source :: arguments) when m.DeclaringType = typeof<Queryable> ->
            match m.Name, List.tryLast arguments with
            | ("Select" | "SelectMany" | "Join" | "GroupJoin" | "LeftJoin" | "RightJoin" | "Zip" | "GroupBy"), Some(CleanLambda l) -> (altering l).IsSome
            | ("Where" | "OrderBy" | "OrderByDescending" | "ThenBy" | "ThenByDescending" | "Take" | "Skip" | "TakeLast" | "SkipLast" | "TakeWhile" | "SkipWhile" | "Reverse" | "Distinct" | "DistinctBy"), _ -> areElementsOf source
            | _ -> false
        | _ -> false
