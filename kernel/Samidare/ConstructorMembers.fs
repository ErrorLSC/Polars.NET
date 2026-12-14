namespace Kaminari.Samidare

open System
open System.Collections.Concurrent
open System.Linq.Expressions
open System.Reflection
open Kaminari.Sazanami.Marshalling

/// Whether a constructor of the user's types keeps what it is given (`record Dto(int Id, string Name)`). A row built by one is
/// read as the arguments, each under the member of its parameter's name: what a constructor that computes its members
/// (`Name = name.Trim()`) makes of them, the engine does not know.
module internal ConstructorMembers =

    /// Values a parameter is tried with: a plain one, one that a normalization changes, and the default.
    let private samples (t: Type) (position: int) : obj list =
        let core = ClrTypeHelper.UnwrapCoreType t
        let defaultValue = if t.IsValueType then Activator.CreateInstance t else null
        let values: obj list =
            if core.IsEnum then
                [ for value in Enum.GetValues core -> value ] |> List.truncate 2
            elif core = typeof<string> then
                [ $"Sample{position}"; $" a B{position} " ]
            elif core = typeof<bool> then
                [ true; false ]
            elif core = typeof<char> then
                [ 'a'; 'B' ]
            elif core = typeof<DateTime> then
                [ DateTime(2001, 2, 3 + position % 20, 4, 5, 6); DateTime(1901, 2, 3, 4, 5, 6, 7, DateTimeKind.Utc) ]
            elif ClrTypeHelper.IsNumeric core then
                let number (value: decimal) =
                    let whole = if core = typeof<double> || core = typeof<float32> || core = typeof<decimal> then value else Math.Truncate value
                    try Some(Convert.ChangeType(whole, core)) with _ -> None
                [ decimal (7 + position) + 0.123m; -3.456m - decimal position ] |> List.choose number
            else
                []
        // A value as a parameter of an option type takes it.
        let given (value: obj) = if core = t || not (isNull (Nullable.GetUnderlyingType t)) then Some value else None
        List.choose given values @ [ defaultValue ]

    let private cache = ConcurrentDictionary<ConstructorInfo, bool option>()

    /// Whether each member named as a parameter holds the argument: Some true where it does for every value tried, Some false
    /// where it does not for one, None where the constructor takes none of them.
    let keepsArguments (constructor': ConstructorInfo) : bool option =
        cache.GetOrAdd(constructor', fun constructor' ->
            let parameters = constructor'.GetParameters()
            let members = ClrTypeHelper.GetModelProperties constructor'.DeclaringType
            let memberOf (p: ParameterInfo) = members |> Array.tryFind (fun m -> String.Equals(m.Name, p.Name, StringComparison.OrdinalIgnoreCase))
            let tried = parameters |> Array.mapi (fun i p -> samples p.ParameterType i)
            let keeps (attempt: int) : bool option =
                let arguments = tried |> Array.map (fun values -> values.[min attempt (values.Length - 1)])
                try
                    let made = constructor'.Invoke arguments
                    Array.forall2 (fun p (argument: obj) ->
                        match memberOf p with
                        | Some m when m.PropertyType = p.ParameterType -> Object.Equals(m.GetValue made, argument)
                        | Some _ -> false
                        | None -> true) parameters arguments
                    |> Some
                with _ -> None
            match [ 0; 1; 2 ] |> List.choose keeps with
            | [] -> None
            | results -> Some(List.forall id results))

    let private isUsersType (t: Type) =
        not (ClrTypeHelper.IsScalarType t)
        && not (t.IsDefined(typeof<Runtime.CompilerServices.CompilerGeneratedAttribute>, false))
        && (let assembly = t.Assembly.GetName().Name
            not (assembly = "FSharp.Core" || assembly.StartsWith("System", StringComparison.Ordinal) || assembly = "mscorlib"))

    /// The construction of a user's object from computed members, if `body` is one.
    let tryAltering (body: Expression) : NewExpression option =
        match ExpressionPatterns.unwrap body with
        | :? NewExpression as made when made.Arguments.Count > 0 && isUsersType made.Type && keepsArguments made.Constructor = Some false -> Some made
        | _ -> None
