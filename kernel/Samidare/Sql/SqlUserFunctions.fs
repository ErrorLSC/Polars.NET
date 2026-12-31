namespace Kaminari.Samidare.Sql

open System
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Data.Udf
open Kaminari.Sazanami.Marshalling

/// Functions of .NET code as functions of a catalog.
module internal SqlUserFunctions =

    /// The type the engine keeps values of a single value's type in: an enum's are its numbers.
    let private stored (t: Type) : LogicalType = ScalarExprOps.tryEnumUnderlyingType t |> Option.defaultValue t |> LogicalTypes.tryOfClrType |> Option.defaultValue LogicalType.Unknown

    /// The function that calls `target`, or why there is none.
    let ofDelegate (name: string) (target: Delegate) : Result<SqlFunction, string> =
        let called = UserFunctions.Called target
        let types = [ for p in called.GetParameters() -> p.ParameterType ]
        // (What a method that is not static is called on, the delegate, is the same for every row.)
        let given = if called.IsStatic then [] else [ UserArgument.Value(box target) ]
        let single = types @ [ called.ReturnType ] |> List.tryFind (fun t -> not (isNull (UserFunctions.ItemOf t)) || UserFunctions.IsRecord t)
        let mutable refusal = ""
        match UserFunctions.Find(called, ReadOnlySpan [| for _ in given -> true
                                                         for _ in types -> false |], &refusal, target.Method), single with
        | _ when types.IsEmpty -> Error "it has no parameters (what is the same for every row is a value given beside the text: @name)"
        | null, _ -> Error refusal
        | _, Some t -> Error $"a function of SQL takes and gives one value each, not a {ClrTypeHelper.NameOf t}"
        | _ ->
            // (One for all its calls: two alike in a query are equal.)
            let call =
                { Method = called
                  Arguments = Some(given @ List.init types.Length UserArgument.Input)
                  Body = null
                  Parameters = []
                  ResultType = called.ReturnType
                  IsGuarded = false }
            let result = stored called.ReturnType
            let names = ScalarExprOps.tryEnumMapping called.ReturnType
            // SQL's UUIDs are not laid out as .NET's Guids are.
            let takes = types |> List.map (fun t -> if ScalarExprOps.isGuid t then ScalarExprOps.guidOfUuid else id)
            Ok
                { Parameters = types |> List.map (fun t -> { Type = (if ScalarExprOps.isGuid t then LogicalTypes.Uuid else stored t); Names = ScalarExprOps.tryEnumMapping t })
                  Result = (if names.IsSome then LogicalTypes.String elif ScalarExprOps.isGuid called.ReturnType then LogicalTypes.Uuid else result)
                  Call =
                    fun arguments ->
                        let value = ScalarExpr.Udf(name, List.map2 (fun take argument -> take argument) takes arguments, result, UdfInvoker.Call call)
                        match names with
                        | Some mapping -> ScalarExpr.EnumConvert(EnumConversion.FromValue, value, mapping)
                        | None when ScalarExprOps.isGuid called.ReturnType -> ScalarExprOps.uuidOfGuid value
                        | None -> value }
