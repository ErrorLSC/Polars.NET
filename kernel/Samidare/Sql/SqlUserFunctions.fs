namespace Kaminari.Samidare.Sql

open System
open Apache.Arrow.Types
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Data.Udf

/// Functions of .NET code as functions of a catalog.
module internal SqlUserFunctions =

    /// The type SQL has for values a method takes or gives, by the one they are stored as: bytes are those of a Guid alone.
    let rec private typeOf (stored: IArrowType) : LogicalType =
        match stored with
        | :? BinaryViewType -> LogicalTypes.Uuid
        | :? ListType as list -> LogicalType.ListOf(typeOf list.ValueDataType)
        | :? StructType as record -> SqlTypes.structOf [ for f in record.Fields -> f.Name, typeOf f.DataType ]
        | _ -> LogicalType.Arrow stored

    /// Values stored as `stored` with SQL's UUIDs as .NET's Guids, which are laid out in another way, or with such Guids as UUIDs; as they are where there are none.
    let rec private turned (toGuids: bool) (stored: IArrowType) (e: ScalarExpr) : ScalarExpr =
        let typed (t: IArrowType) = if toGuids then LogicalType.Arrow t else typeOf t
        match stored with
        | :? BinaryViewType -> if toGuids then ScalarExprOps.guidOfUuid e else ScalarExprOps.uuidOfGuid e
        | :? ListType as list ->
            match turned toGuids list.ValueDataType (ScalarExpr.Column "") with
            | ScalarExpr.Column "" -> e
            | each -> ScalarExpr.Function(ScalarFunction.ListEval, [ e; each ], typed stored)
        | :? StructType as record when record.Fields |> Seq.exists (fun f -> f.DataType :? BinaryViewType) ->
            let fields =
                [ for f in record.Fields do
                      let read = ScalarExpr.Function(ScalarFunction.StructFieldByName, [ e; ScalarExpr.Literal(LiteralValue.String f.Name) ], (if toGuids then typeOf f.DataType else LogicalType.Arrow f.DataType))
                      ScalarExpr.Alias(turned toGuids f.DataType read, f.Name) ]
            ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, e), ScalarExpr.Literal(LiteralValue.Null(typed stored)), ScalarExpr.Function(ScalarFunction.AsStruct, fields, typed stored))
        | _ -> e

    /// The members of the enum a type is, or of which it is several. (One within an object is stored as its member's name.)
    let private namesOf (t: Type) : EnumMapping option =
        match UserFunctions.ItemOf t with
        | null -> ScalarExprOps.tryEnumMapping t
        | item -> ScalarExprOps.tryEnumMapping item

    /// The function that calls `target`, or why there is none.
    let ofDelegate (name: string) (target: Delegate) : Result<SqlFunction, string> =
        let called = UserFunctions.Called target
        let scans = UserFunctions.IsScan called
        let types = [ for p in called.GetParameters() -> if p.ParameterType.IsByRef then p.ParameterType.GetElementType() else p.ParameterType ]
        // (What a method that is not static is called on, the delegate, is the same for every row.)
        let given = if called.IsStatic then [] else [ UserArgument.Value(box target) ]
        let mutable refusal = ""
        match UserFunctions.Find(called, ReadOnlySpan [| for _ in given -> true
                                                         for _ in types -> false |], &refusal, target.Method, scans) with
        | _ when types.IsEmpty -> Error "it has no parameters (what is the same for every row is a value given beside the text: @name)"
        | null -> Error refusal
        | found ->
            // (One for all its calls: two alike in a query are equal.)
            let call =
                { Method = called
                  Arguments = Some(given @ List.init types.Length UserArgument.Input)
                  Body = null
                  Parameters = []
                  ResultType = called.ReturnType
                  IsGuarded = false }
            let takes = [ for p in Seq.skip given.Length found.Parameters -> p.Stored ]
            let gives = found.Result.Stored
            let names = namesOf called.ReturnType
            let named (mapping: EnumMapping) (e: ScalarExpr) = ScalarExpr.EnumConvert(EnumConversion.FromValue, e, mapping)
            let result =
                match names, gives with
                | Some _, (:? ListType) -> LogicalType.ListOf LogicalTypes.String
                | Some _, _ -> LogicalTypes.String
                | None, _ -> typeOf gives
            Ok
                { Scans = scans
                  Parameters = List.map2 (fun stored t -> { Type = Some(typeOf stored); Names = namesOf t }) takes types
                  Call =
                    fun arguments ->
                        let value = ScalarExpr.Udf(name, List.map2 (fun stored (argument, _) -> turned true stored argument) takes arguments, LogicalType.Arrow gives, (if scans then UdfInvoker.Scan call else UdfInvoker.Call call))
                        let given =
                            match names, gives with
                            | Some mapping, (:? ListType) -> ScalarExpr.Function(ScalarFunction.ListEval, [ value; named mapping (ScalarExpr.Column "") ], result)
                            | Some mapping, _ -> named mapping value
                            | None, _ -> turned false gives value
                        Ok(given, result) }
