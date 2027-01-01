namespace Kaminari.Samidare

open System
open System.Linq.Expressions
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Data.Udf

/// Texts, decimals and Guids made by their constructors, null where .NET throws: for the managed engine. (Another one leaves them to .NET, as it
/// always did, but for a text reversed.)
[<RequireQualifiedAccess>]
module internal ValueConstruction =

    /// The text whose characters an array holds: `text.ToCharArray()`, `text.Reverse().ToArray()`, or a constant.
    let rec private textOf (chars: Expression) : Expression option =
        match chars with
        | :? ConstantExpression as c when (c.Value :? (char array)) -> Some(Expression.Constant(String(c.Value :?> char array)))
        | MethodCall(m, text, []) when m.Name = "ToCharArray" && m.DeclaringType = typeof<string> -> Some text
        | MethodCall(m, null, [ source ]) when m.Name = "ToArray" && m.DeclaringType = typeof<System.Linq.Enumerable> ->
            if isTextChars source then Some source else textOf source
        | _ -> None

    let private call (eval: ScalarExprEvaluator) (ctx: TranslationContext) (method': System.Reflection.MethodInfo) (arguments: Expression list) : ScalarExpr option =
        OperatorAndUdfTranslator.tryTranslateUdfInvocation eval ctx (Expression.Call(method', arguments))

    let internal translate (eval: ScalarExprEvaluator) (ctx: TranslationContext) (construction: NewExpression) : ScalarExpr option =
        let arguments = List.ofSeq construction.Arguments
        let types = [ for a in arguments -> a.Type ]
        let bytes = List.replicate 8 typeof<byte>
        let isReversal () =
            match arguments with
            | [ MethodCall(toArray, null, [ MethodCall(reverse, null, [ text ]) ]) ] ->
                construction.Type = typeof<string> && toArray.Name = "ToArray" && reverse.Name = "Reverse" && reverse.DeclaringType = typeof<System.Linq.Enumerable> && text.Type = typeof<string>
            | _ -> false
        if not (managedEngine () || isReversal ()) then
            None
        elif construction.Type = typeof<string> then
            match arguments with
            | [ :? NewArrayExpression as chars ] when chars.NodeType = ExpressionType.NewArrayInit && chars.Type = typeof<char array> ->
                let each = [ for c in chars.Expressions -> eval ctx c ]
                if each |> List.forall Option.isSome then
                    Some(ScalarExpr.Function(ScalarFunction.ConcatString, ScalarExpr.Literal(LiteralValue.String "") :: List.choose id each, LogicalTypes.String))
                else
                    None
            | [ chars ] when chars.Type = typeof<char array> -> textOf chars |> Option.bind (eval ctx)
            // new string(chars, start, count): a part of the text, null where it is not all within it.
            | [ chars; start; count ] when chars.Type = typeof<char array> ->
                textOf chars
                |> Option.filter (fun text -> text.Type = typeof<string>)
                |> Option.bind (fun text ->
                    let isNumber (n: Expression) = Expression.GreaterThanOrEqual(n, Expression.Constant 0)
                    let isWithin = Expression.LessThanOrEqual(start, Expression.Subtract(Expression.Property(text, "Length"), count))
                    let part = Expression.Call(text, typeof<string>.GetMethod("Substring", [| typeof<int>; typeof<int> |]), start, count)
                    eval ctx (Expression.Condition(Expression.AndAlso(Expression.AndAlso(isNumber start, isNumber count), isWithin), part, Expression.Constant(null, typeof<string>))))
            | _ -> None
        elif construction.Type = typeof<decimal> then
            match arguments with
            // (.NET's conversions to decimal are these constructors.)
            | [ number ] when number.Type.IsPrimitive -> eval ctx (Expression.Convert(number, typeof<decimal>))
            | [ _; _; _; _; _ ] -> call eval ctx NetValues.DecimalOfParts arguments
            | _ -> None
        elif construction.Type = typeof<Guid> then
            match arguments with
            | [ text ] when text.Type = typeof<string> -> eval ctx (Expression.Call(typeof<Guid>.GetMethod("Parse", [| typeof<string> |]), text))
            | [ bytes ] when bytes.Type = typeof<byte array> ->
                eval ctx bytes
                |> Option.map (fun b ->
                    let length = ScalarExpr.Function(ScalarFunction.LenBytes, [ b ], LogicalTypes.UInt32)
                    ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, length, ScalarExpr.Literal(LiteralValue.UInt32 16u)), b, ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Binary)))
            | _ when types = [ typeof<int>; typeof<int16>; typeof<int16> ] @ bytes -> call eval ctx NetValues.GuidOfParts arguments
            | a :: b :: c :: rest when types = [ typeof<uint32>; typeof<uint16>; typeof<uint16> ] @ bytes ->
                let signed (e: Expression) (t: Type) = Expression.Convert(e, t) :> Expression
                call eval ctx NetValues.GuidOfParts (signed a typeof<int> :: signed b typeof<int16> :: signed c typeof<int16> :: rest)
            | _ -> None
        else
            None
