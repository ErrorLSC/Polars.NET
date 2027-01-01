namespace Kaminari.Samidare

open Kaminari.Samidare.IR
open System
open System.Globalization
open System.Text
open System.Linq
open System.Text.RegularExpressions
open System.Linq.Expressions
open System.Reflection
open Kaminari.Sazanami.Marshalling

[<AutoOpen>]
module internal WindowAndMethodTranslator =

    let private invalidEnumArgument (what: string) (value: obj) =
        InvalidQueryArgumentException(what, $"{value} is not a valid {what}.") |> raise

    /// The integer value of a method-enum argument. Each public enum of a method argument numbers its members as
    /// the decoders below do. A value none of them defines is rejected: silently substituting a default method
    /// would compute a different result than the one the caller asked for.
    let private enumValueOf (what: string) (value: obj) : int64 =
        match value with
        | :? Enum
        | :? byte
        | :? sbyte
        | :? int16
        | :? uint16
        | :? int
        | :? uint32
        | :? int64 -> Convert.ToInt64 value
        | _ -> invalidEnumArgument what value

    let internal rankMethodOf (value: obj) : RankMethod =
        match enumValueOf "rank method" value with
        | 0L -> RankMethod.Average
        | 1L -> RankMethod.Min
        | 2L -> RankMethod.Max
        | 3L -> RankMethod.Dense
        | 4L -> RankMethod.Ordinal
        | 5L -> RankMethod.Random
        | _ -> invalidEnumArgument "rank method" value

    let internal interpolationMethodOf (value: obj) : InterpolationMethod =
        match enumValueOf "interpolation method" value with
        | 0L -> InterpolationMethod.Linear
        | 1L -> InterpolationMethod.Nearest
        | _ -> invalidEnumArgument "interpolation method" value

    let internal nullBehaviorOf (value: obj) : NullBehavior =
        match enumValueOf "null behavior" value with
        | 0L -> NullBehavior.Ignore
        | 1L -> NullBehavior.Drop
        | _ -> invalidEnumArgument "null behavior" value

    let internal quantileMethodOf (value: obj) : QuantileMethod =
        match enumValueOf "quantile method" value with
        | 0L -> QuantileMethod.Nearest
        | 1L -> QuantileMethod.Higher
        | 2L -> QuantileMethod.Lower
        | 3L -> QuantileMethod.Midpoint
        | 4L -> QuantileMethod.Linear
        | 5L -> QuantileMethod.Equiprobable
        | _ -> invalidEnumArgument "quantile method" value

    let private isIntegerType (t: Type) =
        t = typeof<int>
        || t = typeof<int64>
        || t = typeof<int16>
        || t = typeof<sbyte>
        || t = typeof<byte>
        || t = typeof<uint32>
        || t = typeof<uint64>
        || t = typeof<uint16>

    let private translateShiftMethod (eval: ScalarExprEvaluator)
        (ctx: TranslationContext)
        (target: Expression)
        (args: Expression list)
        : ScalarExpr option =
        let targetS () = eval ctx target

        let resolveOffset (expr: Expression) : ScalarExpr option =
            match PartialEvaluator.tryEvaluate expr with
            | Some nVal ->
                try
                    let intVal = Convert.ToInt64 nVal
                    Some(ScalarExpr.Literal(LiteralValue.Int64 intVal))
                with ConversionFailure ->
                    eval ctx expr
            | None ->
                eval ctx expr

        let offsetHandleOpt =
            match args with
            | [] -> Some(ScalarExpr.Literal(LiteralValue.Int64 1L))
            | [ nExpr ] -> resolveOffset nExpr
            | _ -> None

        match targetS (), offsetHandleOpt with
        | Some eS, Some nS -> Some(ScalarExpr.Function(ScalarFunction.Shift, [ eS; nS ], LogicalType.Unknown))
        | _ -> None

    let private translateDiffMethod (eval: ScalarExprEvaluator)
        (ctx: TranslationContext)
        (target: Expression)
        (args: Expression list)
        : ScalarExpr option =
        let targetS () = eval ctx target

        let resolveN nExpr =
            match PartialEvaluator.tryEvaluate nExpr with
            | Some nVal ->
                try
                    let intVal = Convert.ToInt64 nVal
                    Some(ScalarExpr.Literal(LiteralValue.Int64 intVal))
                with ConversionFailure ->
                    eval ctx nExpr
            | None -> eval ctx nExpr

        match args with
        | [] ->
            targetS ()
            |> Option.map (fun eS ->
                ScalarExpr.Function(ScalarFunction.Diff NullBehavior.Ignore, [ eS; ScalarExpr.Literal(LiteralValue.Int64 1L) ], LogicalType.Unknown))
        | [ nExpr ] ->
            match targetS (), resolveN nExpr with
            | Some eS, Some nS ->
                Some(ScalarExpr.Function(ScalarFunction.Diff NullBehavior.Ignore, [ eS; nS ], LogicalType.Unknown))
            | _ -> None
        | [ nExpr; nbExpr ] ->
            match targetS (), resolveN nExpr, PartialEvaluator.tryEvaluate nbExpr with
            | Some eS, Some nS, Some nb ->
                Some(ScalarExpr.Function(ScalarFunction.Diff(nullBehaviorOf nb), [ eS; nS ], LogicalType.Unknown))
            | _ -> None
        | _ -> None

    let private translateRankMethod (eval: ScalarExprEvaluator)
        (ctx: TranslationContext)
        (target: Expression)
        (args: Expression list)
        : ScalarExpr option =
        let targetS () = eval ctx target

        match args with
        | [] ->
            targetS ()
            |> Option.map (fun eS ->
                ScalarExpr.Function(ScalarFunction.Rank(RankMethod.Average, None), [ eS; ScalarExpr.Literal(LiteralValue.Bool false) ], LogicalType.Unknown))

        | [ descExpr ] when descExpr.Type = typeof<bool> ->
            match targetS (), PartialEvaluator.tryEvaluate descExpr with
            | Some eS, Some(:? bool as desc) ->
                Some(ScalarExpr.Function(ScalarFunction.Rank(RankMethod.Average, None), [ eS; ScalarExpr.Literal(LiteralValue.Bool desc) ], LogicalType.Unknown))
            | _ -> None

        | [ methodExpr ] ->
            match targetS (), PartialEvaluator.tryEvaluate methodExpr with
            | Some eS, Some mObj ->
                Some(ScalarExpr.Function(ScalarFunction.Rank(rankMethodOf mObj, None), [ eS; ScalarExpr.Literal(LiteralValue.Bool false) ], LogicalType.Unknown))
            | _ -> None

        | [ methodExpr; descExpr ] ->
            match targetS (), PartialEvaluator.tryEvaluate methodExpr, PartialEvaluator.tryEvaluate descExpr with
            | Some eS, Some mObj, Some(:? bool as desc) ->
                Some(ScalarExpr.Function(ScalarFunction.Rank(rankMethodOf mObj, None), [ eS; ScalarExpr.Literal(LiteralValue.Bool desc) ], LogicalType.Unknown))
            | _ -> None

        | [ methodExpr; descExpr; seedExpr ] ->
            // Some(Some seed) for a value, Some None for a null ulong?; None when the seed cannot be evaluated.
            let seedOpt =
                match PartialEvaluator.tryEvaluate seedExpr with
                | Some(:? uint64 as seed) -> Some(Some seed)
                | Some null -> Some None
                | _ -> None

            match targetS (), PartialEvaluator.tryEvaluate methodExpr, PartialEvaluator.tryEvaluate descExpr, seedOpt with
            | Some eS, Some mObj, Some(:? bool as desc), Some seed ->
                Some(ScalarExpr.Function(ScalarFunction.Rank(rankMethodOf mObj, seed), [ eS; ScalarExpr.Literal(LiteralValue.Bool desc) ], LogicalType.Unknown))
            | _ -> None

        | _ -> None

    let private translatePctChangeMethod (eval: ScalarExprEvaluator)
        (ctx: TranslationContext)
        (target: Expression)
        (args: Expression list)
        : ScalarExpr option =
        let targetS () = eval ctx target

        match args with
        | [] -> targetS () |> Option.map (fun eS -> ScalarExpr.Function(ScalarFunction.PctChange, [ eS; ScalarExpr.Literal(LiteralValue.Int64 1L) ], LogicalType.Unknown))
        | [ nExpr ] ->
            match targetS (), PartialEvaluator.tryEvaluate nExpr with
            | Some eS, Some nVal -> Some(ScalarExpr.Function(ScalarFunction.PctChange, [ eS; ScalarExpr.Literal(LiteralValue.Int64(Convert.ToInt64 nVal)) ], LogicalType.Unknown))
            | _ -> None
        | _ -> None

    let private translateOverMethod (eval: ScalarExprEvaluator)
        (ctx: TranslationContext)
        (target: Expression)
        (args: Expression list)
        : ScalarExpr option =
        match eval ctx target with
        | None -> None
        // A value of its row alone is the same over any partition: what is written behind Over reads all rows (`x.Over(k).Average()`), or was forgotten.
        | Some targetS when not (ScalarExprOps.dependsOnOtherRows targetS) ->
            InvalidQueryArgumentException(
                "expr",
                $"{target}.Over(...) computes nothing over its partition: there is no window function in front of Over. Write the function first, as in {target}.Average().Over(...) or {target}.Rank().Over(...); one written behind Over is over all rows."
            )
            |> raise
        | Some targetS ->
            let extractList (arg: Expression) : Expression list =
                match unwrap arg with
                | null -> []
                | :? NewExpression as ne -> ne.Arguments |> Seq.toList
                | :? NewArrayExpression as nae -> nae.Expressions |> Seq.toList
                | :? MemberInitExpression as mie ->
                    mie.Bindings
                    |> Seq.choose (function :? MemberAssignment as ma -> Some ma.Expression | _ -> None)
                    |> Seq.toList
                // A key named by a `let` (`let key = new { x.A, x.B }`): its members.
                | other when isTupleOrAnonType other.Type ->
                    ClrTypeHelper.GetModelProperties other.Type |> Seq.map (fun p -> Expression.Property(other, p) :> Expression) |> Seq.toList
                | other -> [ other ]

            let translateList (exprs: Expression list) : ScalarExpr list option =
                if exprs.IsEmpty then
                    Some []
                else
                    let scalars =
                        exprs
                        |> List.choose (fun arg ->
                            match arg with
                            | :? LambdaExpression as lam ->
                                eval (TranslationContext.Entity lam.Parameters.[0].Name) lam.Body
                            | other -> eval ctx other)
                    if scalars.Length = exprs.Length then
                        Some scalars
                    else
                        None

            // Whether some part of the expression counts on the rows' order (`x.V - x.V.Shift(1)`): the second argument is then an order, else a second key of the
            // partition. A window inside has an order of its own.
            let rec isOrderSensitive (e: ScalarExpr) : bool =
                match e with
                | ScalarExpr.Window _ -> false
                | ScalarExpr.Function((ScalarFunction.Shift | ScalarFunction.Diff _ | ScalarFunction.PctChange | ScalarFunction.Interpolate _ | ScalarFunction.InterpolateBy
                                      | ScalarFunction.CumSum | ScalarFunction.CumMax | ScalarFunction.CumMin | ScalarFunction.CumProd | ScalarFunction.CumCount), _, _) -> true
                | _ -> ScalarExprOps.children e |> List.exists isOrderSensitive

            let partitionExprs, orderExprs, isDescending =
                match args with
                | [ pArg ] ->
                    extractList pArg, [], false
                | [ pArg; oArg ] when oArg.Type = typeof<bool> ->
                    let desc = match PartialEvaluator.tryEvaluate oArg with Some (:? bool as b) -> b | _ -> false
                    extractList pArg, [], desc
                | [ pArg; oArg ] ->
                    if isOrderSensitive targetS then
                        extractList pArg, extractList oArg, false
                    else
                        extractList pArg @ extractList oArg, [], false
                | pArg :: oArg :: descArg :: _ when descArg.Type = typeof<bool> ->
                    let desc = match PartialEvaluator.tryEvaluate descArg with Some (:? bool as b) -> b | _ -> false
                    if desc || isOrderSensitive targetS then
                        extractList pArg, extractList oArg, desc
                    else
                        extractList pArg @ extractList oArg, [], false
                | other ->
                    other |> List.collect extractList, [], false

            match translateList partitionExprs, translateList orderExprs with
            | Some pExprs, Some oExprs when pExprs.Length > 0 || oExprs.Length > 0 ->
                // A floating key orders NaN as .NET does (NaNSemantics.sortOrders).
                let orderings =
                    List.zip orderExprs oExprs
                    |> List.collect (fun (clrExpr, e) ->
                        let keyType =
                            match clrExpr with
                            | :? LambdaExpression as lam -> lam.Body.Type
                            | other -> other.Type
                        NaNSemantics.sortOrders keyType { SortOrder.Expr = e; Descending = isDescending; NullsLast = false })

                Some(ScalarExpr.Window(targetS, pExprs, orderings, WindowFrame.Partition))
            | _ -> None

    let private translateReductionMethod (eval: ScalarExprEvaluator)
        (ctx: TranslationContext)
        (m: MethodInfo)
        (target: Expression)
        (args: Expression list)
        : ScalarExpr option =
        let effectiveTarget, effectiveArgs =
            if isNull target && not args.IsEmpty then
                args.Head, args.Tail
            else
                target, args

        match m.Name, effectiveArgs with
        | ("Sum" | "Mean" | "Average" | "Min" | "Max" | "Median" | "First" | "Last"), [] ->
            eval ctx effectiveTarget
            |> Option.bind (translateReduction m)

        | "Count", [] ->
            eval ctx effectiveTarget
            |> Option.map (fun s -> ScalarExprOps.typedCount m.ReturnType (ScalarExpr.Aggregation(AggKind.Count, Some s, false)))

        | ("Std" | "StdDev"), [] ->
            eval ctx effectiveTarget
            |> Option.bind (translateDispersionOp m.Name 1uy)

        | ("Var" | "Variance"), [] ->
            eval ctx effectiveTarget
            |> Option.bind (translateDispersionOp m.Name 1uy)

        | ("Std" | "StdDev" | "Var" | "Variance"), [ ddofExpr ] ->
            match eval ctx effectiveTarget, PartialEvaluator.tryEvaluate ddofExpr with
            | Some colS, Some ddofVal ->
                let ddof = Convert.ToByte ddofVal
                translateDispersionOp m.Name ddof colS
            | _ -> None

        | _ -> None

    let private translateCumulativeMethod (eval: ScalarExprEvaluator)
        (ctx: TranslationContext)
        (m: MethodInfo)
        (target: Expression)
        (args: Expression list)
        : ScalarExpr option =
        let effectiveTarget, effectiveArgs =
            if isNull target && not args.IsEmpty then
                args.Head, args.Tail
            else
                target, args

        let reverse =
            match effectiveArgs with
            | [ revExpr ] ->
                match PartialEvaluator.tryEvaluate revExpr with
                | Some(:? bool as r) -> r
                | _ -> false
            | _ -> false

        eval ctx effectiveTarget
        |> Option.bind (fun colS ->
            match m.Name with
            | "CumSum" -> Some(ScalarExpr.Function(ScalarFunction.CumSum, [ colS; ScalarExpr.Literal(LiteralValue.Bool reverse) ], LogicalType.Unknown))
            | "CumMax" -> Some(ScalarExpr.Function(ScalarFunction.CumMax, [ colS; ScalarExpr.Literal(LiteralValue.Bool reverse) ], LogicalType.Unknown))
            | "CumMin" -> Some(ScalarExpr.Function(ScalarFunction.CumMin, [ colS; ScalarExpr.Literal(LiteralValue.Bool reverse) ], LogicalType.Unknown))
            | "CumProd" -> Some(ScalarExpr.Function(ScalarFunction.CumProd, [ colS; ScalarExpr.Literal(LiteralValue.Bool reverse) ], LogicalType.Unknown))
            | "CumCount" -> Some(ScalarExpr.Function(ScalarFunction.CumCount, [ colS; ScalarExpr.Literal(LiteralValue.Bool reverse) ], LogicalTypes.UInt32))
            | _ -> None)

    let private translateInterpolateMethod (eval: ScalarExprEvaluator)
        (ctx: TranslationContext)
        (m: MethodInfo)
        (target: Expression)
        (args: Expression list)
        : ScalarExpr option =
        let effectiveTarget, effectiveArgs =
            if isNull target && not args.IsEmpty then
                args.Head, args.Tail
            else
                target, args

        match m.Name, effectiveArgs with
        | "Interpolate", [] ->
            eval ctx effectiveTarget
            |> Option.map (fun s -> ScalarExpr.Function(ScalarFunction.Interpolate InterpolationMethod.Linear, [ s ], LogicalType.Unknown))

        | "Interpolate", [ methodExpr ] ->
            match eval ctx effectiveTarget, PartialEvaluator.tryEvaluate methodExpr with
            | Some targetS, Some methodVal ->
                Some(ScalarExpr.Function(ScalarFunction.Interpolate(interpolationMethodOf methodVal), [ targetS ], LogicalType.Unknown))
            | _ -> None

        | "InterpolateBy", [ byExpr ] ->
            match eval ctx effectiveTarget, eval ctx byExpr with
            | Some targetS, Some byS -> Some(ScalarExpr.Function(ScalarFunction.InterpolateBy, [ targetS; byS ], LogicalType.Unknown))
            | _ -> None

        | _ -> None

    let internal translateQuantileMethod (eval: ScalarExprEvaluator)
        (ctx: TranslationContext)
        (target: Expression)
        (args: Expression list)
        : ScalarExpr option =
        let effectiveTarget, effectiveArgs =
            if isNull target && not args.IsEmpty then
                args.Head, args.Tail
            else
                target, args

        // An explicit method that cannot be evaluated is untranslatable, never replaced by the default.
        let quantile (qExpr: Expression) (methodOpt: QuantileMethod option) =
            match eval ctx effectiveTarget, PartialEvaluator.tryEvaluate qExpr, methodOpt with
            | Some targetS, Some qVal, Some method ->
                try
                    let q = Convert.ToDouble qVal
                    Some(ScalarExpr.Aggregation(AggKind.Quantile(q, method), Some targetS, false))
                with ConversionFailure ->
                    None
            | _ -> None

        match effectiveArgs with
        | [ qExpr ] -> quantile qExpr (Some QuantileMethod.Nearest)
        | [ qExpr; methodExpr ] -> quantile qExpr (PartialEvaluator.tryEvaluate methodExpr |> Option.map quantileMethodOf)
        | _ -> None

    /// bool.Parse: "true" or "false" ignoring case and surrounding white space; null for other text (where .NET throws).
    /// The engine casts no string to a boolean.
    let private parseBoolean (strS: ScalarExpr) : ScalarExpr =
        let trimmed = ScalarExpr.Function(ScalarFunction.Strip, [ strS; ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String) ], LogicalTypes.String)
        let word = ScalarExpr.Function(ScalarFunction.ToLower, [ trimmed ], LogicalTypes.String)
        let is (text: string) = ScalarExpr.Binary(BinaryOp.Eq, word, ScalarExpr.Literal(LiteralValue.String text))
        ScalarExpr.Conditional(
            is "true",
            ScalarExpr.Literal(LiteralValue.Bool true),
            ScalarExpr.Conditional(is "false", ScalarExpr.Literal(LiteralValue.Bool false), ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Boolean)))

    /// Convert takes a null string as 0 (false, DateTime.MinValue), where parsing it gives null.
    let private convertNullDefault (eval: ScalarExprEvaluator) (ctx: TranslationContext) (m: MethodInfo) (args: Expression list) (converted: ScalarExpr) =
        match args with
        | s :: _ when m.DeclaringType = typeof<Convert> && s.Type = typeof<string> && m.ReturnType.IsValueType ->
            match eval ctx s with
            | Some str ->
                ScalarExpr.Conditional(
                    ScalarExpr.Unary(UnaryOp.IsNull, str),
                    ScalarExprOps.toLiteral (Activator.CreateInstance m.ReturnType) m.ReturnType,
                    converted)
            | None -> converted
        | _ -> converted

    let private translateConversionOrParseMethod (eval: ScalarExprEvaluator)
        (ctx: TranslationContext)
        (m: MethodInfo)
        (target: Expression)
        (args: Expression list)
        : ScalarExpr option =
        let targetType = m.DeclaringType
        // .NET's number styles take white space around the digits, and this of it alone.
        let wholeNumber (text: ScalarExpr) (dtype: LogicalType) =
            let trimmed = ScalarExpr.Function(ScalarFunction.Strip, [ text; ScalarExpr.Literal(LiteralValue.String "\t\n\011\012\r ") ], LogicalTypes.String)
            ScalarExpr.Function(ScalarFunction.StrToInteger dtype, [ trimmed; ScalarExpr.Literal(LiteralValue.Int32 10) ], dtype)

        if isNull target && (m.Name = "Parse" || m.Name = "TryParse") then
            match args with
            | strExpr :: _ when strExpr.Type = typeof<string> ->
                match eval ctx strExpr with
                | Some strS ->
                    if isIntegerType targetType then
                        match (LogicalTypes.tryOfClrType targetType) with
                        | Some dtype ->
                            Some(wholeNumber strS dtype)
                        | None -> None
                    elif targetType = typeof<decimal> then
                        Some(ScalarExpr.Function(ScalarFunction.StrToDecimal, [ strS; ScalarExpr.Literal(LiteralValue.Int32 4) ], LogicalTypes.Decimal))
                    elif targetType = typeof<bool> then
                        Some(parseBoolean strS)
                    elif targetType = typeof<double> || targetType = typeof<float> then
                        tryTranslateCast targetType strS
                    else
                        None
                | None -> None
            | _ -> None

        elif isNull target && targetType = typeof<Convert> then
            match m.Name, args with
            | "FromHexString", [ strExpr ] ->
                eval ctx strExpr
                |> Option.map (fun strS -> ScalarExpr.Function(ScalarFunction.HexDecode, [ strS ], LogicalTypes.Binary))

            | "FromBase64String", [ strExpr ] ->
                eval ctx strExpr
                |> Option.map (fun strS -> ScalarExpr.Function(ScalarFunction.Base64Decode, [ strS ], LogicalTypes.Binary))

            // Of a byte[]: .NET's digits are upper case, the engine's lower case.
            | "ToHexString", [ bytesExpr ] ->
                eval ctx bytesExpr
                |> Option.map (fun bytes -> ScalarExpr.Function(ScalarFunction.ToUpper, [ ScalarExpr.Function(ScalarFunction.HexEncode, [ bytes ], LogicalTypes.String) ], LogicalTypes.String))
            | "ToHexStringLower", [ bytesExpr ] ->
                eval ctx bytesExpr
                |> Option.map (fun bytes -> ScalarExpr.Function(ScalarFunction.HexEncode, [ bytes ], LogicalTypes.String))

            | "ToBase64String", [ strExpr ] ->
                eval ctx strExpr
                |> Option.map (fun strS -> ScalarExpr.Function(ScalarFunction.Base64Encode, [ strS ], LogicalTypes.String))

            | "ToInt32" | "ToInt64" | "ToInt16" | "ToByte" | "ToSByte" | "ToUInt32" | "ToUInt64" | "ToUInt16" as convName, [ strExpr ] when strExpr.Type = typeof<string> ->
                let intType =
                    match convName with
                    | "ToInt32" -> typeof<int>
                    | "ToInt64" -> typeof<int64>
                    | "ToInt16" -> typeof<int16>
                    | "ToByte" -> typeof<byte>
                    | "ToSByte" -> typeof<sbyte>
                    | "ToUInt32" -> typeof<uint32>
                    | "ToUInt64" -> typeof<uint64>
                    | "ToUInt16" -> typeof<uint16>
                    | _ -> typeof<int>

                match eval ctx strExpr, (LogicalTypes.tryOfClrType intType) with
                | Some strS, Some dtype ->
                    Some(wholeNumber strS dtype)
                | _ -> None

            | "ToInt32" | "ToInt64" as convName, [ strExpr; baseExpr ] when strExpr.Type = typeof<string> ->
                let intType = if convName = "ToInt32" then typeof<int> else typeof<int64>
                match eval ctx strExpr, eval ctx baseExpr, (LogicalTypes.tryOfClrType intType) with
                | Some strS, Some baseS, Some dtype ->
                    Some(ScalarExpr.Function(ScalarFunction.StrToInteger dtype, [ strS; baseS ], dtype))
                | _ -> None

            | "ToDecimal", [ strExpr ] when strExpr.Type = typeof<string> ->
                eval ctx strExpr
                |> Option.map (fun strS -> ScalarExpr.Function(ScalarFunction.StrToDecimal, [ strS; ScalarExpr.Literal(LiteralValue.Int32 4) ], LogicalTypes.Decimal))

            | "ToDouble", [ strExpr ] when strExpr.Type = typeof<string> ->
                eval ctx strExpr
                |> Option.bind (tryTranslateCast typeof<double>)

            | "ToSingle", [ strExpr ] when strExpr.Type = typeof<string> ->
                eval ctx strExpr
                |> Option.bind (tryTranslateCast typeof<float>)

            | "ToBoolean", [ strExpr ] when strExpr.Type = typeof<string> ->
                eval ctx strExpr |> Option.map parseBoolean

            // Between numbers and booleans: the C# expression of equal value.
            | _ -> tryConvertEquivalent m args |> Option.bind (eval ctx)

        else
            None

    /// The enum value a method is called on, seen through the boxing conversion to System.Enum or object.
    let private enumReceiver (target: Expression) : Expression option =
        match target with
        | :? UnaryExpression as u when u.NodeType = ExpressionType.Convert && u.Operand.Type.IsEnum -> Some u.Operand
        | t when t.Type.IsEnum -> Some t
        | _ -> None

    /// Instance methods of an enum value: ToString (the member name; "G" too, "D" the underlying value as text),
    /// Equals, HasFlag and CompareTo (on underlying values).
    let private translateEnumMethod
        (eval: ScalarExprEvaluator)
        (ctx: TranslationContext)
        (m: MethodInfo)
        (receiver: Expression)
        (args: Expression list)
        : ScalarExpr option =
        let underlying = Enum.GetUnderlyingType receiver.Type
        let valueOf (e: Expression) = Expression.Convert(e, underlying) :> Expression

        /// The argument as a value of the receiver's enum type, seen through its boxing conversion.
        let sameEnum (arg: Expression) =
            match arg with
            | :? UnaryExpression as u when u.NodeType = ExpressionType.Convert && u.Operand.Type = receiver.Type -> Some u.Operand
            | a when a.Type = receiver.Type -> Some a
            | :? ConstantExpression as c when not (isNull c.Value) && c.Value.GetType() = receiver.Type ->
                Some(Expression.Constant(c.Value, receiver.Type) :> Expression)
            | _ -> None

        match m.Name, args with
        | "ToString", [] ->
            match ScalarExprOps.tryEnumMapping receiver.Type with
            | Some mapping ->
                eval ctx receiver |> Option.map (fun r -> ScalarExpr.EnumConvert(EnumConversion.ToName, r, mapping))
            | None -> None
        | "Equals", [ other ] ->
            sameEnum other
            |> Option.bind (fun o -> eval ctx (Expression.Equal(valueOf receiver, valueOf o)))
        | "HasFlag", [ flag ] ->
            sameEnum flag
            |> Option.bind (fun f -> eval ctx (Expression.Equal(Expression.And(valueOf receiver, valueOf f), valueOf f)))
        // The sign of the comparison of the underlying values (compared as 64-bit integers, which expression trees
        // compare for every underlying type).
        | "CompareTo", [ other ] ->
            let wide = if underlying = typeof<uint64> then typeof<uint64> else typeof<int64>
            sameEnum other
            |> Option.bind (fun o ->
                let a, b = Expression.Convert(receiver, wide), Expression.Convert(o, wide)
                eval ctx (
                    Expression.Condition(
                        Expression.LessThan(a, b),
                        Expression.Constant(-1),
                        Expression.Condition(Expression.GreaterThan(a, b), Expression.Constant(1), Expression.Constant(0)))))
        | "ToString", [ format ] ->
            match PartialEvaluator.tryEvaluate format with
            | Some null
            | Some(:? string as ("" | "G" | "g")) ->
                eval ctx (Expression.Call(receiver, receiver.Type.GetMethod("ToString", Type.EmptyTypes)))
            // The underlying value as the current culture writes the integer (as .NET's "D").
            | Some(:? string as ("D" | "d")) ->
                eval ctx (Expression.Call(valueOf receiver, underlying.GetMethod("ToString", Type.EmptyTypes)))
            // All the digits of its type in hexadecimal, large ones for "x" too.
            | Some(:? string as ("X" | "x")) ->
                let digits =
                    match Type.GetTypeCode underlying with
                    | TypeCode.SByte | TypeCode.Byte -> 2
                    | TypeCode.Int16 | TypeCode.UInt16 -> 4
                    | TypeCode.Int32 | TypeCode.UInt32 -> 8
                    | _ -> 16
                eval ctx (valueOf receiver)
                |> Option.map (fun number ->
                    ScalarExpr.Function(ScalarFunction.PadStart, [ ScalarExpr.Function(ScalarFunction.IntegerHex true, [ number ], LogicalTypes.String); ScalarExpr.Literal(LiteralValue.Int32 digits); ScalarExpr.Literal(LiteralValue.String "0") ], LogicalTypes.String))
            // (The names of several flags where a number is no member's: no column of names holds such a one.)
            | Some(:? string as ("F" | "f")) when (ScalarExprOps.tryEnumMapping receiver.Type).IsSome ->
                eval ctx (Expression.Call(receiver, receiver.Type.GetMethod("ToString", Type.EmptyTypes)))
            | _ -> None
        | _ -> None

    /// The enum type an Enum method's call names: its type argument, else its Type argument.
    let private enumTypeOf (m: MethodInfo) (args: Expression list) : Type option =
        if m.IsGenericMethod then
            Some(m.GetGenericArguments()[0])
        else
            match args with
            | first :: _ when first.Type = typeof<Type> ->
                match PartialEvaluator.tryEvaluate first with
                | Some(:? Type as t) when t.IsEnum -> Some t
                | _ -> None
            | _ -> None

    /// A value boxed to object (Enum.GetName(Type, object), Convert.ToInt32(object)), seen through its boxing.
    let private unboxed (arg: Expression) : Expression =
        match arg with
        | :? UnaryExpression as u when u.NodeType = ExpressionType.Convert && arg.Type = typeof<obj> -> u.Operand
        | _ -> arg

    /// Static methods of Enum over a non-[Flags] enum: GetName (null for a value no member has), IsDefined (of a
    /// value of the enum, of its underlying type, or of a name), Parse (a name, in any case with ignoreCase, or a
    /// number, around white space; null where .NET throws, as the provider's other conversions of row values). The managed engine
    /// parses as .NET does, several names behind commas too, and an enum of flags.
    let private translateEnumStatic
        (eval: ScalarExprEvaluator)
        (ctx: TranslationContext)
        (m: MethodInfo)
        (args: Expression list)
        : ScalarExpr option =
        let flagOf (rest: Expression list) =
            match rest with
            | [] -> Some false
            | [ flag ] -> match PartialEvaluator.tryEvaluate flag with Some(:? bool as b) -> Some b | _ -> None
            | _ -> None
        match enumTypeOf m args, (if m.IsGenericMethod then args else List.tail args) with
        | None, _ -> None
        | Some enumType, text :: rest when m.Name = "Parse" && text.Type = typeof<string> && managedEngine () ->
            let bitsOf (value: obj) = match value with :? uint64 as n -> int64 n | n -> Convert.ToInt64 n
            let members = [ for struct (name, value) in EnumCategories.GetMembers enumType -> name, bitsOf value ]
            match flagOf rest, eval ctx text, LogicalTypes.tryOfClrType (Enum.GetUnderlyingType enumType) with
            | Some ignoreCase, Some text, Some underlying ->
                let number = ScalarExpr.Function(ScalarFunction.ParsedText(TextReading.Member(members, ignoreCase)), [ text ], underlying)
                match ScalarExprOps.tryEnumMapping enumType with
                | Some mapping -> Some(ScalarExpr.EnumConvert(EnumConversion.FromValue, number, mapping))
                | None -> Some number
            | _ -> None
        | Some enumType, valueArgs ->
            match ScalarExprOps.tryEnumMapping enumType with
            | None -> None
            | Some mapping ->
                let underlying = Enum.GetUnderlyingType enumType
                let names = EnumCategories.GetMembers enumType |> Array.map (fun struct (name, _) -> name)
                let isDefined (value: Expression) : ScalarExpr option =
                    match unboxed value with
                    | v when ClrTypeHelper.UnwrapCoreType v.Type = enumType ->
                        eval ctx v |> Option.map (fun s -> ScalarExpr.EnumConvert(EnumConversion.IsDefined, s, mapping))
                    | v when v.Type = underlying ->
                        let values = Array.CreateInstance(underlying, mapping.Values.Length)
                        mapping.Values |> List.iteri (fun i literal -> values.SetValue(literal.BoxedValue, i))
                        eval ctx v |> Option.map (fun s -> ScalarExpr.InList(s, InListSource.Collection(values, underlying), false, false))
                    | v when v.Type = typeof<string> ->
                        eval ctx v |> Option.map (fun s -> ScalarExpr.InList(s, InListSource.Collection(names, typeof<string>), false, false))
                    | _ -> None
                match m.Name, valueArgs with
                | "IsDefined", [ value ] -> isDefined value
                | "GetName", [ value ] ->
                    match unboxed value with
                    | v when ClrTypeHelper.UnwrapCoreType v.Type = enumType ->
                        eval ctx v
                        |> Option.map (fun s ->
                            ScalarExpr.Conditional(
                                ScalarExpr.EnumConvert(EnumConversion.IsDefined, s, mapping),
                                ScalarExpr.EnumConvert(EnumConversion.ToName, s, mapping),
                                ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String)))
                    | v when v.Type = underlying ->
                        eval ctx v
                        |> Option.map (fun s ->
                            ScalarExpr.Function(
                                ScalarFunction.ReplaceStrict(mapping.Values, mapping.Categories |> List.map LiteralValue.String),
                                [ s; ScalarExpr.Literal(LiteralValue.Null LogicalTypes.String) ],
                                LogicalTypes.String))
                    | _ -> None
                | "Parse", (text :: rest) when text.Type = typeof<string> ->
                    match flagOf rest, eval ctx (Expression.Call(text, typeof<string>.GetMethod("Trim", Type.EmptyTypes))) with
                    | Some ignoreCase, Some trimmed ->
                        // A member's name (exactly, or lower-cased on both sides), else the number the text is.
                        let members =
                            EnumCategories.GetMembers enumType
                            |> Array.map (fun struct (name, value) -> (if ignoreCase then name.ToLowerInvariant() else name), LiteralValue.OfObject value)
                            |> Array.distinctBy fst
                        let key = if ignoreCase then ScalarExpr.Function(ScalarFunction.ToLower, [ trimmed ], LogicalTypes.String) else trimmed
                        let byName =
                            ScalarExpr.Function(
                                ScalarFunction.ReplaceStrict(members |> Array.map (fst >> LiteralValue.String) |> List.ofArray, members |> Array.map snd |> List.ofArray),
                                [ key; ScalarExpr.Literal(LiteralValue.Null mapping.Underlying) ],
                                mapping.Underlying)
                        let byNumber =
                            ScalarExpr.Function(ScalarFunction.StrToInteger mapping.Underlying, [ trimmed; ScalarExpr.Literal(LiteralValue.Int32 10) ], mapping.Underlying)
                        Some(ScalarExpr.EnumConvert(EnumConversion.FromValue, ScalarExpr.Coalesce [ byName; byNumber ], mapping))
                    | _ -> None
                | _ -> None

    /// Convert.ToString / Convert.ToInt32 & co of a (boxed) enum: its name, its underlying value converted as .NET
    /// converts it (checked); a null (a Nullable enum's) gives the conversion's null default ("", 0).
    let private translateEnumConvertCall (eval: ScalarExprEvaluator) (ctx: TranslationContext) (m: MethodInfo) (args: Expression list) : ScalarExpr option =
        match args with
        | value :: rest when (unboxed value).Type <> value.Type && (ClrTypeHelper.UnwrapCoreType (unboxed value).Type).IsEnum ->
            let v = unboxed value
            let enumType = ClrTypeHelper.UnwrapCoreType v.Type
            let core = if v.Type = enumType then v else Expression.Convert(v, enumType) :> Expression
            let converted =
                match m.Name, rest with
                | "ToString", ([] | [ _ ]) -> Some(Expression.Call(core, enumType.GetMethod("ToString", Type.EmptyTypes)) :> Expression)
                | ("ToInt32" | "ToInt64" | "ToInt16" | "ToByte" | "ToSByte" | "ToUInt32" | "ToUInt64" | "ToUInt16"), ([] | [ _ ]) ->
                    Some(Expression.ConvertChecked(Expression.Convert(core, Enum.GetUnderlyingType enumType), m.ReturnType) :> Expression)
                | _ -> None
            converted
            |> Option.bind (fun c ->
                if v.Type = enumType then
                    eval ctx c
                else
                    let fallback = if m.ReturnType = typeof<string> then Expression.Constant("") :> Expression else Expression.Constant(Activator.CreateInstance m.ReturnType, m.ReturnType)
                    eval ctx (Expression.Condition(Expression.Equal(v, Expression.Constant(null, v.Type)), fallback, c)))
        | _ -> None

    /// F#'s pown of an integer (`PowInteger x n`; the compiler passes the type's one, division and product before them).
    let private isIntegerPower (m: MethodInfo) =
        (m.Name = "PowInteger$W" || m.Name = "PowInteger")
        && not (isNull m.DeclaringType)
        && m.DeclaringType.FullName = "Microsoft.FSharp.Core.Operators"
        && (match Type.GetTypeCode m.ReturnType with
            | TypeCode.SByte | TypeCode.Byte | TypeCode.Int16 | TypeCode.UInt16 | TypeCode.Int32 | TypeCode.UInt32 | TypeCode.Int64 | TypeCode.UInt64 ->
                not m.ReturnType.IsEnum
            | _ -> false)

    /// `a.Equals(b)` and `object.Equals(a, b)` of two numbers, characters, dates or other single values of one type, as `==`
    /// but for NaN, which equals itself here (as the engine has it), and `a.CompareTo(b)` of types whose CompareTo gives -1, 0
    /// or 1 (that of a byte or a char gives a difference). None for other calls.
    let private tryTranslateValueComparison (valueOf: Expression -> ScalarExpr option) (m: MethodInfo) (target: Expression) (args: Expression list) : (unit -> ScalarExpr option) option =
        let core (e: Expression) = ClrTypeHelper.UnwrapCoreType e.Type
        let typed (e: Expression) =
            match unboxed e with
            | :? ConstantExpression as c when c.Type = typeof<obj> && not (isNull c.Value) -> Expression.Constant c.Value :> Expression
            | e -> e
        let isValue (e: Expression) = let t = core e in t.IsValueType && not t.IsEnum && ClrTypeHelper.IsSupportedSimpleType t
        let operands =
            match target, args with
            | null, [ a; b ] when m.DeclaringType = typeof<obj> -> Some(typed a, typed b)
            | target, [ b ] when not (isNull target) -> Some(target, typed b)
            | _ -> None
        let ofOneType = operands |> Option.filter (fun (a, b) -> isValue a && core a = core b)
        match m.Name, ofOneType with
        | "Equals", Some(a, b) when NaNSemantics.isFloatingClrType a.Type ->
            Some(fun () -> Option.map2 (fun l r -> NullSemantics.equality true (a.Type, l) (b.Type, r)) (valueOf a) (valueOf b))
        | "Equals", Some(a, b) ->
            let lifted (e: Expression) = if e.Type = a.Type || isNull (Nullable.GetUnderlyingType a.Type) && isNull (Nullable.GetUnderlyingType b.Type) then e else Expression.Convert(e, typedefof<Nullable<_>>.MakeGenericType(core a)) :> Expression
            Some(fun () -> valueOf (Expression.Equal(lifted a, lifted b)))
        | "CompareTo", Some(a, b) when isNull (Nullable.GetUnderlyingType a.Type) && isNull (Nullable.GetUnderlyingType b.Type) ->
            let t = a.Type
            let isSign = List.contains t [ typeof<int>; typeof<int64>; typeof<uint32>; typeof<uint64>; typeof<decimal>; typeof<float>; typeof<float32> ] || ClrTypeHelper.IsTemporalType t
            // NaN comes before the numbers.
            let ordered (s: ScalarExpr) = if NaNSemantics.isFloatingClrType t then ScalarExpr.Function(ScalarFunction.FloatOrderKey, [ s ], LogicalTypes.Int64) else s
            let number (n: int) = ScalarExpr.Literal(LiteralValue.Int32 n)
            if isSign then
                Some(fun () ->
                    Option.map2 (fun l r ->
                        let l, r = ordered l, ordered r
                        ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Gt, l, r), number 1, ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Lt, l, r), number -1, number 0))) (valueOf a) (valueOf b))
            else
                None
        | _ -> None

    let private isOptionType (t: Type) = let struct (_, kind) = ClrTypeHelper.GetOptionalInfo t in kind <> OptionalKind.None

    /// F#'s Option.defaultValue and ValueOption.defaultValue of a scalar: the option's column is null for None.
    let private isOptionDefaultValue (m: MethodInfo) =
        m.Name = "DefaultValue"
        && not (isNull m.DeclaringType)
        && (m.DeclaringType.FullName = "Microsoft.FSharp.Core.OptionModule" || m.DeclaringType.FullName = "Microsoft.FSharp.Core.ValueOption")
        && ClrTypeHelper.IsScalarType m.ReturnType

    /// Whether an option holds a value, as a method of F#'s Option or ValueOption module or of the option type itself
    /// (a static getter): Some true for isSome, Some false for isNone.
    let private optionTest (m: MethodInfo) : bool option =
        let isOption =
            not (isNull m.DeclaringType)
            && (m.DeclaringType.FullName = "Microsoft.FSharp.Core.OptionModule"
                || m.DeclaringType.FullName = "Microsoft.FSharp.Core.ValueOption"
                || isOptionType m.DeclaringType)
        match m.Name with
        | "IsSome" | "get_IsSome" when isOption -> Some true
        | "IsNone" | "get_IsNone" when isOption -> Some false
        | _ -> None

    /// The digest a class of System.Security.Cryptography computes, where the IR has it.
    let private digestOf (t: Type) : DigestAlgorithm option =
        if t = typeof<System.Security.Cryptography.MD5> then Some DigestAlgorithm.Md5
        elif t = typeof<System.Security.Cryptography.SHA1> then Some DigestAlgorithm.Sha1
        elif t = typeof<System.Security.Cryptography.SHA256> then Some DigestAlgorithm.Sha256
        else None

    /// Whether an encoding is UTF-8, as which strings are stored.
    let private isUtf8 (encoding: Expression) : bool =
        match PartialEvaluator.tryEvaluate encoding with
        | Some(:? Encoding as encoding) -> encoding.CodePage = Encoding.UTF8.CodePage
        | _ -> false

    let internal translateMethodCall
        (eval: ScalarExprEvaluator)
        (ctx: TranslationContext)
        (m: MethodInfo)
        (target: Expression)
        (args: Expression list)
        : ScalarExpr option =
        let effectiveTarget, effectiveArgs =
            if isNull target && args.Length > 0 then
                args.Head, args.Tail
            else
                target, args

        // A chain over a MatchCollection that has no native form runs whole as a UDF.
        if RegexTranslator.readsMatchCollection effectiveTarget then
            None
        elif (tryTranslateValueComparison (eval ctx) m target args).IsSome then
            (tryTranslateValueComparison (eval ctx) m target args).Value ()
        elif (m.Name = "IsNull" || m.Name = "isNull") && args.Length = 1 then
            eval ctx args.Head
            |> Option.orElseWith (fun () -> tryResolveEntityNullTarget ctx args.Head)
            |> Option.map (fun s -> ScalarExpr.Unary(UnaryOp.IsNull, s))
        // `ReferenceEquals(x, null)`, as F# may ask whether a joined row is there; of two objects it is no question for the engine.
        elif m.Name = "ReferenceEquals" && m.DeclaringType = typeof<obj> && args.Length = 2 && List.exists isNullConstantExpr args then
            let value = if isNullConstantExpr args.[1] then args.[0] else args.[1]
            eval ctx value
            |> Option.orElseWith (fun () -> tryResolveEntityNullTarget ctx value)
            |> Option.map (fun s -> ScalarExpr.Unary(UnaryOp.IsNull, s))
        elif args.Length = 1 && (optionTest m).IsSome then
            eval ctx args.Head
            |> Option.orElseWith (fun () -> tryResolveEntityNullTarget ctx args.Head)
            |> Option.map (fun s -> ScalarExpr.Unary((if (optionTest m).Value then UnaryOp.IsNotNull else UnaryOp.IsNull), s))
        // The case of an option, which its patterns test: 0 for None, 1 for Some.
        elif args.Length = 1 && m.Name = "GetTag" && isOptionType m.DeclaringType then
            eval ctx args.Head
            |> Option.orElseWith (fun () -> tryResolveEntityNullTarget ctx args.Head)
            |> Option.map (fun x ->
                ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, x), ScalarExpr.Literal(LiteralValue.Int32 0), ScalarExpr.Literal(LiteralValue.Int32 1)))
        // Some x: the option's column holds x itself; not an option of an option, whose Some None that would read as None.
        elif args.Length = 1 && (m.Name = "Some" || m.Name = "NewValueSome") && isOptionType m.DeclaringType then
            if isOptionType args.Head.Type then None else eval ctx args.Head
        elif isIntegerPower m then
            match args[args.Length - 2], PartialEvaluator.tryEvaluate args[args.Length - 1] with
            | x, Some(:? int as n) when n >= 1 && n <= maxExpandedExponent -> eval ctx x |> Option.bind (fun s -> translateIntegerPower s x.Type n)
            | _ -> None
        elif isOptionDefaultValue m && args.Length = 2 then
            match eval ctx args.[1], eval ctx args.[0] with
            | Some value, Some ifNone -> Some(ScalarExpr.Coalesce [ value; ifNone ])
            | _ -> None
        // x.ToString() and x.ToString(culture) of a number, bool, date or time: .NET's text under the current culture
        // (or the one given). A Nullable's null is "".
        elif
            m.Name = "ToString"
            && not (isNull target)
            && isTextType target.Type
            && (match args with
                | [] -> true
                | [ provider ] -> provider.Type = typeof<IFormatProvider> || provider.Type = typeof<CultureInfo>
                | _ -> false)
        then
            let culture =
                match args with
                | [ provider ] -> tryCultureOf provider
                | _ -> Some CultureInfo.CurrentCulture
            match culture, eval ctx target with
            | Some culture, Some value ->
                asDotNetText culture target.Type value
                |> Option.map (fun text ->
                    if isNull (Nullable.GetUnderlyingType target.Type) then text
                    else ScalarExpr.Coalesce [ text; ScalarExpr.Literal(LiteralValue.String "") ])
            | _ -> None
        elif not (isNull effectiveTarget) && m.Name = "Shift" then
            translateShiftMethod eval ctx effectiveTarget effectiveArgs
        // A sequence listed is the same list (also F#'s List.ofSeq, Array.ofSeq); not F#'s Option.toList, whose target is an option.
        elif
            (m.Name = "ToArray" || m.Name = "ToList" || m.Name = "AsEnumerable"
             || m.Name = "OfSeq" && isNull target && (m.DeclaringType.Name = "ListModule" || m.DeclaringType.Name = "ArrayModule"))
            && effectiveArgs.IsEmpty
            && not (isNull effectiveTarget)
            && not (isOptionType effectiveTarget.Type)
            && not (isNull (ClrTypeHelper.TryGetEnumerableElementType effectiveTarget.Type))
        then
            eval ctx effectiveTarget

        elif not (isNull effectiveTarget) && m.Name = "Diff" then
            translateDiffMethod eval ctx effectiveTarget effectiveArgs

        elif not (isNull effectiveTarget) && m.Name = "Over" then
            translateOverMethod eval ctx effectiveTarget effectiveArgs

        elif not (isNull effectiveTarget) && m.Name = "Rank" then
            translateRankMethod eval ctx effectiveTarget effectiveArgs

        elif not (isNull effectiveTarget) && m.Name = "PctChange" then
            translatePctChangeMethod eval ctx effectiveTarget effectiveArgs

        elif not (isNull effectiveTarget) && m.Name = "Quantile" then
            translateQuantileMethod eval ctx effectiveTarget effectiveArgs

        elif
            not (isNull effectiveTarget)
            && (m.Name = "Interpolate" || m.Name = "InterpolateBy")
        then
            translateInterpolateMethod eval ctx m effectiveTarget effectiveArgs

        elif
            not (isNull effectiveTarget)
            && (m.Name = "CumSum"
                || m.Name = "CumMax"
                || m.Name = "CumMin"
                || m.Name = "CumProd"
                || m.Name = "CumCount")
        then
            translateCumulativeMethod eval ctx m effectiveTarget effectiveArgs

        elif m.DeclaringType = typeof<Regex> && isNull target && m.Name = "Escape" then
            match args with
            | [ strExpr ] ->
                eval ctx strExpr |> Option.map (fun s -> ScalarExpr.Function(ScalarFunction.RegexEscape, [ s ], LogicalTypes.String))
            | _ -> None

        elif isNull target && m.DeclaringType = typeof<Enum> then
            translateEnumStatic eval ctx m args

        elif
            m.DeclaringType = typeof<Convert>
            && (match args with
                | value :: _ -> (unboxed value).Type <> value.Type && (ClrTypeHelper.UnwrapCoreType (unboxed value).Type).IsEnum
                | [] -> false)
        then
            translateEnumConvertCall eval ctx m args

        // (What is not told in full is .NET's own call.)
        elif managedEngine () && TextReadings.isReading m args then
            TextReadings.translate (eval ctx) m args |> Option.map (convertNullDefault eval ctx m args)

        elif
            m.DeclaringType = typeof<Convert>
            || (isNull target && (m.Name = "Parse" || m.Name = "TryParse"))
        then
            match translateConversionOrParseMethod eval ctx m target args with
            | Some s -> Some(convertNullDefault eval ctx m args s)
            | None ->
                if m.DeclaringType = typeof<DateTime> || m.DeclaringType = typeof<DateOnly> || m.DeclaringType = typeof<TimeOnly> then
                    translateTemporalMethod eval ctx m target args
                else
                    None

        // (Turkish, Azerbaijani and Lithuanian have capitals of their own, and Dutch writes IJ: those run in .NET.)
        elif m.DeclaringType = typeof<TextInfo> && m.Name = "ToTitleCase" then
            match PartialEvaluator.tryEvaluate target, args with
            | Some(:? TextInfo as info), [ strExpr ] when not (List.contains (info.CultureName.Split('-').[0]) [ "tr"; "az"; "lt"; "nl" ]) ->
                eval ctx strExpr |> Option.map (fun s -> ScalarExpr.Function(ScalarFunction.ToTitlecase, [ s ], LogicalTypes.String))
            | _ -> None

        // MD5.HashData(bytes) and its like, of a byte[]: most often Encoding.UTF8.GetBytes(text).
        elif isNull target && m.Name = "HashData" && (digestOf m.DeclaringType).IsSome then
            match args with
            | [ bytes ] when bytes.Type = typeof<byte[]> ->
                eval ctx bytes |> Option.map (fun b -> ScalarExpr.Function(ScalarFunction.Digest (digestOf m.DeclaringType).Value, [ b ], LogicalTypes.Binary))
            | _ -> None

        elif not (isNull m.DeclaringType) && typeof<Encoding>.IsAssignableFrom m.DeclaringType && m.Name = "GetBytes" && isUtf8 target then
            match args with
            | [ strExpr ] when strExpr.Type = typeof<string> -> eval ctx strExpr |> Option.map (fun s -> ScalarExpr.Cast(s, LogicalTypes.Binary, false))
            | _ -> None

        elif not (isNull m.DeclaringType) && typeof<Encoding>.IsAssignableFrom m.DeclaringType && m.Name = "GetByteCount" then
            // Strings are stored as UTF-8, so only that encoding has a native byte count; any other runs as a UDF.
            match args with
            | [ strExpr ] when strExpr.Type = typeof<string> && isUtf8 target ->
                eval ctx strExpr |> Option.map (fun s -> ScalarExpr.Function(ScalarFunction.LenBytes, [ s ], LogicalTypes.UInt32))
            | _ -> None

        elif m.DeclaringType = typeof<Enumerable> && isNull target then
            match m.Name, args with
            | "Take", [ strExpr; countExpr ] when countExpr.Type = typeof<int> && isTextChars strExpr ->
                match eval ctx strExpr, eval ctx countExpr with
                | Some strS, Some countS -> Some(ScalarExpr.Function(ScalarFunction.Head, [ strS; elementCount countS ], LogicalTypes.String))
                | _ -> None

            | "TakeLast", [ strExpr; countExpr ] when countExpr.Type = typeof<int> && isTextChars strExpr ->
                match eval ctx strExpr, eval ctx countExpr with
                | Some strS, Some countS -> Some(ScalarExpr.Function(ScalarFunction.Tail, [ strS; elementCount countS ], LogicalTypes.String))
                | _ -> None

            | "Reverse", [ strExpr ] when isTextChars strExpr ->
                eval ctx strExpr |> Option.map (fun s -> ScalarExpr.Function(ScalarFunction.Reverse, [ s ], LogicalTypes.String))

            | _ -> None

        elif m.Name = "StrReverse" && isNull target && args.Length = 1 && args.[0].Type = typeof<string> then
            eval ctx args.[0] |> Option.map (fun s -> ScalarExpr.Function(ScalarFunction.Reverse, [ s ], LogicalTypes.String))

        elif m.DeclaringType = typeof<char> && isNull target then
            match m.Name, args with
            | ("ToUpper" | "ToUpperInvariant"), [ charExpr ] ->
                eval ctx charExpr |> Option.map (fun s -> ScalarExpr.Function(ScalarFunction.ToUpper, [ s ], LogicalTypes.String))
            | ("ToLower" | "ToLowerInvariant"), [ charExpr ] ->
                eval ctx charExpr |> Option.map (fun s -> ScalarExpr.Function(ScalarFunction.ToLower, [ s ], LogicalTypes.String))
            | _ -> translateCharClassification (eval ctx) m args

        elif
            m.DeclaringType = typeof<string>
            || not (isNull target) && target.Type = typeof<string>
        then
            translateStringMethod eval ctx m target args

        elif
            m.DeclaringType = typeof<DateTime>
            || m.DeclaringType = typeof<DateOnly>
            || m.DeclaringType = typeof<TimeOnly>
            || m.DeclaringType = typeof<TimeSpan> && isNull target
            || not (isNull target) && ClrTypeHelper.IsTemporalType target.Type
        then
            translateTemporalMethod eval ctx m target args

        elif m.DeclaringType = typeof<NonNullKey> then
            eval ctx args.Head |> Option.map ScalarExprOps.nonNull

        elif m.DeclaringType = typeof<NonNegative> then
            eval ctx args.Head |> Option.map ScalarExprOps.nonNegative

        elif isNumericDeclaringType m.DeclaringType && isNull target then
            translateNumericMethod (eval ctx) m args

        elif (m.DeclaringType = typeof<float> || m.DeclaringType = typeof<float32>) && (m.Name = "IsNegative" || m.Name = "IsPositive") then
            tryTranslateSignTest (eval ctx) m args

        elif isFloatingClassification m then
            translateFloatingClassification (eval ctx) m args

        elif
            m.Name = "Sum"
            || m.Name = "Mean"
            || m.Name = "Average"
            || m.Name = "Min"
            || m.Name = "Max"
            || m.Name = "Count"
            || m.Name = "Median"
            || m.Name = "First"
            || m.Name = "Last"
            || m.Name = "Std"
            || m.Name = "StdDev"
            || m.Name = "Var"
            || m.Name = "Variance"
        then
            translateReductionMethod eval ctx m target args

        elif not (isNull target) && (enumReceiver target).IsSome then
            translateEnumMethod eval ctx m (enumReceiver target).Value args

        // x.ToString("F2"), ("N2"), ("E2"), ("G3") and ("R") of a double or float: a shim kernel writes .NET's digits
        // (DotNetText.tryFixedPoint, tryScientific).
        elif
            not (isNull target)
            && m.Name = "ToString"
            && (target.Type = typeof<double> || target.Type = typeof<float32>)
            && (match args with
                | format :: provider -> format.Type = typeof<string> && provider.Length <= 1
                | [] -> false)
        then
            let culture = match args.Tail with [ p ] -> tryCultureOf p | _ -> Some CultureInfo.CurrentCulture
            match eval ctx target, culture, PartialEvaluator.tryEvaluate args.Head with
            | Some v, Some culture, Some(:? string as format) ->
                tryFixedPoint culture target.Type format v
                |> Option.orElseWith (fun () -> tryScientific culture target.Type format v)
                |> Option.orElseWith (fun () -> tryCustomNumber culture target.Type format v)
            | _ -> None

        // x.ToString("D") and "D<n>" of an integer: its digits padded with zeros to n, after the culture's negative sign.
        // "X" / "x" and "X<n>": its hexadecimal digits (a negative value's two's complement in its type's width) padded
        // with zeros to n, the same in every culture. "F<n>" and "N<n>" as DotNetText.tryFixedPoint writes them.
        elif
            not (isNull target)
            && m.Name = "ToString"
            && List.contains target.Type [ typeof<sbyte>; typeof<byte>; typeof<int16>; typeof<uint16>; typeof<int>; typeof<uint32>; typeof<int64>; typeof<uint64> ]
            && (match args with
                | format :: provider -> format.Type = typeof<string> && provider.Length <= 1
                | [] -> false)
        then
            let culture = match args.Tail with [ p ] -> tryCultureOf p | _ -> Some CultureInfo.CurrentCulture
            let format =
                match PartialEvaluator.tryEvaluate args.Head with
                | Some(:? string as f) when f.Length >= 1 && "DdXx".Contains f.[0] ->
                    if f.Length = 1 then Some(f.[0], 0)
                    else
                        match Int32.TryParse(f.AsSpan 1, NumberStyles.None, CultureInfo.InvariantCulture) with
                        | true, n when n <= 64 -> Some(f.[0], n)
                        | _ -> None
                | _ -> None
            let padded (width: int) (digits: ScalarExpr) =
                if width <= 1 then digits
                else ScalarExpr.Function(ScalarFunction.PadStart, [ digits; ScalarExpr.Literal(LiteralValue.Int32 width); ScalarExpr.Literal(LiteralValue.String "0") ], LogicalTypes.String)
            let fixedPoint =
                match PartialEvaluator.tryEvaluate args.Head with
                | Some(:? string as f) when f.Length >= 1 && "FfNnPp".Contains f.[0] -> Some f
                | _ -> None
            let custom =
                match PartialEvaluator.tryEvaluate args.Head with
                | Some(:? string as f) when f.Length >= 1 && not (isStandardNumberFormat f) -> Some f
                | _ -> None
            match eval ctx target, culture, format with
            | Some v, Some culture, _ when custom.IsSome -> tryCustomNumber culture target.Type custom.Value v
            | Some v, Some culture, _ when fixedPoint.IsSome -> tryFixedPoint culture target.Type fixedPoint.Value v
            | Some v, _, Some(('X' | 'x') as letter, width) ->
                Some(padded width (ScalarExpr.Function(ScalarFunction.IntegerHex(letter = 'X'), [ v ], LogicalTypes.String)))
            | Some v, Some culture, Some(_, width) ->
                let text = ScalarExpr.Cast(v, LogicalTypes.String, false)
                let negative = ScalarExpr.Binary(BinaryOp.StartsWith, text, ScalarExpr.Literal(LiteralValue.String "-"))
                let digits = ScalarExpr.Conditional(negative, ScalarExpr.Function(ScalarFunction.Slice, [ text; ScalarExpr.Literal(LiteralValue.Int64 1L); ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Int64) ], LogicalTypes.String), text)
                Some(ScalarExpr.Conditional(negative, ScalarExpr.Binary(BinaryOp.StringConcat, ScalarExpr.Literal(LiteralValue.String culture.NumberFormat.NegativeSign), padded width digits), padded width digits))
            | _ -> None

        elif not (isNull target) && target.Type = typeof<decimal> then
            match m.Name, args with
            | "ToString", [] ->
                eval ctx target
                |> Option.bind (tryTranslateCast typeof<string>)

            | "ToString", formatExpr :: provider when formatExpr.Type = typeof<string> && provider.Length <= 1 ->
                let culture = match provider with [ p ] -> tryCultureOf p | _ -> Some CultureInfo.CurrentCulture
                match eval ctx target, culture, PartialEvaluator.tryEvaluate formatExpr with
                | Some t, Some culture, Some(:? string as format) ->
                    tryFixedPoint culture typeof<decimal> format t |> Option.orElseWith (fun () -> tryCustomNumber culture typeof<decimal> format t)
                | _ -> None
            | _ -> None

        else
            None