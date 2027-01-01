namespace Kaminari.Samidare

open Kaminari.Samidare
open Kaminari.Samidare.IR
open System
open System.Globalization
open System.Linq.Expressions
open System.Reflection
open Kaminari.Sazanami.Data.Udf
open Kaminari.Sazanami.Marshalling
open Kaminari.Samidare.Config

[<AutoOpen>]
module internal OperatorAndUdfTranslator =

    /// The ScalarExpr of a binary operator over translated operands, or None for an operator without one.
    let internal tryTranslateBinary (nodeType: ExpressionType) (left: ScalarExpr) (right: ScalarExpr) : ScalarExpr option =
        match nodeType with
        | ExpressionType.Equal -> Some(ScalarExpr.Binary(BinaryOp.Eq, left, right))
        | ExpressionType.NotEqual -> Some(ScalarExpr.Binary(BinaryOp.NotEq, left, right))
        | ExpressionType.GreaterThan -> Some(ScalarExpr.Binary(BinaryOp.Gt, left, right))
        | ExpressionType.GreaterThanOrEqual -> Some(ScalarExpr.Binary(BinaryOp.GtEq, left, right))
        | ExpressionType.LessThan -> Some(ScalarExpr.Binary(BinaryOp.Lt, left, right))
        | ExpressionType.LessThanOrEqual -> Some(ScalarExpr.Binary(BinaryOp.LtEq, left, right))
        | ExpressionType.Add -> Some(ScalarExpr.Binary(BinaryOp.Add, left, right))
        | ExpressionType.Subtract -> Some(ScalarExpr.Binary(BinaryOp.Subtract, left, right))
        | ExpressionType.Multiply -> Some(ScalarExpr.Binary(BinaryOp.Multiply, left, right))
        | ExpressionType.Divide -> Some(ScalarExpr.Binary(BinaryOp.Divide, left, right))
        | ExpressionType.Modulo -> Some(ScalarExpr.Binary(BinaryOp.Modulo, left, right))
        | ExpressionType.Power -> Some(ScalarExpr.Binary(BinaryOp.Power, left, right))
        | ExpressionType.And
        | ExpressionType.AndAlso -> Some(ScalarExpr.Binary(BinaryOp.And, left, right))
        | ExpressionType.Or
        | ExpressionType.OrElse -> Some(ScalarExpr.Binary(BinaryOp.Or, left, right))
        | ExpressionType.ExclusiveOr -> Some(ScalarExpr.Binary(BinaryOp.Xor, left, right))
        | ExpressionType.Coalesce -> Some(ScalarExpr.Coalesce [ left; right ])
        | _ -> None

    let internal translateUnary (nodeType: ExpressionType) (operand: ScalarExpr) : ScalarExpr option =
        match nodeType with
        | ExpressionType.Not -> Some(ScalarExpr.Unary(UnaryOp.Not, operand))
        | ExpressionType.Negate
        | ExpressionType.NegateChecked -> Some(ScalarExpr.Unary(UnaryOp.Negate, operand))
        | ExpressionType.UnaryPlus -> Some operand
        | _ -> None


    let private isDecimalClrType (t: Type) = (match Nullable.GetUnderlyingType t with null -> t | u -> u) = typeof<decimal>

    /// Whether every value of the integral type `source` is one of `target` (a checked conversion between them is a
    /// plain one).
    let private holdsEveryValue (target: Type) (source: Type) =
        let core (t: Type) = match Nullable.GetUnderlyingType t with null -> t | u -> u
        let struct (targetLeast, targetGreatest), struct (sourceLeast, sourceGreatest) = integerBounds (core target), integerBounds (core source)
        Convert.ToDecimal targetLeast <= Convert.ToDecimal sourceLeast && Convert.ToDecimal sourceGreatest <= Convert.ToDecimal targetGreatest

    /// An integer type (or Nullable of one), excluding enums.
    let private isIntegralClrType (t: Type) =
        let core = match Nullable.GetUnderlyingType t with null -> t | u -> u
        not core.IsEnum
        && (match Type.GetTypeCode core with
            | TypeCode.SByte | TypeCode.Byte | TypeCode.Int16 | TypeCode.UInt16
            | TypeCode.Int32 | TypeCode.UInt32 | TypeCode.Int64 | TypeCode.UInt64 -> true
            | _ -> false)

    /// Checked integer arithmetic (`checked(x + 1)`, `checked(-x)`) of type `resultType`: computed in a type that holds every
    /// result (Int64 for int and narrower, DECIMAL(38,0) for uint, long and ulong), then narrowed back by CheckedNarrow, which throws
    /// OverflowException where .NET does. A product of two ulongs may have 39 digits: that fails as an overflow too, which the managed
    /// engine looks at on the rows of the narrowing's guard alone (another one may not: None).
    let private checkedIntegral (op: ExpressionType) (resultType: Type) (compute: (ScalarExpr -> ScalarExpr) -> ScalarExpr) : ScalarExpr option =
        let core = ClrTypeHelper.UnwrapCoreType resultType
        let wide =
            match Type.GetTypeCode core with
            | TypeCode.SByte | TypeCode.Byte | TypeCode.Int16 | TypeCode.UInt16 | TypeCode.Int32 -> Some LogicalTypes.Int64
            | TypeCode.UInt32 | TypeCode.Int64 -> Some(LogicalTypes.decimalOf 38 0)
            | TypeCode.UInt64 when op <> ExpressionType.MultiplyChecked || managedEngine () -> Some(LogicalTypes.decimalOf 38 0)
            | _ -> None
        Option.map2
            (fun wide target -> ScalarExprOps.checkedNarrow target ScalarExprOps.unguarded (compute (fun e -> ScalarExpr.Cast(e, wide, false))))
            wide
            (LogicalTypes.tryOfClrType core)

    /// The operator `checked` arithmetic is without it, for operands that are no integers: a floating number does not overflow, and a decimal, a
    /// DateTime or a TimeSpan does so checked or not. (These another engine leaves to .NET, as it always did: it keeps fewer places.)
    let private unchecked (op: ExpressionType) (left: Type) (right: Type) : ExpressionType =
        if isIntegralClrType left && isIntegralClrType right then op
        elif not (managedEngine () || NaNSemantics.isFloatingClrType left && NaNSemantics.isFloatingClrType right) then op
        else
            match op with
            | ExpressionType.AddChecked -> ExpressionType.Add
            | ExpressionType.SubtractChecked -> ExpressionType.Subtract
            | ExpressionType.MultiplyChecked -> ExpressionType.Multiply
            | _ -> op

    /// `~x` of an integer of type `t`: its bits against ones in every place.
    let private complement (t: Type) (x: ScalarExpr) : ScalarExpr =
        let ones =
            match Type.GetTypeCode(ClrTypeHelper.UnwrapCoreType t) with
            | TypeCode.SByte -> LiteralValue.Int8 -1y
            | TypeCode.Byte -> LiteralValue.UInt8 Byte.MaxValue
            | TypeCode.Int16 -> LiteralValue.Int16 -1s
            | TypeCode.UInt16 -> LiteralValue.UInt16 UInt16.MaxValue
            | TypeCode.Int32 -> LiteralValue.Int32 -1
            | TypeCode.UInt32 -> LiteralValue.UInt32 UInt32.MaxValue
            | TypeCode.Int64 -> LiteralValue.Int64 -1L
            | _ -> LiteralValue.UInt64 UInt64.MaxValue
        ScalarExpr.Binary(BinaryOp.Xor, x, ScalarExpr.Literal ones)

    /// Translates with `guard` in effect: a UDF translated by `translate` in context `ctx` runs only on rows where
    /// the guard is true, as C# evaluates the right of `&&` / `||`, a `?:` branch and the right of `??` only when
    /// reached. (Whether it can be, currentUdfGuard says: of a long chain of conditions each is the guard of the next one, and few queries call a UDF.)
    let internal withUdfGuard (ctx: TranslationContext) (guard: ScalarExpr) (translate: unit -> 'T) : 'T =
        match CompilationScope.TryCurrent with
        | Some scope ->
            let saved = scope.UdfGuards
            scope.UdfGuards <- (box ctx, guard) :: saved
            try translate () finally scope.UdfGuards <- saved
        | _ -> translate ()

    /// The conjunction of the guards in effect for context `ctx`, if any: but for one that aggregates or reads a window, which is not usable row by row.
    let private currentUdfGuard (ctx: TranslationContext) : ScalarExpr option =
        let guards =
            match CompilationScope.TryCurrent with
            | Some scope -> scope.UdfGuards |> List.filter (fun (c, _) -> Object.Equals(c, box ctx)) |> List.map snd |> List.filter (fun guard -> not (ScalarExprOps.containsAggregation guard || ScalarExprOps.containsWindow guard)) |> List.rev
            | None -> []
        match guards with
        | [] -> None
        | first :: rest -> Some(rest |> List.fold (fun acc g -> ScalarExpr.Binary(BinaryOp.And, acc, g)) first)

    /// Combines the translated operands of a binary operator with C# semantics: C# null semantics for equality and
    /// lifted comparisons (NullSemantics), .NET NaN semantics (NaNSemantics), truncating integer division and
    /// decimal division. Shared by every translator that compiles a binary operator from its operands.
    /// `leftNaNType` and `rightNaNType` are the types that decide whether an operand can be NaN.
    let internal combineBinaryWithNaNTypes
        (leftNaNType: Type, rightNaNType: Type)
        (op: ExpressionType)
        (leftType: Type, leftS: ScalarExpr option)
        (rightType: Type, rightS: ScalarExpr option)
        (resultType: Type)
        : ScalarExpr option =
        let op = unchecked op leftType rightType
        let isComparison =
            match op with
            | ExpressionType.Equal | ExpressionType.NotEqual
            | ExpressionType.LessThan | ExpressionType.LessThanOrEqual
            | ExpressionType.GreaterThan | ExpressionType.GreaterThanOrEqual -> true
            | _ -> false
        if isComparison && resultType = typeof<Nullable<bool>> then
            None
        elif op = ExpressionType.Add && (leftType = typeof<string> || rightType = typeof<string>) then
            // Each operand as .NET's text of it; `leftType` and `rightType` are the operands' own (unboxed) types.
            let text (t: Type) (s: ScalarExpr option) = s |> Option.bind (asDotNetText CultureInfo.CurrentCulture t)
            match text leftType leftS, text rightType rightS with
            | Some l, Some r -> Some(ScalarExpr.Binary(BinaryOp.StringConcat, l, r))
            | _ -> None
        else
            match leftS, rightS with
            // A value known only at run time (a captured variable) that is null: C# `==` is a null check.
            | Some(ScalarExpr.Literal(LiteralValue.Null _)), Some other
            | Some other, Some(ScalarExpr.Literal(LiteralValue.Null _)) when op = ExpressionType.Equal || op = ExpressionType.NotEqual ->
                Some(ScalarExpr.Unary((if op = ExpressionType.Equal then UnaryOp.IsNull else UnaryOp.IsNotNull), other))
            // C# null semantics (EF Core's default, see NullSemantics): equality is two-valued, and a lifted
            // ordering comparison is false on a null operand.
            // .NET floating semantics (see NaNSemantics): comparisons involving NaN are false, `!=` true.
            | Some l, Some r when (op = ExpressionType.Equal || op = ExpressionType.NotEqual) && resultType = typeof<bool> ->
                NullSemantics.equality (op = ExpressionType.Equal) (leftType, l) (rightType, r)
                |> NaNSemantics.comparison op (leftNaNType, l) (rightNaNType, r)
                |> Some
            | Some l, Some r when
                op = ExpressionType.LessThan
                || op = ExpressionType.LessThanOrEqual
                || op = ExpressionType.GreaterThan
                || op = ExpressionType.GreaterThanOrEqual
                ->
                // The engine orders a Guid's bytes as stored, which is not the order of Guids.
                let l, r = if ScalarExprOps.isGuid leftType then ScalarExprOps.guidOrderKey l, ScalarExprOps.guidOrderKey r else l, r
                tryTranslateBinary op l r
                |> Option.map (NaNSemantics.comparison op (leftNaNType, l) (rightNaNType, r))
                |> Option.map (
                    if NullSemantics.isFSharpOptional leftType && not (NullSemantics.useRelationalNulls ()) then
                        NullSemantics.optionComparison op l r
                    else
                        NullSemantics.liftedComparison resultType [ leftType, l; rightType, r ])
            // .NET integer division truncates toward zero.
            | Some l, Some r when op = ExpressionType.Divide && isIntegralClrType leftType && isIntegralClrType rightType ->
                Some(ScalarExpr.Binary(BinaryOp.TruncatedDivide, l, r))
            // .NET decimal division keeps up to 28 significant digits; a fixed-point engine keeps the larger of the
            // operands' scales, so EnumResolution widens the dividend (to 18 places, as many as its digits leave room for).
            // A zero divisor gives null, as for integers (the engine raises on a decimal division by zero).
            | Some l, Some r when op = ExpressionType.Divide && (isDecimalClrType leftType || isDecimalClrType rightType) ->
                let divisor =
                    match r with
                    | ScalarExpr.Literal(LiteralValue.Decimal d) when d <> 0m -> r
                    | _ ->
                        ScalarExpr.Conditional(
                            ScalarExpr.Binary(BinaryOp.Eq, r, ScalarExpr.Literal(LiteralValue.Int32 0)),
                            ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Decimal),
                            r)
                Some(ScalarExpr.Function(ScalarFunction.DecimalQuotient, [ l; divisor ], LogicalTypes.Decimal))
            // A product of decimals keeps the larger of the operands' scales in the engine (`(c ? 0.125m : 0.25m) * 1.5m` gave
            // 0.188), .NET the places of both: EnumResolution picks the scale from the operands' types.
            | Some l, Some r when op = ExpressionType.Multiply && (isDecimalClrType leftType || isDecimalClrType rightType) ->
                Some(ScalarExpr.Function(ScalarFunction.DecimalProduct, [ l; r ], LogicalTypes.Decimal))
            | Some l, Some r when
                (op = ExpressionType.AddChecked || op = ExpressionType.SubtractChecked || op = ExpressionType.MultiplyChecked)
                && isIntegralClrType leftType && isIntegralClrType rightType
                ->
                let plain =
                    match op with
                    | ExpressionType.AddChecked -> BinaryOp.Add
                    | ExpressionType.SubtractChecked -> BinaryOp.Subtract
                    | _ -> BinaryOp.Multiply
                checkedIntegral op resultType (fun widen -> ScalarExpr.Binary(plain, widen l, widen r))
            | Some l, Some r when op = ExpressionType.Subtract && ClrTypeHelper.UnwrapCoreType leftType = typeof<TimeOnly> -> Some(TemporalConstruction.timeBetween l r)
            | Some l, Some r when op = ExpressionType.Divide && ClrTypeHelper.UnwrapCoreType leftType = typeof<TimeSpan> -> Some(TemporalConstruction.dividedSpan l rightType r)
            // `&` and `|` of integers are bitwise: both sides computed, never a condition (`&&` and `||` are And and Or).
            | Some l, Some r when (op = ExpressionType.And || op = ExpressionType.Or) && isIntegralClrType leftType && isIntegralClrType rightType ->
                Some(ScalarExpr.Binary((if op = ExpressionType.And then BinaryOp.BitAnd else BinaryOp.BitOr), l, r))
            | Some l, Some r -> tryTranslateBinary op l r
            | _ -> None

    /// `combineBinaryWithNaNTypes` with the operands' own types deciding.
    let internal combineBinary
        (op: ExpressionType)
        (leftType: Type, leftS: ScalarExpr option)
        (rightType: Type, rightS: ScalarExpr option)
        (resultType: Type)
        : ScalarExpr option =
        combineBinaryWithNaNTypes (leftType, rightType) op (leftType, leftS) (rightType, rightS) resultType

    /// The type deciding whether an operand can be NaN: a floating value converted from a non-floating one (a
    /// decimal or integer column cast to double) cannot be, so such an operand answers with its source type.
    let rec private nanType (e: Expression) : Type =
        match e with
        | :? UnaryExpression as u when
            (u.NodeType = ExpressionType.Convert || u.NodeType = ExpressionType.ConvertChecked)
            && NaNSemantics.isFloatingClrType u.Type
            ->
            let source = nanType u.Operand
            if NaNSemantics.isFloatingClrType source then e.Type else source
        | _ -> e.Type

    let private isChar (t: Type) = t = typeof<char> || t = typeof<Nullable<char>>

    /// The operands of a comparison of characters, which C# compares as ints (`(int)x.C == 97`), as characters: they are
    /// stored as text, whose order is theirs.
    let internal asCharacters (op: ExpressionType) (left: Expression) (right: Expression) : Expression * Expression =
        // The character under the conversions, to int and from there to int?.
        let rec converted (e: Expression) : Expression option =
            match e with
            | :? UnaryExpression as u when u.NodeType = ExpressionType.Convert -> if isChar u.Operand.Type then Some u.Operand else converted u.Operand
            | _ -> None
        let character (e: Expression) : Expression option =
            match e with
            | :? ConstantExpression as c when isNull c.Value -> Some(Expression.Constant(null, typeof<Nullable<char>>))
            | :? ConstantExpression as c when (c.Value :? int) && unbox<int> c.Value >= 0 && unbox<int> c.Value <= int Char.MaxValue ->
                Some(Expression.Constant(char (unbox<int> c.Value), typeof<char>))
            | _ -> converted e
        let converts (e: Expression) = (converted e).IsSome
        match op with
        | ExpressionType.Equal | ExpressionType.NotEqual
        | ExpressionType.LessThan | ExpressionType.LessThanOrEqual
        | ExpressionType.GreaterThan | ExpressionType.GreaterThanOrEqual when converts left || converts right ->
            match character left, character right with
            | Some l, Some r -> l, r
            | _ -> left, right
        | _ -> left, right

    let internal translateBinaryExpr
        (eval: ScalarExprEvaluator)
        (ctx: TranslationContext)
        (op: ExpressionType)
        (left: Expression)
        (right: Expression)
        (resultType: Type)
        : ScalarExpr option =
        let op = unchecked op left.Type right.Type
        let left, right = asCharacters op left right
        // Two C# arrays or Lists are equal where they are one object: no two rows' are, which the engine (comparing their
        // elements) does not know. A comparison with null is a null test.
        let isReferenceList (t: Type) = (t.IsArray && t <> typeof<byte[]>) || (t.IsGenericType && t.GetGenericTypeDefinition() = typedefof<System.Collections.Generic.List<_>>)
        if (op = ExpressionType.Equal || op = ExpressionType.NotEqual)
           && (isReferenceList left.Type || isReferenceList right.Type)
           && not (isNullConstantExpr left || isNullConstantExpr right) then
            let scope = CompilationScope.Current
            if scope.FallbackReason.IsNone then
                let operator = if op = ExpressionType.Equal then "==" else "!="
                scope.FallbackReason <-
                    Some $"'{left} {operator} {right}' compares arrays or Lists by reference, which the engine does not: compare their elements (SequenceEqual), or insert '.AsEnumerable()' before the step to run it in .NET."
            None
        else
        let translateNullCheckTarget targetExpr =
            eval ctx targetExpr
            |> Option.orElseWith (fun () -> tryResolveEntityNullTarget ctx targetExpr)

        let isComparison =
            match op with
            | ExpressionType.Equal | ExpressionType.NotEqual
            | ExpressionType.LessThan | ExpressionType.LessThanOrEqual
            | ExpressionType.GreaterThan | ExpressionType.GreaterThanOrEqual -> true
            | _ -> false

        // A comparison lifted to null (`bool?` result, SQL three-valued logic) comes only from hand-built or
        // VB expression trees; it is not translated natively (see SEMANTICS.md).
        if isComparison && resultType = typeof<Nullable<bool>> then
            None
        elif op = ExpressionType.NotEqual && isNullConstantExpr right then
            translateNullCheckTarget left |> Option.map (fun x -> ScalarExpr.Unary(UnaryOp.IsNotNull, x))
        elif op = ExpressionType.NotEqual && isNullConstantExpr left then
            translateNullCheckTarget right |> Option.map (fun x -> ScalarExpr.Unary(UnaryOp.IsNotNull, x))
        elif op = ExpressionType.Equal && isNullConstantExpr right then
            translateNullCheckTarget left |> Option.map (fun x -> ScalarExpr.Unary(UnaryOp.IsNull, x))
        elif op = ExpressionType.Equal && isNullConstantExpr left then
            translateNullCheckTarget right |> Option.map (fun x -> ScalarExpr.Unary(UnaryOp.IsNull, x))
        elif op = ExpressionType.LeftShift then
            match eval ctx left, PartialEvaluator.tryEvaluate right with
            | Some leftS, Some nVal ->
                try
                    // C# takes the count modulo the width (x << 33 of an int is x << 1).
                    let n = Convert.ToInt32 nVal &&& (if left.Type = typeof<int64> || left.Type = typeof<uint64> then 63 else 31)
                    let dt = (LogicalTypes.tryOfClrType left.Type) |> Option.defaultValue LogicalType.Unknown
                    Some(ScalarExpr.Function(ScalarFunction.BitLeftShift, [ leftS; ScalarExpr.Literal(LiteralValue.Int32 n) ], dt))
                with ConversionFailure ->
                    None
            | _ -> None

        elif op = ExpressionType.RightShift then
            match eval ctx left, PartialEvaluator.tryEvaluate right with
            | Some leftS, Some nVal ->
                try
                    // C# takes the count modulo the width (x << 33 of an int is x << 1).
                    let n = Convert.ToInt32 nVal &&& (if left.Type = typeof<int64> || left.Type = typeof<uint64> then 63 else 31)
                    let dt = (LogicalTypes.tryOfClrType left.Type) |> Option.defaultValue LogicalType.Unknown
                    Some(ScalarExpr.Function(ScalarFunction.BitRightShift, [ leftS; ScalarExpr.Literal(LiteralValue.Int32 n) ], dt))
                with ConversionFailure ->
                    None
            | _ -> None
        // String concatenation (+): each operand as .NET's text of it (ToString under the current culture).
        elif
            op = ExpressionType.Add
            && (left.Type = typeof<string> || right.Type = typeof<string>)
        then
            let text (e: Expression) = eval ctx e |> Option.bind (asDotNetText CultureInfo.CurrentCulture (operandTextType e))
            match text left, text right with
            | Some l, Some r -> Some(ScalarExpr.Binary(BinaryOp.StringConcat, l, r))
            | _ -> None
        else
            // C# evaluates the right of `&&` / `||` / `??` only when the left does not decide the result.
            let leftS = eval ctx left
            let rightS =
                match op, leftS with
                | ExpressionType.AndAlso, Some l -> withUdfGuard ctx l (fun () -> eval ctx right)
                | ExpressionType.OrElse, Some l -> withUdfGuard ctx (ScalarExpr.Unary(UnaryOp.Not, l)) (fun () -> eval ctx right)
                | ExpressionType.Coalesce, Some l -> withUdfGuard ctx (ScalarExpr.Unary(UnaryOp.IsNull, l)) (fun () -> eval ctx right)
                | _ -> eval ctx right
            combineBinaryWithNaNTypes (nanType left, nanType right) op (left.Type, leftS) (right.Type, rightS) resultType

    /// A conversion to or from an enum type. An enum operand becomes its underlying value and an enum target
    /// takes an underlying value, through EnumConvert nodes for enums stored as engine Enums; EnumResolution later
    /// fits them to the column representation. Boxing keeps the enum itself.
    let private translateEnumConvert (operandExpr: ScalarExpr) (operandType: Type) (targetType: Type) : ScalarExpr option =
        if targetType = typeof<obj> then
            Some operandExpr
        else
            let number, numberType =
                match ScalarExprOps.tryEnumUnderlyingType operandType, ScalarExprOps.tryEnumMapping operandType with
                | Some underlying, Some mapping ->
                    match operandExpr with
                    // The value of an enum made of a value (a DayOfWeek) is that value.
                    | ScalarExpr.EnumConvert(EnumConversion.FromValue, value, _) -> value, underlying
                    | _ -> ScalarExpr.EnumConvert(EnumConversion.ToValue, operandExpr, mapping), underlying
                | Some underlying, None -> operandExpr, underlying
                | None, _ -> operandExpr, ClrTypeHelper.UnwrapCoreType operandType

            match ScalarExprOps.tryEnumUnderlyingType targetType with
            | Some underlying ->
                let asUnderlying =
                    if numberType = underlying then Some number else tryTranslateCast underlying number

                match ScalarExprOps.tryEnumMapping targetType with
                | Some mapping -> asUnderlying |> Option.map (fun v -> ScalarExpr.EnumConvert(EnumConversion.FromValue, v, mapping))
                | None -> asUnderlying
            | None ->
                if ClrTypeHelper.UnwrapCoreType targetType = numberType then Some number
                else tryTranslateCast targetType number

    let internal translateUnaryExpr
        (eval: ScalarExprEvaluator)
        (ctx: TranslationContext)
        (op: ExpressionType)
        (operand: Expression)
        (targetType: Type)
        : ScalarExpr option =
        match op with
        // (A count is an unsigned number to the engine, whatever it was declared as: read as an object, that is said here.)
        | ExpressionType.Convert when HeldValue.isRead operand targetType ->
            let number = ClrTypeHelper.UnwrapCoreType targetType
            if number = typeof<int> || number = typeof<int64> then eval ctx operand |> Option.bind (tryTranslateCast targetType) else eval ctx operand
        | ExpressionType.Convert
        | ExpressionType.ConvertChecked when targetType = operand.Type || Nullable.GetUnderlyingType targetType = operand.Type ->
            eval ctx operand
        // A character is stored as text: its code (an int) and the character of a code are kernels'. To another number, the
        // code converts as an int does; a number converts to a char as to a ushort (wrapped, or null where checked .NET throws).
        | ExpressionType.Convert
        | ExpressionType.ConvertChecked when targetType <> typeof<obj> && isChar operand.Type && not (isChar targetType) ->
            let nullable = not (isNull (Nullable.GetUnderlyingType operand.Type))
            let core = ClrTypeHelper.UnwrapCoreType targetType
            if core = typeof<int> then
                eval ctx operand |> Option.map (fun c -> ScalarExpr.Function(ScalarFunction.CharCode, [ c ], LogicalTypes.Int32))
            elif core.IsPrimitive && core <> typeof<bool> && core <> typeof<nativeint> && core <> typeof<unativeint> || core = typeof<decimal> then
                let code = Expression.Convert(operand, (if nullable then typeof<Nullable<int>> else typeof<int>))
                eval ctx (Expression.MakeUnary(op, code, targetType))
            else
                None
        | ExpressionType.Convert
        | ExpressionType.ConvertChecked when targetType <> typeof<obj> && isChar targetType && not (isChar operand.Type) ->
            let source = ClrTypeHelper.UnwrapCoreType operand.Type
            if source.IsPrimitive && source <> typeof<bool> && source <> typeof<nativeint> && source <> typeof<unativeint> || source = typeof<decimal> then
                let nullable = not (isNull (Nullable.GetUnderlyingType targetType)) || not (isNull (Nullable.GetUnderlyingType operand.Type))
                let unit = Expression.MakeUnary(op, operand, (if nullable then typeof<Nullable<uint16>> else typeof<uint16>))
                eval ctx unit |> Option.map (fun code -> ScalarExpr.Function(ScalarFunction.CharOfCode, [ code ], LogicalTypes.String))
            else
                None
        // (E)Enum.Parse(typeof(E), text): the parse already gives the enum.
        | ExpressionType.Convert when
            (match operand with
             | :? MethodCallExpression as call ->
                 call.Method.DeclaringType = typeof<Enum>
                 && call.Method.Name = "Parse"
                 && not call.Method.IsGenericMethod
                 && call.Arguments.Count > 0
                 && (match call.Arguments.[0] with
                     | :? ConstantExpression as c -> obj.ReferenceEquals(c.Value, ClrTypeHelper.UnwrapCoreType targetType)
                     | _ -> false)
             | _ -> false)
            ->
            eval ctx operand
        | ExpressionType.Convert
        | ExpressionType.ConvertChecked when
            (ScalarExprOps.tryEnumUnderlyingType operand.Type).IsSome
            || (ScalarExprOps.tryEnumUnderlyingType targetType).IsSome
            ->
            eval ctx operand |> Option.bind (fun x -> translateEnumConvert x operand.Type targetType)
        // A checked conversion (checked((int)x)) to an integer type that does not hold every value of the operand's
        // (a narrower or other-signed integer, a floating value, which is truncated): the value, or null where .NET
        // throws OverflowException (out of range, NaN; see NarrowOrNull). A decimal converts so checked or not: its
        // explicit conversion (op_Explicit) truncates and throws out of range.
        | ExpressionType.Convert
        | ExpressionType.ConvertChecked when
            isIntegralClrType targetType
            && (if isDecimalClrType operand.Type then true
                elif op = ExpressionType.Convert then false
                elif isIntegralClrType operand.Type then not (holdsEveryValue targetType operand.Type)
                else NaNSemantics.isFloatingClrType operand.Type)
            ->
            let core = match Nullable.GetUnderlyingType targetType with null -> targetType | u -> u
            Option.map2
                (fun x t -> ScalarExpr.Function(ScalarFunction.NarrowOrNull, [ x ], t))
                (eval ctx operand)
                (LogicalTypes.tryOfClrType core)
        // .NET converts a floating value to an integer by truncating and saturating: NaN is 0, and values beyond
        // the range give MinValue / MaxValue (the engine's cast gives null for them). This holds for every integer
        // target, including the narrow ones, as in .NET 11 ((byte)-2.7 is 0, (byte)300.5 is 255); .NET 10 and
        // earlier went through int and wrapped, which the provider deliberately does not follow.
        | ExpressionType.Convert when NaNSemantics.isFloatingClrType operand.Type && isIntegralClrType targetType ->
            let target = match Nullable.GetUnderlyingType targetType with null -> targetType | u -> u
            let core = target
            let struct (least, greatest) = integerBounds core
            // The bounds are compared as doubles and produced as the target's own literals (long.MaxValue is not
            // a double, so casting the double bound back would overflow).
            let asDouble (v: obj) = ScalarExpr.Literal(LiteralValue.Float64(Convert.ToDouble v))
            let asTarget (v: obj) = ScalarExprOps.toLiteral v core
            eval ctx operand
            |> Option.bind (fun x ->
                tryTranslateCast core x
                |> Option.map (fun cast ->
                    ScalarExpr.Conditional(
                        ScalarExpr.Unary(UnaryOp.IsNan, x), asTarget (Convert.ChangeType(0, core)),
                        ScalarExpr.Conditional(
                            ScalarExpr.Binary(BinaryOp.GtEq, x, asDouble greatest), asTarget greatest,
                            ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.LtEq, x, asDouble least), asTarget least, cast)))))
            |> Option.bind (fun saturated -> if targetType = core then Some saturated else tryTranslateCast targetType saturated)
        | ExpressionType.Convert
        | ExpressionType.ConvertChecked ->
            eval ctx operand |> Option.bind (tryTranslateCast targetType)
        // checked(-x) of an integer throws for its least value, which has no opposite in the type.
        | ExpressionType.NegateChecked when isIntegralClrType operand.Type ->
            eval ctx operand |> Option.bind (fun x -> checkedIntegral op targetType (fun widen -> ScalarExpr.Unary(UnaryOp.Negate, widen x)))
        // (C# writes `~x` of an integer as a Not.)
        | ExpressionType.Not
        | ExpressionType.OnesComplement when isIntegralClrType operand.Type -> eval ctx operand |> Option.map (complement operand.Type)
        | _ -> eval ctx operand |> Option.bind (translateUnary op)

    // =========================================================================
    // 9b. Managed UDF Callback Translation (Tier 2 Pushdown)
    // =========================================================================

    let rec internal exprDependsOn (paramPredicate: string -> bool) (e: Expression) : bool =
        match e with
        | null -> false
        | :? ParameterExpression as p ->
            if isNull p.Name then false
            else paramPredicate p.Name
        | :? MemberExpression as m -> exprDependsOn paramPredicate m.Expression
        | :? MethodCallExpression as mc ->
            not (isNull mc.Object) && exprDependsOn paramPredicate mc.Object
            || mc.Arguments |> Seq.exists (exprDependsOn paramPredicate)
        | :? BinaryExpression as b ->
            exprDependsOn paramPredicate b.Left || exprDependsOn paramPredicate b.Right
        | :? UnaryExpression as u -> exprDependsOn paramPredicate u.Operand
        | :? ConditionalExpression as c ->
            exprDependsOn paramPredicate c.Test || exprDependsOn paramPredicate c.IfTrue || exprDependsOn paramPredicate c.IfFalse
        | :? InvocationExpression as inv ->
            exprDependsOn paramPredicate inv.Expression || (inv.Arguments |> Seq.exists (exprDependsOn paramPredicate))
        | :? NewArrayExpression as a -> a.Expressions |> Seq.exists (exprDependsOn paramPredicate)
        | :? NewExpression as n -> n.Arguments |> Seq.exists (exprDependsOn paramPredicate)
        | :? MemberInitExpression as made ->
            exprDependsOn paramPredicate made.NewExpression
            || made.Bindings |> Seq.exists (function :? MemberAssignment as a -> exprDependsOn paramPredicate a.Expression | _ -> true)
        | :? LambdaExpression as l ->
            exprDependsOn paramPredicate l.Body
        | :? ConstantExpression -> false
        | _ -> false

    let internal exprDependsOnParam (paramName: string) (e: Expression) : bool =
        exprDependsOn ((=) paramName) e

    /// Whether an expression reads the row: its parameters, or a column given by name (`__key_col_..`).
    let internal exprDependsOnContext (ctx: TranslationContext) (e: Expression) : bool =
        exprDependsOn (fun name -> ctx.ContainsParam name || name.StartsWith "__key_col_") e

    let internal replaceSubtrees (replacements: (Expression * Expression) list) (root: Expression) : Expression =
        let visitor =
            { new ExpressionVisitor() with
                override this.Visit(node: Expression) =
                    match replacements |> List.tryFind (fun (orig, _) -> Object.ReferenceEquals(orig, node)) with
                    | Some(_, repl) -> repl
                    | None -> base.Visit(node) }
        visitor.Visit(root)

    /// Checks whether a method belongs to the engine's own library or framework SDKs
    let internal isEngineMethod (m: MethodInfo) : bool =
        if isNull m || isNull m.DeclaringType then false
        else
            let asm = m.DeclaringType.Assembly
            asm = typeof<Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypeResolver>.Assembly
            || asm = typeof<TranslationContext>.Assembly
            // A predicate for a file reader is compiled without a query around it.
            || CompilationScope.TryCurrent |> Option.exists (fun scope -> scope.Backend.IsEngineType m.DeclaringType)

    /// Whether a method is the user's, or of a library of theirs: it is called, whatever its name. A method is known by its
    /// name (Sum, First, Rank, ...) only where .NET, F# or the engine declares it.
    let internal isUsersMethod (m: MethodInfo) : bool =
        not (isNull m.DeclaringType)
        && not (isEngineMethod m)
        && not (ExpressionPatterns.isOfDotNet m.DeclaringType.Assembly)

    /// Checks whether a method is an internal LINQ query operator or engine method
    let internal isInternalOrLinqMethod (m: MethodInfo) : bool =
        if isNull m || isNull m.DeclaringType then false
        else
            m.DeclaringType = typeof<System.Linq.Queryable>
            || isEngineMethod m && m.DeclaringType <> typeof<Kaminari.Sazanami.Data.Udf.NetValues>

    /// What a callback gives as a column takes it: a sequence (`IEnumerable<T>`, lazy and of any class) as an array, an F#
    /// option as its value or null, any other value as it is.
    let internal listed (expr: Expression) : Expression =
        if NullSemantics.isFSharpOptional expr.Type then
            let result = Expression.Variable(expr.Type, "result")
            let target = ClrTypeHelper.EnsureNullable(ClrTypeHelper.UnwrapCoreType expr.Type)
            Expression.Block([ result ], Expression.Assign(result, expr), ClrTypeHelper.BuildUnwrapExpression(result, expr.Type, target))
        elif expr.Type.IsGenericType && expr.Type.IsInterface && typeof<System.Collections.IEnumerable>.IsAssignableFrom expr.Type then
            match expr.Type.GetGenericTypeDefinition() with
            | t when t = typedefof<System.Collections.Generic.IEnumerable<_>> || t = typedefof<System.Linq.IOrderedEnumerable<_>> ->
                Expression.Call(typeof<System.Linq.Enumerable>, "ToArray", expr.Type.GetGenericArguments(), expr)
            | _ -> expr
        else
            expr

    /// Synthesizes and compiles a Func<obj, obj> delegate by replacing a single argument expression with a parameter.
    let internal compileSingleArgUdfDelegate (argExpr: Expression) (expr: Expression) : Func<obj, obj> =
        let inParam = Expression.Parameter(typeof<obj>, "input")
        let typedIn = Expression.Convert(inParam, argExpr.Type)
        let bodyWithParam = replaceSubtrees [ (argExpr, typedIn :> Expression) ] expr
        let boxedBody = Expression.Convert(bodyWithParam, typeof<obj>)
        let lambda = Expression.Lambda<Func<obj, obj>>(boxedBody, inParam)
        lambda.Compile()

    /// Synthesizes and compiles a Func<obj[], obj> delegate by replacing multiple argument expressions with array index accesses.
    let internal compileMultiArgUdfDelegate (dynArgs: (Expression * 'T) list) (expr: Expression) : Func<obj[], obj> =
        let inArrayParam = Expression.Parameter(typeof<obj[]>, "inputs")
        let replacements =
            dynArgs
            |> List.mapi (fun i (argExpr, _) ->
                let arrayIdx = Expression.ArrayIndex(inArrayParam, Expression.Constant(i))
                let typedIn = Expression.Convert(arrayIdx, argExpr.Type)
                argExpr, typedIn :> Expression)

        let bodyWithParams = replaceSubtrees replacements expr
        let boxedBody = Expression.Convert(bodyWithParams, typeof<obj>)
        let lambda = Expression.Lambda<Func<obj[], obj>>(boxedBody, inArrayParam)
        lambda.Compile()

    /// The row-dependent inputs a UDF over `a` reads. A value that cannot travel through a column (a dictionary)
    /// is not an input itself: the UDF computes it, from the inputs found beneath it.
    let rec private udfInputs (ctx: TranslationContext) (a: Expression) : Expression list =
        if isNull a || not (exprDependsOnContext ctx a) then
            []
        // A boxed value is read as the type it is of, which its column does not tell (a Guid's bytes, an enum's name).
        elif a.Type = typeof<obj> && a.NodeType = ExpressionType.Convert then
            udfInputs ctx (a :?> UnaryExpression).Operand
        // The arguments of string.Format and its kin beyond the third come as an object[].
        elif a.Type = typeof<obj array> && a.NodeType = ExpressionType.NewArrayInit then
            (a :?> NewArrayExpression).Expressions |> List.ofSeq |> List.collect (udfInputs ctx)
        elif not (ListTranslator.isDictionary a.Type || RegexTranslator.readsMatchCollection a) then
            [ a ]
        else
            let children: Expression list =
                match a with
                | :? MethodCallExpression as mc -> (if isNull mc.Object then [] else [ mc.Object ]) @ List.ofSeq mc.Arguments
                | :? InvocationExpression as inv -> inv.Expression :: List.ofSeq inv.Arguments
                | :? MemberExpression as m -> [ m.Expression ]
                | :? UnaryExpression as u -> [ u.Operand ]
                | :? ConditionalExpression as c -> [ c.Test; c.IfTrue; c.IfFalse ]
                | :? BinaryExpression as b -> [ b.Left; b.Right ]
                | _ -> []
            if children.IsEmpty then [ a ] else children |> List.collect (udfInputs ctx)

    /// What each parameter of a method is given: one of the call's inputs, or a value computed now; None where one is made of inputs within it, or has no value (a callback, which computes it for each row, fails then).
    let private argumentsOf (ctx: TranslationContext) (inputs: Expression list) (arguments: Expression list) : UserArgument list option =
        let given =
            arguments
            |> List.map (fun a ->
                match inputs |> List.tryFindIndex (fun i -> Object.ReferenceEquals(i, a)) with
                | Some index -> Some(UserArgument.Input index)
                | None when PartialEvaluator.isClosed a && not (exprDependsOnContext ctx a) ->
                    try Some(UserArgument.Value(PartialEvaluator.evaluateSubtree a)) with _ -> None
                | None -> None)

        if given |> List.forall Option.isSome then Some(List.choose id given) else None

    /// An input as a call takes it: an enum as its number, where the backend has no type of enums (which a callback reads itself); of a list of them each.
    let private evalStored (eval: ScalarExprEvaluator) (ctx: TranslationContext) (a: Expression) : ScalarExpr option =
        let numberOf (t: Type) =
            match ScalarExprOps.tryEnumUnderlyingType t with
            | Some underlying when not CompilationScope.Current.Backend.HasEnumType -> Some(if t.IsEnum then underlying else typedefof<Nullable<_>>.MakeGenericType underlying)
            | _ -> None
        match numberOf a.Type, Kaminari.Sazanami.Data.Udf.UserFunctions.ItemOf a.Type with
        | Some number, _ -> eval ctx (Expression.Convert(a, number))
        | None, null -> eval ctx a
        | None, item ->
            let element = ScalarExpr.Column ""
            match numberOf item |> Option.bind (translateEnumConvert element item) with
            | Some each when each <> element -> eval ctx a |> Option.map (fun list -> ScalarExpr.Function(ScalarFunction.ListEval, [ list; each ], LogicalTypes.ListOfUnknown))
            | _ -> eval ctx a

    /// The type of what a method called on the rows gives, as a backend that calls it itself stores it: several enums as their numbers, those within an object as their names.
    let rec internal storedType (t: Type) : LogicalType option =
        match LogicalTypes.tryOfClrType t, Kaminari.Sazanami.Data.Udf.UserFunctions.ItemOf t with
        | Some known, _ -> Some known
        | None, null when Kaminari.Sazanami.Data.Udf.UserFunctions.IsRecord t ->
            let fields =
                [ for m in Kaminari.Sazanami.Data.Building.RowLayout.Members t do
                      let given = match m with :? PropertyInfo as p -> p.PropertyType | m -> (m :?> FieldInfo).FieldType
                      m.Name, (if (ScalarExprOps.tryEnumMapping given).IsSome then Some LogicalTypes.String else storedType given) ]
            if fields |> List.forall (snd >> Option.isSome) then Some(LogicalType.StructOf [ for name, field in fields -> name, field.Value ]) else None
        | None, null -> ScalarExprOps.tryEnumUnderlyingType t |> Option.bind LogicalTypes.tryOfClrType
        | None, item -> storedType item |> Option.map LogicalType.ListOf

    /// What a method called gives, stored as `storedType` says, as the values of type `t`: enums, which leave it as their numbers, take their categories, so that an undefined value is an error.
    let private ofStored (t: Type) (udf: ScalarExpr) : ScalarExpr =
        let itemMapping =
            match Kaminari.Sazanami.Data.Udf.UserFunctions.ItemOf t with
            | null -> None
            | item -> ScalarExprOps.tryEnumMapping item
        match ScalarExprOps.tryEnumMapping t, itemMapping with
        | Some mapping, _ -> ScalarExpr.EnumConvert(EnumConversion.FromValue, udf, mapping)
        | None, Some mapping -> ScalarExpr.Function(ScalarFunction.ListEval, [ udf; ScalarExpr.EnumConvert(EnumConversion.FromValue, ScalarExpr.Column "", mapping) ], LogicalTypes.ListOfUnknown)
        | None, None -> udf

    /// `Window.Scan(seed, step, values...)`, over all rows until an Over gives it a window: the step a method with its state by reference (or any delegate of such a one), or a lambda from
    /// a state to the next one, which reads the row itself. None where a value it reads does not translate.
    let internal translateScan (eval: ScalarExprEvaluator) (ctx: TranslationContext) (args: Expression list) : ScalarExpr option =
        let refuse (message: string) : 'T = raise (InvalidQueryArgumentException("step", message))
        let seed, step, values = match args with seed :: step :: values -> seed, step, values | _ -> failwith "[Samidare Bug] A scan without a step."
        // (Another state is refused by the engine, as that of a delegate: this one's type is seen here.)
        if not (UserFunctions.IsState seed.Type) then
            refuse $"The state of Window.Scan is a {ClrTypeHelper.NameOf seed.Type}: it is a number, a text, a date or another single value, or a struct of those (a record struct), as an object would be shared by partitions that are gone through side by side."
        let scanned (name: string) (inputs: (Expression * ScalarExpr) list) (call: UserCall) (result: Type) =
            CompilationScope.Current.RecordCall(name, name, $"{name}: Window.Scan")
            let stored = storedType result |> Option.defaultValue LogicalType.Unknown
            Some(ofStored result (ScalarExpr.Window(ScalarExpr.Udf(name, List.map snd inputs, stored, UdfInvoker.Scan call), [], [], WindowFrame.Partition)))
        /// A struct made of the row (`new Stock(s.Position, 0)`), by its members.
        let ofMembers (made: Expression) : ScalarExpr option =
            match RowExpressions.tryExtractMemberBindings (ExpressionPatterns.unwrap made), storedType made.Type with
            | Some given, Some stored ->
                let members = Kaminari.Sazanami.Data.Building.RowLayout.Members made.Type |> List.ofSeq
                let named (name: string) (m: MemberInfo) = String.Equals(m.Name, name, StringComparison.OrdinalIgnoreCase)
                if given |> List.exists (fun (name, _) -> not (members |> List.exists (named name))) then None
                else
                    let fields =
                        [ for m in members do
                              let t = match m with :? PropertyInfo as p -> p.PropertyType | m -> (m :?> FieldInfo).FieldType
                              let value = match given |> List.tryFind (fun (name, _) -> named name m) with Some(_, e) -> e | None -> Expression.Constant((if t.IsValueType then Activator.CreateInstance t else null), t)
                              eval ctx value |> Option.map (fun value -> ScalarExpr.Alias(value, m.Name)) ]
                    if fields |> List.forall Option.isSome then Some(ScalarExpr.Function(ScalarFunction.AsStruct, List.choose id fields, stored)) else None
            | _ -> None
        let translated (reads: Expression list) =
            let one (e: Expression) =
                if obj.ReferenceEquals(e, seed) && not (ClrTypeHelper.IsScalarType e.Type) then ofMembers e |> Option.orElseWith (fun () -> evalStored eval ctx e) else evalStored eval ctx e
            let all = reads |> List.map (fun e -> one e |> Option.map (fun value -> e, value))
            if all |> List.forall Option.isSome then Some(List.choose id all) else None
        match ExpressionPatterns.unwrap step with
        | :? LambdaExpression as lambda ->
            let state = lambda.Parameters.[0]
            // The values of the row the body reads, and functions of a window, which .NET has none of. All else is .NET's to compute, where the body comes to it: `x.Count > 0 ? level + x.Sum / x.Count : level`.
            let reads = ResizeArray<Expression>()
            let sameAs (e: Expression) = reads |> Seq.tryFind (fun known -> known.Type = e.Type && known.ToString() = e.ToString())
            let isRead (e: Expression) =
                match e with
                | :? ParameterExpression -> true
                | :? MemberExpression as m -> not (isNull m.Expression) && not (ClrTypeHelper.IsScalarType m.Expression.Type) && not (exprDependsOn (fun name -> name = state.Name) m.Expression)
                | :? MethodCallExpression as call -> ValueWindows.isMarker call.Method
                | _ -> false
            let finder =
                { new ExpressionVisitor() with
                    override _.Visit node =
                        if isNull node || not (exprDependsOnContext ctx node) then node
                        elif not (ClrTypeHelper.IsScalarType node.Type && isRead node) then base.Visit node
                        else
                            if (sameAs node).IsNone then reads.Add node
                            node }
            finder.Visit lambda.Body |> ignore
            translated ((if exprDependsOnContext ctx seed then [ seed ] else []) @ List.ofSeq reads)
            |> Option.bind (fun inputs ->
                let ofSeed = inputs.Length - reads.Count
                let parameters = [ for e in reads -> Expression.Parameter e.Type ]
                let body =
                    { new ExpressionVisitor() with
                        override _.Visit node =
                            match (if isNull node then None else sameAs node) with
                            | Some read -> parameters.[reads.IndexOf read] :> Expression
                            | None -> base.Visit node }.Visit lambda.Body
                if not (PartialEvaluator.readsNothingBut (state :: parameters) body) then
                    refuse $"The step {lambda} of Window.Scan reads more of the row than single values: name the members it reads."
                let first = if ofSeed = 1 then UserArgument.Input 0 else UserArgument.Value(PartialEvaluator.evaluateSubtree seed)
                scanned "Scan" inputs
                    { Method = null
                      Arguments = Some(first :: List.init reads.Count (fun i -> UserArgument.Input(ofSeed + i)))
                      Body = body
                      Parameters = state :: parameters
                      ResultType = state.Type
                      IsGuarded = false } state.Type)
        | _ when not (PartialEvaluator.isClosed step) || exprDependsOnContext ctx step -> refuse $"The step of Window.Scan is the same for every row, and {step} reads the row."
        | _ ->
            match PartialEvaluator.evaluateSubtree step with
            | :? Delegate as target ->
                let called = UserFunctions.Called target
                translated (seed :: values |> List.filter (exprDependsOnContext ctx))
                |> Option.bind (fun inputs ->
                    argumentsOf ctx (List.map fst inputs) (seed :: values)
                    |> Option.bind (fun given ->
                        scanned target.Method.Name inputs
                            { Method = called
                              Arguments = Some((if called.IsStatic then [] else [ UserArgument.Value(box target) ]) @ given)
                              Body = null
                              Parameters = []
                              ResultType = called.ReturnType
                              IsGuarded = false } called.ReturnType))
            | _ -> refuse "The step of Window.Scan is null."

    let internal tryTranslateUdfInvocation (eval: ScalarExprEvaluator) (ctx: TranslationContext) (expr: Expression) : ScalarExpr option =
        try
            if SamidareConfig.DisallowUdfPushdown || isNull expr || expr.Type = typeof<System.Void> then
                None
            else
                let methodInfoOpt, rawArgs =
                    match expr with
                    | :? MethodCallExpression as mc ->
                        if isInternalOrLinqMethod mc.Method then
                            None, []
                        else
                            let args =
                                if isNull mc.Object then
                                    mc.Arguments |> Seq.toList
                                else
                                    mc.Object :: (mc.Arguments |> Seq.toList)
                            Some mc.Method, args
                    // A delegate's call is one of its Invoke, on the delegate.
                    | :? InvocationExpression as inv -> Some(inv.Expression.Type.GetMethod "Invoke"), inv.Expression :: List.ofSeq inv.Arguments
                    | _ -> None, []

                let methodName =
                    match methodInfoOpt with
                    | Some m -> m.Name
                    | None -> "Invoke"

                if rawArgs.IsEmpty || not (rawArgs |> List.exists (exprDependsOnContext ctx)) then
                    // A call that reads no row is a constant computed in .NET before the query runs; one left here
                    // could not be computed: say why, should the query be refused for it.
                    let scope = CompilationScope.Current
                    if scope.FallbackReason.IsNone && methodInfoOpt.IsSome && PartialEvaluator.isClosed expr then
                        try
                            PartialEvaluator.evaluateSubtree expr |> ignore
                        with e ->
                            let e = match e with :? Reflection.TargetInvocationException as t when not (isNull t.InnerException) -> t.InnerException | _ -> e
                            scope.FallbackReason <-
                                Some $"'{expr}' reads no row of the query, and computing it in .NET throws {e.GetType().Name}: {e.Message}"
                    None
                else
                    // Collect all argument expressions that depend on the row context
                    let dependentArgs =
                        rawArgs
                        |> List.collect (udfInputs ctx)
                        |> List.distinct // Expression equality is reference equality

                    // Every dependent argument must be translatable to a symbolic ScalarExpr
                    let translatedDependentArgs =
                        dependentArgs
                        |> List.map (fun a -> evalStored eval ctx a |> Option.map (fun s -> a, s))

                    if translatedDependentArgs.IsEmpty || translatedDependentArgs |> List.exists Option.isNone then
                        // An object made of the row (the row itself, `x.Total()`) is no value to pass: say so, should the query be refused for it.
                        let scope = CompilationScope.Current
                        match dependentArgs |> List.tryFind (fun a -> a :? ParameterExpression && not (ClrTypeHelper.IsScalarType a.Type)), methodInfoOpt with
                        | Some row, Some m when not scope.Backend.CallsBack && scope.FallbackReason.IsNone && (expr :? InvocationExpression || isUsersMethod m) ->
                            let called = if expr :? InvocationExpression then "A delegate" else $"'{m.Name}'"
                            scope.FallbackReason <-
                                Some $"{called} is called on a {ClrTypeHelper.NameOf row.Type} of each row, which the engine does not make: write a static method, and pass it the columns it reads"
                        | _ -> ()
                        None
                    else
                        // An enum result (plain, Nullable or F# option) leaves the UDF as its underlying value;
                        // one stored as an engine Enum then takes its category (EnumConvert.FromValue), so an
                        // undefined value is an error.
                        let enumUnderlying = ScalarExprOps.tryEnumUnderlyingType expr.Type

                        let isSupportedReturn =
                            match enumUnderlying with
                            | Some _ -> true
                            | None when not CompilationScope.Current.Backend.CallsBack && (storedType expr.Type).IsSome -> true
                            | None ->
                                ScalarExprOps.isUdfReturnTypeSupported expr.Type
                                && not (RegexTranslator.readsMatchCollection expr && (LogicalTypes.tryOfClrType expr.Type).IsNone)

                        if not isSupportedReturn then
                            None
                        else
                            let expr = listed expr
                            let udfReturnType =
                                match enumUnderlying with
                                | Some underlying -> if expr.Type.IsEnum then underlying else typedefof<Nullable<_>>.MakeGenericType underlying
                                // A char travels as a one-character string.
                                | None when expr.Type = typeof<char> || expr.Type = typeof<Nullable<char>> -> typeof<string>
                                | None -> expr.Type

                            let retPlType =
                                (if CompilationScope.Current.Backend.CallsBack then LogicalTypes.tryOfClrType udfReturnType else storedType udfReturnType)
                                |> Option.defaultValue LogicalType.Unknown
                            let dynArgs = translatedDependentArgs |> List.choose id
                            let guard = currentUdfGuard ctx
                            let parameters = dynArgs |> List.map (fun (a, _) -> Expression.Parameter a.Type)
                            let body = replaceSubtrees (List.map2 (fun (a, _) (p: ParameterExpression) -> a, p :> Expression) dynArgs parameters) expr

                            // (One that reads the row of a query around this one is none that can be made over these inputs.)
                            if not (PartialEvaluator.readsNothingBut parameters body) then None else

                            let call =
                                { Method = Option.toObj methodInfoOpt
                                  Arguments = methodInfoOpt |> Option.filter (fun _ -> not CompilationScope.Current.Backend.CallsBack) |> Option.bind (fun _ -> argumentsOf ctx dependentArgs rawArgs)
                                  Body = body
                                  Parameters = parameters
                                  ResultType = udfReturnType
                                  // Under a guard (short-circuit evaluation), the guard is one more input: a row where it is
                                  // not true skips the user function and yields null, which the guarding `&&` / `||` / `?:` /
                                  // `??` discards.
                                  IsGuarded = guard.IsSome }

                            CompilationScope.Current.RecordCall(methodName, expr.ToString(), $"{methodName}: {expr}")
                            Some(ofStored expr.Type (ScalarExpr.Udf(methodName, (dynArgs |> List.map snd) @ Option.toList guard, retPlType, UdfInvoker.Call call)))
        with
        | :? InvalidQueryArgumentException -> reraise ()
        // Building the expression tree of the UDF delegate or compiling it.
        | :? ArgumentException
        | :? InvalidOperationException
        | :? NotSupportedException -> None

