namespace Kaminari.Samidare.Sql

open System
open Kaminari.Samidare.IR

/// Functions of numbers.
module internal SqlNumberFunctions =
    open SqlBinding
    open SqlConversions
    open SqlOperators
    open SqlScalarCalls

    /// Their names.
    let names =
        set [ "floor"; "ceil"; "ceiling"; "trunc"; "sign"; "mod"; "xor"; "bit_count"; "sqrt"; "cbrt"; "exp"; "ln"; "log10"; "log2"; "sin"; "cos"; "tan"; "asin"
              "acos"; "atan"; "sinh"; "cosh"; "tanh"; "degrees"; "radians"; "log"; "power"; "pow"; "atan2"; "pi"; "cot"; "isinf"; "isfinite"; "abs"; "round"; "isnan" ]

    /// The value of a call of one of them.
    let bind (f: SqlScalarCall) : SqlValue =
        let binder = f.Binder
        let span = f.Span
        let name = f.Name
        let call = f.Call
        let args = f.Args
        let arity = f.Arity
        let integerLiteral = f.IntegerLiteral
        let doubleArg = f.DoubleArg
        match name with
        | "floor"
        | "ceil"
        | "ceiling"
        | "trunc" ->
            // A whole number of the value's own kind: a DOUBLE stays one, a DECIMAL(p, s) is a DECIMAL(p - s + 1, 0).
            arity [ 1 ]
            let x = args.[0]
            expectNumeric binder span $"{name}()" x
            match SqlTypes.classify x.Type with
            | SqlTypeClass.Floating _ ->
                let f =
                    match name with
                    | "floor" -> ScalarFunction.Floor
                    | "trunc" -> ScalarFunction.Truncate
                    | _ -> ScalarFunction.Ceil
                value (fn f [ x.Expr ] x.Type) x.Type
            | SqlTypeClass.Decimal(p, s) ->
                let down, t = SqlFunctions.wholeDecimal true x.Expr p s
                let up, _ = SqlFunctions.wholeDecimal false x.Expr p s
                match name with
                | "floor" -> value down t
                | "trunc" ->
                    let negative = ScalarExpr.Binary(BinaryOp.Lt, x.Expr, ScalarExpr.Cast(lit (LiteralValue.Decimal 0m), x.Type, false))
                    value (ScalarExpr.Conditional(negative, up, down)) t
                | _ -> value up t
            | _ -> x
        | "sign" ->
            // -1, 0 or 1 (NaN is above every number: 1).
            arity [ 1 ]
            let x = args.[0]
            expectNumeric binder span "sign()" x
            match SqlTypes.classify x.Type with
            | SqlTypeClass.Null -> nullOf LogicalTypes.Int32
            | _ ->
                let zero = ScalarExpr.Cast(lit (LiteralValue.Int32 0), x.Type, false)
                let int32 (n: int) = lit (LiteralValue.Int32 n)
                let test (op: BinaryOp) = ScalarExpr.Binary(op, x.Expr, zero)
                value
                    (ScalarExpr.Conditional(test BinaryOp.Gt, int32 1,
                        ScalarExpr.Conditional(test BinaryOp.Lt, int32 -1, ScalarExpr.Conditional(test BinaryOp.Eq, int32 0, lit (LiteralValue.Null LogicalTypes.Int32)))))
                    LogicalTypes.Int32
        | "mod" ->
            arity [ 2 ]
            arithmetic binder span SqlBinaryOp.Modulo args.[0] args.[1] call.Arguments.[0].Span call.Arguments.[1].Span
        | "xor" ->
            arity [ 2 ]
            ofBits binder span "xor" BinaryOp.Xor args.[0] args.[1] call.Arguments.[0].Span call.Arguments.[1].Span
        | "bit_count" ->
            // How many bits are set, of a negative number in its own width.
            arity [ 1 ]
            match SqlTypes.classify args.[0].Type with
            | SqlTypeClass.Null -> nullOf LogicalTypes.Int32
            | SqlTypeClass.Integer _ -> value (ScalarExpr.Cast(fn ScalarFunction.BitwiseCountOnes [ args.[0].Expr ] LogicalTypes.UInt32, LogicalTypes.Int32, false)) LogicalTypes.Int32
            | _ -> notOfBits binder call.Arguments.[0].Span "bit_count()" args.[0]
        | "sqrt" | "cbrt" | "exp" | "ln" | "log10" | "log2" | "sin" | "cos" | "tan" | "asin" | "acos" | "atan" | "sinh" | "cosh" | "tanh" | "degrees" | "radians" ->
            // Over DOUBLE values, as IEEE 754 has them: the root of a negative number is NaN, the logarithm of 0 -infinity.
            arity [ 1 ]
            let x = doubleArg 0
            let one (f: ScalarFunction) = double (fn f [ x ] LogicalTypes.Float64)
            let logarithm (b: float) = double (fn ScalarFunction.Log [ x; lit (LiteralValue.Float64 b) ] LogicalTypes.Float64)
            match name with
            | "sqrt" -> one ScalarFunction.Sqrt
            | "cbrt" -> one ScalarFunction.Cbrt
            | "exp" -> one ScalarFunction.Exp
            | "ln" -> one ScalarFunction.Log
            | "log10" -> logarithm 10.0
            | "log2" -> logarithm 2.0
            | "sin" -> one ScalarFunction.Sin
            | "cos" -> one ScalarFunction.Cos
            | "tan" -> one ScalarFunction.Tan
            | "asin" -> one ScalarFunction.Asin
            | "acos" -> one ScalarFunction.Acos
            | "atan" -> one ScalarFunction.Atan
            | "sinh" -> one ScalarFunction.Sinh
            | "cosh" -> one ScalarFunction.Cosh
            | "tanh" -> one ScalarFunction.Tanh
            | "degrees" -> double (ScalarExpr.Binary(BinaryOp.Multiply, x, lit (LiteralValue.Float64(180.0 / Math.PI))))
            | _ -> double (ScalarExpr.Binary(BinaryOp.Multiply, x, lit (LiteralValue.Float64(Math.PI / 180.0))))
        | "log" ->
            // log(x) is the logarithm to base 10; log(b, x) the one to base b (ISO).
            arity [ 1; 2 ]
            if args.Length = 1 then double (fn ScalarFunction.Log [ doubleArg 0; lit (LiteralValue.Float64 10.0) ] LogicalTypes.Float64)
            else double (fn ScalarFunction.Log [ doubleArg 1; doubleArg 0 ] LogicalTypes.Float64)
        | "power"
        | "pow" ->
            arity [ 2 ]
            double (fn ScalarFunction.Pow [ doubleArg 0; doubleArg 1 ] LogicalTypes.Float64)
        | "atan2" ->
            arity [ 2 ]
            double (fn ScalarFunction.Atan2 [ doubleArg 0; doubleArg 1 ] LogicalTypes.Float64)
        | "pi" ->
            arity [ 0 ]
            double (lit (LiteralValue.Float64 Math.PI))
        | "cot" ->
            arity [ 1 ]
            double (ScalarExpr.Binary(BinaryOp.Divide, lit (LiteralValue.Float64 1.0), fn ScalarFunction.Tan [ doubleArg 0 ] LogicalTypes.Float64))
        | "isinf"
        | "isfinite" ->
            // NaN is neither: it is above every number, infinity too, and equal to itself alone.
            arity [ 1 ]
            let size = ScalarExpr.Unary(UnaryOp.Abs, doubleArg 0)
            let infinity = lit (LiteralValue.Float64 Double.PositiveInfinity)
            value (ScalarExpr.Binary((if name = "isinf" then BinaryOp.Eq else BinaryOp.Lt), size, infinity)) LogicalTypes.Boolean
        | "abs" ->
            arity [ 1 ]
            expectNumeric binder span "abs()" args.[0]
            value (ScalarExpr.Unary(UnaryOp.Abs, args.[0].Expr)) args.[0].Type
        | "round" ->
            arity [ 1; 2 ]
            expectNumeric binder span "round()" args.[0]
            let digits = if args.Length = 2 then integerLiteral 1 else 0
            if digits < 0 then roundedToTens binder call.Arguments.[0].Span args.[0] -digits
            else
            let rounded = SchemaInference.roundedType (int64 digits) args.[0].Type
            value (ScalarExpr.Function(ScalarFunction.Round RoundMode.HalfAwayFromZero, [ args.[0].Expr; lit (LiteralValue.Int32 digits) ], rounded)) rounded
        | "isnan" ->
            arity [ 1 ]
            let x = args.[0]
            match SqlTypes.classify x.Type with
            | SqlTypeClass.Floating _ -> value (ScalarExpr.Unary(UnaryOp.IsNan, x.Expr)) LogicalTypes.Boolean
            | SqlTypeClass.Null -> nullOf LogicalTypes.Boolean
            | _ when SqlTypes.isNumeric x.Type -> value (ScalarExpr.Unary(UnaryOp.IsNan, ScalarExpr.Cast(x.Expr, LogicalTypes.Float64, false))) LogicalTypes.Boolean
            | _ -> fail binder call.Arguments.[0].Span $"isnan() takes a number, not {SqlTypes.display x.Type}" None
        | _ -> f.NotHere()
