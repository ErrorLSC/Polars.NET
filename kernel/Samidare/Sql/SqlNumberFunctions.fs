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
              "acos"; "atan"; "sinh"; "cosh"; "tanh"; "degrees"; "radians"; "log"; "power"; "pow"; "atan2"; "pi"; "cot"; "isinf"; "isfinite"; "abs"; "round"; "isnan"; "asinh"; "acosh"; "atanh"
              "gamma"; "lgamma"; "even"; "fdiv"; "fmod"; "nextafter"; "signbit"; "round_even"; "roundbankers"; "gcd"; "greatest_common_divisor"; "lcm"
              "least_common_multiple"; "factorial"; "binom"; "to_base"; "bin"; "to_binary"; "bar"; "equi_width_bins" ]

    /// `equi_width_bins(least, greatest, bins, nice)`: the upper ends of so many bins of one width, of the type the two meet in (a DECIMAL's are DOUBLEs).
    let private bins (f: SqlScalarCall) : SqlValue =
        f.Arity [ 4 ]
        let binder, args, spans = f.Binder, f.Args, f.Call.Arguments |> List.map _.Span
        let isNice =
            match args.[3].Expr with
            | ScalarExpr.Literal(LiteralValue.Bool nice) -> Some nice
            | _ when SqlTypes.isNull args.[3].Type -> None
            | _ -> fail binder spans.[3] "Argument 4 of equi_width_bins() is TRUE or FALSE, written in the query, or a parameter" None
        let least, greatest, t = unify binder f.Span "make bins between" args.[0] args.[1]
        let count = whole binder spans.[2] "The number of bins" args.[2]
        /// The ends of bins between numbers of type `number`, each as the type asked for by `back`.
        let between (number: LogicalType) (least: ScalarExpr) (greatest: ScalarExpr) (nice: bool) (shown: ScalarExpr -> ScalarExpr) (back: (ScalarExpr -> ScalarExpr) option) (item: LogicalType) =
            let list = LogicalType.ListOf number
            let made = fn (ScalarFunction.EquiWidthBins nice) [ least; greatest; count ] list
            let message = "equi_width_bins({}, {}, {}): the second value is not below the first, both are finite, and there are 1 to 1000000 bins"
            let ends = fn (ScalarFunction.RequirePresent message) [ made; shown least; shown greatest; count; ScalarExprOps.unguarded ] list
            match back with
            | None -> value ends list
            | Some back -> value (fn ScalarFunction.ListEval [ ends; back (ScalarExpr.Column "") ] (LogicalType.ListOf item)) (LogicalType.ListOf item)
        let cast (t: LogicalType) (e: ScalarExpr) = ScalarExpr.Cast(e, t, false)
        match SqlTypes.classify t, isNice with
        | SqlTypeClass.Null, _ -> nullOf (LogicalType.ListOf LogicalTypes.Int32)
        | _, None -> nullOf (LogicalType.ListOf t)
        | SqlTypeClass.Integer(64, false), _ -> fail binder f.Span "equi_width_bins() does not take a UBIGINT" (Some "Cast both to BIGINT, or to DOUBLE.")
        | SqlTypeClass.Integer(64, true), Some nice -> between LogicalTypes.Int64 least.Expr greatest.Expr nice id None t
        // (The last end, made nice, may be beyond the type: it fails.)
        | SqlTypeClass.Integer _, Some nice -> between LogicalTypes.Int64 (cast LogicalTypes.Int64 least.Expr) (cast LogicalTypes.Int64 greatest.Expr) nice id (Some(ScalarExprOps.checkedNarrow t ScalarExprOps.unguarded)) t
        | SqlTypeClass.Floating 64, Some nice -> between LogicalTypes.Float64 least.Expr greatest.Expr nice id None t
        | SqlTypeClass.Floating _, Some nice -> between LogicalTypes.Float64 (cast LogicalTypes.Float64 least.Expr) (cast LogicalTypes.Float64 greatest.Expr) nice id (Some(cast t)) t
        | SqlTypeClass.Decimal _, Some nice -> between LogicalTypes.Float64 (cast LogicalTypes.Float64 least.Expr) (cast LogicalTypes.Float64 greatest.Expr) nice id None LogicalTypes.Float64
        | (SqlTypeClass.Date | SqlTypeClass.Timestamp), Some true ->
            fail binder spans.[3] "equi_width_bins() makes no nice bins of dates and timestamps" (Some "Write FALSE, or generate_series(date_trunc('month', a), b, INTERVAL '1 month') for bins of a unit.")
        | (SqlTypeClass.Date | SqlTypeClass.Timestamp), Some false ->
            // By their microseconds; a date is its midnight.
            let micros (e: ScalarExpr) = cast LogicalTypes.Int64 (cast LogicalTypes.Datetime e)
            let back (e: ScalarExpr) =
                let time = cast LogicalTypes.Datetime e
                if t = LogicalTypes.Datetime then time
                elif SqlTypes.classify t = SqlTypeClass.Date then fn ScalarFunction.DtDate [ time ] LogicalTypes.Date
                else cast t time
            between LogicalTypes.Int64 (micros least.Expr) (micros greatest.Expr) false (fun micros -> cast LogicalTypes.String (cast LogicalTypes.Datetime micros)) (Some back) t
        | _ -> fail binder f.Span $"equi_width_bins() takes numbers, dates or timestamps, not values of type {SqlTypes.display t}" None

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
        /// A whole number as a BIGINT; a UBIGINT above it fails the query.
        let bigint (i: int) =
            match SqlTypes.classify args.[i].Type with
            | SqlTypeClass.Integer(64, false) -> ScalarExprOps.checkedNarrow LogicalTypes.Int64 ScalarExprOps.unguarded args.[i].Expr
            | _ -> whole binder call.Arguments.[i].Span $"Argument {i + 1} of {name}()" args.[i]
        /// A value that is NULL where there is none for these arguments, which then fails the query.
        let required (message: string) (shown: ScalarExpr list) (t: LogicalType) (e: ScalarExpr) =
            value (fn (ScalarFunction.RequirePresent message) (e :: shown @ [ ScalarExprOps.unguarded ]) t) t
        /// Two numbers as FLOATs where one is and neither is a DOUBLE, else as DOUBLEs.
        let twoFloating () =
            let isFloating (bits: int) (i: int) = SqlTypes.classify args.[i].Type = SqlTypeClass.Floating bits
            if (isFloating 32 0 || isFloating 32 1) && not (isFloating 64 0 || isFloating 64 1) then
                let float32 (i: int) =
                    expectNumeric binder call.Arguments.[i].Span $"{name}()" args.[i]
                    if isFloating 32 i then args.[i].Expr else ScalarExpr.Cast(args.[i].Expr, LogicalTypes.Float32, false)
                float32 0, float32 1, LogicalTypes.Float32
            else doubleArg 0, doubleArg 1, LogicalTypes.Float64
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
        | "gcd"
        | "greatest_common_divisor"
        | "lcm"
        | "least_common_multiple" ->
            arity [ 2 ]
            let a, b = bigint 0, bigint 1
            let f = if name.StartsWith 'g' then ScalarFunction.GreatestCommonDivisor else ScalarFunction.LeastCommonMultiple
            fn f [ a; b ] LogicalTypes.Int64 |> required $"{name}({{}}, {{}}) is beyond a BIGINT" [ a; b ] LogicalTypes.Int64
        | "factorial" ->
            // (DuckDB's is a HUGEINT: as many factorials as a DECIMAL(38, 0) holds.)
            arity [ 1 ]
            let n = bigint 0
            let t = SqlTypes.decimal (38, 0)
            fn ScalarFunction.Factorial [ n ] t |> required "factorial({}): a whole number has one from 0 on, and up to 33 it has no more than 38 digits" [ n ] t
        | "binom" ->
            arity [ 2 ]
            let n, k = bigint 0, bigint 1
            let t = SqlTypes.decimal (38, 0)
            fn ScalarFunction.Combinations [ n; k ] t |> required "binom({}, {}) is not defined below 0, and has no more than 38 digits here" [ n; k ] t
        | "to_base" ->
            arity [ 2; 3 ]
            let number, radix = bigint 0, bigint 1
            let length = if args.Length = 3 then bigint 2 else lit (LiteralValue.Int64 0L)
            fn ScalarFunction.NumberInBase [ number; radix; length ] LogicalTypes.String
            |> required "to_base({}, {}, {}) takes a number from 0 on, a base from 2 to 36 and a length from 0 to 64" [ number; radix; length ] LogicalTypes.String
        | "bin"
        | "to_binary" ->
            // An integer's digits to the base 2, one below 0 as the 64 of its two's complement; of a text or a BLOB the eight of each byte.
            arity [ 1 ]
            let digits (e: ScalarExpr) = text (fn ScalarFunction.BinaryEncode [ e ] LogicalTypes.String)
            match SqlTypes.classify args.[0].Type with
            | SqlTypeClass.Integer(64, false) -> digits args.[0].Expr
            | SqlTypeClass.Integer _ -> digits (bigint 0)
            | SqlTypeClass.String
            | SqlTypeClass.Blob
            | SqlTypeClass.Null -> digits (f.BytesArg 0)
            | _ -> fail binder call.Arguments.[0].Span $"{name}() takes an integer, a text or a BLOB, not a value of type {SqlTypes.display args.[0].Type}" (Some "Convert it with CAST(... AS BIGINT).")
        | "bar" ->
            arity [ 3; 4 ]
            let x, least, greatest = doubleArg 0, doubleArg 1, doubleArg 2
            let width = if args.Length = 4 then doubleArg 3 else lit (LiteralValue.Float64 80.0)
            fn ScalarFunction.BarText [ x; least; greatest; width ] LogicalTypes.String |> required "bar({}, {}, {}, {}): the width is from 1 to 1000 characters" [ x; least; greatest; width ] LogicalTypes.String
        | "equi_width_bins" -> bins f
        | "fdiv" ->
            // The whole number at or below the quotient as IEEE 754 has it: infinity by 0.
            arity [ 2 ]
            let x, y, t = twoFloating ()
            value (fn ScalarFunction.Floor [ ScalarExpr.Binary(BinaryOp.Divide, x, y) ] t) t
        | "fmod" ->
            // What is left by that quotient: of the second number's sign.
            arity [ 2 ]
            let x, y, t = twoFloating ()
            value (fn ScalarFunction.FloorRemainder [ x; y ] t) t
        | "nextafter" ->
            arity [ 2 ]
            let x, y, t = twoFloating ()
            value (fn ScalarFunction.NextAfter [ x; y ] t) t
        | "signbit" ->
            // (Of -0.0 too, where it is a DOUBLE.)
            arity [ 1 ]
            let x = match SqlTypes.classify args.[0].Type with SqlTypeClass.Floating _ -> args.[0].Expr | _ -> doubleArg 0
            value (fn ScalarFunction.SignBit [ x ] LogicalTypes.Boolean) LogicalTypes.Boolean
        | "sqrt" | "asinh" | "acosh" | "atanh" | "gamma" | "lgamma" | "even" | "cbrt" | "exp" | "ln" | "log10" | "log2" | "sin" | "cos" | "tan" | "asin" | "acos" | "atan" | "sinh" | "cosh" | "tanh" | "degrees" | "radians" ->
            // Over DOUBLE values, as IEEE 754 has them: the root of a negative number is NaN, the logarithm of 0 -infinity.
            arity [ 1 ]
            let x = doubleArg 0
            let one (f: ScalarFunction) = double (fn f [ x ] LogicalTypes.Float64)
            let logarithm (b: float) = double (fn ScalarFunction.Log [ x; lit (LiteralValue.Float64 b) ] LogicalTypes.Float64)
            match name with
            | "sqrt" -> one ScalarFunction.Sqrt
            | "asinh" -> one ScalarFunction.Asinh
            | "acosh" -> one ScalarFunction.Acosh
            | "atanh" -> one ScalarFunction.Atanh
            | "gamma" -> one ScalarFunction.Gamma
            | "lgamma" -> one ScalarFunction.LogGamma
            | "even" -> one ScalarFunction.EvenFromZero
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
        | "round"
        | "round_even"
        | "roundbankers" ->
            // Halves away from 0, or to the even neighbour.
            let toEven = name <> "round"
            arity (if toEven then [ 2 ] else [ 1; 2 ])
            expectNumeric binder span $"{name}()" args.[0]
            if toEven && (SqlTypes.isNull args.[0].Type || SqlTypes.isNull args.[1].Type) then nullOf args.[0].Type
            else
            let digits = if args.Length = 2 then integerLiteral 1 else 0
            if digits < 0 then roundedToTens binder call.Arguments.[0].Span toEven args.[0] -digits
            else
            let rounded = SchemaInference.roundedType (int64 digits) args.[0].Type
            value (ScalarExpr.Function(ScalarFunction.Round(if toEven then RoundMode.HalfToEven else RoundMode.HalfAwayFromZero), [ args.[0].Expr; lit (LiteralValue.Int32 digits) ], rounded)) rounded
        | "isnan" ->
            arity [ 1 ]
            let x = args.[0]
            match SqlTypes.classify x.Type with
            | SqlTypeClass.Floating _ -> value (ScalarExpr.Unary(UnaryOp.IsNan, x.Expr)) LogicalTypes.Boolean
            | SqlTypeClass.Null -> nullOf LogicalTypes.Boolean
            | _ when SqlTypes.isNumeric x.Type -> value (ScalarExpr.Unary(UnaryOp.IsNan, ScalarExpr.Cast(x.Expr, LogicalTypes.Float64, false))) LogicalTypes.Boolean
            | _ -> fail binder call.Arguments.[0].Span $"isnan() takes a number, not {SqlTypes.display x.Type}" None
        | _ -> f.NotHere()
