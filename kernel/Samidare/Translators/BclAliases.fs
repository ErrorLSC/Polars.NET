namespace Kaminari.Samidare

open System
open System.Linq.Expressions
open System.Numerics
open System.Reflection

/// Calls of .NET methods that mean what an expression the translator already knows means: the generic-math statics of
/// the number types (`int.Abs`, `double.Max`), `decimal.Add` and its kin, `TimeSpan.Add`, `DateTime.Subtract`,
/// `Nullable.Compare`, `GetValueOrDefault`... Each is written as that expression, with .NET's own semantics: where the
/// two differ on any value (a sign of zero, a NaN, an overflow) the call is not rewritten and runs as before.
[<RequireQualifiedAccess>]
module internal BclAliases =

    let private numberTypes =
        [ typeof<sbyte>; typeof<byte>; typeof<int16>; typeof<uint16>; typeof<int>; typeof<uint32>; typeof<int64>; typeof<uint64>
          typeof<float32>; typeof<double>; typeof<decimal> ]

    /// The integer types whose CompareTo gives the difference of the two values, not its sign.
    let private differenceCompared = [ typeof<sbyte>; typeof<byte>; typeof<int16>; typeof<uint16>; typeof<char> ]

    let private isNullableOf (t: Type) = not (isNull (Nullable.GetUnderlyingType t))

    /// `x` as a constant of its type.
    let private constant (value: obj) (t: Type) : Expression = Expression.Constant(value, t)

    /// The default value of a type, as a constant (the translator reads constants, not `default(T)`).
    let private zeroOf (t: Type) : Expression = Expression.Constant(Activator.CreateInstance t, t)

    /// Math's (or BitOperations') method of the same name over the same parameter types and result, if it has one.
    let private mathTwin (m: MethodInfo) : MethodInfo option =
        let parameters = m.GetParameters() |> Array.map (fun p -> p.ParameterType)
        [ typeof<Math>; typeof<MathF> ]
        |> List.tryPick (fun t ->
            match t.GetMethod(m.Name, BindingFlags.Public ||| BindingFlags.Static, null, parameters, null) with
            | null -> None
            // (The search takes a method of wider parameters too: Math.ILogB(double) for a float.)
            | twin when twin.ReturnType = m.ReturnType && (twin.GetParameters() |> Array.map (fun p -> p.ParameterType)) = parameters -> Some twin
            | _ -> None)

    /// `T.PopCount(x)`, `T.LeadingZeroCount(x)`, `T.TrailingZeroCount(x)` of a 32- or 64-bit integer: BitOperations' count of
    /// its bits (the same width), as `T`.
    let private bitCount (m: MethodInfo) (x: Expression) : Expression option =
        let unsigned =
            if x.Type = typeof<int> || x.Type = typeof<uint32> then Some typeof<uint32>
            elif x.Type = typeof<int64> || x.Type = typeof<uint64> then Some typeof<uint64>
            else None
        unsigned
        |> Option.bind (fun u ->
            match typeof<BitOperations>.GetMethod(m.Name, [| u |]) with
            | null -> None
            | count ->
                let call = Expression.Call(count, Expression.Convert(x, u)) :> Expression
                Some(if call.Type = m.ReturnType then call else Expression.Convert(call, m.ReturnType) :> Expression))

    /// A static method of a number type (generic math) as the expression it stands for.
    let private numberStatic (m: MethodInfo) (args: Expression list) : Expression option =
        let t = m.DeclaringType
        let isInteger = t <> typeof<float32> && t <> typeof<double> && t <> typeof<decimal>
        let isSigned = t = typeof<sbyte> || t = typeof<int16> || t = typeof<int> || t = typeof<int64>
        match m.Name, args with
        | ("PopCount" | "LeadingZeroCount" | "TrailingZeroCount"), [ x ] when isInteger -> bitCount m x
        | "IsNegative", [ x ] when isInteger || t = typeof<decimal> ->
            // A decimal's sign of zero is lost where it is stored (a column holds the number), as it is for 0.
            Some(if isSigned || t = typeof<decimal> then Expression.LessThan(x, zeroOf t) :> Expression else constant false typeof<bool>)
        | "IsPositive", [ x ] when isInteger || t = typeof<decimal> ->
            Some(if isSigned || t = typeof<decimal> then Expression.GreaterThanOrEqual(x, zeroOf t) :> Expression else constant true typeof<bool>)
        | ("IsEvenInteger" | "IsOddInteger"), [ x ] when isInteger && t <> typeof<sbyte> && t <> typeof<byte> && t <> typeof<int16> && t <> typeof<uint16> ->
            let low = Expression.And(x, Expression.Convert(constant 1 typeof<int>, t))
            let even = Expression.Equal(low, zeroOf t) :> Expression
            Some(if m.Name = "IsEvenInteger" then even else Expression.Not even :> Expression)
        | "IsPow2", [ x ] when isInteger && t <> typeof<sbyte> && t <> typeof<byte> && t <> typeof<int16> && t <> typeof<uint16> ->
            // x > 0 with one bit set: x & (x - 1) is 0.
            let less = Expression.Subtract(x, Expression.Convert(constant 1 typeof<int>, t))
            let positive = if isSigned then Expression.GreaterThan(x, zeroOf t) else Expression.NotEqual(x, zeroOf t)
            Some(Expression.AndAlso(positive, Expression.Equal(Expression.And(x, less), zeroOf t)))
        // T.Log2(x) of a 32- or 64-bit integer: BitOperations' (the place of the highest set bit, 0 for 0) as T; .NET
        // throws ArgumentOutOfRangeException for a negative value.
        | "Log2", [ x ] when t = typeof<int> || t = typeof<uint32> || t = typeof<int64> || t = typeof<uint64> ->
            let bits = if t = typeof<int> || t = typeof<uint32> then typeof<uint32> else typeof<uint64>
            let value = if isSigned then Expression.Call(typeof<Kaminari.Samidare.IR.NonNegative>.GetMethod("Of", [| t |]), x) :> Expression else x
            Some(Expression.Convert(Expression.Call(typeof<BitOperations>.GetMethod("Log2", [| bits |]), Expression.Convert(value, bits)), t))
        // T.RotateLeft(x, n) and RotateRight of a 32- or 64-bit integer: BitOperations' over its bits, as T.
        | ("RotateLeft" | "RotateRight"), [ x; n ] when t = typeof<int> || t = typeof<uint32> || t = typeof<int64> || t = typeof<uint64> ->
            let bits = if t = typeof<int> || t = typeof<uint32> then typeof<uint32> else typeof<uint64>
            let rotate = typeof<BitOperations>.GetMethod(m.Name, [| bits; typeof<int> |])
            Some(Expression.Convert(Expression.Call(rotate, Expression.Convert(x, bits), n), t))
        // int.CopySign(x, sign): -|x| where sign is negative, else its checked negation (OverflowException for MinValue).
        | "CopySign", [ x; sign ] when t = typeof<int> ->
            let size = Expression.Call(typeof<Math>.GetMethod("Abs", [| typeof<int64> |]), Expression.Convert(x, typeof<int64>))
            let negative = Expression.Convert(Expression.Negate size, t)
            Some(Expression.Condition(Expression.LessThan(sign, zeroOf t), negative, Expression.NegateChecked negative))
        | "IsInteger", [ x ] when t = typeof<decimal> -> Some(Expression.Equal(x, Expression.Call(typeof<decimal>.GetMethod("Truncate", [| t |]), x)))
        | ("Add" | "Subtract" | "Multiply" | "Divide" | "Remainder"), [ a; b ] when t = typeof<decimal> ->
            let op =
                match m.Name with
                | "Add" -> ExpressionType.Add
                | "Subtract" -> ExpressionType.Subtract
                | "Multiply" -> ExpressionType.Multiply
                | "Divide" -> ExpressionType.Divide
                | _ -> ExpressionType.Modulo
            Some(Expression.MakeBinary(op, a, b))
        | "Negate", [ x ] when t = typeof<decimal> -> Some(Expression.Negate x)
        | "Compare", [ a; b ] when t = typeof<decimal> -> Some(Expression.Call(a, typeof<decimal>.GetMethod("CompareTo", [| t |]), b))
        // double.Clamp and float.Clamp are not Math.Clamp: NaN where a bound is, 0.0 above -0.0. The greater of value and least, and the
        // lesser of that and the greatest, which a Clamp between the two leaves as it is, and makes null where they are the wrong way around.
        | "Clamp", [ x; least; greatest ] when (t = typeof<float> || t = typeof<float32>) && managedEngine () ->
            let math (name: string) (args: Expression list) = Expression.Call(typeof<Math>.GetMethod(name, [| for _ in args -> t |]), args) :> Expression
            Some(math "Min" [ math "Max" [ x; least ]; math "Clamp" [ greatest; least; greatest ] ])
        | _ -> mathTwin m |> Option.map (fun twin -> Expression.Call(twin, args) :> Expression)

    /// `a.CompareTo(b)` of a byte, an sbyte, a short, a ushort or a char: the difference of the two values, as .NET computes it.
    let private difference (a: Expression) (b: Expression) : Expression =
        Expression.Subtract(Expression.Convert(a, typeof<int>), Expression.Convert(b, typeof<int>))

    /// The value of `Nullable.Compare(a, b)` and `Nullable.Equals(a, b)`: a null is less than every value and equal to null.
    let private nullableCompare (a: Expression) (b: Expression) : Expression option =
        let value (e: Expression) = Expression.Property(e, "Value") :> Expression
        let has (e: Expression) = Expression.Property(e, "HasValue") :> Expression
        let core = Nullable.GetUnderlyingType a.Type
        let compare =
            if List.contains core differenceCompared then Some(difference (value a) (value b))
            else
                match core.GetMethod("CompareTo", [| core |]) with
                | null -> None
                | compareTo -> Some(Expression.Call(value a, compareTo, value b) :> Expression)
        let number (n: int) = constant n typeof<int>
        compare
        |> Option.map (fun compare ->
            Expression.Condition(has a, Expression.Condition(has b, compare, number 1), Expression.Condition(has b, number -1, number 0)) :> Expression)

    let private nullableEquals (a: Expression) (b: Expression) : Expression option =
        let value (e: Expression) = Expression.Property(e, "Value") :> Expression
        let has (e: Expression) = Expression.Property(e, "HasValue") :> Expression
        let core = Nullable.GetUnderlyingType a.Type
        // Equals, not ==: NaN equals itself.
        match core.GetMethod("Equals", [| core |]) with
        | null -> None
        | equals ->
            let equal = Expression.Call(value a, equals, value b)
            Some(Expression.Condition(Expression.AndAlso(has a, has b), equal, Expression.Equal(has a, has b)) :> Expression)

    let private unconverted (e: Expression) =
        match e with
        | :? UnaryExpression as u when u.NodeType = ExpressionType.Convert && u.Type = typeof<obj> -> u.Operand
        | e -> e

    /// A text read as a sequence of its characters.
    let private asText (e: Expression) : Expression option =
        match e with
        | _ when e.Type = typeof<string> -> Some e
        | :? UnaryExpression as u when u.NodeType = ExpressionType.Convert && u.Operand.Type = typeof<string> -> Some u.Operand
        | _ -> None

    /// Whether a value of the enum (or of another type) is its default: an enum stored by its names needs a name for 0.
    let private hasDefault (t: Type) = not t.IsEnum || Enum.IsDefined(t, Activator.CreateInstance t)

    /// The expression a call stands for, or None when it is no alias of one.
    let internal tryRewrite (m: MethodInfo) (target: Expression) (args: Expression list) : Expression option =
        let declaring = m.DeclaringType
        if isNull declaring then
            None
        else
            match m.Name, target, args with
            // --- Nullable ---
            | "GetValueOrDefault", target, [] when not (isNull target) && isNullableOf target.Type && hasDefault (Nullable.GetUnderlyingType target.Type) ->
                Some(Expression.Coalesce(target, zeroOf (Nullable.GetUnderlyingType target.Type)))
            | "GetValueOrDefault", target, [ fallback ] when not (isNull target) && isNullableOf target.Type ->
                Some(Expression.Coalesce(target, fallback))
            | "Compare", null, [ a; b ] when declaring = typeof<Nullable> && isNullableOf a.Type -> nullableCompare a b
            | "Equals", null, [ a; b ] when declaring = typeof<Nullable> && isNullableOf a.Type -> nullableEquals a b
            // object.Equals of two strings: ordinal equality, null equal to null.
            | "Equals", null, [ a; b ] when declaring = typeof<obj> && (unconverted a).Type = typeof<string> && (unconverted b).Type = typeof<string> ->
                Some(Expression.Equal(unconverted a, unconverted b))
            // --- CompareTo that gives a difference ---
            | "CompareTo", target, [ b ] when not (isNull target) && List.contains target.Type differenceCompared && b.Type = target.Type ->
                Some(difference target b)
            // --- Numbers ---
            | _, null, _ when List.contains declaring numberTypes -> numberStatic m args
            | "BigMul", null, [ a; b ] when declaring = typeof<Math> && (a.Type = typeof<int> || a.Type = typeof<uint32>) ->
                let wide = if a.Type = typeof<int> then typeof<int64> else typeof<uint64>
                Some(Expression.Multiply(Expression.Convert(a, wide), Expression.Convert(b, wide)))
            // Math.Round(double, digits, ToNegativeInfinity | ToPositiveInfinity) as .NET computes it: scaled, floored or
            // ceiled, scaled back; a value of 16 digits or more is its own rounding.
            | "Round", null, [ x; digits; mode ] when declaring = typeof<Math> && x.Type = typeof<double> ->
                match PartialEvaluator.tryEvaluate digits, PartialEvaluator.tryEvaluate mode with
                | Some(:? int as n), Some(:? MidpointRounding as r) when n >= 0 && n <= 15 && (r = MidpointRounding.ToNegativeInfinity || r = MidpointRounding.ToPositiveInfinity) ->
                    let power = constant (Math.Pow(10.0, float n)) typeof<double>
                    let rounding = typeof<Math>.GetMethod((if r = MidpointRounding.ToNegativeInfinity then "Floor" else "Ceiling"), [| typeof<double> |])
                    let scaled = Expression.Divide(Expression.Call(rounding, Expression.Multiply(x, power)), power)
                    let small = Expression.LessThan(Expression.Call(typeof<Math>.GetMethod("Abs", [| typeof<double> |]), x), constant 1e16 typeof<double>)
                    Some(Expression.Condition(small, scaled, x))
                | _ -> None
            // Of a decimal: cut toward zero at the places (MidpointRounding.ToZero), then a step of the last place away from
            // it where the cut went the other way. Never scaled up, which could leave the integer digits a decimal has.
            | "Round", null, [ x; digits; mode ] when declaring = typeof<Math> && x.Type = typeof<decimal> ->
                match PartialEvaluator.tryEvaluate digits, PartialEvaluator.tryEvaluate mode with
                | Some(:? int as n), Some(:? MidpointRounding as r) when n >= 0 && n <= 18 && (r = MidpointRounding.ToNegativeInfinity || r = MidpointRounding.ToPositiveInfinity) ->
                    let round = typeof<Math>.GetMethod("Round", [| typeof<decimal>; typeof<int>; typeof<MidpointRounding> |])
                    let cut = Expression.Call(round, x, constant n typeof<int>, constant MidpointRounding.ToZero typeof<MidpointRounding>)
                    let step = constant (Decimal(1, 0, 0, false, byte n)) typeof<decimal>
                    if r = MidpointRounding.ToNegativeInfinity then
                        Some(Expression.Condition(Expression.LessThan(x, cut), Expression.Subtract(cut, step), cut))
                    else
                        Some(Expression.Condition(Expression.GreaterThan(x, cut), Expression.Add(cut, step), cut))
                | _ -> None
            // --- Text ---
            // s.Insert(i, t): what comes before i, t, and the rest; Substring throws where Insert does (i outside the text).
            | "Insert", target, [ index; text ] when not (isNull target) && declaring = typeof<string> ->
                let substring (args: Expression list) =
                    Expression.Call(target, typeof<string>.GetMethod("Substring", [| for _ in args -> typeof<int> |]), args) :> Expression
                let concat = typeof<string>.GetMethod("Concat", [| typeof<string>; typeof<string>; typeof<string> |])
                Some(Expression.Call(concat, substring [ constant 0 typeof<int>; index ], text, substring [ index ]))
            // Whether a text has a character at all.
            | "Any", null, [ text ] when declaring = typeof<System.Linq.Enumerable> && (asText text).IsSome ->
                Some(Expression.GreaterThan(Expression.Property((asText text).Value, "Length"), constant 0 typeof<int>))
            // The first or last character of a text, '\0' for an empty one.
            | ("FirstOrDefault" | "LastOrDefault"), null, [ text ] when declaring = typeof<System.Linq.Enumerable> && (asText text).IsSome ->
                let text = (asText text).Value
                let length = Expression.Property(text, "Length") :> Expression
                let index = if m.Name = "FirstOrDefault" then constant 0 typeof<int> else Expression.Subtract(length, constant 1 typeof<int>) :> Expression
                let at = Expression.Call(text, typeof<string>.GetMethod("get_Chars"), index)
                Some(Expression.Condition(Expression.GreaterThan(length, constant 0 typeof<int>), at, constant '\000' typeof<char>))
            // --- Characters ---
            | "IsBetween", null, [ c; low; high ] when declaring = typeof<char> ->
                // (uint)(c - low) <= (uint)(high - low), as .NET tests it.
                let offset (e: Expression) = Expression.Convert(difference e low, typeof<uint32>)
                Some(Expression.LessThanOrEqual(offset c, offset high))
            | "ToInt32", null, [ c ] when declaring = typeof<Convert> && c.Type = typeof<char> -> Some(Expression.Convert(c, typeof<int>))
            // Convert.ToChar of an integer: OverflowException outside 0 to 65535, as a checked conversion.
            | "ToChar", null, [ n ] when declaring = typeof<Convert> && n.Type.IsPrimitive && n.Type <> typeof<bool> && n.Type <> typeof<float> && n.Type <> typeof<float32> && n.Type <> typeof<char> ->
                Some(Expression.ConvertChecked(n, typeof<char>))
            // --- Dates, times and spans ---
            | "Add", target, [ s ] when not (isNull target) && (target.Type = typeof<TimeSpan> || target.Type = typeof<DateTime>) && s.Type = typeof<TimeSpan> ->
                Some(Expression.Add(target, s))
            | "Subtract", target, [ s ] when not (isNull target) && (target.Type = typeof<TimeSpan> || target.Type = typeof<DateTime>) && (s.Type = typeof<TimeSpan> || s.Type = typeof<DateTime>) ->
                Some(Expression.Subtract(target, s))
            | "Negate", target, [] when not (isNull target) && target.Type = typeof<TimeSpan> -> Some(Expression.Negate target)
            | "Duration", target, [] when not (isNull target) && target.Type = typeof<TimeSpan> ->
                Some(Expression.Condition(Expression.LessThan(target, constant TimeSpan.Zero typeof<TimeSpan>), Expression.Negate target, target))
            // start <= t < end, or around midnight (t >= start or t < end) where the end comes first.
            | "IsBetween", target, [ start; finish ] when not (isNull target) && target.Type = typeof<TimeOnly> ->
                let within = Expression.AndAlso(Expression.GreaterThanOrEqual(target, start), Expression.LessThan(target, finish))
                let around = Expression.OrElse(Expression.GreaterThanOrEqual(target, start), Expression.LessThan(target, finish))
                Some(Expression.Condition(Expression.LessThanOrEqual(start, finish), within, around))
            // The short and long texts of a date are its standard formats under the current culture.
            | ("ToShortDateString" | "ToLongDateString" | "ToShortTimeString" | "ToLongTimeString"), target, [] when not (isNull target) && target.Type = typeof<DateTime> ->
                let format =
                    match m.Name with
                    | "ToShortDateString" -> "d"
                    | "ToLongDateString" -> "D"
                    | "ToShortTimeString" -> "t"
                    | _ -> "T"
                Some(Expression.Call(target, typeof<DateTime>.GetMethod("ToString", [| typeof<string> |]), constant format typeof<string>))
            | "Compare", null, [ a; b ] when (declaring = typeof<TimeSpan> || declaring = typeof<DateTime>) && a.Type = declaring ->
                Some(Expression.Call(a, declaring.GetMethod("CompareTo", [| declaring |]), b))
            | _ -> None
