using Kaminari.Samidare.IR;
using Microsoft.FSharp.Collections;

namespace Inazuma.Tests;

/// <summary>Random well-typed expressions of the IR over named columns: everything they are made of the engine must run.</summary>
internal sealed class RandomExpressions(Random random)
{
    private static readonly LogicalType[] Integers = [LogicalTypes.Int32, LogicalTypes.Int64, LogicalTypes.Int16, LogicalTypes.UInt32];
    private static readonly LogicalType[] Floats = [LogicalTypes.Float32, LogicalTypes.Float64];
    private static readonly BinaryOp[] Comparisons = [BinaryOp.Eq, BinaryOp.NotEq, BinaryOp.Lt, BinaryOp.LtEq, BinaryOp.Gt, BinaryOp.GtEq, BinaryOp.EqMissing, BinaryOp.NotEqMissing];

    private static readonly long[] s_divisors = [2, 3, 7, 64, 1000, 86_400_000_000];

    private readonly Random _constants = new(3);

    private T Any<T>(IReadOnlyList<T> values) => values[random.Next(values.Count)];

    private static ScalarExpr Lit(LiteralValue value) => ScalarExpr.NewLiteral(value);

    /// <summary>An expression of the type of any of the columns.</summary>
    public ScalarExpr Of(IReadOnlyList<(string Name, LogicalType Type)> columns, int depth) => Of(random.Next(3) == 0 ? LogicalTypes.Boolean : Any(columns).Type, columns, depth);

    public ScalarExpr Of(LogicalType type, IReadOnlyList<(string Name, LogicalType Type)> columns, int depth)
    {
        ScalarExpr Sub(LogicalType t) => Of(t, columns, depth - 1);
        if (depth <= 0 || random.Next(5) == 0) return Leaf(type, columns);
        if (random.Next(4) == 0)
        {
            return random.Next(2) == 0
                ? ScalarExpr.NewConditional(Sub(LogicalTypes.Boolean), Sub(type), Sub(type))
                : ScalarExpr.NewCoalesce(ListModule.OfSeq(Enumerable.Range(0, random.Next(1, 4)).Select(_ => Sub(type)).ToArray()));
        }
        if (random.Next(20) == 0) return Checked(type, columns, depth);
        if (type.Equals(LogicalTypes.Boolean)) return Predicate(columns, depth);
        if (type.Equals(LogicalTypes.String) && random.Next(2) == 0) return Text(columns, depth);
        if (type.Equals(LogicalTypes.String))
            return ScalarExpr.NewFunction(ScalarFunction.Slice, ListModule.OfArray([Sub(type), Lit(LiteralValue.NewInt64(random.Next(random.Next(20)))), Lit(random.Next(6) == 0 ? LiteralValue.NewNull(LogicalTypes.Int64) : LiteralValue.NewInt64(random.Next(18)))]), type);
        bool floating = Floats.Contains(type);
        // Text read as a whole number, null where it is none: columns of words, and numbers as they are written.
        if (random.Next(12) == 0 && Integers.Contains(type))
        {
            ScalarExpr text = random.Next(2) == 0 ? Sub(LogicalTypes.String) : Lit(LiteralValue.NewString(Any<string>(["12", "-7", "+5", "1e3", "1.0", "1.5", "70000", "-3000000000", "x", "", " 1", "1e"])));
            return ScalarExpr.NewCast(random.Next(2) == 0 ? text : ScalarExpr.NewCoalesce(ListModule.OfArray([Sub(LogicalTypes.String), text])), type, false);
        }
        if (random.Next(8) == 0 && type.Equals(LogicalTypes.UInt32))
            return ScalarExpr.NewFunction(random.Next(2) == 0 ? ScalarFunction.LenChars : ScalarFunction.LenBytes, ListModule.OfArray([Sub(LogicalTypes.String)]), type);
        if (random.Next(8) == 0 && type.Equals(LogicalTypes.Int64))
        {
            return random.Next(2) == 0
                ? ScalarExpr.NewFunction(ScalarFunction.StrPosition, ListModule.OfArray([Sub(LogicalTypes.String), Lit(LiteralValue.NewString(Any<string>(["", "a", "e", "日", "en byte", "no such"])))]), type)
                : ScalarExpr.NewCast(Sub(LogicalTypes.Datetime), type, random.Next(2) == 0);
        }
        if (random.Next(8) == 0 && (type.Equals(LogicalTypes.Int32) || type.Equals(LogicalTypes.Int16)))
        {
            ScalarFunction part = Any<ScalarFunction>([ScalarFunction.DtMonth, ScalarFunction.DtDay, ScalarFunction.DtOrdinalDay, ScalarFunction.DtWeekday, ScalarFunction.DtHour, ScalarFunction.DtMinute, ScalarFunction.DtSecond]);
            return ScalarExpr.NewFunction(part, ListModule.OfArray([Sub(random.Next(2) == 0 ? LogicalTypes.Date : LogicalTypes.Datetime)]), type);
        }
        if (random.Next(10) == 0 && type.Equals(LogicalTypes.Int32)) return ScalarExpr.NewCast(Sub(LogicalTypes.Date), type, random.Next(2) == 0);
        if (random.Next(8) == 0 && type.Equals(LogicalTypes.Int32))
        {
            return random.Next(3) == 0
                ? ScalarExpr.NewFunction(ScalarFunction.CodePoint, ListModule.OfArray([Sub(LogicalTypes.String)]), type)
                : ScalarExpr.NewFunction(random.Next(2) == 0 ? ScalarFunction.CompareOrdinal : ScalarFunction.CompareOrdinalIgnoreCase, ListModule.OfArray([Sub(LogicalTypes.String), Sub(LogicalTypes.String)]), type);
        }
        if (random.Next(10) == 0 && type.Equals(LogicalTypes.Int64))
            return ScalarExpr.NewFunction(ScalarFunction.StrFind, ListModule.OfArray([Sub(LogicalTypes.String), Sub(LogicalTypes.String), Lit(LiteralValue.NewBool(true))]), type);
        // The bits of integers: counted, moved, put together.
        if (random.Next(10) == 0 && type.Equals(LogicalTypes.UInt32))
            return ScalarExpr.NewFunction(Any<ScalarFunction>([ScalarFunction.BitwiseCountOnes, ScalarFunction.BitwiseLeadingZeros, ScalarFunction.BitwiseTrailingZeros]), ListModule.OfArray([Sub(Any(Integers))]), type);
        if (random.Next(8) == 0 && Integers.Contains(type))
        {
            return random.Next(2) == 0
                ? ScalarExpr.NewBinary(random.Next(2) == 0 ? BinaryOp.BitAnd : BinaryOp.BitOr, Sub(type), Sub(type))
                : ScalarExpr.NewFunction(random.Next(2) == 0 ? ScalarFunction.BitLeftShift : ScalarFunction.BitRightShift, ListModule.OfArray([Sub(type), random.Next(2) == 0 ? Lit(LiteralValue.NewInt32(random.Next(70))) : Sub(LogicalTypes.Int32)]), type);
        }
        if (random.Next(3) == 0 && type.Equals(LogicalTypes.Date))
        {
            return random.Next(3) switch
            {
                0 => ScalarExpr.NewFunction(ScalarFunction.DtOffsetMonths, ListModule.OfArray([Sub(type), Lit(LiteralValue.NewInt32(random.Next(-30, 31)))]), type),
                1 => ScalarExpr.NewFunction(ScalarFunction.DtDate, ListModule.OfArray([Sub(LogicalTypes.Datetime)]), type),
                _ => ScalarExpr.NewCast(Sub(LogicalTypes.Datetime), type, random.Next(2) == 0),
            };
        }
        if (random.Next(4) == 0 && type.Equals(LogicalTypes.Datetime)) return ScalarExpr.NewCast(Sub(LogicalTypes.Date), type, random.Next(2) == 0);
        if (random.Next(6) == 0 && floating)
        {
            if (random.Next(3) == 0)
            {
                // The logarithms to the bases 2 and 10 are functions of their own.
                ScalarExpr second = type.Equals(LogicalTypes.Float64) && random.Next(2) == 0 ? Lit(LiteralValue.NewFloat64(random.Next(2) == 0 ? 2 : 10)) : Sub(type);
                bool log = second is ScalarExpr.Literal || random.Next(3) == 0;
                return ScalarExpr.NewFunction(log ? ScalarFunction.Log : Any<ScalarFunction>([ScalarFunction.Pow, ScalarFunction.Atan2]), ListModule.OfArray([Sub(type), second]), type);
            }
            ScalarFunction one = Any<ScalarFunction>([ScalarFunction.Floor, ScalarFunction.Ceil, ScalarFunction.Truncate, ScalarFunction.Sqrt, ScalarFunction.Cbrt, ScalarFunction.Exp, ScalarFunction.Log, ScalarFunction.Sin, ScalarFunction.Cos,
                ScalarFunction.Tan, ScalarFunction.Asin, ScalarFunction.Acos, ScalarFunction.Atan, ScalarFunction.Sinh, ScalarFunction.Cosh, ScalarFunction.Tanh]);
            return ScalarExpr.NewFunction(one, ListModule.OfArray([Sub(type)]), type);
        }
        if (random.Next(8) == 0 && (floating || Integers.Contains(type))) return ScalarExpr.NewCast(Sub(LogicalTypes.Boolean), type, random.Next(2) == 0);
        if (random.Next(8) == 0 && type.Equals(LogicalTypes.Int32))
            return ScalarExpr.NewFunction(ScalarFunction.DtYear, ListModule.OfArray([Sub(random.Next(2) == 0 ? LogicalTypes.Date : LogicalTypes.Datetime)]), type);
        if (type.Equals(LogicalTypes.Date) || type.Equals(LogicalTypes.Datetime))
        {
            TimeSpan by = type.Equals(LogicalTypes.Date) ? TimeSpan.FromDays(random.Next(-400, 400)) : TimeSpan.FromMicroseconds(random.Next(-3, 4) * (random.Next(2) == 0 ? 1 : 86_400_000_000));
            return ScalarExpr.NewFunction(ScalarFunction.DtOffsetBy, ListModule.OfArray([Sub(type), Lit(LiteralValue.NewTimeSpan(by))]), type);
        }
        if (random.Next(8) == 0 && (floating || Integers.Contains(type) || type is LogicalType.Arrow { arrowType: Apache.Arrow.Types.Decimal128Type })) return Rounded(Sub(type));
        if (!floating && !Integers.Contains(type)) return Leaf(type, columns);
        // Half of them a constant, which has a step of its own; told by numbers of its own, so that the other expressions stay what they are.
        ScalarExpr Divisor(ScalarExpr any) => _constants.Next(2) == 0 ? any
            : type.Equals(LogicalTypes.Int64) ? Lit(LiteralValue.NewInt64(s_divisors[_constants.Next(s_divisors.Length)]))
            : type.Equals(LogicalTypes.Int32) ? Lit(LiteralValue.NewInt32((int)s_divisors[_constants.Next(s_divisors.Length - 1)])) : any;
        return random.Next(7) switch
        {
            6 => ScalarExpr.NewUnary(UnaryOp.Abs, Sub(type)),
            0 when !type.Equals(LogicalTypes.UInt32) => ScalarExpr.NewUnary(UnaryOp.Negate, Sub(type)),
            1 => ScalarExpr.NewCast(Sub(random.Next(2) == 0 ? Any(Floats) : Any(Integers)), type, false),
            2 => ScalarExpr.NewBinary(BinaryOp.Modulo, Sub(type), Sub(type)),
            3 when floating || random.Next(2) == 0 => ScalarExpr.NewBinary(floating ? BinaryOp.Divide : BinaryOp.TruncatedDivide, Sub(type), Sub(type)),
            3 => ScalarExpr.NewBinary(BinaryOp.FloorDivide, Sub(type), Divisor(Sub(type))),
            _ => ScalarExpr.NewBinary(Any<BinaryOp>([BinaryOp.Add, BinaryOp.Subtract, BinaryOp.Multiply]), Sub(type), Sub(type)),
        };
    }

    private ScalarExpr Text(IReadOnlyList<(string Name, LogicalType Type)> columns, int depth)
    {
        ScalarExpr Sub() => Of(LogicalTypes.String, columns, depth - 1);
        ScalarExpr String(string value) => Lit(LiteralValue.NewString(value));
        ScalarExpr Few() => ScalarExpr.NewBinary(BinaryOp.Modulo, Of(LogicalTypes.Int64, columns, depth - 1), Lit(LiteralValue.NewInt64(random.Next(2, 9))));
        return random.Next(18) switch
        {
            // What is looked for, taken, put in place or repeated is the row's own.
            12 => ScalarExpr.NewFunction(ScalarFunction.ReplaceAll, ListModule.OfArray([Sub(), Sub(), Sub(), Lit(LiteralValue.NewBool(true))]), LogicalTypes.String),
            13 => ScalarExpr.NewFunction(ScalarFunction.Slice, ListModule.OfArray([Sub(), Few(), random.Next(3) == 0 ? Lit(LiteralValue.NewNull(LogicalTypes.Int64)) : Few()]), LogicalTypes.String),
            14 => ScalarExpr.NewFunction(ScalarFunction.StrRepeat, ListModule.OfArray([Sub(), Few()]), LogicalTypes.String),
            15 => ScalarExpr.NewFunction(ScalarFunction.StrTranslate, ListModule.OfArray([Sub(), String(Any<string>(["ae", "日a", "t e", ""])), String(Any<string>(["x", "é日", "", "abc"]))]), LogicalTypes.String),
            16 => ScalarExpr.NewFunction(ScalarFunction.FoldOrdinal, ListModule.OfArray([Sub()]), LogicalTypes.String),
            17 => ScalarExpr.NewFunction(ScalarFunction.TextOfCodePoint, ListModule.OfArray([ScalarExpr.NewBinary(BinaryOp.Add, ScalarExpr.NewBinary(BinaryOp.Modulo, Of(LogicalTypes.Int64, columns, depth - 1), Lit(LiteralValue.NewInt64(60_000))), Lit(LiteralValue.NewInt64(100)))]), LogicalTypes.String),
            // Numbers, truths, dates and times as text.
            11 => ScalarExpr.NewCast(Of(Any<LogicalType>([.. Integers, LogicalTypes.Boolean, LogicalTypes.Date, LogicalTypes.Datetime]), columns, depth - 1), LogicalTypes.String, random.Next(2) == 0),
            5 => ScalarExpr.NewFunction(Any<ScalarFunction>([ScalarFunction.Strip, ScalarFunction.StripStart, ScalarFunction.StripEnd]),
                ListModule.OfArray([Sub(), Lit(random.Next(4) == 0 ? LiteralValue.NewNull(LogicalTypes.String) : LiteralValue.NewString(Any<string>([" ", "a", "ae t", "aé日", ""])))]), LogicalTypes.String),
            6 => ScalarExpr.NewFunction(ScalarFunction.ReplaceAll, ListModule.OfArray([Sub(), String(Any<string>(["a", "e", "en", " ", "日本", "thirteen byte"])), String(Any<string>(["", "a", "é", "a text of more than twelve bytes"])), Lit(LiteralValue.NewBool(true))]), LogicalTypes.String),
            7 => ScalarExpr.NewFunction(ScalarFunction.Reverse, ListModule.OfArray([Sub()]), LogicalTypes.String),
            8 => ScalarExpr.NewFunction(random.Next(2) == 0 ? ScalarFunction.PadStart : ScalarFunction.PadEnd, ListModule.OfArray([Sub(), Lit(LiteralValue.NewInt32(random.Next(24))), String(Any<string>(["*", " ", "é", "日"]))]), LogicalTypes.String),
            9 => ScalarExpr.NewFunction(ScalarFunction.SplitPart, ListModule.OfArray([Sub(), String(Any<string>(["a", "e", " ", "en", "日"])), Lit(LiteralValue.NewInt64(random.Next(-4, 5)))]), LogicalTypes.String),
            10 => ScalarExpr.NewFunction(ScalarFunction.SubstringIndex, ListModule.OfArray([Sub(), random.Next(2) == 0 ? Sub() : String(Any<string>(["a", "e", "日", ""])), ScalarExpr.NewBinary(BinaryOp.Subtract, Few(), Lit(LiteralValue.NewInt64(random.Next(5))))]), LogicalTypes.String),
            0 => ScalarExpr.NewFunction(ScalarFunction.ToUpper, ListModule.OfArray([Sub()]), LogicalTypes.String),
            1 => ScalarExpr.NewFunction(ScalarFunction.ToLower, ListModule.OfArray([Sub()]), LogicalTypes.String),
            2 => ScalarExpr.NewBinary(BinaryOp.StringConcat, Sub(), Sub()),
            3 => ScalarExpr.NewFunction(ScalarFunction.ConcatString, ListModule.OfSeq((ScalarExpr[])[String(Any<string>(["", ",", " and then "])), .. Enumerable.Range(0, random.Next(4)).Select(_ => random.Next(4) == 0 ? String(Any<string>(["", "x", "a text of more than twelve bytes"])) : Sub())]), LogicalTypes.String),
            _ => ScalarExpr.NewFunction(ScalarFunction.FormatString, ListModule.OfArray([String(Any<string>(["{}{}", "<{}|{}>", "{} of {}", "{}{} at the end"])), Sub(), Sub()]), LogicalTypes.String),
        };
    }

    private ScalarExpr Rounded(ScalarExpr value)
    {
        ScalarFunction round = ScalarFunction.NewRound(Any<RoundMode>([RoundMode.HalfToEven, RoundMode.HalfAwayFromZero, RoundMode.ToZero]));
        ScalarExpr[] places = random.Next(4) == 0 ? [] : [Lit(LiteralValue.NewInt32(random.Next(4)))];
        return ScalarExpr.NewFunction(round, ListModule.OfArray([value, .. places]), LogicalType.Unknown);
    }

    /// <summary>A value under a count that is in its range where the guard is true, and most often not elsewhere.</summary>
    private ScalarExpr Checked(LogicalType type, IReadOnlyList<(string Name, LogicalType Type)> columns, int depth)
    {
        ScalarExpr guard = random.Next(4) == 0 ? Lit(LiteralValue.NewBool(true)) : Of(LogicalTypes.Boolean, columns, depth - 1);
        QueryError no = new(QueryErrorKind.InvalidOperation, "a count that no one asked for");
        CountCheck check = new(1, Microsoft.FSharp.Core.FSharpOption<long>.Some(2), no, no);
        LogicalType counts = Any(Integers);
        LiteralValue Count(int n) => counts.Equals(LogicalTypes.Int32) ? LiteralValue.NewInt32(n) : counts.Equals(LogicalTypes.Int64) ? LiteralValue.NewInt64(n)
            : counts.Equals(LogicalTypes.Int16) ? LiteralValue.NewInt16((short)n) : LiteralValue.NewUInt32((uint)n);
        ScalarExpr count = ScalarExpr.NewConditional(guard, Lit(Count(random.Next(1, 3))), Lit(random.Next(3) == 0 ? LiteralValue.NewNull(counts) : Count(random.Next(5))));
        return ScalarExpr.NewFunction(ScalarFunction.NewAssertCount(check), ListModule.OfArray([count, Of(type, columns, depth - 1), guard]), LogicalType.Unknown);
    }

    private ScalarExpr Predicate(IReadOnlyList<(string Name, LogicalType Type)> columns, int depth)
    {
        ScalarExpr Sub(LogicalType t) => Of(t, columns, depth - 1);
        ScalarExpr Bool() => Sub(LogicalTypes.Boolean);
        LogicalType any = Any(columns).Type;
        switch (random.Next(10))
        {
            case 0: return ScalarExpr.NewBinary(BinaryOp.And, Bool(), Bool());
            case 1: return ScalarExpr.NewBinary(BinaryOp.Or, Bool(), Bool());
            case 2: return ScalarExpr.NewUnary(UnaryOp.Not, Bool());
            case 3: return ScalarExpr.NewBinary(BinaryOp.Xor, Bool(), Bool());
            case 4: return ScalarExpr.NewUnary(random.Next(2) == 0 ? UnaryOp.IsNull : UnaryOp.IsNotNull, Sub(any));
            case 5: return ScalarExpr.NewUnary(UnaryOp.IsNan, Sub(Any(Floats)));
            case 6:
            {
                LogicalType type = Any<LogicalType>([.. Integers, LogicalTypes.String]);
                LiteralValue[] values = [.. Enumerable.Range(0, random.Next(1, 12)).Select(_ => Literal(type, 0.1))];
                return ScalarExpr.NewInList(Sub(type), InListSource.NewLiterals(ListModule.OfArray(values)), random.Next(2) == 0, random.Next(2) == 0);
            }
            case 7:
            {
                ScalarExpr text = Sub(LogicalTypes.String), piece = Lit(LiteralValue.NewString(Any<string>(["", "a", "b", "long", "thirteen byte", "w"])));
                if (random.Next(2) == 0)
                {
                    string[] pieces = [.. Enumerable.Range(0, random.Next(1, 4)).Select(_ => System.Text.RegularExpressions.Regex.Escape(Any<string>(["", "a", "b", "long", " v", "e ", "\n", "n", "."])))];
                    string within = string.Join(".*", pieces);
                    if (random.Next(3) == 0) return ScalarExpr.NewBinary(BinaryOp.RegexMatch, text, Lit(LiteralValue.NewString($"^(?s:{string.Join(Any<string>([".", "..", ".*."]), pieces)})$")));
                    ScalarExpr whole = Lit(LiteralValue.NewString($"^(?s:{within})$"));
                    return random.Next(3) switch
                    {
                        0 => ScalarExpr.NewBinary(BinaryOp.Like, text, piece),
                        1 when !within.Contains(@"\n") => ScalarExpr.NewFunction(ScalarFunction.StrContains, ListModule.OfArray([text, Lit(LiteralValue.NewString(within)), Lit(LiteralValue.NewBool(false))]), LogicalTypes.Boolean),
                        _ => ScalarExpr.NewBinary(BinaryOp.RegexMatch, text, whole),
                    };
                }
                return random.Next(3) switch
                {
                    0 => ScalarExpr.NewBinary(BinaryOp.StartsWith, text, piece),
                    1 => ScalarExpr.NewBinary(BinaryOp.EndsWith, text, piece),
                    _ => ScalarExpr.NewFunction(ScalarFunction.StrContains, ListModule.OfArray([text, piece, Lit(LiteralValue.NewBool(true))]), LogicalTypes.Boolean),
                };
            }
            default:
            {
                // Integers compare across widths, Float32 with Float64.
                LogicalType left = any, right = Integers.Contains(any) ? Any(Integers) : Floats.Contains(any) ? Any(Floats) : any;
                return ScalarExpr.NewBinary(Any(Comparisons), Sub(left), Sub(right));
            }
        }
    }

    private ScalarExpr Leaf(LogicalType type, IReadOnlyList<(string Name, LogicalType Type)> columns)
    {
        (string Name, LogicalType Type)[] same = [.. columns.Where(c => c.Type.Equals(type))];
        return same.Length > 0 && random.Next(4) != 0 ? ScalarExpr.NewColumn(Any(same).Name) : Lit(Literal(type, 0.2));
    }

    private LiteralValue Literal(LogicalType type, double nulls)
    {
        int small = random.Next(-3, 4);
        return random.NextDouble() < nulls ? LiteralValue.NewNull(type)
            : type.Equals(LogicalTypes.Int32) ? LiteralValue.NewInt32(small)
            : type.Equals(LogicalTypes.Int64) ? LiteralValue.NewInt64(small)
            : type.Equals(LogicalTypes.Int16) ? LiteralValue.NewInt16((short)small)
            : type.Equals(LogicalTypes.UInt32) ? LiteralValue.NewUInt32((uint)Math.Abs(small))
            : type.Equals(LogicalTypes.Float32) ? LiteralValue.NewFloat32(random.Next(8) == 0 ? float.NaN : small / 2f)
            : type.Equals(LogicalTypes.Float64) ? LiteralValue.NewFloat64(random.Next(8) == 0 ? double.NaN : small / 2.0)
            : type.Equals(LogicalTypes.String) ? LiteralValue.NewString(Any<string>(["", "a", "thirteen byte", "a value too long for a view", " é日本語 e\u0301 "]))
            : type.Equals(LogicalTypes.Boolean) ? LiteralValue.NewBool(small > 0)
            : type.Equals(LogicalTypes.Date) ? LiteralValue.NewDate(new DateOnly(1970, 1, 1).AddDays(small))
            : type.Equals(LogicalTypes.Datetime) ? LiteralValue.NewDateTime(DateTime.UnixEpoch.AddMicroseconds(small))
            : LiteralValue.NewNull(type); // a decimal literal has a scale of its own
    }
}
