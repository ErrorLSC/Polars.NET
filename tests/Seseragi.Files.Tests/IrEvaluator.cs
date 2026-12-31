using System.Text;
using Kaminari.Samidare.IR;

namespace Seseragi.Files.Tests;

/// <summary>
/// The IR's semantics on one row (Samidare's IR/SEMANTICS.md), written independently of the compiler: Kleene logic,
/// null comparisons, NaN greater than every number and equal to NaN, strings in code point order. Values are the CLR
/// values IR literals hold; struct values are dictionaries of their fields; <see cref="Missing"/> marks a column the
/// caller cannot give (read as null).
/// </summary>
internal static class IrEvaluator
{
    public sealed class Missing
    {
        public static readonly Missing Instance = new();
    }

    public static object? Eval(ScalarExpr e, Func<string, object?> column)
    {
        switch (e)
        {
            case ScalarExpr.Column c:
                return column(c.name) is Missing ? null : column(c.name);
            case ScalarExpr.Literal l:
                return l.value.BoxedValue;
            case ScalarExpr.Cast c:
                return Cast(Eval(c.expr, column), c.targetType);
            case ScalarExpr.Alias a:
                return Eval(a.expr, column);
            case ScalarExpr.Function f when f.func.IsStructFieldByName:
                return Eval(f.args.Head, column) is IReadOnlyDictionary<string, object?> fields
                       && fields.TryGetValue((string)Eval(f.args.Tail.Head, column)!, out object? field) ? field : null;
            case ScalarExpr.Unary u when u.op.IsNot:
                return Eval(u.expr, column) is bool inner ? !inner : null;
            case ScalarExpr.Unary u when u.op.IsIsNull:
                return Eval(u.expr, column) is null;
            case ScalarExpr.Unary u when u.op.IsIsNotNull:
                return Eval(u.expr, column) is not null;
            case ScalarExpr.Unary u when u.op.IsIsNan:
                return Eval(u.expr, column) is { } operand ? IsNaN(operand) : null;
            case ScalarExpr.Binary b when b.op.IsAnd:
            {
                object? l = Eval(b.left, column), r = Eval(b.right, column);
                return l is false || r is false ? false : l is true && r is true ? true : null;
            }
            case ScalarExpr.Binary b when b.op.IsOr:
            {
                object? l = Eval(b.left, column), r = Eval(b.right, column);
                return l is true || r is true ? true : l is false && r is false ? false : null;
            }
            case ScalarExpr.Binary b when b.op.IsXor:
                return Eval(b.left, column) is bool p && Eval(b.right, column) is bool q ? p != q : null;
            case ScalarExpr.Conditional c:
                return Eval(c.test, column) is true ? Eval(c.ifTrue, column) : Eval(c.ifFalse, column);
            case ScalarExpr.Binary b when b.op.IsStartsWith:
            {
                object? l = Eval(b.left, column), r = Eval(b.right, column);
                return l is null || r is null ? null : ((string)l).StartsWith((string)r, StringComparison.Ordinal);
            }
            case ScalarExpr.Binary b when b.op.IsEndsWith:
            {
                object? l = Eval(b.left, column), r = Eval(b.right, column);
                return l is null || r is null ? null : ((string)l).EndsWith((string)r, StringComparison.Ordinal);
            }
            case ScalarExpr.Function { func.IsStrContains: true, args: [var target, var pattern, ScalarExpr.Literal { value: LiteralValue.Bool { Item: true } }] }:
            {
                object? l = Eval(target, column), r = Eval(pattern, column);
                return l is null || r is null ? null : ((string)l).Contains((string)r, StringComparison.Ordinal);
            }
            case ScalarExpr.Binary b when b.op.IsLike:
            {
                object? l = Eval(b.left, column), r = Eval(b.right, column);
                return l is null || r is null ? null : ((string)l).Contains((string)r, StringComparison.Ordinal);
            }
            case ScalarExpr.Binary b when b.op.IsRegexMatch:
                return Matches(Eval(b.left, column), Eval(b.right, column));
            case ScalarExpr.Function { func.IsStrContains: true, args: [var target, var pattern, _] }:
                return Matches(Eval(target, column), Eval(pattern, column));
            case ScalarExpr.Function { func.IsDtYear: true, args: [var time] }:
                return Eval(time, column) switch { DateOnly d => d.Year, DateTime d => d.Year, _ => null };
            case ScalarExpr.Function { func: var part, args: [var time], returnType: var counted } when part.IsDtMonth || part.IsDtDay || part.IsDtOrdinalDay || part.IsDtWeekday || part.IsDtHour || part.IsDtMinute || part.IsDtSecond:
            {
                if (Eval(time, column) is not { } at) return null;
                DateTime moment = at is DateOnly day ? day.ToDateTime(TimeOnly.MinValue) : (DateTime)at;
                int of = part.IsDtMonth ? moment.Month : part.IsDtDay ? moment.Day : part.IsDtOrdinalDay ? moment.DayOfYear
                    : part.IsDtWeekday ? ((int)moment.DayOfWeek + 6) % 7 + 1 // Monday is 1
                    : part.IsDtHour ? moment.Hour : part.IsDtMinute ? moment.Minute : moment.Second;
                return Cast(of, counted);
            }
            case ScalarExpr.Function { func.IsDtDate: true, args: [var time] }:
            {
                return Eval(time, column) is DateTime moment ? DateOnly.FromDateTime(moment) : null;
            }
            case ScalarExpr.Function { func.IsDtOffsetMonths: true, args: [var date, var months] }:
            {
                return Eval(date, column) is DateOnly day && Eval(months, column) is int by ? day.AddMonths(by) : null;
            }
            case ScalarExpr.Function { func: var math, args: [var number] } when One(math) is { } one:
            {
                return Eval(number, column) switch { double v => one(v), float v => SingleOf(math, v), _ => null };
            }
            case ScalarExpr.Function { func.IsLog: true, args: [var number, ScalarExpr.Literal { value: LiteralValue.Float64 { Item: (2 or 10) and var to } }] } when Eval(number, column) is double or null:
            {
                return Eval(number, column) is double x ? to == 2 ? Math.Log2(x) : Math.Log10(x) : null;
            }
            case ScalarExpr.Function { func: var math, args: [var first, var second] } when math.IsLog || math.IsPow || math.IsAtan2:
            {
                return (Eval(first, column), Eval(second, column)) switch
                {
                    (double x, double y) => math.IsLog ? Math.Log(x, y) : math.IsPow ? Math.Pow(x, y) : Math.Atan2(x, y),
                    (float x, float y) => math.IsLog ? MathF.Log(x, y) : math.IsPow ? MathF.Pow(x, y) : MathF.Atan2(x, y),
                    _ => null,
                };
            }
            case ScalarExpr.Function { func: var strip, args: [var text, var set] } when strip.IsStrip || strip.IsStripStart || strip.IsStripEnd:
            {
                if (Eval(text, column) is not string whole) return null;
                char[]? characters = ((string?)Eval(set, column))?.ToCharArray(); // null: white space
                if (characters is { Length: 0 }) return whole; // no characters: .NET would trim white space
                return strip.IsStrip ? whole.Trim(characters) : strip.IsStripStart ? whole.TrimStart(characters) : whole.TrimEnd(characters);
            }
            case ScalarExpr.Function { func.IsReplaceAll: true, args: [var text, var search, var replacement, ScalarExpr.Literal { value: LiteralValue.Bool { Item: true } }] }:
            {
                if (Eval(text, column) is not string whole || Eval(search, column) is not string wanted || Eval(replacement, column) is not string put) return null;
                return wanted.Length == 0 ? whole : whole.Replace(wanted, put, StringComparison.Ordinal);
            }
            case ScalarExpr.Function { func.IsReverse: true, args: [var text] }:
            {
                if (Eval(text, column) is not string whole) return null;
                List<string> seen = [];
                for (var elements = System.Globalization.StringInfo.GetTextElementEnumerator(whole); elements.MoveNext();) seen.Add(elements.GetTextElement());
                seen.Reverse();
                return string.Concat(seen);
            }
            case ScalarExpr.Function { func.IsLenChars: true, args: [var text] }:
            {
                return Eval(text, column) is string whole ? (uint)whole.EnumerateRunes().Count() : null;
            }
            case ScalarExpr.Function { func.IsLenBytes: true, args: [var text] }:
            {
                return Eval(text, column) is string whole ? (uint)Encoding.UTF8.GetByteCount(whole) : null;
            }
            case ScalarExpr.Function { func: var pad, args: [var text, var length, var with] } when pad.IsPadStart || pad.IsPadEnd:
            {
                if (Eval(text, column) is not string whole) return null;
                int missing = Math.Max(0, System.Convert.ToInt32(Eval(length, column), System.Globalization.CultureInfo.InvariantCulture) - whole.EnumerateRunes().Count());
                string filling = string.Concat(Enumerable.Repeat((string)Eval(with, column)!, missing));
                return pad.IsPadStart ? filling + whole : whole + filling;
            }
            case ScalarExpr.Function { func.IsStrPosition: true, args: [var text, var search] }:
            {
                if (Eval(text, column) is not string whole || Eval(search, column) is not string wanted) return null;
                int at = whole.IndexOf(wanted, StringComparison.Ordinal);
                return at < 0 ? 0L : whole[..at].EnumerateRunes().Count() + 1L;
            }
            case ScalarExpr.Function { func.IsSplitPart: true, args: [var text, var separator, var number] }:
            {
                if (Eval(text, column) is not string whole) return null;
                string[] parts = whole.Split((string)Eval(separator, column)!);
                long nth = System.Convert.ToInt64(Eval(number, column), System.Globalization.CultureInfo.InvariantCulture);
                if (nth < 0) nth += parts.Length + 1;
                return nth >= 1 && nth <= parts.Length ? parts[nth - 1] : "";
            }
            case ScalarExpr.Function { func.IsSubstringIndex: true, args: [var text, var separator, var number] }:
            {
                if (Eval(text, column) is not string whole || Eval(separator, column) is not string between || Eval(number, column) is not { } given) return null;
                long count = System.Convert.ToInt64(given, System.Globalization.CultureInfo.InvariantCulture);
                if (between.Length == 0) return "";
                string[] parts = whole.Split(between);
                int taken = (int)Math.Min(parts.Length, Math.Abs(count));
                return string.Join(between, count >= 0 ? parts[..taken] : parts[^taken..]);
            }
            // The characters of the range that the text has; a start below 0 is so many before its end.
            case ScalarExpr.Function { func.IsSlice: true, args: [var text, var start, var count] }:
            {
                bool toEnd = count is ScalarExpr.Literal { value: LiteralValue.Null };
                if (Eval(text, column) is not string t || Eval(start, column) is not long first || !toEnd && Eval(count, column) is not long) return null;
                Rune[] runes = [.. t.EnumerateRunes()];
                Int128 from = first < 0 ? (Int128)first + runes.Length : first, until = toEnd ? runes.Length : from + Math.Max(0, (long)Eval(count, column)!);
                return string.Concat(runes.Where((_, i) => i >= from && i < until));
            }
            case ScalarExpr.Function { func.IsStrFind: true, args: [var text, var search, _] }:
            {
                if (Eval(text, column) is not string whole || Eval(search, column) is not string wanted) return null;
                int at = whole.IndexOf(wanted, StringComparison.Ordinal);
                return at < 0 ? null : (long)whole[..at].EnumerateRunes().Count();
            }
            case ScalarExpr.Function { func: { IsStartsWith: true } or { IsEndsWith: true }, args: [var text, var search] } f:
            {
                if (Eval(text, column) is not string whole || Eval(search, column) is not string wanted) return null;
                return f.func.IsStartsWith ? whole.StartsWith(wanted, StringComparison.Ordinal) : whole.EndsWith(wanted, StringComparison.Ordinal);
            }
            case ScalarExpr.Function { func.IsStrRepeat: true, args: [var text, var times] }:
                return Eval(text, column) is string repeated && Eval(times, column) is long many ? string.Concat(Enumerable.Repeat(repeated, (int)Math.Max(0, many))) : null;
            case ScalarExpr.Function { func.IsStrTranslate: true, args: [var text, var from, var to] }:
            {
                if (Eval(text, column) is not string whole) return null;
                Rune[] sources = [.. ((string)Eval(from, column)!).EnumerateRunes()], targets = [.. ((string)Eval(to, column)!).EnumerateRunes()];
                return string.Concat(whole.EnumerateRunes().Select(r => Array.IndexOf(sources, r) is var at && at < 0 ? r.ToString() : at < targets.Length ? targets[at].ToString() : ""));
            }
            case ScalarExpr.Function { func.IsCodePoint: true, args: [var text] }:
                return Eval(text, column) is string { Length: > 0 } some ? some.EnumerateRunes().First().Value : null;
            case ScalarExpr.Function { func.IsTextOfCodePoint: true, args: [var code] }:
                return Eval(code, column) is long point && point is >= 0 and <= 0x10FFFF && Rune.TryCreate((int)point, out Rune character) ? character.ToString() : null;
            case ScalarExpr.Function { func.IsFoldOrdinal: true, args: [var text] }:
                return Eval(text, column) is string folded ? string.Concat(folded.EnumerateRunes().Select(static r => r.Value == 0x17F ? r : Rune.ToUpperInvariant(r))) : null;
            case ScalarExpr.Function { func.IsCompareOrdinal: true, args: [var first, var second] }:
                return string.CompareOrdinal((string?)Eval(first, column), (string?)Eval(second, column));
            case ScalarExpr.Function { func.IsCompareOrdinalIgnoreCase: true, args: [var first, var second] }:
                return string.Compare((string?)Eval(first, column), (string?)Eval(second, column), StringComparison.OrdinalIgnoreCase);
            case ScalarExpr.Function { func: { IsBitLeftShift: true } or { IsBitRightShift: true }, args: [var bits, var count] } f:
            {
                if (Eval(count, column) is not int by) return null;
                bool left = f.func.IsBitLeftShift;
                return Eval(bits, column) switch
                {
                    int v => left ? v << by : v >> by,
                    uint v => left ? v << by : v >> by,
                    long v => left ? v << by : v >> by,
                    ulong v => left ? v << by : v >> by,
                    short v => (short)(left ? v << (by & 15) : v >> (by & 15)),
                    null => null,
                    var other => throw new NotSupportedException($"shift of {other.GetType().Name}"),
                };
            }
            case ScalarExpr.Function { func: { IsBitwiseCountOnes: true } or { IsBitwiseLeadingZeros: true } or { IsBitwiseTrailingZeros: true }, args: [var bits] } f:
            {
                if (Eval(bits, column) is not { } whole) return null;
                (ulong set, int width) = whole switch { int v => ((ulong)(uint)v, 32), uint v => (v, 32), long v => ((ulong)v, 64), ulong v => (v, 64), short v => ((ushort)v, 16), _ => throw new NotSupportedException($"bits of {whole.GetType().Name}") };
                string digits = Convert.ToString((long)set, 2).PadLeft(64, '0')[(64 - width)..];
                return (uint)(f.func.IsBitwiseCountOnes ? digits.Count(static d => d == '1') : f.func.IsBitwiseLeadingZeros ? digits.TakeWhile(static d => d == '0').Count() : digits.Reverse().TakeWhile(static d => d == '0').Count());
            }
            case ScalarExpr.Function { func.IsToUpper: true, args: [var text] }:
                return ((string?)Eval(text, column))?.ToUpperInvariant();
            case ScalarExpr.Function { func.IsToLower: true, args: [var text] }:
                return ((string?)Eval(text, column))?.ToLowerInvariant();
            case ScalarExpr.Binary b when b.op.IsStringConcat:
                return (string?)Eval(b.left, column) + (string?)Eval(b.right, column);
            case ScalarExpr.Function { func.IsConcatString: true } f:
                return string.Join((string?)Eval(f.args.Head, column), Texts(f.args.Tail, column));
            case ScalarExpr.Function { func.IsFormatString: true } f:
            {
                string[] pieces = ((string)Eval(f.args.Head, column)!).Split("{}");
                return pieces[0] + string.Concat(Texts(f.args.Tail, column).Zip(pieces.Skip(1), string.Concat));
            }
            case ScalarExpr.Function { func: ScalarFunction.Round { mode: var mode } } f:
            {
                int places = f.args.Tail.IsEmpty ? 0 : System.Convert.ToInt32(Eval(f.args.Tail.Head, column), System.Globalization.CultureInfo.InvariantCulture);
                MidpointRounding midpoint = mode.IsHalfToEven ? MidpointRounding.ToEven : mode.IsToZero ? MidpointRounding.ToZero : MidpointRounding.AwayFromZero;
                return Eval(f.args.Head, column) switch
                {
                    double v => Math.Round(v, places, midpoint),
                    float v => MathF.Round(v, places, midpoint),
                    decimal v => Math.Round(v, places, midpoint),
                    var v => v, // integers, null
                };
            }
            case ScalarExpr.Function { func.IsDtOffsetBy: true, args: [var time, ScalarExpr.Literal { value: LiteralValue.TimeSpan { Item: var by } }] }:
                return Eval(time, column) switch { DateOnly d => d.AddDays(by.Days), DateTime d => d + by, DateTimeOffset d => d + by, _ => null };
            case ScalarExpr.Unary u when u.op.IsNegate:
                return Eval(u.expr, column) switch
                {
                    null => null,
                    sbyte v => (sbyte)-v,
                    short v => (short)-v,
                    int v => unchecked(-v),
                    long v => unchecked(-v),
                    float v => -v,
                    double v => -v,
                    var v => throw new NotSupportedException($"-{v.GetType().Name}"),
                };
            case ScalarExpr.Unary u when u.op.IsAbs:
                return Eval(u.expr, column) switch
                {
                    null => null,
                    sbyte v => v < 0 ? unchecked((sbyte)-v) : v,
                    short v => v < 0 ? unchecked((short)-v) : v,
                    int v => v < 0 ? unchecked(-v) : v,
                    long v => v < 0 ? unchecked(-v) : v,
                    float v => MathF.Abs(v),
                    double v => Math.Abs(v),
                    decimal v => Math.Abs(v),
                    var v => v, // unsigned
                };
            case ScalarExpr.Function { func: ScalarFunction.AssertCount { check: var check }, args: [var count, var value, var guard] }:
            {
                if (Eval(guard, column) is not true) return null;
                long rows = Eval(count, column) is { } counted ? System.Convert.ToInt64(counted, System.Globalization.CultureInfo.InvariantCulture) : 0;
                if (rows < check.Min) throw check.TooFew.ToException();
                return check.Max is { Value: var most } && rows > most ? throw check.TooMany.ToException() : Eval(value, column);
            }
            case ScalarExpr.Binary b when IsArithmetic(b.op):
            {
                object? l = Eval(b.left, column), r = Eval(b.right, column);
                if (l is null || r is null) return null;
                return (l, r) switch
                {
                    (sbyte x, sbyte y) => Integer(b.op, x, y),
                    (byte x, byte y) => Integer(b.op, x, y),
                    (short x, short y) => Integer(b.op, x, y),
                    (ushort x, ushort y) => Integer(b.op, x, y),
                    (int x, int y) => Integer(b.op, x, y),
                    (uint x, uint y) => Integer(b.op, x, y),
                    (long x, long y) => Integer(b.op, x, y),
                    (ulong x, ulong y) => Integer(b.op, x, y),
                    (float x, float y) => Floating(b.op, x, y),
                    (double x, double y) => Floating(b.op, x, y),
                    _ => throw new NotSupportedException($"{l.GetType().Name} {b.op} {r.GetType().Name}"),
                };
            }
            case ScalarExpr.Binary b when b.op.IsEqMissing || b.op.IsNotEqMissing:
            {
                object? l = Eval(b.left, column), r = Eval(b.right, column);
                bool equal = l is null || r is null ? l is null && r is null : Compare(l, r) == 0;
                return b.op.IsEqMissing ? equal : !equal;
            }
            case ScalarExpr.Binary b:
            {
                object? l = Eval(b.left, column), r = Eval(b.right, column);
                if (l is null || r is null) return null;
                int c = Compare(l, r);
                return b.op switch
                {
                    _ when b.op.IsEq => c == 0,
                    _ when b.op.IsNotEq => c != 0,
                    _ when b.op.IsLt => c < 0,
                    _ when b.op.IsLtEq => c <= 0,
                    _ when b.op.IsGt => c > 0,
                    _ when b.op.IsGtEq => c >= 0,
                    _ => throw new NotSupportedException(b.op.ToString()),
                };
            }
            case ScalarExpr.InList i:
            {
                object? value = Eval(i.expr, column);
                LiteralValue[] items = [.. ((InListSource.Literals)i.source).Item];
                bool hasNull = items.Any(x => x is LiteralValue.Null);
                bool? result;
                if (value is null) result = i.nullsEqual ? hasNull : null;
                else if (items.Any(x => x is not LiteralValue.Null && Compare(value, x.BoxedValue!) == 0)) result = true;
                else result = hasNull && !i.nullsEqual ? null : false;
                return i.negated ? !result : result;
            }
            case ScalarExpr.Coalesce c:
                return Coalesce(c, column);
            default:
                throw new NotSupportedException(e.GetType().Name);
        }
    }

    /// <summary>A function of one floating number, as <see cref="Math"/> has it.</summary>
    private static Func<double, double>? One(ScalarFunction f) =>
        f.IsFloor ? Math.Floor : f.IsCeil ? Math.Ceiling : f.IsTruncate ? Math.Truncate : f.IsSqrt ? Math.Sqrt : f.IsCbrt ? Math.Cbrt : f.IsExp ? Math.Exp : f.IsLog ? Math.Log
        : f.IsSin ? Math.Sin : f.IsCos ? Math.Cos : f.IsTan ? Math.Tan : f.IsAsin ? Math.Asin : f.IsAcos ? Math.Acos : f.IsAtan ? Math.Atan
        : f.IsSinh ? Math.Sinh : f.IsCosh ? Math.Cosh : f.IsTanh ? Math.Tanh : null;

    /// <summary>The same of a Float32, as <see cref="MathF"/> has it: not always the double's result made narrower.</summary>
    private static float? SingleOf(ScalarFunction f, float v) =>
        f.IsFloor ? MathF.Floor(v) : f.IsCeil ? MathF.Ceiling(v) : f.IsTruncate ? MathF.Truncate(v) : f.IsSqrt ? MathF.Sqrt(v) : f.IsCbrt ? MathF.Cbrt(v) : f.IsExp ? MathF.Exp(v) : f.IsLog ? MathF.Log(v)
        : f.IsSin ? MathF.Sin(v) : f.IsCos ? MathF.Cos(v) : f.IsTan ? MathF.Tan(v) : f.IsAsin ? MathF.Asin(v) : f.IsAcos ? MathF.Acos(v) : f.IsAtan ? MathF.Atan(v)
        : f.IsSinh ? MathF.Sinh(v) : f.IsCosh ? MathF.Cosh(v) : f.IsTanh ? MathF.Tanh(v) : null;

    // Its own method: a lambda capturing column inside Eval would cost a closure on every call of Eval.
    private static object? Coalesce(ScalarExpr.Coalesce c, Func<string, object?> column) =>
        c.exprs.Select(x => Eval(x, column)).FirstOrDefault(x => x is not null);

    // (The same.)
    private static IEnumerable<string?> Texts(IEnumerable<ScalarExpr> of, Func<string, object?> column) => of.Select(x => (string?)Eval(x, column));

    private static bool IsArithmetic(BinaryOp op) =>
        op.IsAdd || op.IsSubtract || op.IsMultiply || op.IsDivide || op.IsTruncatedDivide || op.IsFloorDivide || op.IsModulo || op.IsPower || op.IsBitAnd || op.IsBitOr;

    /// <summary>
    /// Integer arithmetic in the operands' type (SEMANTICS.md, Arithmetic): wrapping; truncated division and the
    /// remainder by zero null, MinValue / -1 wrapping (remainder 0); floor division by its definition; Power by repeated
    /// multiplication (wrapping).
    /// </summary>
    private static object? Integer<T>(BinaryOp op, T x, T y) where T : System.Numerics.IBinaryInteger<T>
    {
        T minusOne = T.Zero - T.One;
        bool signed = T.IsNegative(minusOne);
        if (op.IsAdd) return x + y;
        if (op.IsSubtract) return x - y;
        if (op.IsMultiply) return x * y;
        if (op.IsBitAnd) return x & y;
        if (op.IsBitOr) return x | y;
        if (op.IsPower)
        {
            T p = T.One;
            for (T i = T.Zero; i < y; i++) p *= x;
            return p;
        }
        if (y == T.Zero) return null;
        if (signed && y == minusOne) return op.IsModulo ? T.Zero : T.Zero - x;
        if (op.IsTruncatedDivide) return x / y;
        if (op.IsModulo) return x % y;
        if (op.IsFloorDivide)
        {
            T q = x / y;
            return x % y != T.Zero && (T.IsNegative(x) != T.IsNegative(y)) ? q - T.One : q;
        }
        throw new NotSupportedException($"integer {op}");
    }

    /// <summary>Floating arithmetic in the operands' width (the remainder .NET's, truncated).</summary>
    private static object? Floating<T>(BinaryOp op, T x, T y) where T : System.Numerics.IFloatingPointIeee754<T>
    {
        if (op.IsAdd) return x + y;
        if (op.IsSubtract) return x - y;
        if (op.IsMultiply) return x * y;
        if (op.IsDivide) return x / y;
        if (op.IsModulo) return x % y;
        if (op.IsPower) return T.Pow(x, y);
        throw new NotSupportedException($"floating {op}");
    }

    /// <summary>
    /// A value cast as SEMANTICS.md says (Casts): numbers to integer and floating types as .NET's unchecked
    /// conversion; anything else unchanged (casts that keep values).
    /// </summary>
    private static object? Cast(object? value, LogicalType target)
    {
        var invariant = System.Globalization.CultureInfo.InvariantCulture;
        // A value as text: digits behind a sign, true and false, a date and a time in ISO 8601's digits, a space between them.
        if (target is LogicalType.Arrow { arrowType: Apache.Arrow.Types.StringType or Apache.Arrow.Types.StringViewType })
        {
            return value switch
            {
                null or string => value,
                bool truth => truth ? "true" : "false",
                DateOnly day => day.ToString("yyyy-MM-dd", invariant),
                DateTime moment => moment.ToString("yyyy-MM-dd HH:mm:ss.FFFFFFF", invariant),
                sbyte or byte or short or ushort or int or uint or long or ulong => ((IFormattable)value).ToString(null, invariant),
                _ => throw new NotSupportedException($"{value.GetType().Name} as text"),
            };
        }
        // Text as an integer: a number whose value is whole and in the type's range, else null.
        if (value is string text && target is LogicalType.Arrow { arrowType: Apache.Arrow.Types.IntegerType whole })
        {
            const System.Globalization.NumberStyles Number = System.Globalization.NumberStyles.AllowLeadingSign | System.Globalization.NumberStyles.AllowDecimalPoint | System.Globalization.NumberStyles.AllowExponent;
            if (!decimal.TryParse(text, Number, invariant, out decimal number) || number != decimal.Truncate(number)) return null;
            return whole switch
            {
                Apache.Arrow.Types.Int16Type => number is >= short.MinValue and <= short.MaxValue ? (short)number : null,
                Apache.Arrow.Types.Int32Type => number is >= int.MinValue and <= int.MaxValue ? (int)number : null,
                Apache.Arrow.Types.UInt32Type => number is >= uint.MinValue and <= uint.MaxValue ? (uint)number : null,
                Apache.Arrow.Types.Int64Type => number is >= long.MinValue and <= long.MaxValue ? (long)number : null,
                _ => throw new NotSupportedException($"text as {whole.Name}"),
            };
        }
        if (value is bool b && !target.Equals(LogicalTypes.Boolean)) value = b ? 1 : 0;
        if (value is null || target is not LogicalType.Arrow { arrowType: var type }) return value;
        // A date as its days, a time as its count of microseconds, and one as the other.
        switch (value, type)
        {
            case (DateOnly day, Apache.Arrow.Types.Int32Type): return day.DayNumber - DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber;
            case (DateTime moment, Apache.Arrow.Types.Int64Type): return (moment - DateTime.UnixEpoch).Ticks / TimeSpan.TicksPerMicrosecond;
            case (DateTime moment, Apache.Arrow.Types.Date32Type): return DateOnly.FromDateTime(moment);
            case (DateOnly day, Apache.Arrow.Types.TimestampType): return DateTime.SpecifyKind(day.ToDateTime(TimeOnly.MinValue), DateTimeKind.Utc);
        }
        if (value is not (sbyte or byte or short or ushort or int or uint or long or ulong or float or double)) return value;
        return type switch
        {
            Apache.Arrow.Types.Int8Type => (object)Convert<sbyte>(value),
            Apache.Arrow.Types.UInt8Type => Convert<byte>(value),
            Apache.Arrow.Types.Int16Type => Convert<short>(value),
            Apache.Arrow.Types.UInt16Type => Convert<ushort>(value),
            Apache.Arrow.Types.Int32Type => Convert<int>(value),
            Apache.Arrow.Types.UInt32Type => Convert<uint>(value),
            Apache.Arrow.Types.Int64Type => Convert<long>(value),
            Apache.Arrow.Types.UInt64Type => Convert<ulong>(value),
            Apache.Arrow.Types.FloatType => value switch
            {
                long l => (float)l,
                ulong u => (float)u,
                double d => (float)d,
                _ => Convert<float>(value),
            },
            Apache.Arrow.Types.DoubleType => value switch
            {
                long l => (double)l,
                ulong u => (double)u,
                _ => Convert<double>(value),
            },
            _ => value,
        };

        static T Convert<T>(object v) where T : System.Numerics.INumberBase<T> => v switch
        {
            sbyte x => T.CreateTruncating(x),
            byte x => T.CreateTruncating(x),
            short x => T.CreateTruncating(x),
            ushort x => T.CreateTruncating(x),
            int x => T.CreateTruncating(x),
            uint x => T.CreateTruncating(x),
            long x => T.CreateTruncating(x),
            ulong x => T.CreateTruncating(x),
            float x => T.CreateTruncating(x),
            double x => T.CreateTruncating(x),
            _ => throw new NotSupportedException(v.GetType().Name),
        };
    }

    // The engine's `$` is the end of the text; .NET's may stand before a last line feed.
    private static bool? Matches(object? text, object? pattern) => text is string t && pattern is string p
        ? System.Text.RegularExpressions.Regex.IsMatch(t, Characters(p.EndsWith('$') ? p[..^1] + @"\z" : p)) : null;

    // (Any one character of a LIKE pattern is a code point, the two units of one beyond U+FFFF.)
    private static string Characters(string pattern) => !pattern.StartsWith("^(?s:") ? pattern
        : pattern[..5] + System.Text.RegularExpressions.Regex.Replace(pattern[5..], @"\\.|\.(?!\*)", static m => m.Value == "." ? @"(?:[^\uD800-\uDFFF]|[\uD800-\uDBFF][\uDC00-\uDFFF])" : m.Value);

    public static bool IsNaN(object v) => v switch
    {
        double d => double.IsNaN(d),
        float f => float.IsNaN(f),
        Half h => Half.IsNaN(h),
        _ => false,
    };

    public static int Compare(object a, object b)
    {
        if (a is string x && b is string y) return Math.Sign(Encoding.UTF8.GetBytes(x).AsSpan().SequenceCompareTo(Encoding.UTF8.GetBytes(y)));
        if (a is bool p && b is bool q) return p.CompareTo(q);
        if (IsFloating(a) || IsFloating(b))
        {
            double l = ToDouble(a), r = ToDouble(b);
            return double.IsNaN(l) ? (double.IsNaN(r) ? 0 : 1) : double.IsNaN(r) ? -1 : l < r ? -1 : l > r ? 1 : 0;
        }
        if (ToExact(a) is decimal m && ToExact(b) is decimal n) return m.CompareTo(n);
        return Ticks(a).CompareTo(Ticks(b));

        static bool IsFloating(object v) => v is double or float or Half;
        static double ToDouble(object v) => v switch
        {
            double d => d,
            float f => f,
            Half h => (double)h,
            decimal m => (double)m,
            _ => Convert.ToDouble(v, System.Globalization.CultureInfo.InvariantCulture),
        };
        static decimal? ToExact(object v) => v switch
        {
            sbyte or byte or short or ushort or int or uint or long or ulong => Convert.ToDecimal(v, System.Globalization.CultureInfo.InvariantCulture),
            decimal m => m,
            _ => null,
        };
        static long Ticks(object v) => v switch
        {
            DateOnly d => d.DayNumber * TimeSpan.TicksPerDay,
            DateTime t => t.Ticks,
            DateTimeOffset o => o.UtcTicks,
            TimeOnly t => t.Ticks,
            TimeSpan s => s.Ticks,
            _ => throw new NotSupportedException($"compare {v.GetType().Name}"),
        };
    }
}
