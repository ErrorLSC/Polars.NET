#nullable disable warnings
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;
using Polars.CSharp;
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.NET.Linq.Fuzz;

/// <summary>A row of one column of each kind of value a query computes with.</summary>
public record Val(
    int Id, int I, int? NI, long L, short Sh, byte By, uint U, float F, double D, double? ND, decimal M, string S, string? NS, char C,
    bool B, bool? NB, Level E, Level? NE, DateOnly Day, DateTime At, DateTime? NAt, TimeOnly Time, TimeSpan Span, Guid G, decimal P);

/// <summary>A row's id and a value computed of it.</summary>
public record Out<T>(int Id, T V);

// Left out, as documented differences (linq.md): the text of a decimal (its column's scale), a capital of several characters
// (ß is SS), the value of a culture's CompareTo beyond its sign; decimals are compared to 14 places (a division keeps 18,
// and a remainder of a quotient moves the error up); a TimeSpan whole milliseconds or seconds where a template makes one of
// ticks or of a double (a duration column keeps microseconds).

/// <summary>
/// Expressions over values of every kind (numbers of each size, decimals, text, characters, enums, dates, times, spans, Guids,
/// nullables), made at random of the methods and operators of .NET a query may call: each is written as a C# lambda, so its
/// expression tree is the one the compiler makes of a user's query, and its parameters are replaced by other such expressions or by
/// columns and constants. An expression is selected, filtered on, sorted by, grouped by, aggregated or made distinct, over the
/// engine and over the records in memory, and the two compared in order. A failure is made smaller by leaving out rows and putting
/// a part or a column in place of a part of the expression. Usage: <c>scalars &lt;seed&gt; &lt;count&gt; [show-refused]</c>, or
/// <c>scalars-each &lt;seed&gt; &lt;times&gt; [show-refused]</c>: every method alone, over columns and constants.
/// </summary>
public static class Scalars
{
    /// <summary>A method or operator: a lambda whose parameters stand for its operands.</summary>
    private sealed record Tmpl(string Name, LambdaExpression Body)
    {
        public Type Ret => Body.ReturnType;
    }

    /// <summary>A part of an expression: a method over parts, a column, or a constant.</summary>
    private sealed record Node(Type Type, Tmpl Of = null, Node[] Kids = null, string Column = null, object Value = null)
    {
        // A part is built once and is one instance in every place its method reads it, as expression builders make it:
        // written out, the tree has a copy per path (CommonSubexpressions computes each once).
        public Expression Build(ParameterExpression x) =>
            Of is not null ? new Swap(Of.Body.Parameters, [.. Kids.Select(k => k.Build(x))]).Visit(Of.Body.Body)
            : Column is not null ? Expression.Property(x, Column)
            : Expression.Constant(Value, Type);

        public IEnumerable<Node> All() => Kids is null ? [this] : [this, .. Kids.SelectMany(k => k.All())];
    }

    private sealed class Swap(System.Collections.ObjectModel.ReadOnlyCollection<ParameterExpression> from, Expression[] to) : ExpressionVisitor
    {
        protected override Expression VisitParameter(ParameterExpression node) => from.IndexOf(node) is var i and >= 0 ? to[i] : node;
    }

    private static Tmpl F<A, R>(Expression<Func<A, R>> e, [CallerArgumentExpression(nameof(e))] string name = "") => new(name, e);
    private static Tmpl F<A, B, R>(Expression<Func<A, B, R>> e, [CallerArgumentExpression(nameof(e))] string name = "") => new(name, e);
    private static Tmpl F<A, B, C, R>(Expression<Func<A, B, C, R>> e, [CallerArgumentExpression(nameof(e))] string name = "") => new(name, e);

    private static readonly int[] Few = [1, 2, 7];
    private static readonly string[] Words = ["a", "ab", "é"];

    private static readonly Tmpl[] Written =
    [
        // int
        F((int a, int b) => a + b), F((int a, int b) => a - b), F((int a, int b) => a * b), F((int a, int b) => b == 0 ? a : a / b),
        F((int a, int b) => b == 0 ? a : a % b), F((int a) => -a), F((int a) => ~a), F((int a) => a << 3), F((int a) => a >> 2),
        F((int a, int b) => a & b), F((int a, int b) => a | b), F((int a, int b) => a ^ b), F((int a) => Math.Abs(a)),
        F((int a, int b) => Math.Max(a, b)), F((int a, int b) => Math.Min(a, b)), F((int a) => Math.Sign(a)), F((double d) => Math.Sign(d)),
        F((int a) => Math.Clamp(a, -3, 3)), F((int a) => checked(a + 1)), F((string s) => s.Length), F((string s, string t) => s.IndexOf(t)),
        F((string s, char c) => s.IndexOf(c)), F((string s, string t) => s.LastIndexOf(t)), F((string s, string t) => string.CompareOrdinal(s, t)),
        F((string s, string t) => string.Compare(s, t, StringComparison.Ordinal)), F((string s, string t) => Math.Sign(s.CompareTo(t))),
        F((string s, string t) => string.Compare(s, t, StringComparison.OrdinalIgnoreCase)), F((string s) => s.IndexOf("b", StringComparison.OrdinalIgnoreCase)),
        F((double d) => (int)d), F((long l) => (int)l), F((decimal m) => (int)m), F((char c) => (int)c), F((char c) => c - 'a'), F((Level e) => (int)e),
        F((short s) => s * 2), F((byte b) => b + 1), F((uint u) => (int)u), F((float f) => (int)f), F((DateOnly d) => d.Day), F((DateOnly d) => d.Month),
        F((DateOnly d) => d.Year), F((DateOnly d) => d.DayOfYear), F((DateOnly d) => (int)d.DayOfWeek), F((DateOnly d) => d.DayNumber),
        F((DateTime t) => t.Hour), F((DateTime t) => t.Minute), F((DateTime t) => t.Second), F((DateTime t) => t.Millisecond), F((DateTime t) => t.Microsecond),
        F((DateTime t) => t.Day), F((DateTime t) => (int)t.DayOfWeek), F((TimeOnly t) => t.Hour), F((TimeOnly t) => t.Minute), F((TimeOnly t) => t.Millisecond),
        F((TimeSpan s) => s.Days), F((TimeSpan s) => s.Hours), F((TimeSpan s) => s.Minutes), F((TimeSpan s) => (int)s.TotalMinutes),
        F((int? n, int a) => n ?? a), F((int? n) => n.GetValueOrDefault()), F((int? n) => n.GetValueOrDefault(-1)), F((bool b) => b ? 1 : 0),
        F((int a, int b) => a.CompareTo(b)), F((double a, double b) => a.CompareTo(b)), F((DateOnly a, DateOnly b) => a.CompareTo(b)),
        F((Guid a, Guid b) => a.CompareTo(b)), F((decimal a, decimal b) => a.CompareTo(b)), F((string s) => s.Count(c => c == 'a')),
        F((double d) => (int)Math.Round(d)), F((decimal m) => decimal.ToInt32(decimal.Truncate(m))), F((string s) => int.Parse(s)),
        F((int a) => Convert.ToInt32(a * 1.5)), F((string s, int a) => s.Length > 0 ? s[(a & int.MaxValue) % s.Length] - '0' : -1),
        // int?
        F((int a) => (int?)a), F((int? n, int a) => n + a), F((int? n) => n * 2), F((int? n, int? m) => n - m), F((string s) => s.Length > 1 ? s.Length : (int?)null),
        F((int? n) => -n), F((double? d) => (int?)d), F((int? n, int? m) => n ?? m),
        // long
        F((long a, long b) => a + b), F((long a, long b) => a * b), F((int a, int b) => (long)a * b), F((double d) => (long)d), F((DateTime t) => t.Ticks),
        F((TimeSpan s) => s.Ticks), F((long a) => a / 3), F((long a) => a % 7), F((long a) => Math.Abs(a)), F((uint u) => (long)u), F((int a) => Math.BigMul(a, a)),
        F((long l) => l >> 33), F((DateOnly d) => d.DayNumber * 86400L), F((int a) => (long)a), F((long a, long b) => Math.Max(a, b)),
        // short, byte, uint
        F((short a) => (short)(a + 1)), F((int a) => (short)a), F((short a, short b) => (short)(a * b)), F((byte b) => (byte)(b + 100)), F((int a) => (byte)a),
        F((char c) => (byte)c), F((uint u) => u + 1), F((int a) => (uint)a), F((uint u, uint v) => u - v), F((uint u) => u / 3), F((uint u) => u >> 1),
        // float
        F((float f) => f * 2), F((double d) => (float)d), F((float f) => MathF.Sqrt(f)), F((float f, int a) => f + a), F((float f) => MathF.Round(f)), F((float f) => -f),
        F((int a) => (float)a / 3), F((float f, float g) => Math.Max(f, g)),
        // double
        F((double a, double b) => a + b), F((double a, double b) => a - b), F((double a, double b) => a * b), F((double a, double b) => a / b),
        F((double a, double b) => a % b), F((double d) => Math.Sqrt(d)), F((double d) => Math.Pow(d, 2)), F((double a, double b) => Math.Pow(a, b)),
        F((double d) => Math.Floor(d)), F((double d) => Math.Ceiling(d)), F((double d) => Math.Round(d)), F((double d) => Math.Round(d, 1)),
        F((double d) => Math.Round(d, MidpointRounding.AwayFromZero)), F((double d) => Math.Round(d, 2, MidpointRounding.ToEven)), F((double d) => Math.Truncate(d)),
        F((double d) => Math.Log(d)), F((double d) => Math.Log10(d)), F((double d) => Math.Log2(d)), F((double d) => Math.Exp(d)), F((double a, double b) => Math.Max(a, b)),
        F((double a, double b) => Math.Min(a, b)), F((double d) => Math.Abs(d)), F((double a, double b) => Math.Atan2(a, b)), F((double d) => Math.Sin(d)),
        F((double d) => Math.Cos(d)), F((double d) => Math.Tan(d)), F((double d) => Math.Clamp(d, -1, 1)), F((double a, double b) => Math.CopySign(a, b)),
        F((double d) => Math.Cbrt(d)), F((int a) => (double)a), F((decimal m) => (double)m), F((float f) => (double)f), F((long l) => (double)l),
        F((TimeSpan s) => s.TotalHours), F((TimeSpan s) => s.TotalSeconds), F((double? n, double d) => n ?? d), F((int a) => a / 2.0), F((double d) => d * 0.1),
        F((double d) => Math.Round(d, 3)), F((double d) => double.IsNaN(d) ? 0 : d), F((DateTime a, DateTime b) => (a - b).TotalDays),
        F((decimal m) => (double)m / 3), F((uint u) => (double)u), F((double? n) => Math.Abs(n ?? 0)), F((string s) => double.Parse(s)),
        // double?
        F((double d) => (double?)d), F((double? n) => n * 2), F((double? n, double? m) => n + m), F((int? n) => (double?)n), F((double? n) => n > 1 ? n : null),
        // decimal
        F((decimal a, decimal b) => a + b), F((decimal a, decimal b) => a - b), F((decimal a, decimal b) => a * b), F((decimal a, decimal b) => b == 0 ? a : a / b),
        F((decimal a, decimal b) => b == 0 ? a : a % b), F((decimal m) => Math.Round(m)), F((decimal m) => Math.Round(m, 1)),
        F((decimal m) => Math.Round(m, 2, MidpointRounding.AwayFromZero)), F((decimal m) => Math.Floor(m)), F((decimal m) => Math.Ceiling(m)),
        F((decimal m) => decimal.Truncate(m)), F((decimal m) => Math.Abs(m)), F((decimal m) => -m), F((int a) => (decimal)a), F((long l) => (decimal)l),
        F((double d) => (decimal)d), F((decimal a, decimal b) => Math.Max(a, b)), F((decimal a, decimal b) => Math.Min(a, b)), F((decimal m) => m * 1.5m),
        F((decimal m) => m / 3), F((string s) => decimal.Parse(s)),
        // string
        F((string s, string t) => s + t), F((string s) => s.ToUpper()), F((string s) => s.ToLower()), F((string s) => s.ToUpperInvariant()),
        F((string s) => s.ToLowerInvariant()), F((string s) => s.Trim()), F((string s) => s.TrimStart()), F((string s) => s.TrimEnd()), F((string s) => s.Trim('a')),
        F((string s) => s.Replace("a", "xy")), F((string s) => s.Replace('a', 'b')), F((string s, string t) => t.Length == 0 ? s : s.Replace(t, "-")),
        F((string s) => s.Substring(Math.Min(1, s.Length))), F((string s) => s.Substring(0, Math.Min(2, s.Length))), F((string s) => s.Substring(s.Length / 2)),
        F((string s) => s.PadLeft(4)), F((string s) => s.PadLeft(4, '.')), F((string s) => s.PadRight(3, '*')), F((string s) => s.Insert(0, "<")),
        F((string s) => s.Remove(0, Math.Min(1, s.Length))), F((string s, string t) => string.Concat(s, t)), F((string s, string t, string u) => string.Concat(s, t, u)),
        F((int a, string s) => $"{a}:{s}"), F((int a) => a.ToString()), F((long l) => l.ToString()), F((double d) => d.ToString()), 
        F((float f) => f.ToString()), F((bool b) => b.ToString()), F((char c) => c.ToString()), F((Level e) => e.ToString()), F((DateOnly d) => d.ToString("yyyy-MM-dd")),
        F((DateOnly d) => d.ToString()), F((DateTime t) => t.ToString("yyyy-MM-dd HH:mm")), F((DateTime t) => t.ToString()), F((TimeOnly t) => t.ToString()),
        F((TimeSpan s) => s.ToString()), F((Guid g) => g.ToString()), F((int a) => a.ToString("D4")), F((double d) => d.ToString("F2")), F((decimal m) => m.ToString("0.00")),
        F((char c) => new string(c, 2)), F((string n, string s) => n ?? s), F((string s) => s.ToUpper().ToLower()),
        F((string n) => string.IsNullOrEmpty(n) ? "-" : n), F((string s) => s.Split(',')[0]), F((string s, char c) => s + c), F((char c) => char.ToString(c)),
        F((int a) => Convert.ToString(a)), F((double d) => Convert.ToString(d)), F((string s) => s.ToUpper().Replace("A", "4")), F((int? n) => n.ToString()),
        // char
        F((string s) => s.Length > 0 ? s[0] : '_'), F((string s) => s.Length > 0 ? s[s.Length - 1] : '_'), F((char c) => char.ToUpper(c)), F((char c) => char.ToLower(c)),
        F((char c) => char.ToUpperInvariant(c)), F((char c) => (char)(c + 1)), F((int a) => (char)('a' + (a & 7))),
        // bool
        F((bool a, bool b) => a && b), F((bool a, bool b) => a || b), F((bool a) => !a), F((bool a, bool b) => a ^ b), F((string s, string t) => s.StartsWith(t)),
        F((string s, string t) => s.EndsWith(t)), F((string s, string t) => s.Contains(t)), F((string s, char c) => s.Contains(c)), F((string s, char c) => s.StartsWith(c)),
        F((string s, string t) => s.Equals(t, StringComparison.OrdinalIgnoreCase)), F((string s) => s.StartsWith("A", StringComparison.OrdinalIgnoreCase)),
        F((string s) => s.Contains("B", StringComparison.OrdinalIgnoreCase)), F((string n) => string.IsNullOrEmpty(n)), F((string n) => string.IsNullOrWhiteSpace(n)),
        F((char c) => char.IsDigit(c)), F((char c) => char.IsLetter(c)), F((char c) => char.IsUpper(c)), F((char c) => char.IsLower(c)), F((char c) => char.IsWhiteSpace(c)),
        F((char c) => char.IsLetterOrDigit(c)), F((char c) => char.IsPunctuation(c)), F((double d) => double.IsNaN(d)), F((double d) => double.IsInfinity(d)),
        F((double d) => double.IsFinite(d)), F((double d) => double.IsNegative(d)), F((float f) => float.IsNaN(f)), F((int? n) => n.HasValue), F((double? n) => n.HasValue),
        F((string n) => n == null), F((int a) => Few.Contains(a)), F((string s) => Words.Contains(s)), F((double a, double b) => a.Equals(b)),
        F((DateOnly d) => d.DayOfWeek == DayOfWeek.Saturday), F((DateOnly d) => DateTime.IsLeapYear(d.Year)), F((Level e) => e == Level.Mid), F((Level e, Level f) => e < f),
        F((Level? e) => e == null), F((Level? e, Level f) => e == f), F((bool? n) => n == true), F((bool? n) => n != false), F((bool? n) => n ?? false),
        F((bool? n) => n.GetValueOrDefault()), F((string s) => s.Any(c => char.IsUpper(c))), F((string s) => s.All(c => c != 'b')), F((uint u) => u > 5u),
        F((TimeSpan s) => s < TimeSpan.Zero), F((DateTime? n) => n.HasValue), F((DateTime a) => a.TimeOfDay > TimeSpan.FromHours(12)), F((decimal m) => m > 1.25m),
        F((float f, double d) => f < d), F((long l, int a) => l == a), F((short s, byte b) => s > b), F((int? a, int? b) => a == b), F((int? a, int? b) => a < b),
        F((string s, string t) => object.Equals(s, t)), F((int? a, int b) => a.Equals(b)),
        // bool?
        F((bool b) => (bool?)b), F((bool? a, bool? b) => a & b), F((bool? a, bool? b) => a | b), F((bool? a) => !a), F((int? n) => n > 2 ? true : (bool?)null),
        // Level, Level?
        F((int a) => a > 2 ? Level.High : Level.Low), F((Level? e) => e ?? Level.Mid), F((int a) => (Level)((a & 1) * 5)), F((Level e) => e == Level.Low ? Level.Mid : e),
        F((Level e) => (Level?)e), F((bool b, Level e) => b ? e : (Level?)null),
        // DateOnly
        F((DateOnly d, int a) => d.AddDays(a % 1000)), F((DateOnly d, int a) => d.AddMonths(a % 24)), F((DateOnly d, int a) => d.AddYears(a % 5)),
        F((DateTime t) => DateOnly.FromDateTime(t)), F((DateOnly d, int a) => DateOnly.FromDayNumber(d.DayNumber + (a & 63))),
        F((int a, int b) => new DateOnly(2024, 1 + (a & 7), 1 + (b & 15))), F((DateOnly d) => new DateOnly(d.Year, d.Month, 1)),
        F((DateTime? n, DateOnly d) => n.HasValue ? DateOnly.FromDateTime(n.Value) : d), F((DateOnly d) => d.AddDays(1 - d.Day)),
        // DateTime
        F((DateTime t, int a) => t.AddDays(a % 400)), F((DateTime t, double d) => t.AddDays(d)), F((DateTime t, int a) => t.AddHours(a % 50)),
        F((DateTime t, int a) => t.AddMinutes(a % 1000)), F((DateTime t, int a) => t.AddSeconds(a % 100000)), F((DateTime t, int a) => t.AddMilliseconds(a % 5000)),
        F((DateTime t, int a) => t.AddMonths(a % 30)), F((DateTime t, int a) => t.AddYears(a % 3)), F((DateTime t) => t.Date), F((DateTime t, TimeSpan s) => t + s),
        F((DateTime t, TimeSpan s) => t - s), F((DateOnly d, TimeOnly t) => d.ToDateTime(t)), F((DateOnly d) => d.ToDateTime(TimeOnly.MinValue)),
        F((int a) => new DateTime(2024, 1 + (a & 7), 1)), F((DateOnly d) => new DateTime(d.Year, 1, 1)), F((DateTime? n, DateTime t) => n ?? t),
        F((DateTime t, int a) => t.AddTicks((a & 1023) * 10)), F((DateTime t, TimeSpan s) => t.Add(s)), F((DateTime t) => t.AddDays(1 - t.Day)),
        // DateTime?
        F((DateTime? n) => n.HasValue ? n.Value.AddDays(1) : (DateTime?)null), F((bool b, DateTime t) => b ? t : (DateTime?)null), F((DateTime t) => (DateTime?)t),
        // TimeOnly
        F((TimeOnly t) => t.AddHours(5)), F((TimeOnly t, int a) => t.AddHours(a % 30)), F((TimeOnly t) => t.AddMinutes(-90)), F((DateTime t) => TimeOnly.FromDateTime(t)),
        F((int a) => TimeOnly.FromTimeSpan(TimeSpan.FromMinutes(a & 1023))), F((int a, int b) => new TimeOnly(a & 15, b & 31)),
        // TimeSpan
        F((TimeSpan a, TimeSpan b) => a + b), F((TimeSpan a, TimeSpan b) => a - b), F((TimeSpan s) => -s), F((TimeSpan s) => s.Duration()),
        F((DateTime a, DateTime b) => a - b), F((TimeOnly a, TimeOnly b) => a - b), F((int a) => TimeSpan.FromMinutes(a & 255)), F((TimeSpan s) => s * 2),
        F((TimeSpan s) => s / 2), F((DateTime t) => t.TimeOfDay), F((TimeOnly t) => t.ToTimeSpan()), F((int a, int b) => new TimeSpan(a & 7, b & 59, 0)),
        F((int a) => TimeSpan.FromDays(a % 10)),
        // Guid
        F((bool b, Guid g) => b ? g : Guid.Empty),

        // The methods a query may call beside these, each alone (2026-12-16 inventory: which run natively, which as callbacks).
        // string
        F((string s, char c) => s.LastIndexOf(c)), F((string s, string t) => s.LastIndexOf(t, StringComparison.Ordinal)), F((string s, string t) => s.IndexOf(t, StringComparison.Ordinal)),
        F((string s, int a) => s.IndexOf('a', (a & int.MaxValue) % (s.Length + 1))), F((string s, string t) => string.Equals(s, t)), F((string s, string t) => s.Equals(t)),
        F((string s, string t) => string.Equals(s, t, StringComparison.Ordinal)), F((string s, string t) => s.Contains(t, StringComparison.Ordinal)),
        F((string s, string t, int a) => s.Insert((a & int.MaxValue) % (s.Length + 1), t)), F((string s, int a) => s.Substring((a & int.MaxValue) % (s.Length + 1))),
        F((string s, int a) => s.Remove((a & int.MaxValue) % (s.Length + 1))), F((string s, char c) => s.EndsWith(c)), F((string s) => s.Trim('a', ' ')),
        F((string s) => s.IndexOfAny(new[] { 'b', ',' })), F((string s) => s.Split(',').Length), F((string s, string t, string u) => s.Replace(t, u)),
        F((string s, int a) => s.PadLeft(a & 7)), F((string s, int a) => s.PadRight(a & 7, '-')), F((string s, string t) => s.StartsWith(t, StringComparison.Ordinal)),
        F((string s, string t) => string.Join(",", new[] { s, t })), F((string s, int a) => string.Concat(s, a)), F((char c, int a) => new string(c, a & 7)),
        F((string s, int a) => s.Length > 0 ? s[(a & int.MaxValue) % s.Length] : '_'), F((string s) => s.Count(char.IsLetter)),
        F((string s) => s.Any()), F((string s) => s.All(char.IsLetter)), F((string s) => s.Where(char.IsLetter).Count()), F((string s) => s.Distinct().Count()),
        F((string s) => s.FirstOrDefault()), F((string s) => s.LastOrDefault()), F((string s) => string.Concat(s.Reverse())), F((string s) => new string(s.Reverse().ToArray())),
        F((string s) => s.ToCharArray().Length), F((string s) => s.Contains('a')), F((string s, string t) => string.CompareOrdinal(s, t) < 0),
        F((string s) => s.Normalize()), F((string s) => string.IsNullOrEmpty(s) ? 0 : s.Length), F((string s, int a) => s.Length > 0 ? char.IsDigit(s, (a & int.MaxValue) % s.Length) : false),
        F((string s) => s.Equals("ab")), F((string s) => "ab".Equals(s)), F((string s) => s.TrimEnd(',')), F((string s) => s.Split(',', 2)[0]), F((string s, string t) => s.EndsWith(t, StringComparison.Ordinal)),
        F((string s, string t) => s.Replace(t, "", StringComparison.Ordinal)), F((char c) => string.Concat(c, c)), F((string s, char c) => s.Replace(c, '-')),
        // char
        F((char c) => char.IsAsciiDigit(c)), F((char c) => char.IsAsciiLetter(c)), F((char c) => char.GetNumericValue(c)), F((char a, char b) => a.CompareTo(b)),
        F((char a, char b) => a.Equals(b)), F((char c) => (ushort)c), F((int a) => (char)(97 + (a & 15))), F((char c) => (char)(c - 32)), F((char c) => char.IsBetween(c, 'a', 'z')),
        F((char c) => char.IsSymbol(c)), F((char c) => char.ToLowerInvariant(c)), F((char c) => Convert.ToInt32(c)), F((int a) => Convert.ToChar(a & 127)), F((char c) => (double)c),
        F((char c) => c.ToString().ToUpper()), F((char a, char b) => a < b ? a : b), F((char c) => char.IsAscii(c)), F((char c) => (long)c), F((byte b) => (char)b),
        // numbers
        F((long a, long b) => Math.BigMul(a, b)), F((uint u) => Math.BigMul(u, u)), F((int a, int b) => int.Max(a, b)), F((int a) => int.Abs(a)), F((int a) => int.IsEvenInteger(a)),
        F((int a) => int.IsPow2(a)), F((int a) => int.PopCount(a)), F((int a) => int.LeadingZeroCount(a)), F((int a) => int.TrailingZeroCount(a)), F((int a) => int.Log2(a & int.MaxValue)),
        F((int a) => int.RotateLeft(a, 3)), F((int a) => int.Sign(a)), F((int a) => int.IsNegative(a)), F((int a, int b) => int.CopySign(a, b == int.MinValue ? 1 : b)),
        F((double d) => double.IsPositive(d)), F((double d) => double.IsNegativeInfinity(d)), F((double d) => double.IsInteger(d)), F((float f) => float.IsNegative(f)),
        F((double a, double b, double c) => Math.FusedMultiplyAdd(a, b, c)), F((double d) => Math.Log(d, 3)), F((double a, double b) => Math.Log(a, b)), F((double d) => Math.Asinh(d)),
        F((double d) => Math.Acosh(d)), F((double d) => Math.Atanh(d)), F((double d) => Math.Sinh(d)), F((double d) => Math.Tanh(d)), F((double a, double b) => Math.MaxMagnitude(a, b)),
        F((double a, double b) => Math.MinMagnitude(a, b)), F((double a, double b) => Math.IEEERemainder(a, b)), F((double d, int a) => Math.ScaleB(d, a & 31)), F((double d) => Math.ILogB(d)),
        F((double d) => Math.Round(d, MidpointRounding.ToZero)), F((double d) => Math.Round(d, 1, MidpointRounding.ToNegativeInfinity)), F((double d) => Math.Round(d, MidpointRounding.ToPositiveInfinity)),
        F((double d) => double.Round(d)), F((double d) => double.Floor(d)), F((double d) => double.Max(d, 0)), F((double d) => double.Clamp(d, -1, 1)), F((double d) => double.Abs(d)),
        F((double d) => Math.Pow(10, d)), F((double d) => Math.Exp(d) - 1), F((double d) => d * d), F((float f, float g) => MathF.Pow(f, g)),
        F((decimal m) => decimal.Round(m, 2)), F((decimal m) => decimal.Negate(m)), F((decimal a, decimal b) => b == 0 ? a : decimal.Remainder(a, b)), F((decimal a, decimal b) => decimal.Add(a, b)),
        F((decimal a, decimal b) => decimal.Multiply(a, b)), F((decimal a, decimal b) => decimal.Compare(a, b)), F((decimal m) => decimal.ToDouble(m)), F((decimal m) => decimal.Floor(m)),
        F((decimal m) => Math.Round(m, MidpointRounding.ToZero)), F((decimal m) => Math.Round(m, 1, MidpointRounding.ToNegativeInfinity)), F((decimal m) => Math.Sign(m)), F((decimal m) => decimal.Abs(m)),
        F((decimal m) => decimal.Max(m, 1)), F((decimal m) => decimal.IsNegative(m)), F((decimal m) => decimal.IsInteger(m)), F((decimal m) => m % 1), F((decimal m) => (long)m), F((decimal m) => (float)m),
        F((long a, long b) => a.CompareTo(b)), F((short a, short b) => a.CompareTo(b)), F((byte a, byte b) => a.CompareTo(b)), F((uint a, uint b) => a.CompareTo(b)), F((float a, float b) => a.CompareTo(b)),
        F((int a) => a.ToString("X")), F((int a) => a.ToString("x8")), F((int a) => a.ToString("D")), F((int a) => a.ToString("0000")), F((long l) => l.ToString("D2")),
        F((double d) => d.ToString("F0")), F((double d) => d.ToString("E2")), F((double d) => d.ToString("0.##")), F((double d) => d.ToString("R")), F((double d) => d.ToString("G3")),
        F((decimal m) => m.ToString("F2")), F((decimal m) => m.ToString("F0")), F((decimal m) => m.ToString("N2")), F((decimal m) => m.ToString("0.#")), F((float f) => f.ToString("F1")),
        F((int a) => a.ToString("N0")), F((double d) => d.ToString("N3")), F((long l) => l.ToString("N1")), F((double d, int a) => $"{d:F1}|{a:N0}"), F((float f) => string.Format("{0:N2}", f)), F((int a) => a.ToString("P0")), F((double d) => d.ToString("P1")), F((uint u) => u.ToString()), F((short s) => s.ToString()), F((byte b) => b.ToString()),
        F((double? n) => n.ToString()), F((string s) => long.Parse(s)), F((string s) => float.Parse(s)), F((string s) => short.Parse(s)),
        F((double d) => Convert.ToInt64(d)), F((int a) => Convert.ToBoolean(a)), F((int a) => Convert.ToDouble(a)), F((char c) => Convert.ToString(c)), F((string s) => Convert.ToInt32(s)),
        F((bool b) => Convert.ToInt32(b)), F((decimal m) => Convert.ToInt32(m)), F((double d) => Convert.ToDecimal(d)), F((long l) => checked((int)l)), F((int a, int b) => checked(a * b)),
        F((uint u) => (ulong)u * 2), F((int a) => (sbyte)a), F((int a) => (ushort)a), F((double d) => (uint)d), F((float f) => (long)f),
        // dates and times
        F((DateTime t, TimeSpan s) => t.Subtract(s)), F((DateTime a, DateTime b) => a.Subtract(b)), F((DateTime a, DateTime b) => DateTime.Compare(a, b)), F((DateTime a, DateTime b) => a.CompareTo(b)),
        F((DateTime a, DateTime b) => a.Equals(b)), F((DateTime t) => t.DayOfYear), F((DateTime t) => t.Nanosecond), F((DateTime t) => t.Month), F((DateTime t) => t.Year),
        F((DateTime t) => DateTime.DaysInMonth(t.Year, t.Month)), F((int a) => DateTime.DaysInMonth(2024, 1 + (a & 7))), F((DateTime t) => t.AddTicks(-10)), F((DateTime t, long l) => t.AddTicks(l % 10_000_000 * 10)),
        F((DateTime t) => t.TimeOfDay.TotalMinutes), F((DateTime t) => t.Date.AddHours(6)), F((DateTime t, TimeOnly o) => t.Date + o.ToTimeSpan()), F((DateTime t, int a) => t.AddMicroseconds(a % 1000)),
        F((DateTime t) => DateOnly.FromDateTime(t).DayNumber), F((DateTime t) => t.ToString("yyyy-MM-dd")), F((DateTime t) => t.ToString("HH:mm:ss.fff")), F((DateTime t) => t.ToString("O")),
        F((DateTime t) => t.ToShortDateString()), F((DateTime t) => t.Ticks / TimeSpan.TicksPerDay), F((DateTime? n) => n.GetValueOrDefault()), F((DateTime? n, DateTime t) => n.GetValueOrDefault(t)),
        F((DateOnly d) => d.AddDays(-1)), F((DateOnly a, DateOnly b) => a.DayNumber - b.DayNumber), F((DateOnly d) => d.DayOfWeek), F((DateOnly a, DateOnly b) => a.Equals(b)), F((DateOnly d) => d.ToString("dd/MM/yyyy")),
        F((DateOnly d, TimeOnly t) => new DateTime(d, t)), F((DateOnly d) => DateOnly.FromDayNumber(d.DayNumber)), F((int a) => DateOnly.FromDayNumber(730_000 + (a & 4095))),
        F((TimeOnly t, TimeSpan s) => t.Add(s)), F((TimeOnly t, int a) => t.AddMinutes(a % 2000)), F((TimeOnly t) => t.Second), F((TimeOnly t) => t.Ticks), F((TimeOnly t) => t.Microsecond),
        F((TimeOnly t, TimeOnly a, TimeOnly b) => t.IsBetween(a, b)), F((TimeSpan s) => TimeOnly.FromTimeSpan(s.Duration() < TimeSpan.FromDays(1) ? s.Duration() : TimeSpan.Zero)),
        F((TimeOnly a, TimeOnly b) => a.CompareTo(b)), F((TimeOnly t) => t.ToString("HH:mm")), F((long l) => new TimeOnly(Math.Abs(l % (TimeSpan.TicksPerDay / 10)) * 10)), F((TimeOnly t) => t.ToTimeSpan().TotalSeconds),
        F((TimeSpan s) => s.Ticks / 10), F((TimeSpan s) => s.Negate()), F((TimeSpan a, TimeSpan b) => a.Add(b)), F((TimeSpan a, TimeSpan b) => a.Subtract(b)), F((TimeSpan a, TimeSpan b) => a.CompareTo(b)),
        F((TimeSpan a, TimeSpan b) => TimeSpan.Compare(a, b)), F((TimeSpan s) => s.Seconds), F((TimeSpan s) => s.Milliseconds), F((TimeSpan s) => s.TotalMilliseconds), F((TimeSpan s) => s * 1.5),
        F((TimeSpan a, TimeSpan b) => b == TimeSpan.Zero ? 0 : a / b), F((int a) => TimeSpan.FromHours(a % 100)), F((int a) => TimeSpan.FromSeconds(a % 100000)), F((double d) => TimeSpan.FromSeconds(Math.Round(Math.Clamp(d, -1e6, 1e6), 3))),
        F((int a) => TimeSpan.FromMilliseconds(a % 100000)), F((long l) => TimeSpan.FromTicks(l % 1_000_000_000 * 10_000)), F((int a) => TimeSpan.FromDays(a % 1000, a % 24)), F((long l) => new TimeSpan(l % 1_000_000_000 * 10_000)),
        F((TimeSpan s) => s.ToString("c")), F((TimeSpan s) => s.ToString(@"hh\:mm")), F((TimeSpan s) => s.Duration().TotalHours), F((TimeSpan s) => s == TimeSpan.Zero),
        // Guid, nullable, enum
        F((Guid g) => g.ToString("N")), F((Guid g) => g.ToString("D")), F((Guid a, Guid b) => a.Equals(b)), F((Guid g) => g == Guid.Empty), F((Guid g) => g.ToString().ToUpper()), F((Guid a, Guid b) => a.CompareTo(b) < 0),
        F((double? n) => n.GetValueOrDefault()), F((double? n) => n.GetValueOrDefault(-1)), F((bool? n) => n.GetValueOrDefault(true)), F((Level? e) => e.GetValueOrDefault()),
        F((int? a, int? b) => Nullable.Compare(a, b)), F((int? a, int? b) => Nullable.Equals(a, b)), F((int? n) => n.HasValue ? n.Value : 0), F((int? n) => n.Equals(2)),
        F((int? n) => (n ?? 0).CompareTo(1)), F((Level e, Level f) => e.CompareTo(f)), F((Level e) => Enum.IsDefined(e)), F((Level e) => e.ToString("D")), F((Level e) => e.HasFlag(Level.Low)),
        // Lists written out of the values (made in the engine), taken apart by list operations
        F((int a, int b) => new[] { a, b }.Max()), F((int a, int b, int c) => new[] { a, b, c }.Min()), F((int a, int b) => new[] { a, b, 7 }.Contains(a)),
        F((int a, int b, int c) => new List<int> { a, b, c }.Count(v => v > 1)), F((int a, int b) => new[] { a, b }.Any(v => v < 0)), F((int a, int b) => new[] { a, b }.All(v => v != 2)),
        F((int a, int b) => new[] { a, b }.Average()), F((long l, int a) => new[] { l, a }.Sum()), F((int a, int b) => new[] { b, a }[1]), F((int a, int b) => new[] { a, b }.Length),
        F((int? n, int a) => new int?[] { n, a }.Min()), F((int? n, int? m) => new[] { n, m, 3 }.Max()), F((double a, double b) => new[] { a, b, 0.5 }.Sum()),
        F((decimal m, decimal n) => new[] { m, n }.Sum()), F((decimal m, decimal n) => new[] { m, n, 0.125m }.Max()), F((string s, string t) => string.Join("|", new[] { s, t })),
        F((string s, string n) => new List<string> { s, n }.Contains("a")), F((string s, string n) => new[] { s, n }.Count(w => w == null)), F((DateOnly d, DateOnly e) => new[] { d, e }.Max()),
        F((bool b, bool c) => new[] { b, c }.Count(v => v)), F((Guid g, Guid h) => new[] { g, h, Guid.Empty }.Contains(g)), F((DateTime t, DateTime u) => new[] { t, u }.Min()),
        // Lists written out of objects, taken apart by list operations over their members
        F((int a, int b, string s) => new[] { new { V = a, W = s }, new { V = b, W = "k" } }.Max(e => e.V)),
        F((int a, string s, string t) => new[] { new { V = a, W = s }, new { V = 2, W = t } }.Count(e => e.W == null || e.V > 1)),
        F((int a, int? n) => new[] { new { V = a, N = n }, new { V = 2, N = (int?)null } }.Sum(e => e.N ?? e.V)),
        F((decimal m, decimal n) => new[] { new { M = m }, new { M = n }, new { M = 0.125m } }.Max(e => e.M)),
        F((string s, string t) => string.Join(",", new[] { ValueTuple.Create(s, 1), ValueTuple.Create(t, 2) }.Select(e => e.Item1))),
        F((double d, double e) => new[] { ValueTuple.Create(d, e), ValueTuple.Create(e, d) }.Any(p => p.Item1 < p.Item2)),
        F((DateOnly d, int a) => new[] { new { D = d, A = a }, new { D = d.AddDays(1), A = 0 } }.Min(e => e.D)),
    ];

    /// <summary>The kinds of values, each with its columns and some constants.</summary>
    private static readonly Dictionary<Type, (string[] Columns, object[] Values)> Kinds = new()
    {
        [typeof(int)] = (["I", "Id"], [0, 1, -1, 2, 3, 7, -7, 100, int.MaxValue, int.MinValue]),
        [typeof(int?)] = (["NI"], [null, 0, 2, -3]),
        [typeof(long)] = (["L"], [0L, 1L, -3L, 1L << 40, long.MaxValue, long.MinValue]),
        [typeof(short)] = (["Sh"], [(short)0, (short)1, (short)-1, short.MaxValue, short.MinValue, (short)300]),
        [typeof(byte)] = (["By"], [(byte)0, (byte)1, (byte)7, (byte)200, byte.MaxValue]),
        [typeof(uint)] = (["U"], [0u, 1u, 7u, uint.MaxValue, 3_000_000_000u]),
        [typeof(float)] = (["F"], [0f, -0f, 1.5f, -2.25f, float.NaN, float.PositiveInfinity, 3.4e38f, 1e-7f]),
        [typeof(double)] = (["D"], [0.0, -0.0, 0.5, -2.5, 1.5, 2.5, 0.1, 1e300, -1e-300, double.NaN, double.PositiveInfinity, double.NegativeInfinity]),
        [typeof(double?)] = (["ND"], [null, 0.5, double.NaN, -1.0]),
        [typeof(decimal)] = (["M", "P"], [0m, 1.5m, -2.25m, 0.125m, 100m, 12345.6789m, -0.5m]),
        [typeof(string)] = (["S", "S", "S", "NS"], ["", "a", "ab", "Ab", " a ", "abc", "ba", "é", "10", "a,b", "2.5"]),
        [typeof(char)] = (["C"], ['a', 'A', '0', ' ', 'é', 'z', '_']),
        [typeof(bool)] = (["B"], [true, false]),
        [typeof(bool?)] = (["NB"], [null, true, false]),
        [typeof(Level)] = (["E"], [Level.Low, Level.Mid, Level.High]),
        [typeof(Level?)] = (["NE"], [null, Level.Mid]),
        [typeof(DateOnly)] = (["Day"], [new DateOnly(2024, 2, 29), new DateOnly(1999, 12, 31), new DateOnly(2024, 1, 1), new DateOnly(1970, 1, 1), new DateOnly(2000, 3, 1)]),
        [typeof(DateTime)] = (["At"], [new DateTime(2024, 2, 29, 13, 45, 30).AddTicks(1_234_560), new DateTime(1999, 12, 31, 23, 59, 59), new DateTime(2024, 1, 1), new DateTime(1970, 1, 1), new DateTime(2000, 3, 1, 12, 0, 0, 500), new DateTime(1969, 12, 31, 23, 59, 59, 999, 999)]),
        [typeof(DateTime?)] = (["NAt"], [null, new DateTime(2024, 1, 1, 6, 0, 0)]),
        [typeof(TimeOnly)] = (["Time"], [new TimeOnly(0, 0), new TimeOnly(12, 30, 15), new TimeOnly(23, 59, 59, 999), new TimeOnly(6, 7, 8, 123, 456)]),
        [typeof(TimeSpan)] = (["Span"], [TimeSpan.Zero, new TimeSpan(1, 30, 0), -new TimeSpan(2, 3, 0, 0), TimeSpan.FromSeconds(59.5), TimeSpan.FromDays(1), TimeSpan.FromMilliseconds(-1)]),
        [typeof(Guid)] = (["G"], [Guid.Empty, new Guid("00000000-0000-0000-0000-000000000001"), new Guid("ffffffff-0000-0000-0000-000000000000"), new Guid("12345678-9abc-def0-1234-56789abcdef0")]),
    };

    private static readonly Type[] Ordered =
        [typeof(int), typeof(long), typeof(short), typeof(byte), typeof(uint), typeof(float), typeof(double), typeof(decimal), typeof(char), typeof(DateOnly),
         typeof(DateTime), typeof(TimeOnly), typeof(TimeSpan), typeof(int?), typeof(double?), typeof(DateTime?)];

    /// <summary>The written methods, comparisons of every kind that has them, and a condition choosing between two values of each kind.</summary>
    private static readonly Tmpl[] All = [.. Written, .. Comparisons(), .. Kinds.Keys.Select(Choice), .. Formats()];

    /// <summary>
    /// Custom format strings made at random (env FUZZ_FORMATS = their seed): numbers with digits, groups, a point, sections,
    /// literals, a percent or an exponent; dates and times of their parts between separators and quoted text; spans with escapes.
    /// </summary>
    private static IEnumerable<Tmpl> Formats()
    {
        Random r = new(int.TryParse(Environment.GetEnvironmentVariable("FUZZ_FORMATS"), out int seed) ? seed : 17);
        T Pick<T>(params T[] values) => values[r.Next(values.Length)];
        string Number()
        {
            string Section() =>
                Pick("", "", "x", "'ab'", "\\#", "-", "(") + Pick("0", "#", "#,#", "#,##0", "00", "#0", "0,0", "000")
                + Pick("", "", ".0", ".00", ".#", ".##", ".0#", ".000") + Pick("", "", "", "%", " u", "'k'", ")", "E+0", "e-00", "‰");
            string f = Section();
            if (r.Next(4) == 0) f += ";" + Section();
            if (r.Next(8) == 0) f += ";" + Section();
            return f;
        }
        string Parts(string[] tokens, string[] separators)
        {
            int n = r.Next(2, 5);
            string f = Pick(tokens);
            for (int i = 1; i < n; i++) f += Pick(separators) + Pick(tokens);
            return f;
        }
        string[] dateTokens = ["yyyy", "yy", "MM", "M", "dd", "d", "MMM", "ddd", "y"];
        string[] timeTokens = ["HH", "H", "hh", "h", "mm", "m", "ss", "s", "f", "ff", "fff", "ffffff", "FFF", "tt"];
        string[] separators = ["-", "/", ":", " ", ".", "'T'", "\\x", ""];
        for (int i = 0; i < 12; i++)
        {
            string f = Number();
            yield return Formatted<int>(f);
            yield return Formatted<long>(f);
            yield return Formatted<double>(f);
            yield return Formatted<decimal>(f);
            yield return Formatted<float>(f);
        }
        for (int i = 0; i < 10; i++)
        {
            yield return Formatted<DateOnly>(Parts(dateTokens, separators));
            yield return Formatted<TimeOnly>(Parts(timeTokens, separators));
            yield return Formatted<DateTime>(Parts([.. dateTokens, .. timeTokens], separators));
        }
        for (int i = 0; i < 4; i++)
            yield return Formatted<TimeSpan>(Parts(["d", "dd", "hh", "h", "mm", "ss", "fff", "ff", "%d"], ["\\:", "\\.", "' '"]).Replace("%d", "d"));

        static Tmpl Formatted<T>(string format)
        {
            var a = Expression.Parameter(typeof(T), "a");
            return new($"a => a.ToString(\"{format}\") of {typeof(T).Name}",
                Expression.Lambda(Expression.Call(a, typeof(T).GetMethod(nameof(ToString), [typeof(string)])!, Expression.Constant(format)), a));
        }
    }

    private static IEnumerable<Tmpl> Comparisons()
    {
        foreach (var t in Kinds.Keys)
        {
            bool ordered = Ordered.Contains(t);
            ExpressionType[] ops = ordered
                ? [ExpressionType.Equal, ExpressionType.NotEqual, ExpressionType.LessThan, ExpressionType.LessThanOrEqual, ExpressionType.GreaterThan, ExpressionType.GreaterThanOrEqual]
                : t.IsEnum || Nullable.GetUnderlyingType(t) is { IsEnum: true } ? [] : [ExpressionType.Equal, ExpressionType.NotEqual];
            foreach (var op in ops)
            {
                ParameterExpression a = Expression.Parameter(t, "a"), b = Expression.Parameter(t, "b");
                // As C# compares them: small integers and characters as ints.
                Expression Widened(ParameterExpression p) => t == typeof(char) || t == typeof(byte) || t == typeof(short) ? Expression.Convert(p, typeof(int)) : p;
                yield return new($"(a, b) => a {op} b of {t.Name}", Expression.Lambda(Expression.MakeBinary(op, Widened(a), Widened(b)), a, b));
            }
        }
    }

    private static Tmpl Choice(Type t)
    {
        ParameterExpression c = Expression.Parameter(typeof(bool), "c"), a = Expression.Parameter(t, "a"), b = Expression.Parameter(t, "b");
        return new($"(c, a, b) => c ? a : b of {t.Name}", Expression.Lambda(Expression.Condition(c, a, b), c, a, b));
    }

    private static readonly Dictionary<Type, Tmpl[]> ByType = All.GroupBy(t => t.Ret).ToDictionary(g => g.Key, g => g.ToArray());

    /// <summary>An expression of a kind, at most <paramref name="depth"/> methods deep.</summary>
    private static Node Make(Random r, Type t, int depth)
    {
        if (depth > 0 && r.Next(10) >= 3 && ByType.TryGetValue(t, out var ways))
        {
            var way = ways[r.Next(ways.Length)];
            return new(t, way, [.. way.Body.Parameters.Select(p => Make(r, p.Type, depth - 1))]);
        }
        return Leaf(r, t);
    }

    private static Node Leaf(Random r, Type t)
    {
        var (columns, values) = Kinds[t];
        return r.Next(10) < 6 ? new(t, Column: columns[r.Next(columns.Length)]) : new(t, Value: values[r.Next(values.Length)]);
    }

    // What is done with an expression: each method below returns the rows or the value.
    private sealed record End(string Name, Func<Type, bool> Takes, MethodInfo Run);

    private static End U(string name, Func<Type, bool> takes) => new(name, takes, typeof(Scalars).GetMethod(name, BindingFlags.NonPublic | BindingFlags.Static)!);

    private static readonly Type[] Summed = [typeof(int), typeof(long), typeof(float), typeof(double), typeof(decimal), typeof(int?), typeof(double?)];

    private static readonly End[] Ends =
    [
        U(nameof(Selected), _ => true), U(nameof(Selected), _ => true), U(nameof(Selected), _ => true),
        U(nameof(Filtered), t => t == typeof(bool)), U(nameof(Filtered), t => t == typeof(bool)),
        U(nameof(Sorted), t => t != typeof(bool?) && t != typeof(Level?)), U(nameof(SortedDescending), t => t != typeof(bool?) && t != typeof(Level?)),
        U(nameof(Grouped), _ => true), U(nameof(Distinct), _ => true), U(nameof(Largest), t => Ordered.Contains(t) || t == typeof(string)),
        U(nameof(Smallest), t => Ordered.Contains(t) || t == typeof(string)), U(nameof(Summed_), Summed.Contains), U(nameof(Averaged), Summed.Contains),
        U(nameof(Counted), t => t == typeof(bool)), U(nameof(AnyOf), t => t == typeof(bool)), U(nameof(Projected), _ => true),
        U(nameof(LookedUpBy), _ => true), U(nameof(LookedUp), _ => true),
    ];

    private static Expression<Func<Val, Out<T>>> Paired<T>(Expression<Func<Val, T>> e) =>
        Expression.Lambda<Func<Val, Out<T>>>(Expression.New(typeof(Out<T>).GetConstructors()[0], Expression.Property(e.Parameters[0], "Id"), e.Body), e.Parameters);

    private static object Selected<T>(IQueryable<Val> q, Expression<Func<Val, T>> e) => q.Select(Paired(e)).ToList();
    private static string Explained<T>(IQueryable<Val> q, Expression<Func<Val, T>> e) => q.Select(Paired(e)).Explain();
    private static object Filtered<T>(IQueryable<Val> q, Expression<Func<Val, T>> e) => q.Where((Expression<Func<Val, bool>>)(object)e).Select(x => x.Id).ToList();
    private static object Sorted<T>(IQueryable<Val> q, Expression<Func<Val, T>> e) => q.OrderBy(e).ThenBy(x => x.Id).Select(x => x.Id).ToList();
    private static object SortedDescending<T>(IQueryable<Val> q, Expression<Func<Val, T>> e) => q.OrderByDescending(e).ThenByDescending(x => x.Id).Select(x => x.Id).ToList();
    private static object Grouped<T>(IQueryable<Val> q, Expression<Func<Val, T>> e) => q.GroupBy(e).Select(g => new Out<T>(g.Count(), g.Key)).ToList();
    private static object Distinct<T>(IQueryable<Val> q, Expression<Func<Val, T>> e) => q.Select(e).Distinct().ToList();
    private static object Largest<T>(IQueryable<Val> q, Expression<Func<Val, T>> e) => q.Max(e);
    private static object Smallest<T>(IQueryable<Val> q, Expression<Func<Val, T>> e) => q.Min(e);
    private static object Projected<T>(IQueryable<Val> q, Expression<Func<Val, T>> e) => q.Where(x => x.Id % 2 == 0).Select(e).Take(4).ToList();
    // ToLookup reads its keys and elements itself (not through a query's rows): keyed by the value, and the value as the element.
    // LINQ to Objects' side is Enumerable.ToLookup (Polars' extension would catch its EnumerableQuery too).
    private static object LookedUpBy<T>(IQueryable<Val> q, Expression<Func<Val, T>> e) =>
        (q is EnumerableQuery ? q.AsEnumerable().ToLookup(e.Compile(), x => x.Id) : q.ToLookup(e, x => x.Id)).ToList();
    private static object LookedUp<T>(IQueryable<Val> q, Expression<Func<Val, T>> e) =>
        (q is EnumerableQuery ? q.AsEnumerable().ToLookup(x => x.Id % 3, e.Compile()) : q.ToLookup(x => x.Id % 3, e)).ToList();
    private static object Counted<T>(IQueryable<Val> q, Expression<Func<Val, T>> e) => q.Count((Expression<Func<Val, bool>>)(object)e);
    private static object AnyOf<T>(IQueryable<Val> q, Expression<Func<Val, T>> e) => (q.Any((Expression<Func<Val, bool>>)(object)e), q.All((Expression<Func<Val, bool>>)(object)e));

    private static object Summed_<T>(IQueryable<Val> q, Expression<Func<Val, T>> e) => e switch
    {
        Expression<Func<Val, int>> i => q.Sum(i),
        Expression<Func<Val, long>> l => q.Sum(l),
        Expression<Func<Val, float>> f => q.Sum(f),
        Expression<Func<Val, double>> d => q.Sum(d),
        Expression<Func<Val, decimal>> m => q.Sum(m),
        Expression<Func<Val, int?>> n => q.Sum(n),
        Expression<Func<Val, double?>> n => q.Sum(n),
        _ => throw new NotSupportedException(),
    };

    private static object Averaged<T>(IQueryable<Val> q, Expression<Func<Val, T>> e) => e switch
    {
        Expression<Func<Val, int>> i => q.Average(i),
        Expression<Func<Val, long>> l => q.Average(l),
        Expression<Func<Val, float>> f => q.Average(f),
        Expression<Func<Val, double>> d => q.Average(d),
        Expression<Func<Val, decimal>> m => q.Average(m),
        Expression<Func<Val, int?>> n => q.Average(n),
        Expression<Func<Val, double?>> n => q.Average(n),
        _ => throw new NotSupportedException(),
    };

    /// <summary>The values of P, a column of two places (a file's DECIMAL(15, 2)): its products and quotients have their own scales.</summary>
    private static readonly decimal[] Places = [0m, 1.5m, -2.25m, 0.07m, 100m, 12345678901.99m, -0.01m, 99999999999.99m];

    /// <summary>The rows as a frame, P as DECIMAL(15, 2).</summary>
    internal static DataFrame Frame(Val[] rows)
    {
        using var built = DataFrame.From<Val>(rows);
        return built.WithColumns(Polars.CSharp.Polars.Col("P").Cast(DataType.Decimal(15, 2)));
    }

    private static Val Row(Random r, int id)
    {
        T Pick<T>(Type t) => (T)Kinds[t].Values[r.Next(Kinds[t].Values.Length)];
        string text = Pick<string>(typeof(string));
        return new(id, Pick<int>(typeof(int)), Pick<int?>(typeof(int?)), Pick<long>(typeof(long)), Pick<short>(typeof(short)), Pick<byte>(typeof(byte)),
            Pick<uint>(typeof(uint)), Pick<float>(typeof(float)), Pick<double>(typeof(double)), Pick<double?>(typeof(double?)), Pick<decimal>(typeof(decimal)),
            text, r.Next(4) == 0 ? null : Pick<string>(typeof(string)), Pick<char>(typeof(char)), r.Next(2) == 0, Pick<bool?>(typeof(bool?)),
            Pick<Level>(typeof(Level)), Pick<Level?>(typeof(Level?)), Pick<DateOnly>(typeof(DateOnly)), Pick<DateTime>(typeof(DateTime)),
            Pick<DateTime?>(typeof(DateTime?)), Pick<TimeOnly>(typeof(TimeOnly)), Pick<TimeSpan>(typeof(TimeSpan)), Pick<Guid>(typeof(Guid)),
            Places[r.Next(Places.Length)]);
    }

    private enum Kind { Same, Refused, Throws, Order, Differs, RefThrows }

    private static (Kind Kind, string Want, string Got) Run(Val[] rows, Node node, End end)
    {
        var x = Expression.Parameter(typeof(Val), "x");
        var lambda = Expression.Lambda(node.Build(x), x);
        var run = end.Run.MakeGenericMethod(node.Type);
        string want;
        try { want = Steps.Text(run.Invoke(null, [rows.AsQueryable(), lambda])); }
        catch (Exception e) { return (Kind.RefThrows, Steps.Cause(e).GetType().Name, ""); }
        using var frame = Frame(rows);
        try
        {
            string got = Steps.Text(run.Invoke(null, [frame.AsQueryable<Val>(), lambda]));
            return (got == want ? Kind.Same : string.Concat(got.Order()) == string.Concat(want.Order()) ? Kind.Order : Kind.Differs, want, got);
        }
        catch (Exception e)
        {
            var cause = Steps.Cause(e);
            return (cause is PolarsPushdownException ? Kind.Refused : Kind.Throws, want, $"{cause.GetType().Name}: {cause.Message.ReplaceLineEndings(" ")}");
        }
        finally { NeverNulls.Check(); }
    }

    /// <summary>The smallest rows and expression with the same kind of outcome.</summary>
    private static (Val[] Rows, Node Node) Shrink(Val[] rows, Node node, End end, Kind kind)
    {
        bool Holds(Val[] r, Node n) => Run(r, n, end).Kind == kind;
        // A part in place of the whole it is in, or a column of its kind.
        for (bool smaller = true; smaller;)
        {
            smaller = false;
            foreach (var part in node.All().Where(n => n.Of is not null))
            {
                Node[] instead = [.. part.Kids.Where(k => k.Type == part.Type), .. Kinds[part.Type].Columns.Distinct().Select(c => new Node(part.Type, Column: c))];
                if (instead.Select(other => Replace(node, part, other)).FirstOrDefault(n => Holds(rows, n)) is { } fewer) { node = fewer; smaller = true; break; }
            }
        }
        for (int pass = 0; pass < 2; pass++)
            for (int i = rows.Length - 1; i >= 0; i--)
                if (rows.Where((_, k) => k != i).ToArray() is var fewer && Holds(fewer, node)) rows = fewer;
        return (rows, node);

        static Node Replace(Node at, Node part, Node with) =>
            ReferenceEquals(at, part) ? with : at.Kids is null ? at : at with { Kids = [.. at.Kids.Select(k => Replace(k, part, with))] };
    }

    private static string Shown(Val v) =>
        $"#{v.Id}(I={v.I} NI={Steps.Text(v.NI)} L={v.L} Sh={v.Sh} By={v.By} U={v.U} F={v.F} D={Steps.Text(v.D)} ND={Steps.Text(v.ND)} M={v.M} S={Steps.Text(v.S)} NS={Steps.Text(v.NS)} " +
        $"C='{v.C}' B={v.B} NB={Steps.Text(v.NB)} E={v.E} NE={Steps.Text(v.NE)} Day={v.Day:O} At={v.At:O} NAt={v.NAt:O} Time={v.Time:O} Span={v.Span:c} G={v.G})";

    /// <summary><paramref name="inner"/> under <c>t.AddDays(1 - t.Day)</c> <paramref name="times"/> times, the same node in both places.</summary>
    private static Expression<Func<Val, DateTime>> Shared(Expression<Func<Val, DateTime>> inner, int times)
    {
        Expression<Func<DateTime, DateTime>> step = t => t.AddDays(1 - t.Day);
        Expression body = inner.Body;
        for (int i = 0; i < times; i++) body = new Swap(step.Parameters, [body]).Visit(step.Body);
        return Expression.Lambda<Func<Val, DateTime>>(body, inner.Parameters);
    }

    /// <summary>
    /// <c>new DateOnly(d.Year, d.Month, 1)</c> and <c>d.AddDays(1 - d.Day)</c> by turns over a date of the row, <paramref name="levels"/>
    /// times, each part one instance in every place (fuzz seed 21 case 373 ran out of 6 GB).
    /// </summary>
    private static Expression<Func<Val, DateOnly>> NestedDates(int levels)
    {
        Expression<Func<Val, DateOnly>> start = x => new DateOnly(2024, 1 + (x.Id & 7), 1);
        Expression<Func<DateOnly, DateOnly>> first = d => new DateOnly(d.Year, d.Month, 1);
        Expression<Func<DateOnly, DateOnly>> back = d => d.AddDays(1 - d.Day);
        Expression body = start.Body;
        for (int i = 0; i < levels; i++)
        {
            body = new Swap(first.Parameters, [body]).Visit(first.Body);
            body = new Swap(back.Parameters, [body]).Visit(back.Body);
        }
        return Expression.Lambda<Func<Val, DateOnly>>(body, start.Parameters);
    }

    /// <summary><paramref name="inner"/> under <c>a + a</c> <paramref name="times"/> times, the same node in both places.</summary>
    private static Expression<Func<Val, int>> SharedInt(Expression<Func<Val, int>> inner, int times)
    {
        Expression<Func<int, int>> step = a => a + a;
        Expression body = inner.Body;
        for (int i = 0; i < times; i++) body = new Swap(step.Parameters, [body]).Visit(step.Body);
        return Expression.Lambda<Func<Val, int>>(body, inner.Parameters);
    }

    /// <summary>
    /// How the engine's time grows with the size of one expression that repeats a part: f(e) = e &gt; 0 ? e + 1 : e * 2
    /// nested k times holds the innermost part 3^k times. Inline (one expression) against each level computed once as a
    /// column first (with_columns), over a few rows (planning) and a million (running): <c>scalars-bench</c>.
    /// </summary>
    public static void Bench()
    {
        static Polars.CSharp.Expr Level(Polars.CSharp.Expr e) => Polars.CSharp.Polars.IfElse(e > 0, e + 1, e * 2);
        foreach (int rows in (int[])[6, 1_000_000])
        {
            using var frame = DataFrame.FromColumns(new { a = Enumerable.Range(0, rows).Select(i => (i % 7) - 3).ToArray() });
            long size = 1;
            for (int k = 1; k <= 9; k++)
            {
                size = 3 * size + 7;
                double Time(Func<LazyFrame> make)
                {
                    var first = System.Diagnostics.Stopwatch.StartNew();
                    using (var warm = make().Collect()) { }
                    // A case of seconds is measured once.
                    if (first.ElapsedMilliseconds > 2000) return first.Elapsed.TotalMilliseconds;
                    List<double> runs = [];
                    var budget = System.Diagnostics.Stopwatch.StartNew();
                    while (runs.Count < 3 || runs.Count < 30 && budget.ElapsedMilliseconds < 1500)
                    {
                        var watch = System.Diagnostics.Stopwatch.StartNew();
                        using (var done = make().Collect()) { }
                        runs.Add(watch.Elapsed.TotalMilliseconds);
                    }
                    runs.Sort();
                    return runs[runs.Count / 2];
                }
                double hoisted = Time(() =>
                {
                    var lf = frame.Lazy();
                    var previous = Polars.CSharp.Polars.Col("a");
                    for (int i = 1; i <= k; i++)
                    {
                        lf = lf.WithColumns(Level(previous).Alias($"t{i}"));
                        previous = Polars.CSharp.Polars.Col($"t{i}");
                    }
                    return lf.Select(previous.Alias("v"));
                });
                double inline = double.NaN;
                if (size < 3_000_000)
                {
                    inline = Time(() =>
                    {
                        var e = Polars.CSharp.Polars.Col("a");
                        for (int i = 1; i <= k; i++) e = Level(e);
                        return frame.Lazy().Select(e.Alias("v"));
                    });
                }
                Console.WriteLine($"rows {rows,9} k {k} nodes {size,9}: inline {inline,10:F2} ms  hoisted {hoisted,8:F2} ms");
                if (inline > 20_000) break;
            }
        }
    }

    /// <summary>
    /// Hand-written cases, each over the engine and in memory, with how long it took: <c>scalars-probe</c>
    /// (<c>FUZZ_PROBE=name</c> runs one). An expression instance used in two places (as expression builders make) is
    /// written out once per path to it: shared 4 took 14 s before its repeats were computed once (19 ms, 2026-12-15);
    /// the translation still makes an object per path (shared int 16: 0.8 s).
    /// </summary>
    public static void Probe()
    {
        Random r = new(1);
        Val[] rows = [.. Enumerable.Range(0, 6).Select(id => Row(r, id))];
        int factor = 3;
        (string Name, Val[] Rows, Func<IQueryable<Val>, object> Run)[] probes =
        [
            ("shared 1", rows, q => Selected(q, Shared(x => x.At.AddHours(x.Id % 50), 1))),
            ("shared 2", rows, q => Selected(q, Shared(x => x.At.AddHours(x.Id % 50), 2))),
            ("shared 3", rows, q => Selected(q, Shared(x => x.At.AddHours(x.Id % 50), 3))),
            ("shared 4", rows, q => Selected(q, Shared(x => x.At.AddHours(x.Id % 50), 4))),
            ("shared plain 4", rows, q => Selected(q, Shared(x => x.At, 4))),
            ("shared int 6", rows, q => Selected(q, SharedInt(x => x.I, 6))),
            ("shared 8", rows, q => Selected(q, Shared(x => x.At.AddHours(x.Id % 50), 8))),
            ("shared int 16", rows, q => Selected(q, SharedInt(x => x.I, 16))),
            ("shared captured 12", rows, q => Selected(q, SharedInt(x => x.I * factor, 12))),
            ("checked day", rows, q => Selected(q, x => x.At.AddSeconds(checked(x.Id + 1) % 100000).AddDays(1 - x.At.AddSeconds(checked(x.Id + 1) % 100000).Day))),
            ("checked hours day", rows, q => Selected(q, x => x.At.AddHours(x.Id % 50).AddSeconds(checked(x.Id + 1) % 100000).AddDays(1 - x.At.AddHours(x.Id % 50).AddSeconds(checked(x.Id + 1) % 100000).Day))),
            ("hours day", rows, q => Selected(q, x => x.At.AddHours(x.Id % 50).AddSeconds((x.Id + 1) % 100000).AddDays(1 - x.At.AddHours(x.Id % 50).AddSeconds((x.Id + 1) % 100000).Day))),
            ("hours 4", rows, q => Selected(q, x => x.At.AddHours(x.Id % 50).AddSeconds(x.Id % 9).AddMinutes(x.I % 7).AddHours(x.I % 3))),
            ("dates nested 3", rows, q => Sorted(q, NestedDates(3))),
            ("dates nested 2", rows, q => Sorted(q, NestedDates(2))),
            ("dates nested 1", rows, q => Sorted(q, NestedDates(1))),
            ("dates nested 1 plan", rows, q => q.Select(NestedDates(1)).ExplainLogicalPlan().Length),
            ("dates nested 2 plan", rows, q => q.Select(NestedDates(2)).ExplainLogicalPlan().Length),
            ("dates nested 2 native", rows, q => q.Select(NestedDates(2)).Explain().Length),
            ("dates nested 1 native text", rows, q => q.Select(NestedDates(1)).Explain()),
            ("months 4", rows, q => Selected(q, x => x.Day.AddMonths(x.I % 24).AddMonths(x.I % 24).AddMonths(x.I % 24).AddMonths(x.I % 24))),
        ];
        foreach (var (name, data, run) in probes.Where(p => Environment.GetEnvironmentVariable("FUZZ_PROBE") is not { } only || p.Name == only))
        {
            using var frame = Frame(data);
            var watch = System.Diagnostics.Stopwatch.StartNew();
            string got;
            try { got = Steps.Text(run(frame.AsQueryable<Val>())); } catch (Exception ex) { got = $"{Steps.Cause(ex).GetType().Name}: {Steps.Cause(ex).Message[..Math.Min(200, Steps.Cause(ex).Message.Length)]}"; }
            string want;
            try { want = Steps.Text(run(data.AsQueryable())); } catch (Exception ex) { want = $"{Steps.Cause(ex).GetType().Name}: {Steps.Cause(ex).Message}"; }
            Console.WriteLine($"{watch.ElapsedMilliseconds,6} ms {(got == want ? "same" : "DIFF")} {name}\n    want {want}\n    got  {got}");
        }
    }

    /// <summary>Counts the managed callbacks the engine is given (their warning), each one again in every case.</summary>
    private sealed class Callbacks : System.Diagnostics.TraceListener
    {
        private static readonly System.Collections.IDictionary Warned = (System.Collections.IDictionary)typeof(Kaminari.Sazanami.Data.Udf.ArrowUdfBatchAdapter)
            .GetField("s_warnedUdfs", BindingFlags.NonPublic | BindingFlags.Static)!.GetValue(null);

        public int Count;

        public void Reset() { Warned.Clear(); Count = 0; }

        public override void Write(string message) { }

        public override void WriteLine(string message)
        {
            if (message.Contains("UDF callback detected")) Count++;
        }
    }

    public static void Run(long seed, int count, bool showRefused, bool each = false, int first = 0)
    {
        Dictionary<Kind, int> kinds = [];
        Dictionary<string, (int Count, string Report)> findings = [];
        // Which methods run as managed callbacks: alone (scalars-each), by name; at random, how many cases.
        Dictionary<string, int> callbacks = [];
        Callbacks listener = new();
        System.Diagnostics.Trace.Listeners.Add(listener);
        var output = Console.Out;
        Console.SetOut(TextWriter.Null);
        for (int i = first; i < first + (each ? count * All.Length : count); i++)
        {
            Random r = new(unchecked((int)(seed * 1_000_003 + i)));
            Val[] rows = [.. Enumerable.Range(0, r.Next(4) == 0 ? r.Next(0, 3) : r.Next(3, 11)).Select(id => Row(r, id))];
            Node node;
            if (each)
            {
                // Every method alone: over columns the first time, then over columns and constants.
                var way = All[i % All.Length];
                node = new(way.Ret, way, [.. way.Body.Parameters.Select(p => i / All.Length == 0 ? new Node(p.Type, Column: Kinds[p.Type].Columns[0]) : Leaf(r, p.Type))]);
            }
            else
            {
                var types = Kinds.Keys.ToArray();
                node = Make(r, types[r.Next(types.Length)], r.Next(1, 5));
            }
            End[] fit = [.. Ends.Where(e => e.Takes(node.Type))];
            var end = each ? Ends[0] : fit[r.Next(fit.Length)];
            // FUZZ_TRACE=1 names each case before it runs, to find one that does not end.
            if (Environment.GetEnvironmentVariable("FUZZ_TRACE") is not null)
                Console.Error.WriteLine($"case {i} ({rows.Length} rows): {end.Run.Name}: {node.Build(Expression.Parameter(typeof(Val), "x"))}");
            listener.Reset();
            var (kind, _, _) = Run(rows, node, end);
            kinds[kind] = kinds.GetValueOrDefault(kind) + 1;
            // Alone, how the engine runs it: natively, through a callback, or the selection in .NET (hybrid).
            string how = listener.Count > 0 ? "callback" : null;
            if (each && kind != Kind.RefThrows)
            {
                using var explained = Frame(rows);
                var v = Expression.Parameter(typeof(Val), "x");
                string plan = (string)typeof(Scalars).GetMethod(nameof(Explained), BindingFlags.NonPublic | BindingFlags.Static)!.MakeGenericMethod(node.Type)
                    .Invoke(null, [explained.AsQueryable<Val>(), Expression.Lambda(node.Build(v), v)]);
                how = plan.Contains("UDF Callback") ? "callback" : plan.Contains("Hybrid") ? "hybrid" : plan.Contains("Fallback") ? "fallback" : how;
            }
            if (how is not null)
            {
                string name = each ? $"{how}: {node.Of.Name}" : "(any)";
                callbacks[name] = callbacks.GetValueOrDefault(name) + 1;
            }
            if (kind is Kind.Same or Kind.RefThrows || kind == Kind.Refused && !showRefused) continue;
            (rows, node) = Shrink(rows, node, end, kind);
            var (_, want, got) = Run(rows, node, end);
            var x = Expression.Parameter(typeof(Val), "x");
            string shape = $"{end.Run.Name}: {node.Build(x)}";
            string key = kind + shape;
            findings[key] = findings.TryGetValue(key, out var known)
                ? known with { Count = known.Count + 1 }
                : (1, $"{kind} (seed {seed}, case {i})\n  {shape}\n  rows {string.Join("\n       ", rows.Select(Shown))}\n  want {Cut(want)}\n  got  {Cut(got)}");
        }
        Console.SetOut(output);
        System.Diagnostics.Trace.Listeners.Remove(listener);
        Console.WriteLine($"SCALARS seed={seed} count={count} {string.Join(" ", kinds.OrderBy(k => k.Key).Select(k => $"{k.Key}={k.Value}"))}; {findings.Count} findings; " +
            $"{callbacks.Values.Sum()} cases not native");
        foreach (var (name, n) in callbacks.OrderBy(c => c.Key)) Console.WriteLine($"  x{n} {name}");
        foreach (var (n, report) in findings.Values.OrderBy(f => f.Report.StartsWith("Refused")).ThenByDescending(f => f.Count)) Console.WriteLine($"\n--- x{n} {report}");

        static string Cut(string text) => text.Length > (Environment.GetEnvironmentVariable("FUZZ_FULL") is null ? 700 : int.MaxValue) ? text[..700] + ".." : text;
    }
}
