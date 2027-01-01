using System.Globalization;
using System.Linq.Expressions;
using System.Numerics;
using System.Reflection;
using System.Text.RegularExpressions;
using Kaminari.Linq;

namespace Kaminari.Tests;

/// <summary>
/// What LINQ translates of .NET's own methods, the engine runs: each public method, property and constructor of the types below is given
/// columns, then constants, and the query bound, not run. Those the plan has an operator for and the engine no step are listed
/// in <c>unbound.tsv</c> (why, the name); one that is not listed fails the test, and so does one listed that binds.
/// (A method the plan has no operator for is called on the rows, or refused as such: that is no gap between the two.)
/// </summary>
public sealed partial class BclMethodTests
{
    private static readonly Type[] s_types =
    [
        typeof(Math), typeof(MathF), typeof(BitOperations), typeof(Convert), typeof(Regex), typeof(sbyte), typeof(byte), typeof(short), typeof(ushort), typeof(int), typeof(uint), typeof(long), typeof(ulong),
        typeof(float), typeof(double), typeof(decimal), typeof(bool), typeof(char), typeof(string), typeof(DateTime), typeof(DateTimeOffset), typeof(DateOnly), typeof(TimeOnly), typeof(TimeSpan), typeof(Guid),
    ];

    private static readonly ParameterExpression s_row = Expression.Parameter(typeof(Cells), "x");

    private static readonly ILookup<Type, PropertyInfo> s_columns = typeof(Cells).GetProperties().ToLookup(static p => p.PropertyType);

    [Fact]
    public void WhatIsTranslated_IsBound()
    {
        HashSet<string> refused = [.. s_types.SelectMany(Uses).Where(static use => use.Value.Type is { IsByRefLike: false, IsByRef: false, IsPointer: false } && !IsBound(use.Value)).Select(static use => use.Name)];
        string[] listed = [.. File.ReadLines(Path.Combine(AppContext.BaseDirectory, "unbound.tsv")).Where(static line => line.Length > 0).Select(static line => line[(line.IndexOf('\t') + 1)..])];
        Assert.True(refused.SetEquals(listed),
            $"Translated, and not run by the engine (give it a step, or list it with the reason in unbound.tsv):\n{string.Join('\n', refused.Except(listed).Order())}\n\nListed and bound (take it off):\n{string.Join('\n', listed.Except(refused).Order())}");
    }

    /// <summary>A type of .NET's own that no column holds: its constructor's arguments are no members of a row.</summary>
    [Fact]
    public void AnInt128_IsRefused() => Assert.ThrowsAny<NotSupportedException>(static () => ((ulong[])[1]).AsQuery().Select(static x => new Int128(0, x)).ToList());

    private static bool IsBound(Expression value)
    {
        IQueryable query = Rows.AsQuery().Provider.CreateQuery(Expression.Call(typeof(Queryable), nameof(Queryable.Select), [typeof(Cells), value.Type], Rows.AsQuery().Expression, Expression.Lambda(value, s_row)));
        try
        {
            ((IBoundQuery)query).EnsureRuns();
        }
        catch (QueryRefusedException refused)
        {
            return refused.Kind != RefusalKind.Engine;
        }
        catch (Exception e) when (e is ArgumentException or FormatException)
        {
            // Told what is wrong with the constants.
        }
        return true;
    }

    private static readonly Cells[] Rows = [];

    private static IEnumerable<(string Name, Expression Value)> Uses(Type type)
    {
        foreach (MethodInfo m in type.GetMethods(BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly))
        {
            if (m.IsGenericMethodDefinition || m.ReturnType == typeof(void) || m.Name.StartsWith("get_", StringComparison.Ordinal) && m.Name != "get_Chars") continue;
            foreach (Expression use in Given(m, type, static (on, of, given) => Expression.Call(on, (MethodInfo)of, given))) yield return ($"{type.Name}.{m.Name}", use);
        }
        foreach (PropertyInfo p in type.GetProperties(BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly).Where(p => s_columns.Contains(type) && p.GetIndexParameters().Length == 0))
            yield return ($"{type.Name}.{p.Name}", Expression.Property(Column(type, 0), p));
        foreach (ConstructorInfo c in type.GetConstructors())
            foreach (Expression use in Given(c, type, static (_, of, given) => Expression.New((ConstructorInfo)of, given))) yield return ($"{type.Name}.new", use);
    }

    // With a column for each parameter that has one, and with constants for all but the first operand; nothing where a parameter has neither.
    private static IEnumerable<Expression> Given(MethodBase method, Type type, Func<Expression?, MethodBase, Expression[], Expression> use)
    {
        ParameterInfo[] parameters = method.GetParameters();
        bool isOn = !method.IsStatic && !method.IsConstructor;
        if (isOn && !s_columns.Contains(type) || parameters.Any(static p => !s_columns.Contains(p.ParameterType) && Constant(p) is null)) yield break;
        foreach (bool constants in (bool[])[false, true])
        {
            Dictionary<Type, int> taken = [];
            Expression? on = isOn ? Next(type) : null;
            yield return use(on, method, [.. parameters.Select((p, i) => s_columns.Contains(p.ParameterType) && (!constants || i == 0 && !isOn) ? Next(p.ParameterType) : Constant(p)!)]);

            Expression Next(Type of)
            {
                int i = taken.GetValueOrDefault(of);
                taken[of] = i + 1;
                return Column(of, i);
            }
        }
    }

    private static MemberExpression Column(Type type, int i) => Expression.Property(s_row, s_columns[type].ElementAt(Math.Min(i, s_columns[type].Count() - 1)));

    private static ConstantExpression? Constant(ParameterInfo p)
    {
        Type type = p.ParameterType;
        object? value = type switch
        {
            _ when type == typeof(string) => p.Name == "format" ? Format(p.Member) : "a",
            _ when type == typeof(char) => 'a',
            _ when type == typeof(bool) => true,
            _ when type == typeof(IFormatProvider) || type == typeof(CultureInfo) => CultureInfo.InvariantCulture,
            _ when type == typeof(NumberStyles) => NumberStyles.Any,
            _ when type == typeof(StringComparison) => StringComparison.Ordinal,
            _ when type == typeof(char[]) => (char[])['a', 'b'],
            _ when type == typeof(string[]) => (string[])["a", "b"],
            _ when type == typeof(DateTime) => new DateTime(2024, 3, 5),
            _ when type == typeof(DateTimeOffset) => new DateTimeOffset(2024, 3, 5, 1, 2, 3, TimeSpan.Zero),
            _ when type == typeof(DateOnly) => new DateOnly(2024, 3, 5),
            _ when type == typeof(TimeOnly) => new TimeOnly(3, 5),
            _ when type == typeof(TimeSpan) => TimeSpan.FromHours(3),
            _ when type == typeof(Guid) => Guid.Empty,
            _ when type.IsEnum => Enum.GetValues(type).GetValue(0),
            _ when type.IsPrimitive && type != typeof(nint) && type != typeof(nuint) || type == typeof(decimal) => Convert.ChangeType(2 + p.Position, type, CultureInfo.InvariantCulture),
            _ => null,
        };
        return value is null ? null : Expression.Constant(value, type);
    }

    private static string Format(MemberInfo of) => of.DeclaringType switch
    {
        var t when t == typeof(string) => "{0}",
        var t when t == typeof(Guid) => "N",
        var t when t == typeof(TimeSpan) => "c",
        var t when t == typeof(TimeOnly) => "HH:mm",
        var t when t == typeof(DateTime) || t == typeof(DateTimeOffset) || t == typeof(DateOnly) => "yyyy-MM-dd",
        _ => "F2",
    };

    internal sealed record Cells(string S, string S2, char C, char C2, bool B, sbyte I8, sbyte I82, byte U8, byte U82, short I16, short I162, ushort U16, ushort U162, int I, int I2, int I3, uint U, uint U2, long L, long L2, ulong UL, ulong UL2,
        float F, float F2, float F3, double D, double D2, double D3, decimal M, decimal M2, DateTime Dt, DateTime Dt2, DateTimeOffset Do, DateTimeOffset Do2, DateOnly Da, DateOnly Da2, TimeOnly Ti, TimeOnly Ti2, TimeSpan Ts, TimeSpan Ts2, Guid G, Guid G2);

    [GeneratedRegex("[0-9]+-", RegexOptions.RightToLeft)]
    private static partial Regex Backwards();

    private sealed record Named(Guid Id, TimeSpan? Took);

    /// <summary>What is translated as a function of whole columns gives what .NET does, over many blocks: texts too long for a view, nulls, and rows behind a filter.</summary>
    [Fact]
    public void FunctionsOfWholeColumns_AreAsInDotNet()
    {
        Named[] rows = [.. Enumerable.Range(0, 20_000).Select(static i => new Named(new Guid(i, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10), i % 7 == 0 ? null : TimeSpan.FromMilliseconds(i * 1234.5)))];
        using DataFrame<Named> table = DataFrame.From(rows);
        Regex backwards = Backwards(); // (an option that .NET alone has)
        var found = table.AsQuery().Where(static r => r.Id != Guid.Empty).Select(r => new { Id = "id " + r.Id, Took = r.Took!.Value.ToString(), Count = backwards.Matches("" + r.Id).Count }).ToList();
        Assert.Equal(rows.Length, found.Count);
        for (int i = 0; i < rows.Length; i++)
        {
            Named r = rows[i];
            if (found[i].Id != "id " + r.Id || found[i].Took != r.Took?.ToString() || found[i].Count != backwards.Matches("" + r.Id).Count) Assert.Fail($"{r}: {found[i]}");
        }
    }
}
