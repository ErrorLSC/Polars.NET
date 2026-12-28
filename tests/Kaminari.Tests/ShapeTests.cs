using System.Collections;
using System.Globalization;
using System.Reflection;
using System.Runtime.CompilerServices;
using Kaminari.Inazuma;
using Kaminari.Linq;

namespace Kaminari.Tests;

/// <summary>
/// Every shape, run by the facade and by LINQ to Objects over the same rows. A shape either gives the same rows, or is refused
/// and listed with its reasons in <c>refused.tsv</c> (its name, the kind of refusal, the parts): one refused that is not listed
/// fails, and so does one listed that runs, so the list is what is refused, no more and no less. To write it anew, run the tests
/// with KAMINARI_REFUSED_OUT naming a file: the refusals go there and none fails; sort it into place.
/// </summary>
public sealed class ShapeTests
{
    public static TheoryData<string> Names => new([.. Ones.Select(static shape => shape.Name), .. Shapes.Lists.Select(static shape => shape.Name)]);

    // The engine as it is of itself over batches of a morsel, and over batches of a few rows on one thread and on some.
    private static readonly (EngineOptions? Options, int BatchRows)[] Runs = [(null, 65536), (new EngineOptions(Threads: 1), 64), (new EngineOptions(Threads: 4), 37)];

    private static readonly Dictionary<string, string> Listed =
        File.ReadLines(Path.Combine(AppContext.BaseDirectory, "refused.tsv")).Where(static line => line.Length > 0).ToDictionary(static line => line[..line.IndexOf('\t')]);

    private static readonly string? Out = Environment.GetEnvironmentVariable("KAMINARI_REFUSED_OUT");
    private static readonly Lock Writing = new();

    private static IEnumerable<Shape> Ones => [.. Shapes.All, .. Shapes.Values];

    [Fact]
    public void TheNamesAreApart() => Assert.Empty(Ones.Select(static shape => shape.Name).Concat(Shapes.Lists.Select(static shape => shape.Name)).GroupBy(static name => name).Where(static g => g.Count() > 1).Select(static g => g.Key));

    [Fact]
    public void TheListNamesShapesAlone() => Assert.Empty(Listed.Keys.Except(Ones.Select(static shape => shape.Name)).Except(Shapes.Lists.Select(static shape => shape.Name)));

    [Theory]
    [MemberData(nameof(Names))]
    public void AShape_GivesWhatLinqToObjectsGives_OrIsListedAsRefused(string name)
    {
        // (A shape over the baskets reads them in place of the orders: the same test, the same list.)
        if (Ones.SingleOrDefault(s => s.Name == name) is { } shape)
            Check(name, shape.Ordered, () => shape.Query(Rows.Orders.AsQueryable(), Rows.Customers.AsQueryable()), (options, batchRows) => shape.Query(Rows.Orders.AsQuery(options, batchRows), Rows.Customers.AsQuery(options, batchRows)));
        else
        {
            ListShape lists = Shapes.Lists.Single(s => s.Name == name);
            Check(name, lists.Ordered, () => lists.Query(Rows.Baskets.AsQueryable()), (options, batchRows) => lists.Query(Rows.Baskets.AsQuery(options, batchRows)));
        }
    }

    /// <summary>A shape over other tables of the same rows (files): it gives the same, and what is refused is what the list says.</summary>
    internal static void Check(string name, Func<EngineOptions?, IQueryable<Order>> orders, Func<EngineOptions?, IQueryable<Customer>> customers, Func<EngineOptions?, IQueryable<Basket>>? baskets)
    {
        if (Ones.SingleOrDefault(s => s.Name == name) is { } shape)
            Check(name, shape.Ordered, () => shape.Query(Rows.Orders.AsQueryable(), Rows.Customers.AsQueryable()), (options, _) => shape.Query(orders(options), customers(options)));
        else if (baskets is not null)
        {
            ListShape lists = Shapes.Lists.Single(s => s.Name == name);
            Check(name, lists.Ordered, () => lists.Query(Rows.Baskets.AsQueryable()), (options, _) => lists.Query(baskets(options)));
        }
    }

    private static void Check(string name, bool ordered, Func<object?> objects, Func<EngineOptions?, int, object?> engine)
    {
        List<string> expected = Formatted(objects(), ordered);
        foreach (var (options, batchRows) in Runs)
        {
            List<string> actual;
            try
            {
                actual = Formatted(engine(options, batchRows), ordered);
            }
            catch (QueryRefusedException refused)
            {
                // (Of a step left to the client the reason alone: what follows it is the step's text, with the names a compiler gives.)
                string parts = string.Join("; ", refused.Parts);
                string line = $"{name}\t{refused.Kind}\t{Short(refused.Kind == RefusalKind.ClientEvaluation ? parts.Split(':')[0] : parts)}";
                if (Out is not null)
                {
                    lock (Writing) File.AppendAllLines(Out, [line]);
                }
                else if (!Listed.TryGetValue(name, out string? listed)) Assert.Fail($"Refused and not listed in refused.tsv:\n{line}\n\n{refused.Message}");
                else Assert.Equal(listed, line.Replace("(over String)", "(over StringView)")); // (a file's texts are at times of the other layout)
                return;
            }
            if (Out is null && Listed.ContainsKey(name)) Assert.Fail($"'{name}' runs and is listed as refused: take it off refused.tsv.");
            Assert.Equal(expected, actual);
        }

        static string Short(string parts) => parts.ReplaceLineEndings(" ") is var line && line.Length > 300 ? line[..300] + " ..." : line;
    }

    // What a query gives, each element as text; in the order they come, or sorted where the query says none.
    private static List<string> Formatted(object? result, bool ordered)
    {
        // (The key of a group that is an element or the value; a sequence inside an element may be one in LINQ to Objects, for all its type says.)
        bool groups = result is not IQueryable { ElementType: var element } || element.IsGenericType && element.GetGenericTypeDefinition() == typeof(IGrouping<,>);
        List<string> rows = result is IEnumerable elements and not string && (result is IQueryable || Key(result) == "")
            ? [.. elements.Cast<object?>().Select(e => (groups && e is not null ? Key(e) : "") + Format(e))]
            : [(result is null ? "" : Key(result)) + Format(result)];
        if (!ordered) rows.Sort(StringComparer.Ordinal);
        return rows;
    }

    private static string Format(object? value) => value switch
    {
        null => "null",
        string text => $"\"{text}\"",
        double number => number.ToString("R", CultureInfo.InvariantCulture),
        DateTime time => time.ToString("O", CultureInfo.InvariantCulture),
        DateOnly day => day.ToString("O", CultureInfo.InvariantCulture),
        // The value, whatever its scale: a decimal comes back with the 18 places of its column (1.50 as 1.500000000000000000), equal to
        // what went in. What a division gives has those 18 places too, where System.Decimal keeps 28 digits: compared to 15 places.
        decimal number => Math.Round(number, 15).ToString("0.############################", CultureInfo.InvariantCulture),
        IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
        bool flag => flag ? "true" : "false",
        ITuple tuple => $"({string.Join(", ", Enumerable.Range(0, tuple.Length).Select(i => Format(tuple[i])))})",
        IEnumerable elements => $"[{string.Join(", ", elements.Cast<object?>().Select(Format))}]",
        _ => $"{{{string.Join(", ", value.GetType().GetProperties(BindingFlags.Public | BindingFlags.Instance).Where(static p => p.GetIndexParameters().Length == 0 && p.Name != "EqualityContract").Select(p => $"{p.Name} = {Format(p.GetValue(value))}"))}}}",
    };

    // The key of a group, before its rows.
    private static string Key(object group) =>
        group.GetType().GetInterfaces().FirstOrDefault(static t => t.IsGenericType && t.GetGenericTypeDefinition() == typeof(IGrouping<,>)) is { } grouping
            ? Format(grouping.GetProperty("Key")!.GetValue(group)) + ": "
            : "";
}
