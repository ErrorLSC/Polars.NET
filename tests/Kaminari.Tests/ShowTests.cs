using Kaminari.Linq;
using Kaminari.Sazanami.Display;
using Kaminari.Sql;

namespace Kaminari.Tests;

/// <summary>Frames and queries as tables of text, and how many nulls a column has.</summary>
public sealed class ShowTests
{
    public sealed record Place(string? Name, int Zip);

    public sealed record Mixed(Guid Key, decimal Price, DateTime At, TimeSpan? Took, DayOfWeek Day, Place? Place, int?[] Counts, Dictionary<string, double> Stock);

    public sealed record Wide(int A, string B, string C, string D, string E, int F);

    [Fact]
    public void AFrame_ShowsItsFirstAndLastRows()
    {
        using DataFrame<Customer> customers = DataFrame.From(Rows.Customers);
        const string Table = """
            ┌─────┬─────────┬─────────┬──────┐
            │  Id │ Name    │ City    │  Age │
            │ int │ string? │ string? │ int? │
            ├─────┼─────────┼─────────┼──────┤
            │   0 │ name00  │ null    │ null │
            │   1 │ name01  │ lima    │   23 │
            │   … │ …       │ …       │    … │
            │  39 │ name39  │ bread   │   37 │
            └─────┴─────────┴─────────┴──────┘
            40 rows, 4 columns (3 rows shown)
            """;
        Assert.Equal(Table, customers.ToString(3));
        using DataFrame untyped = customers.AsUntyped();
        Assert.Equal(Table, untyped.ToString(3));
        Assert.EndsWith("40 rows, 4 columns (10 rows shown)", customers.ToString());
        Assert.EndsWith("┘\n40 rows, 4 columns", customers.ToString(40));
        Assert.EndsWith("┤\n└─────┴─────────┴─────────┴──────┘\n40 rows, 4 columns (0 rows shown)", customers.ToString(0));
        Assert.Throws<ArgumentOutOfRangeException>(() => customers.ToString(-1));

        Assert.Equal(Rows.Customers.Count(static c => c.City is null), customers.NullCount("city"));
        Assert.Equal(Rows.Customers.Count(static c => c.Age is null), untyped.NullCount("Age"));
        Assert.Equal(0, untyped.NullCount("Id"));
        Assert.Throws<KeyNotFoundException>(() => untyped.NullCount("Town"));

        customers.Dispose();
        Assert.Equal("A disposed frame of 40 rows and 4 columns", customers.ToString());
        Assert.Throws<ObjectDisposedException>(() => customers.ToString(3));
        Assert.Throws<ObjectDisposedException>(() => customers.NullCount("City"));
    }

    [Fact]
    public void Values_AreWrittenByTheirTypes()
    {
        Guid key = Guid.Parse("00112233-4455-6677-8899-aabbccddeeff");
        using DataFrame<Mixed> rows = DataFrame.From<Mixed>(
        [
            new(key, 12.5m, new(2024, 2, 29, 13, 45, 0), new(1, 2, 3, 4, 500), DayOfWeek.Friday, new("oslo", 10), [1, null], new() { ["a"] = 0.5 }),
            new(key, -1m, new DateTime(1969, 12, 31, 23, 59, 59).AddMilliseconds(250), null, DayOfWeek.Monday, null, [], []),
        ]);
        using DataFrame untyped = rows.AsUntyped();
        string[] lines = FrameText.Of(untyped.Rows, untyped.Schema, null, 10, width: 400).Split('\n');
        Assert.Equal([$"{key}", "12.50", "2024-02-29 13:45:00", "1.02:03:04.500", "Friday", "{Name: \"oslo\", Zip: 10}", "[1, null]", "{\"a\": 0.5}"], Cells(lines[4]));
        Assert.Equal([$"{key}", "-1.00", "1969-12-31 23:59:59.250", "null", "Monday", "null", "[]", "{}"], Cells(lines[5]));
        Assert.Equal(1, rows.NullCount("Place"));
        Assert.Contains($"│ {key} │           12.50 │", rows.ToString());
        // An enum's names lie in a dictionary: its nulls are counted too.
        Assert.Equal(1, DataFrame.From<DayOfWeek?>([DayOfWeek.Friday, null]).NullCount("value"));

        static string[] Cells(string line) => [.. line.Trim('│').Split('│').Select(static cell => cell.Trim())];
    }

    [Fact]
    public void WhatIsTooWide_IsCut_AndColumnsInTheMiddleLeftOut()
    {
        string text = new('x', 60);
        using DataFrame<Wide> rows = DataFrame.From<Wide>([new(1, text, "日本語", "a\tb\e[31m", text, 2), new(2, "", "null", "é", text, 3)]);
        string[] lines = rows.ToString().Split('\n');
        Assert.Equal($"│   1 │ {text[..39]}… │ 日本語  │ a␉b␛[31m │ {text[..39]}… │   2 │", lines[4]);
        Assert.Equal("│   2 │ \"\"", lines[5][..10]);
        Assert.All(lines[..^1], static line => Assert.InRange(CellText.Width(line), 100, 120));
        Assert.Single(lines[..^1].Select(static line => CellText.Width(line)).Distinct());

        string columns = string.Join(", ", Enumerable.Range(10, 90).Select(static i => $"{i} AS c{i}"));
        using DataFrame many = DataFrame.From([1]).Sql("SELECT " + columns + " FROM self").ToDataFrame();
        lines = many.ToString().Split('\n');
        Assert.StartsWith("│  c10 │  c11 │", lines[1]);
        Assert.Contains(" │ … │ ", lines[1]);
        Assert.EndsWith("│  c98 │  c99 │", lines[1]);
        Assert.Equal("1 row, 90 columns (16 columns shown)", lines[^1]);
    }

    /// <summary>What a query shows are its first rows, and no more of them are read: the source here fails beyond the few that are needed.</summary>
    [Fact]
    public void AQuery_ShowsItsFirstRows()
    {
        SqlCatalog catalog = new();
        catalog.Add("customers", Rows.Customers.AsQuery());
        string shown = Shown(() =>
        {
            Endless().AsQuery(null, batchRows: 16).Where(static i => i % 2 == 0).Show(3);
            catalog.Query("SELECT Name FROM customers ORDER BY Id DESC").Show(2);
            catalog.Query("SELECT Name FROM customers WHERE Id < 2").Show();
            ((IQueryable<int>)DataFrame.From([7, 8, 9])).Show(2);
        });
        Assert.Contains("│     0 │\n│     2 │\n│     4 │\n│     … │\n└───────┘\nthe first 3 rows, 1 column\n", shown);
        Assert.Contains("│ name39  │\n│ name38  │\n│ …       │\n└─────────┘\nthe first 2 rows, 1 column\n", shown);
        Assert.Contains("│ name00  │\n│ name01  │\n└─────────┘\n2 rows, 1 column\n", shown);
        Assert.Contains("│     7 │\n│     … │\n│     9 │\n└───────┘\n3 rows, 1 column (2 rows shown)\n", shown);

        static IEnumerable<int> Endless()
        {
            for (int i = 0; ; i++) yield return i < 100_000 ? i : throw new InvalidOperationException("Read on.");
        }

        static string Shown(Action show)
        {
            TextWriter console = Console.Out;
            using StringWriter text = new() { NewLine = "\n" };
            Console.SetOut(text);
            try
            {
                show();
            }
            finally
            {
                Console.SetOut(console);
            }
            return text.ToString();
        }
    }
}
