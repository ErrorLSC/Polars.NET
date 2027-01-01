using System.Globalization;
using Kaminari.Linq;
using Kaminari.Samidare.Sql;
using static Kaminari.Tests.UserMethods;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>Functions of the caller's in SQL (<see cref="SqlFunctions"/>): what they give, how they are named, and what is refused where.</summary>
public sealed class SqlFunctionTests
{
    public static TheoryData<string> Names => new([.. SqlFunctions.Queries.Concat(SqlFunctions.OfRows).Select(static q => q.Name)]);

    [Theory]
    [MemberData(nameof(Names))]
    public void AreCalled_AsLinqToObjectsCallsThem(string name)
    {
        var (_, sql, expected) = SqlFunctions.Queries.Concat(SqlFunctions.OfRows).Single(q => q.Name == name);
        Assert.Equal(ShapeText.Of(expected(), true), ShapeText.Of(SqlFunctions.Run(sql), true));
    }

    [Theory]
    [InlineData("SELECT bend(Price) FROM items", "bend(Price)", "Unknown function bend()", "Did you mean band?")]
    [InlineData("SELECT band(Price, 2) FROM items", "band(Price, 2)", "band() takes 1 argument(s), not 2", null)]
    [InlineData("SELECT band() FROM items", "band()", "band() takes 1 argument(s), not 0", null)]
    [InlineData("SELECT band(Name) FROM items", "Name", "Argument 1 of band() is of type DOUBLE, not VARCHAR", "Convert it with CAST(... AS DOUBLE).")]
    [InlineData("SELECT band('5') FROM items", "'5'", "Argument 1 of band() is of type DOUBLE, not VARCHAR", "Convert it with CAST(... AS DOUBLE).")]
    [InlineData("SELECT halved(Price) FROM items", "Price", "Argument 1 of halved() is of type INTEGER, not DOUBLE", "Convert it with CAST(... AS INTEGER).")]
    [InlineData("SELECT halved(Big) FROM items", "Big", "Argument 1 of halved() is of type INTEGER, not BIGINT", "Convert it with CAST(... AS INTEGER).")]
    [InlineData("SELECT rounded(Price, 2) FROM items", "Price", "Argument 1 of rounded() is of type DECIMAL(38, 18), not DOUBLE", "Convert it with CAST(... AS DECIMAL(38, 18)).")]
    [InlineData("SELECT next_month(At) FROM items", "At", "Argument 1 of next_month() is of type DATE, not TIMESTAMP", "Convert it with CAST(... AS DATE).")]
    [InlineData("SELECT next_month(Name) FROM items", "Name", "Argument 1 of next_month() is of type DATE, not VARCHAR", "Convert it with CAST(... AS DATE).")]
    [InlineData("SELECT other(Price) FROM items", "Price", "Argument 1 of other() is of type VARCHAR or UTINYINT, not DOUBLE", "Convert it with CAST(... AS VARCHAR).")]
    [InlineData("SELECT at_rank(Price, 0.5) FROM items", "Price", "Argument 1 of at_rank() is of type DOUBLE[], not DOUBLE", "The values of a group are list(...), in an order list(... ORDER BY ...).")]
    [InlineData("SELECT band(list(Price)) FROM items", "list(Price)", "Argument 1 of band() is of type DOUBLE, not DOUBLE[]", "It takes one value.")]
    [InlineData("SELECT folded(list(Price)) FROM items", "list(Price)", "An item of argument 1 of folded() is of type INTEGER, not DOUBLE", "Convert it with CAST(... AS INTEGER).")]
    [InlineData("SELECT weeks(list(Price), 1) FROM items", "list(Price)", "An item of argument 1 of weeks() is of type STRUCT(Step INTEGER, Quantity DOUBLE), not DOUBLE", "An object is made of its members: {'Step': ..., 'Quantity': ...}.")]
    [InlineData("SELECT weeks(list({'step': Id, 'amount': Price}), 1) FROM items", "list({'step': Id, 'amount': Price})", "An item of argument 1 of weeks() has no field Quantity", "It is made of its members: {'Step': ..., 'Quantity': ...}.")]
    [InlineData("SELECT weeks(list({'step': Id, 'quantity': Name}), 1) FROM items", "list({'step': Id, 'quantity': Name})", "Field Quantity of an item of argument 1 of weeks() is of type DOUBLE, not VARCHAR", "Convert it with CAST(... AS DOUBLE).")]
    [InlineData("SELECT * FROM items i, band(i.Price)", "band", "band() gives one value, no rows", "Call it where a value stands: in SELECT, WHERE, ...")]
    [InlineData("SELECT * FROM items i, halves(i.Id) h", "halves", "halves() gives one value, no rows", "Call it where a value stands: in SELECT, WHERE, ...")]
    [InlineData("SELECT * FROM uptu(3)", "uptu", "There is no function uptu() that gives rows", "Did you mean upto?")]
    [InlineData("SELECT * FROM items i, upto(i.Price) u", "i.Price", "Argument 1 of upto() is of type INTEGER, not DOUBLE", "Convert it with CAST(... AS INTEGER).")]
    [InlineData("SELECT * FROM items i, upto(i.Id) u(a, b)", "b", "upto() gives 1 column(s); the alias names 2", null)]
    [InlineData("SELECT * FROM items i RIGHT JOIN upto(i.Id) u ON TRUE", "upto(i.Id) u", "A RIGHT JOIN cannot take upto: its rows exist only for a row of the left side", "Use CROSS JOIN upto(...) or LEFT JOIN upto(...) ON TRUE.")]
    [InlineData("SELECT * FROM items i, unmet(list(i.Id), 1) u", "list(i.Id)", "Aggregate functions are not allowed in unmet() in FROM", null)]
    [InlineData("SELECT band(DISTINCT Price) FROM items", "band(DISTINCT Price)", "DISTINCT is for aggregates, not band()", null)]
    [InlineData("SELECT band(Price) OVER () FROM items", "band(Price) OVER ()", "band() is not a window function", null)]
    [InlineData("SELECT band(Price) FILTER (WHERE IsOpen) FROM items", "IsOpen", "FILTER is for aggregates, not band()", null)]
    public void ACallThatDoesNotFit_IsToldAtItsPlace(string sql, string place, string reason, string? suggestion)
    {
        SqlException error = Assert.Throws<SqlException>(() => SqlFunctions.Catalog().Query(sql));
        Assert.Equal((place, reason, suggestion), (sql.Substring(error.Span.Start, error.Span.Length), error.Reason, error.Suggestion?.Value));
    }

    [Fact]
    public void AName_IsOneFunctions_AndNoneOfSqls()
    {
        SqlCatalog catalog = SqlFunctions.Catalog();
        Assert.StartsWith("The catalog has a function 'BAND'", Assert.Throws<ArgumentException>(() => catalog.AddFunction("BAND", Open.Taxed)).Message);
        foreach (string name in (string[])["upper", "SUM", "row_number", "lag", "ntile", "position", "Extract", "range", "read_csv", "cast", "if", "unnest", "list_transform", "coalesce", "percentile_cont", "any", "where"])
        {
            Assert.StartsWith($"SQL has a '{name}' of its own", Assert.Throws<ArgumentException>(() => catalog.AddFunction(name, Open.Taxed)).Message);
        }
        Assert.Throws<ArgumentException>(() => catalog.AddFunction(" ", Open.Taxed));
        Assert.Throws<ArgumentNullException>(() => catalog.AddFunction("none", null!));

        // A query calls the function of the name there is as it runs.
        Query made = catalog.Query("SELECT band(5)");
        Assert.True(catalog.RemoveFunction("Band"));
        Assert.False(catalog.RemoveFunction("band"));
        Assert.Throws<SqlException>(() => catalog.Query("SELECT band(5)"));
        Assert.Throws<SqlException>(() => made.ToList<int>());
        catalog.AddFunction("band", static (int x) => x + 1);
        Assert.Equal([6], made.ToList<int>());
        Assert.Equal([6], catalog.Query("SELECT band(5)").ToList<int>());
    }

    [Fact]
    public void AFunctionTheEngineCannotCall_IsRefusedAsItIsAdded()
    {
        SqlCatalog catalog = new();
        Refused(static () => 5, "it has no parameters");
        Refused(static (int a, ref int x) => x, "its parameter 'x' is passed by reference");
        Refused(static (object x) => 1, "is a object, no single value");
        Refused(static (int x) => new object(), "it gives a object, no single value");
        Refused(static (int x) => { }, "it gives a void, no single value");
        Refused(static (Week x) => 1, "is a Week, no single value");
        Refused(static (int[][] x) => 1, "is a Int32[][], no single value");
        Refused(static (int a, int b, int c, int d, int e, int f, int g, int h, int i) => 1, "at most 8");

        void Refused(Delegate function, string why)
        {
            string message = Assert.Throws<ArgumentException>(() => catalog.AddFunction("f", function)).Message;
            Assert.StartsWith("The engine cannot call the function for 'f': ", message);
            Assert.Contains(why, message, StringComparison.OrdinalIgnoreCase);
        }
    }

    /// <summary>What a function throws is the query's failure, on the rows that reach it alone; it runs under the culture of whoever runs the query.</summary>
    [Fact]
    public void WhatItThrows_ComesOutAsItIs()
    {
        SqlCatalog catalog = SqlFunctions.Catalog();
        Assert.Equal("no stock at all", Assert.Throws<InvalidOperationException>(() => catalog.Query("SELECT per_unit(Price, Id % 3) FROM items").ToList<double>()).Message);
        Assert.Contains("'Purple'", Assert.Throws<InvalidCastException>(() => catalog.Query("SELECT other(Name) FROM (SELECT CASE WHEN Id > 5 THEN 'Purple' ELSE 'Low' END AS Name FROM items)").ToList<string>()).Message);
        catalog.AddFunction("shown", static (double x) => x.ToString("N1"));
        CultureInfo before = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("de-DE");
            Assert.Equal(Items.Select(static x => x.Price.ToString("N1")), catalog.Query("SELECT shown(Price) FROM items ORDER BY Id").ToList<string>());
        }
        finally
        {
            CultureInfo.CurrentCulture = before;
        }
    }

    /// <summary>Two calls alike in a query are one: of a key and the column it is, of two columns.</summary>
    [Fact]
    public void TwoCallsAlike_AreOne()
    {
        int calls = 0;
        SqlCatalog catalog = SqlFunctions.Catalog();
        catalog.AddFunction("counted", (int id) => { Interlocked.Increment(ref calls); return id % 10; });
        Assert.Equal(10, catalog.Query("SELECT counted(Id) AS a, counted(Id) + 1 AS b, count(*) FROM items GROUP BY counted(Id)").ToList<(int, int, long)>().Count);
        Assert.Equal(Items.Length, calls);
        // The members of an object given, each read of a call of its own as written.
        calls = 0;
        catalog.AddFunction("pair", (int id) => { Interlocked.Increment(ref calls); return new Pair { A = id, B = -id }; });
        Assert.Equal(Items.Select(static x => (x.Id, -x.Id)), catalog.Query("SELECT pair(Id).a, pair(Id).b FROM items ORDER BY Id").ToList<(int, int)>());
        Assert.Equal(Items.Length, calls);
    }

    /// <summary>A list that is null is given as null, that of no rows too; of values without room for a null one that is null leaves the call out.</summary>
    [Fact]
    public void ANull_AmongSeveral_OrInPlaceOfThem()
    {
        SqlCatalog catalog = SqlFunctions.Catalog();
        catalog.AddFunction("is_none", Several.IsNone);
        Assert.Equal([(1, 1, 0)], catalog.Query("SELECT is_none(NULL), is_none(list(Name) FILTER (Id < 0)), is_none(coalesce(list(Name) FILTER (Id < 0), [])) FROM items").ToList<(int, int, int)>());
        Assert.Equal([(null, 1)], catalog.Query("SELECT folded(list(Stock)), folded([]) - 16 FROM items").ToList<(int?, int)>());
        Assert.Equal([null], catalog.Query("SELECT weeks(list({'step': Stock, 'quantity': 1}), 5) FROM items").ToList<double?>());
    }

    /// <summary>Of the rows of a table given as objects only the members' columns are read: another, which would fail, is not worked out.</summary>
    [Fact]
    public void OfRowsGiven_TheMembersAloneAreRead()
    {
        SqlCatalog catalog = SqlFunctions.Catalog();
        catalog.Add("wide", catalog.Query("SELECT Id AS step, Price AS quantity, per_unit(Price, 0) AS broken FROM items"));
        Assert.Equal([Several.Weeks([.. Items.Select(static x => new Week(x.Id, x.Price))], 3000)], catalog.Query("SELECT weeks(list(w ORDER BY step), 3000) FROM wide w").ToList<double>());
        Assert.Throws<InvalidOperationException>(() => catalog.Query("SELECT len(list(w)) FROM wide w WHERE w IS NOT NULL").ToList<long>());
    }

    /// <summary>In a query given to LINQ, and with parameters.</summary>
    [Fact]
    public void AQueryWithOne_GoesOnInLinq()
    {
        SqlCatalog catalog = SqlFunctions.Catalog();
        double[] expected = [.. Items.Select(static x => Open.Taxed(x.Price * 2)).Where(static t => t > 5000)];
        Assert.Equal(expected, catalog.Query("SELECT taxed(Price * @by) AS value FROM items ORDER BY Id", ("by", 2)).As<double>().Where(static t => t > 5000).ToList());
        catalog.Add("taxes", catalog.Query($"SELECT Id, taxed(Price * {2}) AS t FROM items"));
        Assert.Equal(expected, catalog.Query("SELECT t FROM taxes WHERE t > 5000 ORDER BY Id").ToList<double>());
    }
}
