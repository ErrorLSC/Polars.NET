using Kaminari.Linq;
using Kaminari.Samidare.Sql;
using static Kaminari.Tests.UserMethods;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>Functions made in SQL (<c>CREATE FUNCTION</c>): each gives what its body gives written out in the query, and what cannot be one is told at its place.</summary>
public sealed class SqlDefinedFunctionTests
{
    private static SqlCatalog Catalog(params string[] statements)
    {
        SqlCatalog catalog = SqlFunctions.Catalog();
        foreach (string statement in statements) Assert.Equal(0, catalog.Execute(statement));
        return catalog;
    }

    [Theory]
    [InlineData("CREATE FUNCTION f(x DOUBLE) RETURNS VARCHAR RETURN CASE WHEN x > 500 THEN 'high' ELSE 'low' END", "f(Price), f(Id), f(5)", "CASE WHEN Price > 500 THEN 'high' ELSE 'low' END, CASE WHEN Id > 500 THEN 'high' ELSE 'low' END, 'low'")]
    [InlineData("create or replace temp macro F(x) as x * 2", "f(Price), \"F\"(Id), f(Stock), f(NULL), f(1.5)", "Price * 2, Id * 2, Stock * 2, NULL * 2, 1.5 * 2")]
    [InlineData("CREATE FUNCTION f(x, y INTEGER) AS x + y", "f(Price, Id), f(Id, 2)", "Price + Id, Id + 2")]
    [InlineData("CREATE FUNCTION f() RETURNS DOUBLE RETURN 1", "f() / 2", "0.5::DOUBLE")]
    [InlineData("CREATE FUNCTION f(x INTEGER) RETURNS DOUBLE RETURN x / 2", "f(Id)", "(Id / 2)::DOUBLE")]
    // The parameter's type is the value's: the argument is converted first, not where the body reads it.
    [InlineData("CREATE FUNCTION f(x DOUBLE) RETURN x / 2", "f(Id)", "Id::DOUBLE / 2")]
    [InlineData("CREATE FUNCTION f(x DECIMAL(10, 1)) RETURNS DECIMAL(10, 2) RETURN x / 3", "f(Cost), f(2.25)", "(Cost::DECIMAL(10, 1) / 3)::DECIMAL(10, 2), (2.25::DECIMAL(10, 1) / 3)::DECIMAL(10, 2)")]
    [InlineData("CREATE FUNCTION f(d DATE) RETURN d + 1", "f(Day), f('2024-02-28')", "Day + 1, DATE '2024-02-29'")]
    // A literal is seen as one where the text needs one.
    [InlineData("CREATE FUNCTION f(x, digits) AS round(x, digits)", "f(Price / 7, 2), f(Price / 7, 0)", "round(Price / 7, 2), round(Price / 7, 0)")]
    // Names: a parameter in any case, beside a column of its name; an item before a parameter.
    [InlineData("CREATE FUNCTION f(Id) AS ID + 1", "f(Price), f(items.Id)", "Price + 1, Id + 1")]
    [InlineData("CREATE FUNCTION f(l, x) AS list_transform(l, x -> x + 1)", "f([Id, 2], 'none')", "[Id + 1, 3]")]
    // The item of a list around the call, within a list of the body's own.
    [InlineData("CREATE FUNCTION f(y, l) AS list_sum(list_transform(l, x -> x * y))", "list_transform([Id, 2], x -> f(x, [x, 10])), f(Id, [1, 2])", "[(Id * (Id + 10))::BIGINT, 24], (Id * 3)::BIGINT")]
    [InlineData("CREATE FUNCTION f(y) AS list_transform([1, 2], a -> list_sum(list_transform([10, 20], b -> a * b + y)))", "list_transform([Id], x -> f(x))", "[[(30 + 2 * Id)::BIGINT, 60 + 2 * Id]]")]
    [InlineData("CREATE FUNCTION f(s) AS s.a + s['b']", "f({'a': Id, 'b': 2})", "Id + 2")]
    // Functions of the program's within it.
    [InlineData("CREATE FUNCTION f(x) AS band(taxed(x))", "f(Price)", "band(taxed(Price))")]
    [InlineData("CREATE FUNCTION f(x DOUBLE) RETURN taxed(x) + 1", "sum(f(Price)) OVER (PARTITION BY Id % 7 ORDER BY Id), f(max(Price) OVER ())", "sum(taxed(Price) + 1) OVER (PARTITION BY Id % 7 ORDER BY Id), taxed(max(Price) OVER ()) + 1")]
    public void OneGives_WhatItsBodyGivesWrittenOut(string definition, string called, string written)
    {
        SqlCatalog catalog = Catalog(definition);
        Assert.Equal(Rows($"SELECT {written} FROM items ORDER BY Id"), Rows($"SELECT {called} FROM items ORDER BY Id"));

        List<string> Rows(string sql) => SqlDefinedFunctionTests.Rows(catalog, sql);
    }

    // The rows as text, each value with its type.
    private static List<string> Rows(SqlCatalog catalog, string sql)
    {
        using System.Data.Common.DbDataReader reader = catalog.Query(sql).ToDataReader();
        List<string> rows = [];
        while (reader.Read())
        {
            rows.Add(string.Join(" | ", Enumerable.Range(0, reader.FieldCount).Select(i => reader.IsDBNull(i) ? $"{reader.GetDataTypeName(i)} null" : $"{reader.GetDataTypeName(i)} {Text(reader.GetValue(i))}")));
        }
        return rows;

        static string Text(object value) => value is System.Collections.IEnumerable items and not string ? $"[{string.Join(", ", items.Cast<object>().Select(Text))}]" : string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{value}");
    }

    [Fact]
    public void OneIsAKey_AFilterAnOrder_AndATable()
    {
        SqlCatalog catalog = Catalog("CREATE FUNCTION bucket(x, size) AS floor(x / size) * size", "CREATE FUNCTION firsts(n INTEGER) RETURNS BIGINT[] RETURN range(1, n)");
        Assert.Equal(
            Items.GroupBy(static x => Math.Floor(x.Price / 100) * 100).Where(static g => g.Key > 100).OrderByDescending(static g => g.Key).Select(static g => (g.Key, g.LongCount())),
            catalog.Query("SELECT bucket(Price, 100) AS b, count(*) FROM items WHERE bucket(Price, 100) > 100 GROUP BY bucket(Price, 100) HAVING bucket(max(Price), 100) > 0 ORDER BY bucket(Price, 100) DESC").ToList<(double, long)>());
        Assert.Equal([(2, 1L), (3, 1L), (3, 2L)], catalog.Query("SELECT i.Id, f FROM items i, firsts(i.Id) f WHERE i.Id IN (2, 3) ORDER BY 1, 2").ToList<(int, long)>());
    }

    /// <summary>An argument is a value: drawn once for the call, however often and in whatever branch the body reads it; each call draws its own.</summary>
    [Fact]
    public void AnArgument_IsWorkedOutOnce()
    {
        SqlCatalog catalog = Catalog(
            "CREATE FUNCTION upper_half(x) AS CASE WHEN x >= 0.5 THEN x ELSE 1 END", "CREATE FUNCTION gap(x) AS x - x", "CREATE FUNCTION off(x) AS list_sum(list_transform([1, 2], i -> i * x)) - 3 * x",
            "CREATE FUNCTION noise(x DOUBLE) RETURNS DOUBLE RETURN x + random()", "CREATE FUNCTION chosen(x) AS coalesce(CASE WHEN x < 0.5 THEN NULL ELSE x END, x + 10)");
        catalog.Add("many", catalog.Query("SELECT a.Id FROM items a, items b"));
        Assert.Empty(catalog.Query("SELECT * FROM (SELECT upper_half(random()) AS h, gap(random()) AS g, abs(off(random())) AS o, chosen(random()) AS c FROM many) WHERE h < 0.5 OR g <> 0 OR o > 1e-9 OR c < 0.5 OR c BETWEEN 1 AND 10 OR c >= 10.5").ToList<(double, double, double, double)>());
        Assert.Equal(0, catalog.Query("SELECT count(*) FROM many WHERE upper_half(random()) < 0.5").ToList<long>().Single());
        Assert.DoesNotContain(catalog.Query("SELECT noise(1), noise(1) FROM many").ToList<(double A, double B)>(), static r => r.A == r.B);
        int calls = 0;
        catalog.AddFunction("counted", (int id) => { Interlocked.Increment(ref calls); return (double)id; });
        // Within the items of a list too, of two such arguments and one that is none.
        catalog.Execute("CREATE FUNCTION spread(x, y, z) AS list_transform([1, 2], i -> list_sum(list_transform([i, 10], j -> j * x + y + z)))");
        Assert.Equal(Items.Select(static x => $"{11 * x.Id + 2 * 2 * x.Id + 10} {12 * x.Id + 2 * 2 * x.Id + 10}"),
            catalog.Query("SELECT spread(counted(Id), counted(2 * Id), 5) FROM items ORDER BY Id").ToList<double[]>().Select(static l => $"{l[0]} {l[1]}"));
        Assert.Equal(2 * Items.Length, calls);
        Assert.Equal(Items.Select(static x => $"{33 * x.Id + 10}"),
            catalog.Query("SELECT list_sum(list_transform([Id, 2 * Id], k -> spread(counted(k), 0, 5)[1])) FROM items ORDER BY Id").ToList<double>().Select(static d => $"{d - 10}"));
        calls = 0;
        catalog.Query("SELECT chosen(counted(Id)), gap(counted(Id)) FROM items").ToList<(double, double)>();
        Assert.Equal(Items.Length, calls);
    }

    [Fact]
    public void AName_IsOneFunctions_AndAFunctionKeepsThoseItWasMadeWith()
    {
        SqlCatalog catalog = Catalog("CREATE FUNCTION one(x) AS x + 1", "CREATE FUNCTION two(x) AS one(one(x))");
        Query made = catalog.Query("SELECT two(0)");
        Refused(catalog, "CREATE FUNCTION ONE(x) AS x", "ONE", "The catalog has a function 'ONE' (case does not tell names apart, nor do parameters)");
        Assert.Throws<ArgumentException>(() => catalog.AddFunction("one", Open.Taxed));
        catalog.Execute("CREATE OR REPLACE FUNCTION One(x) AS x + 100");
        Assert.Equal([(2, 100)], catalog.Query("SELECT two(0), one(0)").ToList<(int, int)>());
        // One that fails leaves the other in its place.
        Refused(catalog, "CREATE OR REPLACE FUNCTION one(x) AS y", "y", "y is no parameter of one()");
        catalog.Execute("DROP FUNCTION one");
        Refused(catalog, "DROP FUNCTION one", "one", "The catalog has no function 'one'");
        catalog.Execute("DROP MACRO IF EXISTS one;");
        Assert.Throws<SqlException>(() => catalog.Query("SELECT one(0)"));
        Assert.Equal([2], catalog.Query("SELECT two(0)").ToList<int>());
        Assert.Equal([2], made.ToList<int>());
        // One of the program's is replaced and removed alike, and the program removes one made here.
        catalog.Execute("CREATE OR REPLACE FUNCTION band(x) AS 'any'");
        Assert.Equal(["any"], catalog.Query("SELECT band(5)").ToList<string>());
        Assert.True(catalog.RemoveFunction("BAND"));
        catalog.AddFunction("band", Open.Band);
        catalog.Execute("DROP FUNCTION band");
        Assert.False(catalog.RemoveFunction("band"));
    }

    /// <summary>The values given beside the text are the function's for good.</summary>
    [Fact]
    public async Task ParametersOfTheText_AreValuesOfTheBody()
    {
        SqlCatalog catalog = new();
        double rate = 1.5;
        catalog.Execute("CREATE FUNCTION a(x) AS x * @rate", ("rate", rate));
        catalog.Execute($"CREATE FUNCTION b(x) AS x * {rate}");
        catalog.ExecuteInterpolated($"CREATE FUNCTION c(x) AS x * {rate}");
        Assert.Equal(0, await catalog.ExecuteAsync("CREATE FUNCTION d(x) AS x IN @ids", ("ids", (int[])[1, 2])));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => catalog.ExecuteAsync("DROP FUNCTION d", new CancellationToken(canceled: true)));
        Assert.Equal([(3.0, 3.0, 3.0, true)], catalog.Query("SELECT a(2), b(2), c(2), d(2)").ToList<(double, double, double, bool)>());
    }

    [Fact]
    public void TheClock_IsTheCatalogs()
    {
        SqlCatalog catalog = new() { TimeZone = "Asia/Tokyo" };
        catalog.Execute("CREATE FUNCTION hour_of(t TIMESTAMPTZ) RETURN hour(t)");
        catalog.Execute("CREATE FUNCTION is_past(d) AS d < current_date");
        Assert.Equal([(9L, true)], catalog.Query("SELECT hour_of('2024-01-01 00:00:00+00:00')::BIGINT, is_past(DATE '2024-01-01')").ToList<(long, bool)>());
    }

    [Theory]
    [InlineData("CREATE FUNCTION upper(x) AS x", "upper", "SQL has a 'upper' of its own, which no other hides")]
    [InlineData("CREATE FUNCTION f(x) AS x + Price", "Price", "Price is no parameter of f()")]
    [InlineData("CREATE FUNCTION f(price) AS prise * 2", "prise", "prise is no parameter of f()")]
    [InlineData("CREATE FUNCTION f(x) AS list_transform([1], y -> y + z)", "z", "z is no parameter of f()")]
    [InlineData("CREATE FUNCTION f(x) AS bend(x)", "bend(x)", "Unknown function bend()")]
    [InlineData("CREATE OR REPLACE FUNCTION band(x) AS band(x)", "band(x)", "band() calls itself")]
    [InlineData("CREATE FUNCTION f(x) AS sum(x)", "sum(x)", "Aggregate functions are not allowed in the body of a function")]
    [InlineData("CREATE FUNCTION f(x) AS 1 + row_number() OVER (ORDER BY x)", "row_number() OVER (ORDER BY x)", "Window functions are not allowed in the body of a function")]
    [InlineData("CREATE FUNCTION f(x) AS x IN (SELECT Id FROM items)", "x IN (SELECT Id FROM items)", "Subqueries are not allowed in the body of a function")]
    [InlineData("CREATE FUNCTION f(x) AS unnest(x)", "unnest(x)", "UNNEST is not allowed in the body of a function")]
    [InlineData("CREATE FUNCTION f(x, X) AS x", "X", "The function has two parameters named X")]
    [InlineData("CREATE FUNCTION f(x := 1) AS x", ":=", "The parameter x has a value of its own, and each is given in a call")]
    [InlineData("CREATE FUNCTION f(x NUMBR) RETURN x", "NUMBR", "Unknown type NUMBR")]
    [InlineData("CREATE FUNCTION f(x) RETURNS NUMBR RETURN x", "NUMBR", "Unknown type NUMBR")]
    [InlineData("CREATE FUNCTION f(x VARCHAR) RETURN x + 1", null, null)]
    [InlineData("CREATE FUNCTION f(x VARCHAR) RETURNS DOUBLE RETURN x", "x", "What f() returns is of type DOUBLE, not VARCHAR")]
    [InlineData("CREATE FUNCTION f(x) RETURNS TABLE (a INTEGER) RETURN SELECT 1", "TABLE", "A function made in SQL gives one value, no rows of a query")]
    [InlineData("CREATE MACRO f(x) AS TABLE SELECT 1", "TABLE", "A function made in SQL gives one value, no rows of a query")]
    [InlineData("CREATE FUNCTION IF NOT EXISTS f(x) AS x", "IF", "CREATE FUNCTION takes no IF NOT EXISTS")]
    [InlineData("CREATE FUNCTION f AS 1", "AS", "Expected '(' and the parameters after the function's name, found 'AS'")]
    [InlineData("CREATE FUNCTION f(x) x", "x", "Expected RETURN and an expression after the function's parameters and type, found 'x'")]
    [InlineData("CREATE TABLE t (a INTEGER)", "TABLE", "CREATE makes functions, no TABLE")]
    [InlineData("CREATE VIEW v AS SELECT 1", "VIEW", "CREATE makes functions, no VIEW")]
    [InlineData("DROP TABLE items", "TABLE", "DROP takes functions away, no TABLE")]
    [InlineData("DROP FUNCTION bend", "bend", "The catalog has no function 'bend'")]
    [InlineData("SELECT 1", "SELECT", "Expected COPY ... TO, CREATE FUNCTION or DROP FUNCTION, found 'SELECT'")]
    public void WhatIsNoFunction_IsToldAtItsPlace(string sql, string? place, string? reason)
    {
        SqlCatalog catalog = SqlFunctions.Catalog();
        if (place is null) Assert.Throws<SqlException>(() => catalog.Execute(sql));
        else Refused(catalog, sql, place, reason!);
        Assert.Throws<SqlException>(() => catalog.Query("SELECT f(1)"));
        Assert.Equal(["low"], catalog.Query("SELECT band(5)").ToList<string>());
    }

    private static void Refused(SqlCatalog catalog, string sql, string place, string reason)
    {
        SqlException error = Assert.Throws<SqlException>(() => catalog.Execute(sql));
        Assert.Equal((place, reason), (sql.Substring(error.Span.Start, error.Span.Length), error.Reason));
    }

    [Theory]
    [InlineData("SELECT f(Price) FROM items", "f(Price)", "f() takes 2 argument(s), not 1", null)]
    [InlineData("SELECT f(Name, 1) FROM items", "Name", "Argument 1 of f() is of type DOUBLE, not VARCHAR", "Convert it with CAST(... AS DOUBLE).")]
    [InlineData("SELECT 1 + g(Name) FROM items", "g(Name)", "g() has no value for these arguments, by 1 in its body: || and concat take text; convert the INTEGER with CAST(... AS VARCHAR)", null)]
    [InlineData("SELECT digits(Price, Id) FROM items", "digits(Price, Id)", null, null)]
    [InlineData("CREATE FUNCTION h(x) AS x", "CREATE", "CREATE changes the catalog, and only a query is read here", "It is run by a method of its own: catalog.Execute(sql).")]
    public void ACallThatDoesNotFit_IsToldInTheQuery(string sql, string place, string? reason, string? suggestion)
    {
        SqlCatalog catalog = Catalog("CREATE FUNCTION f(x DOUBLE, y) AS x + y", "CREATE FUNCTION g(x) AS x || 1", "CREATE FUNCTION digits(x, n) AS round(x, n)");
        SqlException error = Assert.Throws<SqlException>(() => catalog.Query(sql));
        Assert.Equal(place, sql.Substring(error.Span.Start, error.Span.Length));
        if (reason is not null) Assert.Equal((reason, suggestion), (error.Reason, error.Suggestion?.Value));
    }
}
