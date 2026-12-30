using System.Runtime.CompilerServices;
using Kaminari.Linq;
using Kaminari.Samidare.Sql;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>Lists given for the parameters of a query, and queries written as interpolated texts.</summary>
public sealed class SqlParameterTests
{
    public sealed record Item(int Id, int? Number, string? Text, DateOnly Day, DateTime At, decimal Price, double Weight, long Units, bool Paid);

    /// <summary>More values than a list is read as one of: a table is made of them.</summary>
    private const int Many = 3000;

    private static readonly Item[] Items =
        [.. Enumerable.Range(0, 200).Select(static i => new Item(i, i % 7 == 0 ? null : i % 10, i % 5 == 0 ? null : $"t{i % 9}", new DateOnly(2024, 1, 1).AddDays(i % 30), new DateTime(2024, 1, 1).AddHours(i % 40), i * 0.25m, i / 4.0, i * 3L, i % 2 == 0))];

    private static SqlCatalog Catalog()
    {
        SqlCatalog catalog = new();
        catalog.Add("items", Items.AsQuery());
        return catalog;
    }

    private static List<int> Ids(string condition, params ReadOnlySpan<(string, object?)> parameters) => Catalog().Query("SELECT id FROM items WHERE " + condition + " ORDER BY id", parameters).ToList<int>();

    private static IEnumerable<int> Where(Func<Item, bool> condition) => Items.Where(condition).Select(static i => i.Id);

    /// <summary>A list of each type, of each way to hold it; and a long one, which is read as a table.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AList_IsItsValues(bool many)
    {
        // Values no row has, before the ones some have.
        T[] With<T>(Func<int, T> none, params T[] some) => many ? [.. Enumerable.Range(0, Many).Select(none), .. some] : some;

        int[] numbers = With(static i => i + 1000, 2, 5, 5);
        Assert.Equal(Where(static i => i.Number is 2 or 5), Ids("number IN @n", ("n", numbers)));
        Assert.Equal(Where(static i => i.Number is 2 or 5), Ids("number IN (@n)", ("n", numbers.ToList())));
        Assert.Equal(Where(static i => i.Number is 2 or 5 or 9), Ids("number IN (@n, 9)", ("n", numbers.ToHashSet())));
        Assert.Equal(Where(static i => i.Number is not (2 or 5 or null)), Ids("number NOT IN @n", ("@N", numbers)));
        Assert.Equal(Where(static i => i.Number is 2 or 5 || i.Id == 0), Ids("number IN @n OR id = 0", ("n", numbers)));
        Assert.Equal(Where(static i => i.Number is 2 or 5 && i.Paid), Ids("paid AND number IN @n", ("n", numbers.Select(static n => n))));
        Assert.Equal(Where(static i => i.Units is 6 or 9), Ids("units IN @n", ("n", With(static i => i + 1000, 6, 9)))); // ints beside a column of longs
        Assert.Equal(Where(static i => i.Id is 6 or 9), Ids("id IN @n", ("n", With(static i => i + (1L << 40), 6L, 9L))));
        Assert.Equal(Where(static i => i.Text is "t1" or "t3"), Ids("text IN @t", ("t", With(static i => $"x{i}", "t1", "t3"))));
        Assert.Equal(Where(static i => i.Text is not (null or "t1" or "it's")), Ids("text NOT IN @t", ("t", With(static i => $"x{i}", "t1", "it's"))));
        DateOnly day = new(2024, 1, 5);
        Assert.Equal(Where(i => i.Day == day), Ids("day IN @d", ("d", With(static i => new DateOnly(1990, 1, 1).AddDays(i), day))));
        Assert.Equal(Where(i => i.Day == day), Ids("day IN @d", ("d", With(static i => $"{new DateOnly(1990, 1, 1).AddDays(i):yyyy-MM-dd}", "2024-01-05")))); // texts read as dates
        Assert.Equal(Where(static i => i.At == new DateTime(2024, 1, 1, 7, 0, 0)), Ids("at IN @d", ("d", With(static i => new DateTime(1990, 1, 1).AddDays(i), new DateTime(2024, 1, 1, 7, 0, 0)))));
        Assert.Equal(Where(static i => i.Price is 1.5m or 2m), Ids("price IN @p", ("p", With(static i => i + 1000.125m, 1.5m, 2.000m, 0.1234567m))));
        Assert.Equal(Where(static i => i.Price is 1.5m or 2m), Ids("price * 1 IN @p", ("p", With(static i => i + 1000.125m, 1.50m, 2m, 0.1234567m))));
        Assert.Equal(Where(static i => i.Price is not (1.5m or 2m)), Ids("price NOT IN @p", ("p", With(static i => i + 1000.125m, 1.5m, 2.0m))));
        Assert.Equal(Where(static i => i.Id is 2), Ids("id IN @p", ("p", With(static i => i + 1000.5m, 1.5m, 2.0m)))); // decimals beside a column of ints
        Assert.Equal(Where(static i => i.Price is 1 or 2), Ids("price IN @p", ("p", With(static i => i + 1000, 1, 2))));
        Assert.Equal(Where(static i => i.Weight is 1.5 or 2), Ids("weight IN @p", ("p", With(static i => i + 1000.0, 1.5, 2.0))));
        Assert.Equal(Where(static i => i.Weight is 1.5 or 2), Ids("weight IN @p", ("p", With(static i => i + 1000m, 1.5m, 2m))));
        Assert.Equal(Where(static i => i.Paid), Ids("paid IN @p", ("p", (bool[])[true])));
        // Behind groups, in a query within, and as a value.
        SqlCatalog catalog = Catalog();
        Assert.Equal([2, 5], catalog.Query("SELECT number FROM items GROUP BY number HAVING number IN @n ORDER BY number", ("n", numbers)).ToList<int>());
        Assert.Equal(Where(static i => i.Number is 2 or 5).Take(3), catalog.Query("SELECT id FROM (SELECT * FROM items WHERE number IN @n) ORDER BY id LIMIT 3", ("n", numbers)).ToList<int>());
        Assert.Equal(Where(static i => i.Number is 2 or 5), catalog.Query("SELECT id FROM items i WHERE EXISTS (SELECT 1 FROM items j WHERE j.id = i.id AND j.number IN @n AND i.number IN @n) ORDER BY id", ("n", numbers)).ToList<int>());
        Assert.Equal([false, true, null], catalog.Query("SELECT DISTINCT number IN @n AS found FROM items ORDER BY found NULLS LAST", ("n", numbers)).ToList<bool?>());
        Assert.Equal(Where(static i => i.Number is 2 or 5), catalog.Query("WITH a AS (SELECT id FROM items WHERE number IN @n) SELECT a.id FROM a JOIN items b ON a.id = b.id WHERE b.number IN @n ORDER BY 1", ("n", numbers)).ToList<int>());
    }

    /// <summary>A null in the list, and a list of none: what SQL says of IN, whatever the list is read as.</summary>
    [Fact]
    public void NullsAndEmptyLists_AreWhatSqlSays()
    {
        foreach (int?[] numbers in (int?[][])[[2, null], [.. Enumerable.Range(1000, Many), 2, null]])
        {
            Assert.Equal(Where(static i => i.Number is 2), Ids("number IN @n", ("n", numbers)));
            Assert.Empty(Ids("number NOT IN @n", ("n", numbers)));
            Assert.Equal([true, null], Catalog().Query("SELECT DISTINCT number IN @n AS found FROM items ORDER BY found NULLS LAST", ("n", numbers)).ToList<bool?>());
        }
        Assert.Empty(Ids("number IN @n", ("n", (int[])[])));
        Assert.Equal(200, Ids("number NOT IN @n", ("n", (List<int>)[])).Count); // the rows without a number too
        Assert.Equal(200, Ids("(number, id) NOT IN (@n)", ("n", (List<int>)[])).Count);
        Assert.Equal(Where(static i => i.Id == 3), Ids("id IN (@n, 3)", ("n", (List<int>)[])));
        Assert.Contains("nope", Assert.Throws<SqlException>(() => Ids("nope IN @n", ("n", (int[])[]))).Message);
    }

    [Fact]
    public void AList_IsAListElsewhere_AndTheColumnsOfAPivot()
    {
        SqlCatalog catalog = Catalog();
        Assert.Equal(Where(static i => i.Id is 3 or 4), Ids("list_contains(@n, id)", ("n", (int[])[3, 4])));
        Assert.Equal([2L], catalog.Query("SELECT cardinality(@n)", ("n", (string?[])["a", null])).ToList<long>());
        Assert.Equal([0L], catalog.Query("SELECT cardinality(@n)", ("n", (List<DateOnly>)[])).ToList<long>());
        Assert.Equal([2L], catalog.Query("SELECT cardinality(@n)", ("n", (int?[])[null, null])).ToList<long>());
        Assert.Equal([true], catalog.Query("SELECT @a <@ [1, 2, 3]", ("a", (int[])[1, 2])).ToList<bool>());

        Query pivot = catalog.Query("PIVOT items ON text IN (@texts), day IN (@days) USING count(*) GROUP BY paid ORDER BY paid", ("texts", (string[])["t1", "t 2"]), ("days", (DateOnly[])[new(2024, 1, 2), new(2024, 1, 11)]));
        Assert.Equal(["Paid", "t1_2024-01-02", "t1_2024-01-11", "t 2_2024-01-02", "t 2_2024-01-11"], pivot.Schema.FieldsList.Select(static f => f.Name));
        Assert.Equal((false, (long)Items.Count(static i => !i.Paid && i.Text == "t1" && i.Day == new DateOnly(2024, 1, 2))), pivot.ToList<(bool, long, long, long, long)>().Select(static r => (r.Item1, r.Item2)).First());
        Assert.Equal(["Paid", "t1", "t3"], catalog.Query($"PIVOT items ON text IN {(string[])["t1", "t3"]} USING count(*) GROUP BY paid").Schema.FieldsList.Select(static f => f.Name));
        Assert.Contains("names one", Assert.Throws<SqlException>(() => catalog.Query("PIVOT items ON text IN (@t AS x) USING count(*) GROUP BY paid", ("t", (string[])["t1"]))).Message);
        Assert.Contains("one value", Assert.Throws<SqlException>(() => catalog.Query("PIVOT items ON text IN @t USING count(*) GROUP BY paid", ("t", "t1"))).Message);
        Assert.Contains("empty", Assert.Throws<SqlException>(() => catalog.Query("PIVOT items ON text IN (@t) USING count(*) GROUP BY paid", ("t", (string[])[]))).Message);
        Assert.Equal(["Paid", "1.5", "3"], catalog.Query("PIVOT items ON price IN (@a, @b) USING count(*) GROUP BY paid", ("a", 1.5m), ("b", 3)).Schema.FieldsList.Select(static f => f.Name));
    }

    /// <summary>The list is what it was when the query was made.</summary>
    [Fact]
    public void AList_IsCopied()
    {
        SqlCatalog catalog = Catalog();
        List<int> few = [1, 2], many = [.. Enumerable.Range(1000, Many), 1, 2];
        Query a = catalog.Query("SELECT id FROM items WHERE id IN @n ORDER BY id", ("n", few)), b = catalog.Query("SELECT id FROM items WHERE id IN @n ORDER BY id", ("n", many));
        few.Clear();
        many.Clear();
        Assert.Equal([1, 2], a.ToList<int>());
        Assert.Equal([1, 2], b.ToList<int>());
        Assert.Contains("Join", b.As<int>().Plan);
        Assert.DoesNotContain("Join", a.As<int>().Plan);
    }

    /// <summary>ANY and ALL of a list are what they are of its values: of none ANY is false and ALL true, and one beside a null is known only where another decides.</summary>
    [Fact]
    public void AListOfAnyAndAll()
    {
        SqlCatalog catalog = Catalog();
        int[] many = [.. Enumerable.Range(3, Many)];
        Assert.Equal([1, 2], Ids("id = ANY(@n)", ("n", (int[])[1, 2])));
        Assert.Equal([1, 2], Ids("id <> ALL(@n) AND id < 5 AND id > 0", ("n", many)));
        Assert.Equal([1, 2], Ids("id < ALL(@n) AND id > 0", ("n", many)));
        Assert.Equal([1, 2, 3], Ids("id <= ANY(@n) AND id > 0", ("n", (int[])[2, 3])));
        Assert.Equal([1, 2], Ids("id < ANY(@n) AND id > 0", ("n", (int?[])[3, null])));
        Assert.Empty(Ids("id < ALL(@n)", ("n", (int?[])[3, null])));
        Assert.Empty(Ids("id < ANY(@n)", ("n", (int[])[])));
        Assert.Equal([1, 2], Ids("id < ALL(@n) AND id IN (1, 2)", ("n", (int[])[])));
        Assert.Contains("Join", catalog.Query("SELECT id FROM items WHERE id = ANY(@n)", ("n", many)).As<int>().Plan);
    }

    [Fact]
    public void WhatIsNoList_IsRefused_NamingWhatToWrite()
    {
        SqlCatalog catalog = Catalog();
        string Told(string condition, object? value) => Assert.ThrowsAny<Exception>(() => catalog.Query("SELECT id FROM items WHERE " + condition, ("x", value))).Message;
        Assert.Contains("IN (@x)", Told("id IN @x", 5));
        Assert.Contains("ANY needs a list", Told("id = ANY(@x)", 1.5));
        Assert.Contains("Cannot compare", Told("id = @x", (int[])[1]));
        Assert.Contains("Cannot compare", Told("id IN @x", (string[])["a"]));
        Assert.Contains("BLOB", Told("id = @x", (byte[])[1]));
        Assert.Contains("DayOfWeek[]", Told("id IN @x", (DayOfWeek[])[DayOfWeek.Friday]));
        Assert.Contains("one type", Told("id IN @x", (object[])[1, "a"]));
        Assert.Contains("catalog.Add", Told("id IN @x", Items.AsQuery().Select(static i => i.Id)));
        Assert.Equal([5], Ids("id IN @x", ("x", (uint[])[5]))); // an array of uint passes for one of int
    }

    [Fact]
    public void Holes_AreValues()
    {
        SqlCatalog catalog = Catalog();
        Item like = Items[13];
        DateOnly day = like.Day;
        List<int> ids = [13, 14];
        Assert.Equal(Where(i => i.Day >= day && i.Id < 60), catalog.Query($"SELECT id FROM items WHERE day >= {day} AND id < {like.Id + 47} ORDER BY id").ToList<int>());
        Assert.Equal(ids, catalog.Query($"SELECT id FROM items WHERE id IN {ids} ORDER BY id").ToList<int>());
        Assert.Equal([13], catalog.Query($"SELECT id FROM items WHERE id IN ({ids}, {99}) AND paid = {like.Paid}").ToList<int>().Take(1));
        string evil = "it's; DROP TABLE items --";
        Assert.Equal([evil], catalog.Query($"SELECT {evil}").ToList<string>());
        Assert.Equal([7], catalog.Query($"SELECT coalesce({(int?)null}, {7})").ToList<int>());
        Assert.Equal(Where(static i => i.Text is "t1"), catalog.Query($"SELECT id FROM items WHERE text LIKE {"%" + 1} " + $"ORDER BY id").ToList<int>());
        // Beside parameters by name, in a text of several lines, with braces of its own and a hole in a comment.
        Assert.Equal([(13, 1), (14, 1)], catalog.Query($$"""
            SELECT id, {'a': {{1}}}.a -- not {{day}}
            FROM items /* nor {{ids}} */
            WHERE id IN {{ids}} AND id > @low
            ORDER BY id LIMIT {{5}}
            """, ("low", 2)).ToList<(int, int)>());
        // Written alike and different: two values.
        int n = 0;
        int Next() => ++n;
        Assert.Equal([3], catalog.Query($"SELECT a.x + b.x FROM (SELECT {Next()} AS x) a CROSS JOIN (SELECT {Next()} AS x) b").ToList<int>());
        // One of constants alone is a text.
        const string Table = "items";
        Assert.Equal([200L], catalog.Query($"SELECT count(*) FROM {Table}").ToList<long>());
    }

    [Fact]
    public async Task Holes_MayBeAwaited()
    {
        Assert.Equal(["x"], await Catalog().Query($"SELECT {await Task.FromResult("x")}").ToListAsync<string>());
    }

    /// <summary>What F# gives for its interpolated texts.</summary>
    [Fact]
    public void AFormattableString_IsTheSame()
    {
        SqlCatalog catalog = Catalog();
        List<int> ids = [13, 14];
        Assert.Equal([14], catalog.QueryInterpolated($"SELECT id FROM items WHERE id IN {ids} AND id > {13} AND {{'a': {1}}}.a = 1").ToList<int>());
        // One value at two places, as a FormattableString may have it.
        Assert.Equal([6], catalog.QueryInterpolated(FormattableStringFactory.Create("SELECT {0} + {0}", 3)).ToList<int>());
        Assert.Contains("{1}", Assert.Throws<SqlException>(() => catalog.QueryInterpolated(FormattableStringFactory.Create("SELECT {0} FROM {1}", 1, "items"))).Message);
        Assert.Contains("format", Assert.Throws<FormatException>(() => catalog.QueryInterpolated($"SELECT {1:N2}")).Message);
    }

    /// <summary>A value where a name, a part of the SQL or a text in quotes is written: told at its place, by what the code says there.</summary>
    [Fact]
    public void AHoleWhereNoValueStands_IsRefused()
    {
        SqlCatalog catalog = Catalog();
        string table = "items", column = "id", direction = "DESC";
        void Told(string part, Func<Query> made)
        {
            string message = Assert.Throws<SqlException>(made).Message;
            Assert.Contains(part, message);
            Assert.Contains("^", message);
        }
        Told("found the value {table}", () => catalog.Query($"SELECT * FROM {table}"));
        Told("{table + column}", () => catalog.Query($"SELECT * FROM items JOIN {table + column} ON true"));
        Told("ORDER BY names the value {column}", () => catalog.Query($"SELECT * FROM items ORDER BY {column} DESC"));
        Told("GROUP BY names the value {column}", () => catalog.Query($"SELECT count(*) FROM items GROUP BY {column}"));
        Told("ORDER BY names the value @c", () => catalog.Query("SELECT * FROM items ORDER BY @c", ("c", 1)));
        Told("{direction}", () => catalog.Query($"SELECT * FROM items ORDER BY id {direction}"));
        Told("without quotes: {column}", () => catalog.Query($"SELECT * FROM items WHERE text = '{column}'"));
        Told("LIKE '%' || {column} || '%'", () => catalog.Query($"SELECT * FROM items WHERE text LIKE '%{column}%'"));
        Told("quoted name", () => catalog.Query($"SELECT \"{column}\" FROM items"));
        Told("runs into a name", () => catalog.Query($"SELECT * FROM items_{column}"));
        Told("runs into a name", () => catalog.Query($"SELECT {column}_x FROM items"));
        Assert.Equal("ids", Assert.Throws<ArgumentNullException>(() => { int[]? ids = null; return catalog.Query($"SELECT id FROM items WHERE id IN {ids}"); }).ParamName);
        // What is advised works.
        string part = "1";
        Assert.Equal(Where(static i => i.Text is "t1"), catalog.Query($"SELECT id FROM items WHERE text LIKE '%' || {part} || '%' ORDER BY id").ToList<int>());
        Assert.Equal(200, catalog.Query($"SELECT id FROM items ORDER BY CASE {column} WHEN 'id' THEN id ELSE number END").ToList<int>().Count);
    }

    /// <summary>A value by name behind either sign, by its number, or in order; strings between tags, in which nothing is read.</summary>
    [Fact]
    public void Parameters_InTheSignsOthersKnow()
    {
        SqlCatalog catalog = Catalog();
        Assert.Equal([13, 14], Ids("id IN $ids AND id > $low AND $low = @low", ("ids", (int[])[1, 13, 14]), ("$low", 5)));
        Assert.Equal([13], Ids("id>=$1 AND id<=$2 AND $1=$1 AND id-$1=0", ("1", 13), ("2", 14)));
        Assert.Equal([13, 14], Ids("id>=? AND id<=? AND paid IN ?", ("1", 13), ("2", 14), ("3", (bool[])[true, false])));
        Assert.Equal([12L], catalog.Query("SELECT $10::BIGINT + $2 + $10", ("2", 2), ("$10", 5)).ToList<long>());
        // A ? is a value of its own each time, the same or not.
        Assert.Equal([(1, 1, 2)], catalog.Query("SELECT a.x, a.y, b.x FROM (SELECT ? AS x, ? AS y) a CROSS JOIN (SELECT ? AS x) b", ("1", 1), ("2", 1), ("3", 2)).ToList<(int, int, int)>());
        Assert.Equal([1], catalog.Query($"SELECT id FROM items WHERE id = {1} AND id < ?", ("1", 5)).ToList<int>());
        Assert.Equal([("it's", "a $1 @x ? -- '$' {b}", "", "$$")], catalog.Query("SELECT $$it's$$, $q$a $1 @x ? -- '$' {b}$q$, $$$$, $a_1$$$$a_1$").ToList<(string, string, string, string)>());
        Assert.Equal(["ab"], catalog.Query("SELECT $$a$$||$b$b$b$").ToList<string>());
        Assert.Equal([1], catalog.Query("SELECT a$1 FROM (SELECT 1 AS a$1) t").ToList<int>());
    }

    public sealed record Bag(long Length, string Digits, byte[] Bytes);

    /// <summary>Bytes are a BLOB, copied as the query is made.</summary>
    [Fact]
    public void Bytes_AreABlob()
    {
        SqlCatalog catalog = Catalog();
        byte[] bytes = [0, 1, 0xFF];
        Query query = catalog.Query("SELECT octet_length(@b) AS length, hex(@b) AS digits, @b AS bytes", ("b", bytes));
        bytes[0] = 7;
        Bag bag = query.ToList<Bag>().Single();
        Assert.Equal((3L, "0001FF"), (bag.Length, bag.Digits));
        Assert.Equal([0, 1, 0xFF], bag.Bytes);
        Assert.Equal(Where(static i => i.Text is "t1"), Ids("encode(text) = $1", ("1", "t1"u8.ToArray())));
        Assert.Equal([0, 1, 0xFF], query.ToList<(long Length, string Digits, byte[] Bytes)>().Single().Bytes);
        Assert.Equal([0L], catalog.Query("SELECT octet_length(?)", ("1", (byte[])[])).ToList<long>());
    }

    /// <summary>What goes wrong with parameters is told as the text has them.</summary>
    [Fact]
    public void Parameters_ThatDoNotFit_AreToldAsWritten()
    {
        SqlCatalog catalog = Catalog();
        string Told(string values, params (string, object?)[] parameters) => Assert.ThrowsAny<Exception>(() => catalog.Query("SELECT " + values, parameters)).Message;
        Assert.Contains("No value is given for the parameter $day", Told("$day"));
        Assert.Contains("(\"day\", value)", Told("$day"));
        Assert.Contains("Given are $low, $high.", Told("$day", ("low", 1), ("@high", 1)));
        Assert.Contains("Given are @low.", Told("@day", ("low", 1)));
        Assert.Contains("No value is given for the ? number 2", Told("?, ?", ("1", 1)));
        Assert.Contains("Given are 1.", Told("?, ?", ("1", 1)));
        Assert.Contains("No value is given for the parameter $2", Told("$2", ("1", 1)));
        Assert.Contains("The text has 1 ?, and none is for the parameter 2.", Told("?", ("1", 1), ("2", 1)));
        Assert.Contains("does not name the parameter $3", Told("$1", ("1", 1), ("3", 1)));
        Assert.Contains("does not name the parameter $b", Told("$a", ("a", 1), ("b", 1)));
        Assert.Contains("given twice", Told("$a", ("a", 1), ("$A", 1)));
        Assert.Contains("The parameter $a is a DayOfWeek", Told("$a", ("a", DayOfWeek.Friday)));
        Assert.Contains("The parameter ? is a DayOfWeek", Told("?", ("1", DayOfWeek.Friday)));
        Assert.Contains("? is in order, and $1 before it is a number", Told("$1, ?", ("1", 1)));
        Assert.Contains("@a is a name, and ? before it is in order", Told("?, @a", ("1", 1), ("a", 1)));
        Assert.Contains("By its number a value is $1", Told("?1", ("1", 1)));
        Assert.Contains("cannot run into a name: '$1A'", Told("$1AND true", ("1", 1)));
        Assert.Contains("numbered from 1 on", Told("$0", ("0", 1)));
        Assert.Contains("no closing $$", Told("$$abc"));
        Assert.Contains("no closing $b$", Told("$b$abc$$"));
        Assert.Contains("@name or $name", Told("$ 1"));
        int id = 1;
        Assert.Contains("The $ before the value {id} is one too many", Assert.Throws<SqlException>(() => catalog.Query($"SELECT ${id}")).Message);
        Assert.Contains("inside a string", Assert.Throws<SqlException>(() => catalog.Query($"SELECT $$a {id}$$")).Message);
    }

    /// <summary>Lists of single values, taken from the column at once where they lie there as they are in .NET: over several batches, behind a filter, of each number type, with a null no one can hold.</summary>
    [Fact]
    public async Task ListsOfSingleValues()
    {
        SqlCatalog catalog = new();
        int[] expected = [.. Enumerable.Range(0, 300_000)];
        Assert.Equal(expected, catalog.Query("SELECT x::INTEGER FROM range(300000) r(x) ORDER BY x").ToList<int>());
        Assert.Equal(expected.Select(static x => (long)x), await catalog.Query("SELECT x FROM range(300000) r(x) ORDER BY x").ToListAsync<long>());
        Assert.Equal(expected.Where(static x => x % 7 == 3).Select(static x => x / 2.0), catalog.Query("SELECT x / 2.0::DOUBLE FROM range(300000) r(x) WHERE x % 7 = 3 ORDER BY x").ToList<double>());
        Assert.Equal(expected.Take(200).Select(static x => (byte)x), catalog.Query("SELECT x::UTINYINT FROM range(200) r(x) ORDER BY x").ToList<byte>());
        Assert.Equal(expected.Take(200).Select(static x => (short)-x), catalog.Query("SELECT (-x)::SMALLINT FROM range(200) r(x) ORDER BY x").ToList<short>());
        Assert.Equal(expected.Take(200).Select(static x => (ulong)x), catalog.Query("SELECT x::UBIGINT FROM range(200) r(x) ORDER BY x").ToList<ulong>());
        Assert.Equal(expected.Take(200).Select(static x => x / 4f), catalog.Query("SELECT (x / 4.0::DOUBLE)::REAL FROM range(200) r(x) ORDER BY x").ToList<float>());
        // As another type than the column's, and with nulls.
        Assert.Equal(expected.Take(200).Select(static x => (long)x), catalog.Query("SELECT x::INTEGER FROM range(200) r(x) ORDER BY x").ToList<long>());
        Assert.Equal(expected.Take(200).Select(static x => x == 150 ? (int?)null : x), catalog.Query("SELECT nullif(x, 150)::INTEGER FROM range(200) r(x) ORDER BY x").ToList<int?>());
        Assert.Contains("at row 150", Assert.Throws<InvalidOperationException>(() => catalog.Query("SELECT nullif(x, 150)::INTEGER FROM range(200) r(x) ORDER BY x").ToList<int>()).Message);
        Assert.Empty(catalog.Query("SELECT x::INTEGER FROM range(0) r(x)").ToList<int>());
    }
}
