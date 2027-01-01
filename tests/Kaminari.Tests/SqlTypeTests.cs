using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Linq;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Seseragi.Files.Parquet;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>Times of day and UUIDs in SQL, over rows and parameters of .NET's types. (What DuckDB says of them: <c>SqlCases</c>.)</summary>
public sealed class SqlTypeTests
{
    public sealed record Shift(int Id, TimeOnly Start, TimeOnly? End, DateTime At, string? Text);

    /// <summary>More values than a list is read as one of: a table is made of them.</summary>
    private const int Many = 3000;

    private static readonly Shift[] Shifts =
    [
        .. Enumerable.Range(0, 100).Select(static i => new Shift(i, new TimeOnly(i * 37 % 24, i * 7 % 60, i % 60).Add(TimeSpan.FromTicks(i % 3)),
            i % 6 == 0 ? null : new TimeOnly(i * 11 % 24, 30), new DateTime(1969, 12, 1).AddMinutes(i * 777.5), i % 4 == 0 ? null : $"{i * 5 % 24:00}:30")),
    ];

    private static SqlCatalog Catalog()
    {
        SqlCatalog catalog = new();
        catalog.Add("shifts", Shifts.AsQuery());
        return catalog;
    }

    private static List<int> Ids(string condition, params ReadOnlySpan<(string, object?)> parameters) => Catalog().Query("SELECT id FROM shifts WHERE " + condition + " ORDER BY id", parameters).ToList<int>();

    private static IEnumerable<int> Where(Func<Shift, bool> condition) => Shifts.Where(condition).Select(static s => s.Id);

    [Fact]
    public void ATimeOfDay_IsComparedToTheTick()
    {
        TimeOnly some = Shifts[5].Start; // two ticks past the second
        Assert.Equal(2, some.Ticks % 10);
        Assert.Equal(Where(s => s.Start == some), Ids("start = @t", ("t", some)));
        Assert.Equal(Where(s => s.Start == some), Ids($"start = '{some:HH:mm:ss.fffffff}'"));
        Assert.Equal(Where(s => s.Start < some), Ids($"start < TIME '{some:HH:mm:ss.fffffff}'"));
        Assert.Equal(Where(s => s.Start >= some), Ids("start >= @t", ("t", some)));
        Assert.Equal(Where(static s => s.End > s.Start), Ids("\"End\" > start"));
        Assert.Equal(Where(static s => s.Text is not null && TimeOnly.Parse(s.Text) < s.Start), Ids("text < start")); // a text is read as a time
        Assert.Equal(Where(static s => TimeOnly.FromDateTime(s.At) < s.Start), Ids("at::TIME < start"));
        SqlCatalog catalog = Catalog();
        Assert.Equal(Shifts.Select(static s => (s.Id, $"{s.Start:HH:mm:ss.FFFFFFF}", TimeOnly.FromDateTime(s.At))), catalog.Query("SELECT id, start::VARCHAR, at::TIME FROM shifts ORDER BY id").ToList<(int, string, TimeOnly)>());
        Assert.Equal([(Shifts.Min(static s => s.Start), Shifts.Max(static s => s.End))], catalog.Query("SELECT min(start), max(\"End\") FROM shifts").ToList<(TimeOnly, TimeOnly?)>());
        Assert.Equal(from a in Shifts join b in Shifts on a.End equals b.End where a.End != null orderby a.Id, b.Id select (a.Id, b.Id),
            catalog.Query("SELECT a.id, b.id FROM shifts a JOIN shifts b ON a.\"End\" = b.\"End\" ORDER BY 1, 2").ToList<(int, int)>());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AList_OfTimes(bool many)
    {
        TimeOnly[] times = [.. many ? Enumerable.Range(0, Many).Select(static i => new TimeOnly(2, 0).Add(TimeSpan.FromMilliseconds(i + 0.5))) : [], new(11, 30), new(22, 30)];
        Assert.Equal(Where(static s => s.End == new TimeOnly(11, 30) || s.End == new TimeOnly(22, 30)), Ids("\"End\" IN @t", ("t", times)));
        Assert.Equal(Where(static s => s.End != null && s.End != new TimeOnly(11, 30) && s.End != new TimeOnly(22, 30)), Ids("\"End\" NOT IN @t", ("t", times.Select(static t => (TimeOnly?)t))));
    }

    [Fact]
    public void ATimeOfDay_GoesRoundAtMidnight()
    {
        List<(TimeOnly, TimeOnly, TimeSpan)> rows = Catalog().Query("SELECT start + @by, start - INTERVAL '20 hours', start - TIME '12:00' FROM shifts ORDER BY id", ("by", TimeSpan.FromHours(5.25))).ToList<(TimeOnly, TimeOnly, TimeSpan)>();
        Assert.Equal(Shifts.Select(static s => (s.Start.AddHours(5.25), s.Start.AddHours(-20))), rows.Select(static r => (r.Item1, r.Item2)));
        // (An interval counts microseconds, those begun.)
        Assert.Equal(Shifts.Select(static s => s.Start.Ticks / 10 - TimeSpan.TicksPerHour / 10 * 12), rows.Select(static r => r.Item3.Ticks / 10));
        Assert.Equal(["00:30:00", "24"], Catalog().Query("SELECT (TIME '23:30' + INTERVAL '1 hour')::VARCHAR UNION ALL SELECT '24'").ToList<string>());
    }

    [Theory]
    [InlineData("start = '24:00'", "'24:00' is not a time of day")]
    [InlineData("start = TIME '9.5'", "Write times as 'HH:MM'")]
    [InlineData("start::INTEGER = 1", "Cannot cast TIME to INTEGER")]
    [InlineData("id::TIME = start", "make_time(h, m, s)")]
    [InlineData("start = at", "Cannot compare TIME and TIMESTAMP")]
    [InlineData("year(start) = 1", "does not read YEAR of a time of day")]
    [InlineData("date_diff('day', start, start) = 1", "counts no DAY between times of day")]
    [InlineData("date_diff('hour', start, at) = 1", "between two times of day")]
    [InlineData("start * 2 = start", "'*' needs a number")]
    public void WhatATimeOfDayIsNot_IsRefused(string condition, string message) => Assert.Contains(message, Assert.Throws<SqlException>(() => Ids(condition)).Message);

    [Fact]
    public void ATextThatIsNoTime_FailsOnItsRow()
    {
        Assert.Contains("The text ':30' is no time of day", Assert.Throws<InvalidCastException>(() => Ids("substr(text, 3) = start")).Message);
        Assert.Contains("make_time(24, 0, 1.5): there is no such time of day", Assert.Throws<InvalidOperationException>(() => Ids("make_time(24, id, 1.5) = start")).Message);
        Assert.Empty(Ids("TRY_CAST(substr(text, 3) AS TIME) = start"));
    }

    public sealed record Visit(int Id, Guid User, Guid? Parent, string? Text, List<Guid> Others);

    // Guids whose order by .NET's own bytes is another than theirs.
    private static readonly Visit[] Visits =
    [
        .. Enumerable.Range(0, 60).Select(static i => new Visit(i, Uuid(i % 20), i % 5 == 0 ? null : Uuid(i % 7), i % 4 == 0 ? null : Uuid(i % 20).ToString(i % 2 == 0 ? "D" : "N").ToUpperInvariant(), [Uuid(i)])),
    ];

    private static Guid Uuid(int i) => new(i * 0x01020304 ^ (i << 28), (short)(i * 259), (short)(i * 517), [(byte)(i * 37), 2, 3, 4, 5, 6, 7, (byte)i]);

    private static SqlCatalog Visited()
    {
        SqlCatalog catalog = new();
        catalog.Add("visits", Visits.AsQuery());
        catalog.Add("some", Visits.AsQuery().Where(static v => v.Id < 30).Select(static v => new { v.Id, v.User }));
        return catalog;
    }

    private static List<int> VisitsWhere(string condition, params ReadOnlySpan<(string, object?)> parameters) => Visited().Query("SELECT id FROM visits WHERE " + condition + " ORDER BY id", parameters).ToList<int>();

    private static IEnumerable<int> VisitsOf(Func<Visit, bool> condition) => Visits.Where(condition).Select(static v => v.Id);

    [Fact]
    public void AGuid_IsAUuid()
    {
        Guid some = Uuid(3);
        Assert.Equal(VisitsOf(v => v.User == some), VisitsWhere("\"User\" = @u", ("u", some)));
        Assert.Equal(VisitsOf(v => v.User == some), VisitsWhere($"\"User\" = '{some}'"));
        Assert.Equal(VisitsOf(v => v.User == some), VisitsWhere($"UUID '{some:B}' = \"User\""));
        Assert.Equal(VisitsOf(v => v.User != some), VisitsWhere($"\"User\" <> '{some:N}'::UUID"));
        Assert.Equal(VisitsOf(v => v.User.CompareTo(some) < 0), VisitsWhere("\"User\" < @u", ("u", some)));
        Assert.Equal(VisitsOf(static v => v.Parent == v.User), VisitsWhere("parent = \"User\""));
        Assert.Equal(VisitsOf(static v => v.Parent is { } p && p.CompareTo(v.User) > 0), VisitsWhere("parent > \"User\""));
        Assert.Equal(VisitsOf(static v => v.Text is not null), VisitsWhere("text = \"User\"")); // a text is read as a UUID
        Assert.Equal(VisitsOf(v => v.User == some || v.User == Uuid(5)), VisitsWhere("\"User\" IN (@a, @b)", ("a", some), ("b", Uuid(5).ToString())));
        Assert.Equal(VisitsOf(v => v.Parent is { } p && p != some), VisitsWhere("parent NOT IN @u", ("u", (Guid?[])[some])));
        Assert.Equal(VisitsOf(static v => v.Parent is null), VisitsWhere("parent IS NULL"));
        SqlCatalog catalog = Visited();
        Assert.Equal(Visits.Select(static v => (v.User, v.User.ToString(), v.Parent)).ToList(), catalog.Query("SELECT \"User\", \"User\"::VARCHAR, parent FROM visits ORDER BY id").ToList<(Guid, string, Guid?)>());
        Assert.Equal(Visits.OrderBy(static v => v.User).ThenBy(static v => v.Id).Select(static v => v.Id), catalog.Query("SELECT id FROM visits ORDER BY \"User\", id").ToList<int>());
        Assert.Equal([(Visits.Min(static v => v.User), Visits.Max(static v => v.Parent), 7L)], catalog.Query("SELECT min(\"User\"), max(parent), count(DISTINCT parent) FROM visits").ToList<(Guid, Guid?, long)>());
        Assert.Equal(Visits.GroupBy(static v => v.User).OrderBy(static g => g.Key).Select(static g => (g.Key, (long)g.Count())), catalog.Query("SELECT \"User\", count(*) FROM visits GROUP BY 1 ORDER BY 1").ToList<(Guid, long)>());
        Assert.Equal(from a in Visits join b in Visits on a.Parent equals b.User where b.Id < 30 orderby a.Id, b.Id select (a.Id, b.Id),
            catalog.Query("SELECT a.id, b.id FROM visits a JOIN some b ON a.parent = b.\"User\" ORDER BY 1, 2").ToList<(int, int)>());
        Assert.Equal(Visits.Select(v => (v.Parent ?? some, v.Id < 9 ? v.User : some)).ToList(), catalog.Query("SELECT coalesce(parent, @u), CASE WHEN id < 9 THEN \"User\" ELSE @u END FROM visits ORDER BY id", ("u", some)).ToList<(Guid, Guid)>());
        // The rows come back as they were, and go on in LINQ.
        Assert.Equal(Visits.Select(static v => (v.Id, v.User, v.Parent, v.Others[0])), catalog.Query("SELECT * FROM visits ORDER BY id").ToList<Visit>().Select(static v => (v.Id, v.User, v.Parent, v.Others[0])));
        Assert.Equal(VisitsOf(v => v.User == some), catalog.Query("SELECT * FROM visits").As<Visit>().Where(v => v.User == some).OrderBy(static v => v.Id).Select(static v => v.Id).ToList());
        Assert.Equal(VisitsOf(static v => v.Id % 20 is 1 or 2), catalog.Query("SELECT id FROM visits WHERE \"User\" IN (SELECT \"User\" FROM some WHERE id IN (1, 2)) ORDER BY id").ToList<int>());
    }

    public sealed record Written(DateOnly Day, DateTime At, DateTimeOffset Instant, TimeOnly Time);

    /// <summary>JSON's values of a type are read as a cast reads them: with parts of one digit, not in another order or with other separators.</summary>
    [Fact]
    public void TimesInJson_MayHaveOneDigit()
    {
        string path = Path.GetTempFileName();
        try
        {
            File.WriteAllText(path, """
                {"Day":"2026-6-3","At":"2026-6-3 9:5","Instant":"2026-6-3T9:5:7+02:00","Time":"9:5"}
                {"Day":"2026-06-03","At":"2026-06-03 09:05","Instant":"2026-06-03T09:05:07+02:00","Time":"09:05"}
                """);
            List<Written> rows = Query.ScanJson<Written>(path).ToList();
            Assert.Equal(new Written(new(2026, 6, 3), new(2026, 6, 3, 9, 5, 0), new(2026, 6, 3, 7, 5, 7, TimeSpan.Zero), new(9, 5)), rows[0]);
            Assert.Equal(rows[1], rows[0]);
            foreach (string refused in (string[])["2026/6/3", "3-6-2026", "26-6-3", "2026-6-31"])
            {
                File.WriteAllText(path, $$"""{"Day":"{{refused}}","At":"2026-06-03","Instant":"2026-06-03","Time":"09:05"}""");
                Assert.Contains("is not a date", Assert.ThrowsAny<Exception>(() => Query.ScanJson<Written>(path).ToList()).Message);
            }
        }
        finally
        {
            File.Delete(path);
        }
    }

    public sealed record Dated(int Id, DateOnly Day);

    /// <summary>A date of CSV has a year of four digits: another is a text, which a format reads, and no value of a date.</summary>
    [Fact]
    public void ADateInCsv_HasAYearOfFourDigits()
    {
        string path = Path.GetTempFileName();
        try
        {
            foreach (string text in (string[])["26-6-3", "26/06/03", "03.06.26", "1.2.3"])
            {
                File.WriteAllText(path, $"Id,Day\n1,{text}\n");
                SqlCatalog catalog = new();
                catalog.Add("days", Query.ScanCsv(path));
                Assert.Equal([text], catalog.Query("SELECT \"Day\" || '' FROM days").ToList<string>());
                Assert.Contains($"'{text}'", Assert.ThrowsAny<Exception>(() => Query.ScanCsv<Dated>(path).ToList()).Message);
                if (text == "26-6-3") Assert.Equal([new DateOnly(2026, 6, 3)], catalog.Query("SELECT strptime(\"Day\", '%y-%m-%d')::DATE FROM days").ToList<DateOnly>());
            }
            File.WriteAllText(path, "Id,Day\n1,2026-6-3\n");
            Assert.Equal([new Dated(1, new(2026, 6, 3))], Query.ScanCsv<Dated>(path).ToList());
        }
        finally
        {
            File.Delete(path);
        }
    }

    public sealed record Part(string Name, Guid Key, Guid? Next);

    public sealed record Holder(int Id, Guid Own, List<Guid>? Keys, Guid?[] Some, Part? Part, List<Part> Parts, Dictionary<Guid, int> Counts, Dictionary<string, Guid>? Named, List<List<Guid>> Deep);

    private static readonly Holder[] Holders =
    [
        .. Enumerable.Range(0, 40).Select(static i => new Holder(i, Uuid(i), i % 7 == 0 ? null : [.. Enumerable.Range(i, i % 4).Select(Uuid)], [Uuid(i + 1), null],
            i % 5 == 0 ? null : new Part($"p{i}", Uuid(i + 2), i % 2 == 0 ? null : Uuid(i)), [.. Enumerable.Range(0, i % 3).Select(n => new Part($"q{n}", Uuid(n), Uuid(i)))],
            Enumerable.Range(0, i % 3).ToDictionary(Uuid, static n => n * 10), i % 6 == 0 ? null : new() { ["a"] = Uuid(i), ["b"] = Uuid(3) }, [[Uuid(i)], []])),
    ];

    /// <summary>Guids inside lists, records and dictionaries are UUIDs too: compared, looked up, written as text, taken out, and Guids again in the rows read back.</summary>
    [Fact]
    public void AGuidInsideAValue_IsAUuid()
    {
        SqlCatalog catalog = new();
        catalog.Add("holders", Holders.AsQuery());
        Guid some = Uuid(3);
        List<int> Of(string condition) => catalog.Query("SELECT id FROM holders WHERE " + condition + " ORDER BY id", condition.Contains("@u") ? [("u", some)] : []).ToList<int>();
        static IEnumerable<int> Where(Func<Holder, bool> condition) => Holders.Where(condition).Select(static h => h.Id);
        Assert.Equal(Where(static h => h.Keys is { Count: > 0 } keys && keys[0] == h.Own), Of("keys[1] = own"));
        Assert.Equal(Where(h => h.Keys?.Contains(some) == true), Of("list_contains(keys, @u)"));
        Assert.Equal(Where(h => h.Some.Contains(some)), Of($"list_contains(some, UUID '{some}')"));
        Assert.Equal(Where(h => h.Part?.Key == some), Of($"part.key = '{some}'"));
        Assert.Equal(Where(static h => h.Part is { Next: { } next } && next.CompareTo(h.Part.Key) < 0), Of("part.next < part.key"));
        Assert.Equal(Where(static h => h.Part is null), Of("part IS NULL"));
        Assert.Equal(Where(static h => h.Keys is null), Of("keys IS NULL"));
        Assert.Equal(Where(static h => h.Named is null), Of("named IS NULL"));
        Assert.Equal(Where(h => h.Parts.Count > 1 && h.Parts[1].Next == some), Of("parts[2].next = @u"));
        Assert.Equal(Where(static h => h.Counts.ContainsKey(Uuid(1))), Of($"map_contains_key(counts, UUID '{Uuid(1)}')"));
        Assert.Equal(Where(h => h.Named is { } named && named["a"] == some), Of("named['a'] = @u"));
        Assert.Equal(Where(static h => h.Deep[0][0] == h.Own), Of("deep[1][1] = own"));
        Assert.Equal(from h in Holders from key in h.Keys ?? [] orderby h.Id, key select (h.Id, key.ToString()),
            catalog.Query("SELECT id, k::VARCHAR FROM (SELECT id, UNNEST(keys) AS k FROM holders) q ORDER BY id, k").ToList<(int, string)>());
        // The rows come back as they were, also through a view, and go on in LINQ; UUIDs that SQL made are Guids there.
        static string Shown(Holder h) => System.Text.Json.JsonSerializer.Serialize(h);
        Assert.Equal(Holders.Select(Shown), catalog.Query("SELECT * FROM holders ORDER BY id").ToList<Holder>().Select(Shown));
        catalog.Add("again", catalog.Query("SELECT * FROM holders").As<Holder>());
        Assert.Equal(Holders.Select(Shown), catalog.Query("SELECT * FROM again ORDER BY id").ToList<Holder>().Select(Shown));
        Assert.Equal(Where(h => h.Part != null && h.Part.Key == some), catalog.Query("SELECT * FROM holders").As<Holder>().Where(h => h.Part != null && h.Part.Key == some).Select(static h => h.Id).ToList());
        Assert.Equal([some, Uuid(4)], Assert.Single(catalog.Query("SELECT [@u, UUID '" + Uuid(4) + "']", ("u", some)).ToList<List<Guid>>()));
        using System.Data.Common.DbDataReader reader = catalog.Query("SELECT keys FROM holders WHERE id = 1").ToDataReader();
        Assert.True(reader.Read());
        Assert.Equal([Uuid(1)], Assert.IsAssignableFrom<System.Collections.IEnumerable>(reader.GetValue(0)).Cast<object>());
    }

    /// <summary>A list or a map with a NULL in it, read without a type, is one of a nullable type; one without keeps the type the column says.</summary>
    [Fact]
    public void NullsWithinAValueReadWithoutAType_AreNulls()
    {
        using System.Data.Common.DbDataReader reader = Catalog().Query("SELECT [1, NULL], [[1, NULL], NULL], MAP {'a': NULL, 'b': 1.5::DOUBLE}, {'l': [true, NULL]}, [1, 2]").ToDataReader();
        Assert.True(reader.Read());
        Assert.Equal([1, null], Assert.IsType<int?[]>(reader.GetValue(0)));
        int?[]?[] nested = [[1, null], null];
        Assert.Equal(nested, Assert.IsType<int?[][]>(reader.GetValue(1)));
        Assert.Equal(new Dictionary<string, double?> { ["a"] = null, ["b"] = 1.5 }, Assert.IsType<Dictionary<string, double?>>(reader.GetValue(2)));
        Assert.Equal([true, null], Assert.IsType<bool?[]>(Assert.Single(Assert.IsType<object[]>(reader.GetValue(3)))));
        Assert.Equal([1, 2], Assert.IsType<int[]>(reader.GetValue(4)));
    }

    public sealed record Stored(int Id, Guid User, Guid? Parent);

    /// <summary>UUIDs as other writers have them in files, their bytes big end first: read as the Guids they are, compared by the reader too, in LINQ and in SQL.</summary>
    [Fact]
    public void UuidsOfFiles_AreGuids()
    {
        string folder = Directory.CreateTempSubdirectory("kaminari-uuids").FullName;
        try
        {
            string path = Path.Combine(folder, "stored.parquet");
            FixedSizeBinaryType uuid = new(16);
            Dictionary<string, string> isUuid = new() { ["ARROW:extension:name"] = "arrow.uuid" };
            Schema schema = new([new Field("id", Int32Type.Default, false), new Field("user", uuid, false, isUuid), new Field("parent", uuid, true, isUuid)], null);
            using (NativeColumnBuilder ids = NativeColumnBuilder.Create(Int32Type.Default), users = NativeColumnBuilder.Create(uuid), parents = NativeColumnBuilder.Create(uuid))
            {
                foreach (Visit visit in Visits)
                {
                    ((NativeFixedWidthBuilder<int>)ids).Append(visit.Id);
                    ((NativeFixedSizeBinaryBuilder)users).Append(visit.User.ToByteArray(bigEndian: true));
                    if (visit.Parent is { } parent) ((NativeFixedSizeBinaryBuilder)parents).Append(parent.ToByteArray(bigEndian: true));
                    else parents.AppendNull();
                }
                using RecordBatch batch = new(schema, [ids.ExportArray(), users.ExportArray(), parents.ExportArray()], Visits.Length);
                using ParquetWriter writer = ParquetWriter.Create(path, schema, new ParquetWriteOptions { RowGroupRows = 20 });
                writer.Write(batch);
            }
            Guid some = Uuid(3);
            Guid[] several = [Uuid(4), Uuid(6), Uuid(1000)];
            Query<Stored> query = Query.ScanParquet<Stored>(path);
            Assert.Equal(Visits.Select(static v => new Stored(v.Id, v.User, v.Parent)), query.ToList());
            Assert.Equal(VisitsOf(v => v.User == some), query.Where(v => v.User == some).Select(static v => v.Id).ToList());
            Assert.Equal(VisitsOf(v => v.Parent != some), query.Where(v => v.Parent != some).Select(static v => v.Id).ToList());
            Assert.Equal(VisitsOf(v => several.Contains(v.User)), query.Where(v => several.Contains(v.User)).Select(static v => v.Id).ToList());
            Assert.Equal(VisitsOf(static v => v.User == v.Parent), query.Where(static v => v.User == v.Parent).Select(static v => v.Id).ToList());
            Assert.Equal(VisitsOf(v => v.User.CompareTo(some) < 0), query.Where(v => v.User.CompareTo(some) < 0).Select(static v => v.Id).ToList());
            Assert.Equal(Visits.OrderBy(static v => v.User).ThenBy(static v => v.Id).Select(static v => (v.Id, v.User.ToString("B"))).ToList(),
                query.OrderBy(static v => v.User).ThenBy(static v => v.Id).Select(static v => new { v.Id, Text = v.User.ToString("B") }).AsEnumerable().Select(static v => (v.Id, v.Text)).ToList());
            Assert.Equal(Visits.Max(static v => v.User), query.Max(static v => v.User));
            SqlCatalog catalog = new();
            catalog.Add("files", Query.ScanParquet(path));
            catalog.Add("typed", query);
            foreach (string table in (string[])["files", "typed"])
            {
                Assert.Equal(Visits.Select(static v => new Stored(v.Id, v.User, v.Parent)), catalog.Query("SELECT * FROM " + table + " ORDER BY id").ToList<Stored>());
                Assert.Equal(VisitsOf(v => v.User == some), catalog.Query("SELECT id FROM " + table + " t WHERE t.User = @u ORDER BY id", ("u", some)).ToList<int>());
                Assert.Equal(VisitsOf(v => several.Contains(v.User)), catalog.Query("SELECT id FROM " + table + " t WHERE t.User IN @u ORDER BY id", ("u", several)).ToList<int>());
            }
            Assert.Equal(VisitsOf(static v => v.Parent is not null).Count() * 3L, catalog.Query("SELECT count(*) FROM files f JOIN typed t ON f.parent = t.User").ToList<long>()[0]);
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AList_OfGuids(bool many)
    {
        Guid[] listed = [.. many ? Enumerable.Range(1000, Many).Select(Uuid) : [], Uuid(4), Uuid(6)];
        Assert.Equal(VisitsOf(static v => v.Id % 20 is 4 or 6), VisitsWhere("\"User\" IN @u", ("u", listed)));
        Assert.Equal(VisitsOf(static v => v.Parent is { } p && p != Uuid(4) && p != Uuid(6)), VisitsWhere("parent NOT IN @u", ("u", listed.Select(static g => (Guid?)g))));
        Assert.Equal(many, Visited().Query("SELECT id FROM visits WHERE \"User\" IN @u", ("u", listed)).As<int>().Plan.Contains("Join"));
    }

    [Fact]
    public void ARandomUuid_IsAnotherOneForEachRowAndCall()
    {
        SqlCatalog catalog = Visited();
        List<(Guid, Guid)> rows = catalog.Query("SELECT gen_random_uuid(), gen_random_uuid() FROM range(10000)").ToList<(Guid, Guid)>();
        Assert.Equal(20000, rows.SelectMany(static r => (Guid[])[r.Item1, r.Item2]).Distinct().Count());
        Assert.All(rows, static r => Assert.True(r.Item1.Version == 4 && r.Item1.Variant is >= 8 and <= 11));
        // One value of a row stays one, wherever it is read.
        Assert.Equal([10000L], catalog.Query("SELECT count(*) FROM (SELECT gen_random_uuid() AS u FROM range(10000)) WHERE u = u AND u::VARCHAR = u").ToList<long>());
        Assert.Equal([10000L], catalog.Query("WITH a AS (SELECT gen_random_uuid() AS u FROM range(10000)) SELECT count(*) FROM a x JOIN a y ON x.u = y.u").ToList<long>());
        List<(Guid, string)> half = catalog.Query("SELECT u, u::VARCHAR FROM (SELECT gen_random_uuid() AS u FROM range(10000)) WHERE u < '80000000-0000-0000-0000-000000000000'").ToList<(Guid, string)>();
        Assert.InRange(half.Count, 4000, 6000);
        Assert.All(half, static r => Assert.True(r.Item1.ToString() == r.Item2 && r.Item2[0] < '8'));
        Assert.Single(catalog.Query("SELECT uuid()").ToList<Guid>());
    }

    [Theory]
    [InlineData("\"User\" = 'abc'", "'abc' is not a UUID")]
    [InlineData("\"User\" = 1", "Cannot compare UUID and INTEGER")]
    [InlineData("\"User\"::BIGINT = 1", "Cannot cast UUID to BIGINT")]
    [InlineData("id::UUID = \"User\"", "Cannot cast INTEGER to UUID")]
    public void WhatAUuidIsNot_IsRefused(string condition, string message) => Assert.Contains(message, Assert.Throws<SqlException>(() => VisitsWhere(condition)).Message);

    [Fact]
    public void ATextThatIsNoUuid_FailsOnItsRow()
    {
        Assert.Contains("is no UUID: 32 hexadecimal digits", Assert.Throws<InvalidCastException>(() => VisitsWhere("substr(text, 3) = \"User\"")).Message);
        Assert.Empty(VisitsWhere("TRY_CAST(substr(text, 3) AS UUID) = \"User\""));
        Assert.Equal([1.5], Visited().Query("SELECT @h * 1.0::DOUBLE", ("h", (Half)1.5)).ToList<double>());
    }

    public sealed record Entry(int Id, DateTimeOffset At, DateTimeOffset? Until, DateTime Local, DateOnly Day);

    private static readonly Entry[] Entries =
    [
        .. Enumerable.Range(0, 80).Select(static i => new DateTimeOffset(2024, 3, 8, 0, 0, 0, TimeSpan.Zero).AddMinutes(i * 77.25) is var at
            ? new Entry(i, at.ToOffset(TimeSpan.FromHours(i % 5 - 2)), i % 4 == 0 ? null : at.AddHours(i % 9), at.DateTime.AddHours(i % 3 - 1), DateOnly.FromDateTime(at.UtcDateTime)) : null!),
    ];

    private static SqlCatalog Logged(string zone = "UTC")
    {
        SqlCatalog catalog = new() { TimeZone = zone };
        catalog.Add("log", Entries.AsQuery());
        return catalog;
    }

    private static List<int> Logged(string zone, string condition, params ReadOnlySpan<(string, object?)> parameters) => Logged(zone).Query("SELECT id FROM log WHERE " + condition + " ORDER BY id", parameters).ToList<int>();

    private static IEnumerable<int> EntriesOf(Func<Entry, bool> condition) => Entries.Where(condition).Select(static e => e.Id);

    /// <summary>A DateTimeOffset is an instant, whatever its offset; its day and hours, and a time without a zone beside it, are of the catalog's zone.</summary>
    [Theory]
    [InlineData("UTC")]
    [InlineData("America/New_York")]
    [InlineData("+05:30")]
    public void ADateTimeOffset_IsAnInstant(string zone)
    {
        TimeZoneInfo clocks = zone == "+05:30" ? TimeZoneInfo.CreateCustomTimeZone(zone, new TimeSpan(5, 30, 0), zone, zone) : TimeZoneInfo.FindSystemTimeZoneById(zone);
        DateTime Shown(DateTimeOffset at) => TimeZoneInfo.ConvertTime(at, clocks).DateTime;
        DateTimeOffset some = Entries[30].At;
        Assert.Equal(EntriesOf(e => e.At >= some), Logged(zone, "at >= @t", ("t", some.ToOffset(TimeSpan.FromHours(7)))));
        Assert.Equal(EntriesOf(e => e.At == some), Logged(zone, $"at = '{some:yyyy-MM-dd HH:mm:ss.fffzzz}'"));
        Assert.Equal(EntriesOf(e => e.At == some || e.At == Entries[3].At), Logged(zone, "at IN @t", ("t", (DateTimeOffset[])[some, Entries[3].At.ToUniversalTime()])));
        Assert.Equal(EntriesOf(static e => e.Until > e.At), Logged(zone, "until > at"));
        Assert.Equal(EntriesOf(e => Shown(e.At) >= new DateTime(2024, 3, 9, 5, 0, 0)), Logged(zone, "at >= '2024-03-09 05:00:00'"));
        Assert.Equal(EntriesOf(e => Shown(e.At) >= new DateTime(2024, 3, 9, 5, 0, 0)), Logged(zone, "at >= @t", ("t", new DateTime(2024, 3, 9, 5, 0, 0))));
        Assert.Equal(EntriesOf(e => Shown(e.At) >= new DateTime(2024, 3, 11)), Logged(zone, "at >= DATE '2024-03-11'"));
        Assert.Equal(EntriesOf(e => DateOnly.FromDateTime(Shown(e.At)) == e.Day), Logged(zone, "at::DATE = day"));
        Assert.Equal(EntriesOf(e => TimeZoneInfo.ConvertTimeToUtc(e.Local, clocks) <= some.UtcDateTime || clocks.IsInvalidTime(e.Local)).Where(i => !clocks.IsInvalidTime(Entries[i].Local)),
            Logged(zone, "local <= @t", ("t", some)).Where(i => !clocks.IsInvalidTime(Entries[i].Local)));
        SqlCatalog catalog = Logged(zone);
        Assert.Equal(Entries.Select(e => (Shown(e.At), Shown(e.At).Hour, e.At.UtcDateTime)), catalog.Query("SELECT at::TIMESTAMP, hour(at), at AT TIME ZONE 'UTC' FROM log ORDER BY id").ToList<(DateTime, int, DateTime)>());
        Assert.Equal(Entries.Select(e => (Shown(e.At), Shown(e.At).ToString("yyyy-MM-dd HH:mm"))), catalog.Query("SELECT at AT TIME ZONE @z, strftime(at, '%Y-%m-%d %H:%M') FROM log ORDER BY id", ("z", zone)).ToList<(DateTime, string)>());
        // The rows come back as the instants they were.
        Assert.Equal(Entries.Select(static e => (e.At, e.Until)), catalog.Query("SELECT at, until FROM log ORDER BY id").ToList<(DateTimeOffset, DateTimeOffset?)>());
        Assert.Equal([(Entries.Min(static e => e.At), Entries.Max(static e => e.Until), 10L)], catalog.Query("SELECT min(at), max(until), 10::BIGINT FROM log").ToList<(DateTimeOffset, DateTimeOffset?, long)>());
    }

    /// <summary>now() is the time of the run, one for all of it: a query run again, and one that reads a view made before, is at another.</summary>
    [Fact]
    public void Now_IsWhenTheQueryRuns()
    {
        SqlCatalog catalog = Logged("Asia/Tokyo");
        catalog.Add("clock", catalog.Query("SELECT now() AS n, id FROM log WHERE at < now()"));
        Query query = catalog.Query("SELECT n, now(), current_date, localtimestamp, current_time FROM clock");
        DateTimeOffset before = DateTimeOffset.UtcNow.AddMilliseconds(-1);
        List<(DateTimeOffset, DateTimeOffset, DateOnly, DateTime, TimeOnly)> rows = query.ToList<(DateTimeOffset, DateTimeOffset, DateOnly, DateTime, TimeOnly)>();
        DateTimeOffset now = rows[0].Item1;
        Assert.InRange(now, before, DateTimeOffset.UtcNow);
        DateTime shown = now.UtcDateTime.AddHours(9);
        Assert.Equal(Entries.Length, rows.Count);
        Assert.All(rows, r => Assert.Equal((now, now, DateOnly.FromDateTime(shown), shown, TimeOnly.FromDateTime(shown)), (r.Item1, r.Item2, r.Item3, DateTime.SpecifyKind(r.Item4, DateTimeKind.Unspecified), r.Item5)));
        Thread.Sleep(5);
        Assert.True(query.ToList<(DateTimeOffset, DateTimeOffset, DateOnly, DateTime, TimeOnly)>()[0].Item1 > now);
        object Read()
        {
            using System.Data.Common.DbDataReader reader = query.ToDataReader();
            Assert.True(reader.Read());
            return reader.GetValue(0);
        }
        object first = Read();
        Thread.Sleep(5);
        Assert.NotEqual(first, Read());
        // The parts of a recursion read it once with the rest.
        Assert.Equal([true], catalog.Query("WITH RECURSIVE t(n, i) AS (SELECT now(), 1 UNION ALL SELECT now(), i + 1 FROM t WHERE i < 4) SELECT count(DISTINCT n) = 1 AND min(n) = now() FROM t").ToList<bool>());
        // A column of such a name is that column.
        Assert.Equal([5], catalog.Query("SELECT current_date FROM (SELECT 5 AS current_date)").ToList<int>());
    }

    [Theory]
    [InlineData("local = TIMESTAMP '2024-01-01 00:00:00+01'", "has an offset, and a TIMESTAMP has no time zone")]
    [InlineData("at = 'x'", "'x' is not an instant")]
    [InlineData("at::BIGINT = 1", "epoch_ms(ts)")]
    [InlineData("id::TIMESTAMPTZ = at", "to_timestamp(s)")]
    [InlineData("at AT TIME ZONE 'Mars/Olympus' = local", "'Mars/Olympus' is no known time zone")]
    [InlineData("at AT TIME ZONE strftime(at, '%a') = local", "a text written in the query, or a parameter")]
    [InlineData("strftime(at, '%z') = '+00'", "does not write the offset of America/New_York, which changes")]
    public void WhatAnInstantIsNot_IsRefused(string condition, string message)
    {
        Assert.Contains(message, Assert.Throws<SqlException>(() => Logged("America/New_York", condition)).Message);
        Assert.Contains("There is no time zone 'Tokyo'", Assert.Throws<ArgumentException>(static () => new SqlCatalog { TimeZone = "Tokyo" }).Message);
    }

    /// <summary>A timestamp beside a text is the text CAST makes of it, as DuckDB has it.</summary>
    [Fact]
    public void ATimestamp_IsPutTogetherWithTexts() =>
        Assert.Equal([("at 2024-01-31 10:30:00", "2024-01-31 10:30:00.5/x")],
            new SqlCatalog().Query("SELECT 'at ' || t, concat_ws('/', t + INTERVAL '500 milliseconds', NULL, 'x') FROM (VALUES (TIMESTAMP '2024-01-31 10:30:00')) v(t)").ToList<(string, string)>());
}
