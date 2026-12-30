using System.Linq.Expressions;
using System.Text.Json.Serialization;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Linq;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Filters;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Parquet;

namespace Kaminari.Tests;

/// <summary>What the shapes over files cannot tell: which column a member reads and in what type, what is told when a query is made, partitions, options.</summary>
public sealed class ScanTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("kaminari-scans").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    public static TheoryData<string> Formats => [.. ScannedRows.Formats];

    /// <summary>The formats whose files say the types of their columns.</summary>
    public static TheoryData<string> Typed => [.. ScannedRows.Formats.Except(["csv", "json"])];

    private string Write<T>(string format, params T[] rows)
    {
        string path = Path.Combine(_directory, $"{Guid.NewGuid():N}.{format}");
        ScannedRows.Write(format, path, rows);
        return path;
    }

    public sealed record Written(int id, string Name, double unit_price, int Left);

    public sealed record Named(string Name, int Id, [property: JsonPropertyName("unit_price")] double Price)
    {
        public double Double => Price * 2; // no column, and none asked for
    }

    [Theory]
    [MemberData(nameof(Formats))]
    public void Members_AreFoundByTheirNames_InAnyCase_OrByTheNameTheyAreWrittenUnder(string format)
    {
        Written[] rows = [.. Enumerable.Range(0, 300).Select(static i => new Written(i, $"n{i % 7}", i * 0.25, -i))];
        Named[] named = [.. rows.Select(static r => new Named(r.Name, r.id, r.unit_price))];
        Query<Named> query = ScannedRows.Scan<Named>(format, Write(format, rows));
        Assert.Equal(named, query.ToList());
        Assert.Equal(named.Where(static x => x.Id > 100 && x.Price < 60), query.Where(static x => x.Id > 100 && x.Price < 60).ToList());
        Assert.Equal(named.GroupBy(static x => x.Name).Select(static g => (g.Key, g.Sum(static x => x.Price))).Order(), query.GroupBy(static x => x.Name).Select(static g => new { g.Key, Sum = g.Sum(static x => x.Price) }).AsEnumerable().Select(static g => (g.Key, g.Sum)).Order());
        // A test of the keys of one side goes into the read of the other, under its names.
        Assert.Equal(named.Where(static x => x.Id % 50 == 3), query.Join(query.Where(static x => x.Id % 50 == 3), static x => x.Id, static y => y.Id, static (x, _) => x).ToList());
    }

    /// <summary>Rows passed over by the files' own counts, where the format has them, and the last ones, which are those behind all others.</summary>
    [Theory]
    [MemberData(nameof(Formats))]
    public void RowsAreTakenFromAnywhere(string format)
    {
        Written[] rows = [.. Enumerable.Range(0, 5000).Select(static i => new Written(i, $"n{i % 7}", i * 0.25, -i))];
        string folder = Directory.CreateDirectory(Path.Combine(_directory, $"parts-{format}")).FullName;
        foreach (var (f, some) in rows.Chunk(1900).Index()) ScannedRows.Write(format, Path.Combine(folder, $"{f}.{format}"), some);
        Query<Written> query = ScannedRows.Scan<Written>(format, folder);
        Assert.Equal(rows[1850..1950], query.Skip(1850).Take(100).ToList());
        Assert.Equal(rows[3790..], query.Skip(3790).ToList());
        Assert.Equal(rows[^1950..], query.TakeLast(1950).ToList());
        Assert.Equal(rows[^1], query.Last());
        Assert.Equal(rows[3800], query.ElementAt(3800));
        Assert.Empty(query.Skip(5000).ToList());
        Assert.Equal(1200, query.Skip(3800).Count());
        // Behind a filter only reading tells which rows are the first.
        Assert.Equal(rows.Where(static x => x.id % 3 == 0).Skip(1000).Take(5), query.Where(static x => x.id % 3 == 0).Skip(1000).Take(5).ToList());
    }

    public sealed record Entry(DateOnly Day, int? Shard, string Text, int Id);

    private static readonly Func<IQueryable<Entry>, IOrderedQueryable<Entry>> s_stored = static rows => rows.OrderBy(static r => r.Day).ThenByDescending(static r => r.Shard);

    /// <summary>An order said of the rows is what a sort by it would give, or its first keys, whole or turned round, also behind filters; of files and of rows in memory.</summary>
    [Theory]
    [MemberData(nameof(Formats))]
    [InlineData("memory")]
    public void RowsInAnOrderSaid_AreThoseOfTheSort(string format)
    {
        Entry[] rows = [.. Enumerable.Range(0, 5000).Select(static i => new Entry(new DateOnly(2024, 1, 1).AddDays(i / 90), i % 90 >= 80 ? null : 9 - i % 90 / 8, $"t{i % 13}", i))];
        Query<Entry> query;
        if (format == "memory") query = rows.AsQuery(s_stored);
        else
        {
            string folder = Directory.CreateDirectory(Path.Combine(_directory, $"sorted-{format}")).FullName;
            foreach (var (f, some) in rows.Chunk(1900).Index()) ScannedRows.Write(format, Path.Combine(folder, $"{f}.{format}"), some);
            query = ScannedRows.Scan(format, folder, s_stored);
        }
        Func<IQueryable<Entry>, IQueryable<Entry>>[] sorts =
        [
            static q => q.OrderBy(static x => x.Day).ThenByDescending(static x => x.Shard),
            static q => q.OrderBy(static x => x.Day),
            static q => q.OrderByDescending(static x => x.Day),
            static q => q.OrderByDescending(static x => x.Day).ThenBy(static x => x.Shard),
            static q => q.OrderByDescending(static x => x.Day).ThenByDescending(static x => x.Shard).Take(100),
            static q => q.OrderBy(static x => x.Day).ThenBy(static x => x.Shard),
            static q => q.Where(static x => x.Id % 7 == 3).OrderByDescending(static x => x.Day).Take(9),
            static q => q.Where(static x => x.Text == "t5").OrderBy(static x => x.Day),
        ];
        foreach (var (at, sort) in sorts.Index()) Assert.True(sort(rows.AsQueryable()).SequenceEqual(sort(query).ToList()), $"sort {at}");
        Assert.Equal(rows.GroupBy(static x => x.Day).Select(static g => (g.Key, g.Sum(static x => x.Id))), query.GroupBy(static x => x.Day).Select(static g => new { g.Key, Sum = g.Sum(static x => x.Id) }).OrderBy(static g => g.Key).AsEnumerable().Select(static g => (g.Key, g.Sum)));
        Assert.Equal(rows[^1].Day, query.OrderByDescending(static x => x.Day).First().Day);
        Assert.Equal(rows.Join(rows.Where(static x => x.Id % 90 == 0), static x => x.Day, static y => y.Day, static (x, _) => x.Id).Order(), query.Join(query.Where(static x => x.Id % 90 == 0), static x => x.Day, static y => y.Day, static (x, _) => x.Id).ToList().Order());
    }

    /// <summary>It is believed: rows said to be in an order are given as they lie, though they are in no such order. The files' own word (Parquet's) is not asked.</summary>
    [Theory]
    [MemberData(nameof(Formats))]
    public void AnOrderSaid_IsBelieved(string format)
    {
        Written[] rows = [new(3, "c", 1, 0), new(1, "a", 2, 0), new(2, "b", 3, 0)];
        string path = Write(format, rows);
        Assert.Equal(rows, ScannedRows.Scan<Written>(format, path, static r => r.OrderBy(static x => x.id)).OrderBy(static x => x.id).ToList());
        Assert.Equal(rows, rows.AsQuery(static r => r.OrderBy(static x => x.id)).OrderBy(static x => x.id).ToList());
        Assert.Equal([1, 2, 3], ScannedRows.Scan<Written>(format, path, static r => r.OrderBy(static x => x.id)).OrderBy(static x => x.Name).Select(static x => x.id).ToList());
    }

    [Fact]
    public void AnOrderSaid_IsOfMembersAlone()
    {
        string path = Write("csv", new Written(1, "a", 2, 0));
        foreach (Func<IQueryable<Written>, IOrderedQueryable<Written>> sortedBy in (Func<IQueryable<Written>, IOrderedQueryable<Written>>[])
            [static r => r.OrderBy(static x => x.id % 2), static r => r.Where(static x => x.id > 0).OrderBy(static x => x.id), static r => r.OrderBy(static x => x.id).ThenBy(static x => x.Name.Length)])
        {
            Assert.Contains("rows => rows.OrderBy(r => r.Day)", Assert.Throws<ArgumentException>(() => Query.ScanCsv(path, sortedBy: sortedBy)).Message);
        }
        Assert.Throws<ArgumentException>(() => ((IEnumerable<Written>)Query.ScanCsv<Written>(path)).AsQuery(static r => r.OrderBy(static x => x.id)));
    }

    public sealed record Narrow(int A, float F, int Whole, DateOnly Day);

    public sealed record Wide(long A, double F, decimal Whole, DateTime Day);

    [Theory]
    [MemberData(nameof(Formats))]
    public void Columns_AreReadInTheMembersTypes_WhereTheyWidenToThem(string format)
    {
        Narrow[] rows = [.. Enumerable.Range(0, 50).Select(static i => new Narrow(2_000_000_000 + i, i * 0.5f, i, new DateOnly(2024, 1, 1).AddDays(i)))];
        Wide[] wide = [.. rows.Select(static r => new Wide(r.A, r.F, r.Whole, r.Day.ToDateTime(default)))];
        Query<Wide> query = ScannedRows.Scan<Wide>(format, Write(format, rows));
        Assert.Equal(wide, query.ToList());
        // Past what the column's own type holds.
        Assert.Equal(wide.Select(static x => x.A * x.A), query.Select(static x => x.A * x.A).ToList());
        Assert.Equal(wide.Where(static x => x.A + x.A > 4_000_000_040 && x.Day >= new DateTime(2024, 1, 5) && x.Whole > 3.5m), query.Where(static x => x.A + x.A > 4_000_000_040 && x.Day >= new DateTime(2024, 1, 5) && x.Whole > 3.5m).ToList());
        Assert.Equal(wide.Max(static x => x.Day.AddHours(1)), query.Max(static x => x.Day.AddHours(1)));
    }

    public sealed record Snakes(int sale_id, string FULL_NAME, int a_b, int ab, int x_y, int xy);

    public sealed record Camels(int SaleId, string FullName);

    public sealed record Twofold(int Ab, int XY);

    public sealed record Doubtful(int X_Y_);

    [Theory]
    [MemberData(nameof(Formats))]
    public void Underscores_AreIgnored_WhereOneColumnIsMeant(string format)
    {
        string path = Write(format, new Snakes(1, "a", 2, 3, 4, 5), new Snakes(6, "b", 7, 8, 9, 10));
        Query<Camels> query = ScannedRows.Scan<Camels>(format, path);
        Assert.Equal([new(1, "a"), new(6, "b")], query.ToList());
        Assert.Equal("b", query.Single(static x => x.SaleId > 1).FullName);
        // A column of the name itself comes first.
        Assert.Equal([new(3, 5), new(8, 10)], ScannedRows.Scan<Twofold>(format, path).ToList());
        // (A JSON record need not have a field: not one found is what is told.)
        string message = Assert.Throws<ArgumentException>(() => ScannedRows.Scan<Doubtful>(format, path)).Message;
        Assert.Contains("'X_Y_' of Doubtful", message);
        Assert.Contains("[property: JsonPropertyName(\"x_y\")] before the parameter X_Y_", message);
    }

    public sealed record Counted(long Id, long Big, long? Some, long Few, FarPlace Home, long[] Zips);

    public sealed record FarPlace(string City, long Zip);

    public sealed record Ints(int Id, uint Big, short? Some, byte Few, Place Home, int[] Zips);

    public sealed record Half(int Id, short? Some);

    [Theory]
    [MemberData(nameof(Typed))]
    public void WholeNumbers_AreReadIntoNarrowerOnes(string format)
    {
        Counted[] rows = [.. Enumerable.Range(0, 600).Select(static i => new Counted(2_147_483_000 + i, 4_000_000_000 + i, i % 5 == 0 ? null : i - 300, i % 250, new($"c{i % 7}", i), [i, -i]))];
        Ints[] ints = [.. rows.Select(static r => new Ints((int)r.Id, (uint)r.Big, (short?)r.Some, (byte)r.Few, new(r.Home.City, (int)r.Home.Zip), [.. r.Zips.Select(static z => (int)z)]))];
        string path = Write(format, rows);
        Assert.Equivalent(ints, ScannedRows.Scan<Ints>(format, path).ToList(), strict: true);
        Assert.Equal(ints.Where(static x => x.Home.Zip % 9 == 0).Select(static x => x.Home.Zip), ScannedRows.Scan<Ints>(format, path).Where(static x => x.Home.Zip % 9 == 0).Select(static x => x.Home.Zip).ToList());
        Query<Half> query = ScannedRows.Scan<Half>(format, path);
        Half[] halves = [.. ints.Select(static x => new Half(x.Id, x.Some))];
        short?[] some = [5, null, -7];
        Assert.Equal(halves.Where(static x => x.Id >= 2_147_483_500 && x.Some < 250), query.Where(static x => x.Id >= 2_147_483_500 && x.Some < 250).ToList());
        Assert.Equal(halves.Where(static x => x.Some != 5), query.Where(static x => x.Some != 5).ToList());
        Assert.Equal(halves.Where(x => some.Contains(x.Some)), query.Where(x => some.Contains(x.Some)).ToList());
        // Computed as the member's type computes: around the end of an int.
        Assert.Equal(halves.Where(static x => x.Id + 400 < 0).Select(static x => x.Id + 400), query.Where(static x => x.Id + 400 < 0).Select(static x => x.Id + 400).ToList());
        Assert.Equal(halves.Join(halves.Where(static x => x.Some > 290), static x => x.Id, static y => y.Id, static (x, y) => y), query.Join(query.Where(static x => x.Some > 290), static x => x.Id, static y => y.Id, static (x, y) => y).ToList());
        IBatchSource table = (IBatchSource)((QueryProvider)query.Provider).Root;
        Assert.True(table.Filters(ScalarExpr.NewBinary(BinaryOp.Gt, ScalarExpr.NewColumn("Id"), ScalarExpr.NewLiteral(LiteralValue.NewInt32(5)))));
        // The reader computes with numbers only where their files say that the member holds them all.
        ScalarExpr even = ScalarExpr.NewBinary(BinaryOp.Eq, ScalarExpr.NewBinary(BinaryOp.Modulo, ScalarExpr.NewColumn("Id"), ScalarExpr.NewLiteral(LiteralValue.NewInt32(2))), ScalarExpr.NewLiteral(LiteralValue.NewInt32(0)));
        Assert.Equal(format is "parquet" or "orc", table.Filters(even));
        Assert.False(((IBatchSource)((QueryProvider)ScannedRows.Scan<Near>(format, Write(format, new Far(3_000_000_000, ""))).Provider).Root).Filters(even));
    }

    public sealed record Far(long Id, string Name);

    public sealed record Near(int Id, string Name);

    public sealed record FarHome(int Id, FarPlace Home);

    public sealed record NearHome(int Id, Place Home);

    [Theory]
    [MemberData(nameof(Typed))]
    public void AWholeNumberBeyondItsMember_FailsTheQueryThatReadsIt_NamingTheRow(string format)
    {
        Far[] rows = [.. Enumerable.Range(0, 500).Select(static i => new Far(i == 321 ? 3_000_000_000 : i, $"n{i}"))];
        string path = Write(format, rows);
        Query<Near> query = ScannedRows.Scan<Near>(format, path);
        string message = Assert.Throws<OverflowException>(() => query.ToList()).Message;
        Assert.Contains("The column 'Id'", message);
        Assert.Contains("holds 3000000000 in row 321", message);
        Assert.Contains("declare the member as long", message);
        Assert.Contains("holds 3000000000", Assert.Throws<OverflowException>(() => query.Where(static x => x.Id > 100).ToList()).Message);
        // Not one that is not read.
        Assert.Equal(100, query.Count(static x => x.Id < 100));
        Assert.Equal(500, query.Select(static x => x.Name).ToList().Count);
        Near[] few = [new(5, "n5"), new(321, "n321"), new(1_000_000, "")];
        Assert.Contains("holds 3000000000", Assert.Throws<OverflowException>(() => query.Join(few.AsQuery(), static x => x.Name, static y => y.Name, static (x, y) => x.Id).ToList()).Message);

        string homes = Write(format, new FarHome(1, new("a", 5)), new FarHome(2, new("b", -3_000_000_000)));
        Exception nested = Assert.ThrowsAny<Exception>(() => ScannedRows.Scan<NearHome>(format, homes).ToList());
        Assert.Contains("'Home.Zip' holds -3000000000", nested.Message);
        Assert.Contains(homes, nested.Message);
    }

    public sealed record Stored(long Id, DateTimeOffset At, string Name);

    public sealed record Asked(int Id, DateTime At, string Name);

    /// <summary>Keeps rows by an int and a time in microseconds, and says what it was given.</summary>
    private sealed class EvenDays : IRowTest
    {
        private int _calls;

        public int Calls => _calls;

        public IReadOnlyList<string> Columns => ["Id", "At"];

        public IReadOnlyList<IArrowType> Types => [Int32Type.Default, new TimestampType(TimeUnit.Microsecond, (string?)null)];

        public bool Asks => true;

        public void Keep(ReadOnlySpan<IArrowArray> columns, int length, Span<ulong> keep)
        {
            Interlocked.Increment(ref _calls);
            var ids = (Int32Array)columns[0];
            var times = (TimestampArray)columns[1];
            Assert.True(string.IsNullOrEmpty(((TimestampType)times.Data.DataType).Timezone));
            for (int i = 0; i < length; i++)
            {
                if (ids.GetValue(i) % 2 != 0 || times.GetTimestamp(i)!.Value.Day != 1) keep[i / 64] &= ~(1UL << (i % 64));
            }
        }
    }

    [Fact]
    public void ATestOfRows_IsAskedInTheTypesOfTheMembers()
    {
        DateTimeOffset from = new(2024, 1, 1, 0, 0, 0, TimeSpan.Zero);
        Stored[] rows = [.. Enumerable.Range(0, 60).Select(i => new Stored(i, from.AddHours(i), $"n{i}"))];
        EvenDays test = new();
        List<string> names = Read(rows);
        Assert.Equal(rows.Where(static r => r.Id % 2 == 0 && r.At.Day == 1).Select(static r => r.Name), names);
        Assert.True(test.Calls > 0);
        // A number the member does not hold leaves no row out.
        int asked = test.Calls;
        Assert.Equal(60, Read([.. rows.Select(static r => r with { Id = r.Id == 7 ? long.MaxValue : r.Id })]).Count);
        Assert.Equal(asked, test.Calls);

        List<string> Read(Stored[] stored)
        {
            var table = (IBatchSource)((QueryProvider)Query.ScanParquet<Asked>(Write("parquet", stored)).Provider).Root;
            using IBatchStream stream = table.Open(new SourceRead([2]) { Tests = [test] });
            List<string> read = [];
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                using (batch) read.AddRange(Enumerable.Range(0, batch.Length).Select(i => ((StringViewArray)batch.Column(0)).GetString(i)!));
            }
            return read;
        }
    }

    [Fact]
    public void AnOrderDeclaredOfWiderNumbers_IsTheirMembers()
    {
        string path = Path.Combine(_directory, "wide.parquet");
        using (ParquetWriter<Far> writer = ParquetWriter<Far>.Create(path, new ParquetWriteOptions { SortingColumns = [new("Id")] })) writer.WriteRows([.. Enumerable.Range(0, 100).Select(static i => new Far(i, ""))]);
        Assert.Equal("Id", Assert.Single(((ISourceOrdering)((QueryProvider)Query.ScanParquet<Near>(path).Provider).Root).RowOrder).Column);
    }

    public sealed record Lacking(string Name, int Id, int Weight, string Colour);

    public sealed record Unfit(float Id, int UnitPrice);

    [Theory]
    [MemberData(nameof(Formats))]
    public void WhatTheFilesLack_IsToldAsTheQueryIsMade(string format)
    {
        string path = Write(format, new Written(1, "a", 0.5, 2));
        Assert.Throws<FileNotFoundException>(() => ScannedRows.Scan<Written>(format, Path.Combine(_directory, "none", "*.x")));
        Assert.Contains("is one value", Assert.Throws<ArgumentException>(() => ScannedRows.Scan<int>(format, path)).Message);
        if (format == "json")
        {
            // A record need not have a field: only where none is there is the type another's.
            Assert.Contains("'Age'", Assert.Throws<ArgumentException>(() => Query.ScanJson<Aged>(path)).Message);
            Assert.Null(Query.ScanJson<Lacked>(path).Single().Weight);
            return;
        }
        string message = Assert.Throws<ArgumentException>(() => ScannedRows.Scan<Lacking>(format, path)).Message;
        Assert.Contains("'Weight', 'Colour' of Lacking", message);
        Assert.Contains("id, Name, unit_price, Left", message);
        if (format == "csv") return; // (its values are read as the member's type, and fail as they are read)
        message = Assert.Throws<ArgumentException>(() => ScannedRows.Scan<Unfit>(format, path)).Message;
        Assert.Contains("'id' is int32", message);
        Assert.Contains("'unit_price' is double", message);
        Assert.Contains("declare the member as double (or double?)", message);
    }

    public sealed record Aged(int Age);

    public sealed record Lacked(int Id, int? Weight);

    [Fact]
    public void AMemberWithoutAColumn_IsNull_WhereTheOptionsSaySo()
    {
        string parquet = Write("parquet", new Written(1, "a", 0.5, 2)), csv = Write("csv", new Written(1, "a", 0.5, 2));
        Assert.Equal([new Lacked(1, null)], Query.ScanParquet<Lacked>(parquet, new() { AllowMissingColumns = true }).ToList());
        Assert.Equal([new Lacked(1, null)], Query.ScanCsv<Lacked>(csv, new() { AllowMissingColumns = true }).ToList());
        Assert.Equal(1, Query.ScanParquet<Lacked>(parquet, new() { AllowMissingColumns = true }).Count(static x => x.Weight == null));
        Assert.Contains("member", Assert.Throws<InvalidOperationException>(() => Query.ScanParquet<Lacking>(parquet, new() { AllowMissingColumns = true }).ToList()).Message, StringComparison.OrdinalIgnoreCase);
    }

    public sealed record Sale(int Id, double Price);

    public sealed record PartSale(int Id, double Price, int Year, string Code);

    [Theory]
    [MemberData(nameof(Formats))]
    public void TheKeysOfThePaths_AreMembers_InTheirTypes(string format)
    {
        List<PartSale> all = [];
        foreach (int year in (int[])[2023, 2024])
        {
            foreach (string code in (string[])["01", "02"])
            {
                Sale[] rows = [.. Enumerable.Range(0, 20).Select(i => new Sale(year * 100 + i, i))];
                string folder = Directory.CreateDirectory(Path.Combine(_directory, format, $"year={year}", $"code={code}")).FullName;
                ScannedRows.Write(format, Path.Combine(folder, $"a.{format}"), rows);
                all.AddRange(rows.Select(r => new PartSale(r.Id, r.Price, year, code)));
            }
        }
        Query<PartSale> query = ScannedRows.Scan<PartSale>(format, Path.Combine(_directory, format));
        Assert.Equal(all, query.ToList());
        Assert.Equal(all.Where(static x => x.Year == 2024 && x.Code == "01" && x.Price > 3), query.Where(static x => x.Year == 2024 && x.Code == "01" && x.Price > 3).ToList());
        Assert.Equal(all.Sum(static x => x.Year), query.Sum(static x => x.Year));
    }

    public enum Colour
    {
        Red,
        Green,
        Blue,
    }

    public sealed record Kinds(int Id, Colour Colour, Colour? Maybe, Guid Key, DateTimeOffset At);

    [Theory]
    [MemberData(nameof(Formats))]
    public void EnumsGuidsAndTimes_AreReadAndCompared(string format)
    {
        Kinds[] rows = [.. Enumerable.Range(0, 60).Select(static i => new Kinds(i, (Colour)(i % 3), i % 4 == 0 ? null : (Colour)(i % 2), new Guid(i, 7, 9, [1, 2, 3, 4, 5, 6, 7, 8]),
            new DateTimeOffset(2024, 1, 1, 0, 0, 0, TimeSpan.Zero).AddHours(i)))];
        Query<Kinds> query = ScannedRows.Scan<Kinds>(format, Write(format, rows));
        Assert.Equal(rows, query.ToList());
        Guid key = rows[17].Key;
        DateTimeOffset at = rows[40].At;
        Assert.Equal(rows.Where(static x => x.Colour == Colour.Green), query.Where(static x => x.Colour == Colour.Green).ToList());
        Assert.Equal(rows.Where(static x => x.Maybe == null), query.Where(static x => x.Maybe == null).ToList());
        Assert.Equal(rows[17], query.Single(x => x.Key == key));
        Assert.Equal(rows[40..], query.Where(x => x.At >= at).ToList());
        Assert.Equal(rows.GroupBy(static x => x.Colour).Select(static g => (g.Key, g.Count())).Order(), query.GroupBy(static x => x.Colour).Select(static g => new { g.Key, N = g.Count() }).AsEnumerable().Select(static g => (g.Key, g.N)).Order());
    }

    public sealed record Others(TimeSpan Took, byte Small, uint Unsigned, char Letter, TimeOnly Clock);

    [Theory]
    [InlineData("parquet")]
    [InlineData("csv")]
    [InlineData("json")]
    [InlineData("ipc")]
    public void TypesTheOtherFormatsLack_AreReadToo(string format)
    {
        Others[] rows = [.. Enumerable.Range(0, 60).Select(static i => new Others(TimeSpan.FromSeconds(i), (byte)i, (uint)i, (char)('a' + i % 9), new TimeOnly(1, 2).AddMinutes(i)))];
        Query<Others> query = ScannedRows.Scan<Others>(format, Write(format, rows));
        Assert.Equal(rows, query.ToList());
        Assert.Equal(rows.Where(static x => x.Small > 9 && x.Unsigned < 30), query.Where(static x => x.Small > 9 && x.Unsigned < 30).ToList());
        TimeOnly until = new(1, 30);
        Assert.Equal(rows.Where(x => x.Clock < until), query.Where(x => x.Clock < until).ToList());
    }

    public sealed record Instant(DateTimeOffset At);

    public sealed record Moment(DateTime At);

    private static readonly DateTime[] Days = [new(2024, 1, 1), new(2024, 1, 2)];

    [Theory]
    [MemberData(nameof(Typed))]
    public void AnInstant_IsReadAsATimeInUtc_AndATimeOfNoZoneIsNoInstant(string format)
    {
        // (Spark and others write every timestamp as an instant.)
        Instant[] rows = [.. Enumerable.Range(0, 48).Select(static i => new Instant(new DateTimeOffset(2024, 1, 1, 0, 0, 0, TimeSpan.Zero).AddHours(i)))];
        Query<Moment> query = ScannedRows.Scan<Moment>(format, Write(format, rows));
        DateTime from = new(2024, 1, 2);
        Assert.Equal(rows.Select(static r => r.At.UtcDateTime), query.AsEnumerable().Select(static m => m.At));
        Assert.Equal(24, query.Count(x => x.At >= from));
        Moment[] moments = [.. rows.Select(static r => new Moment(r.At.UtcDateTime))];
        List<string> failures = [];
        Same("Day", static o => o.Select(static x => x.At.Day));
        Same("Date", static o => o.Select(static x => x.At.Date));
        Same("Hour", static o => o.Select(static x => x.At.Hour));
        Same("AddHours", static o => o.Select(static x => x.At.AddHours(5)));
        Same("AddDays", static o => o.Where(static x => x.At.AddDays(1) > new DateTime(2024, 1, 2, 3, 0, 0)).Select(static x => x.At));
        Same("AddMonths", static o => o.Select(static x => x.At.AddMonths(1)));
        Same("minus", static o => o.Select(static x => (x.At - new DateTime(2023, 12, 1)).TotalHours));
        Same("==", static o => o.Where(static x => x.At == new DateTime(2024, 1, 2)).Select(static x => x.At));
        Same("Contains", static o => o.Where(static x => Days.Contains(x.At)).Select(static x => x.At));
        Same("Max", static o => o.GroupBy(static x => x.At.Day).Select(static g => g.Max(static x => x.At)));
        Same("group", static o => o.GroupBy(static x => new { x.At.Year, x.At.Month }).Select(static g => g.Count()));
        Same("text", static o => o.Select(static x => x.At.ToString("yyyy-MM-dd")));
        Same("DateOnly", static o => o.Select(static x => DateOnly.FromDateTime(x.At)));
        Same("order", static o => o.OrderByDescending(static x => x.At).Select(static x => x.At));
        Same("join", o => o.Join(o, static x => x.At, static y => y.At, static (x, y) => y.At));
        Assert.True(failures.Count == 0, string.Join("\n", failures));

        void Same<TResult>(string name, Func<IQueryable<Moment>, IQueryable<TResult>> shape)
        {
            try
            {
                Assert.Equal(shape(moments.AsQueryable()).ToList(), shape(query).ToList());
            }
            catch (Exception e)
            {
                failures.Add($"{name}: {e.Message}");
            }
        }
        Assert.Contains("declare the member as DateTime", Assert.Throws<ArgumentException>(() => ScannedRows.Scan<Instant>(format, Write(format, new Moment(from)))).Message);
    }

    [Theory]
    [InlineData(TimeUnit.Nanosecond, null)]
    [InlineData(TimeUnit.Nanosecond, "UTC")]
    [InlineData(TimeUnit.Millisecond, null)]
    [InlineData(TimeUnit.Microsecond, "UTC")]
    public void TimesOfAnyUnit_AreGivenInMicroseconds_AndTheFilesFilteredByTheirOwn(TimeUnit unit, string? zone)
    {
        // (Nanoseconds past, before and at a microsecond, on both sides of 1970, and nulls.)
        long[] around = unit == TimeUnit.Nanosecond ? [-1_000_001, -1_000_000, -999_999, -1, 0, 1, 999, 1000, 1001, 4_999, 5_000, 5_999, 6_000, 1_704_067_200_000_000_000] : [-3, -1, 0, 1, 5, 6, 7, 1_704_067_200_000];
        long perMicrosecond = unit == TimeUnit.Nanosecond ? 1000 : 1;
        DateTime?[] times = [null, .. around.Select(v => (DateTime?)DateTime.UnixEpoch.AddTicks(unit switch
        {
            TimeUnit.Nanosecond => (long)Math.Floor((decimal)v / perMicrosecond) * 10,
            TimeUnit.Millisecond => v * 10_000,
            _ => v * 10,
        }))];
        byte[] valid = new byte[times.Length / 8 + 1];
        for (int i = 1; i < times.Length; i++) valid[i / 8] |= (byte)(1 << (i % 8));
        TimestampType type = new(unit, zone);
        long[] stored = [0, .. around];
        using TimestampArray column = new(type, new ArrowBuffer(System.Runtime.InteropServices.MemoryMarshal.AsBytes(stored.AsSpan()).ToArray()), new ArrowBuffer(valid), stored.Length, 1, 0);
        Schema schema = new([new Field("At", type, true)], null);
        string path = Path.Combine(_directory, $"{unit}{zone}.parquet");
        using (ParquetWriter writer = ParquetWriter.Create(path, schema)) writer.Write(new RecordBatch(schema, [column], stored.Length));
        Query<Maybe> query = Query.ScanParquet<Maybe>(path);
        Maybe[] rows = [.. times.Select(static t => new Maybe(t))];
        Assert.Equal(rows, query.ToList());
        foreach (DateTime at in (DateTime[])[DateTime.UnixEpoch, DateTime.UnixEpoch.AddMicroseconds(1), DateTime.UnixEpoch.AddMicroseconds(5), DateTime.UnixEpoch.AddMicroseconds(-1), DateTime.UnixEpoch.AddTicks(3), new(2024, 1, 1), DateTime.MaxValue, DateTime.MinValue])
        {
            Expression<Func<Maybe, bool>>[] tests = [x => x.At == at, x => x.At != at, x => x.At < at, x => x.At <= at, x => x.At > at, x => x.At >= at, x => at < x.At, x => !(x.At >= at), x => x.At == null || x.At > at];
            foreach (Expression<Func<Maybe, bool>> test in tests) Assert.Equal(rows.Where(test.Compile()), query.Where(test).ToList());
        }
        DateTime?[] some = [DateTime.UnixEpoch.AddMicroseconds(1), new(2024, 1, 1), null];
        Assert.Equal(rows.Where(x => some.Contains(x.At)), query.Where(x => some.Contains(x.At)).ToList());
        Assert.Equal(rows.Where(static x => x.At != null).Select(static x => x.At!.Value.AddMonths(1).Year), query.Where(static x => x.At != null).Select(static x => x.At!.Value.AddMonths(1).Year).ToList());
        // The reader itself leaves the rows out, and the row groups by their statistics.
        IBatchSource table = (IBatchSource)((QueryProvider)query.Provider).Root;
        Assert.All((BinaryOp[])[BinaryOp.GtEq, BinaryOp.Gt, BinaryOp.Eq], op => Assert.True(table.Filters(ScalarExpr.NewBinary(op, ScalarExpr.NewColumn("At"), ScalarExpr.NewLiteral(LiteralValue.NewDateTime(new(2024, 1, 1)))))));
    }

    public sealed record Maybe(DateTime? At);

    [Fact]
    public void AColumnOfOneValueRows_IsTheRows()
    {
        string path = Write("parquet", new Aged(3), new Aged(5));
        Assert.Equal(8, Query.ScanParquet<int>(path).Sum());
        Assert.Contains("'Age'", Assert.Throws<ArgumentException>(() => Query.ScanParquet<string>(path)).Message);
    }

    public sealed record Tail(string City, int Id);

    [Fact]
    public void ACsvWithoutAHeader_HasTheColumnsOfAGivenSchema_ByTheirPlaces()
    {
        string path = Path.Combine(_directory, "bare.csv");
        File.WriteAllText(path, """
            1,x,oslo
            2,y,lima
            """);
        Schema schema = new([new("id", Int64Type.Default, true), new("tag", StringType.Default, true), new("city", StringType.Default, true)], null);
        Assert.Equal([new Tail("oslo", 1), new Tail("lima", 2)], Query.ScanCsv<Tail>(path, new() { HasHeader = false, Schema = schema }).ToList());
        Assert.Contains("no header", Assert.Throws<ArgumentException>(() => Query.ScanCsv<Tail>(path, new() { HasHeader = false })).Message);
    }

    [Fact]
    public void ACsvsTexts_AreTheTextsWritten()
    {
        string path = Path.Combine(_directory, "zip.csv");
        File.WriteAllText(path, """
            Id;City
            1;007
            """);
        Assert.Equal([new Tail("007", 1)], Query.ScanCsv<Tail>(path, new() { Separator = ';' }).ToList());
    }

    /// <summary>Codes keep their leading zeros where the types are inferred, there and back; the numbers in a partition's name are numbers.</summary>
    [Fact]
    public void ACsvsCodes_KeepTheirLeadingZeros()
    {
        string path = Path.Combine(_directory, "codes.csv"), copy = Path.Combine(_directory, "copy.csv");
        File.WriteAllText(path, "store,amount\n0001,5\n0020,7\n");
        Query stores = Query.ScanCsv(path);
        Assert.Equal(["store: utf8view", "amount: int64"], stores.Schema.FieldsList.Select(static f => $"{f.Name}: {f.DataType.Name}"));
        stores.WriteCsv(copy);
        Assert.Equal(File.ReadAllText(path), File.ReadAllText(copy));
        Assert.Equal(["int64"], Query.ScanCsv(path, new() { SchemaOverrides = new Dictionary<string, IArrowType> { ["store"] = Int64Type.Default } }).Schema.FieldsList.Take(1).Select(static f => f.DataType.Name));
    }

    public sealed record 売上(int 番号, string 顧客名, decimal 金額);

    [Fact]
    public void ACsvInAnotherEncoding_IsReadByItsCodePageOrName()
    {
        string path = Path.Combine(_directory, "sjis.csv");
        // (The second bytes of ソ and 表 are backslashes.)
        File.WriteAllBytes(path, CsvEncoding.ShiftJis.Encoding.GetBytes("番号,顧客名,金額\n1,髙橋商店,1200.50\n2,ソニー表示,80\n"));
        foreach (CsvEncoding encoding in (CsvEncoding[])[932, "shift_jis", CsvEncoding.ShiftJis])
            Assert.Equal([new(2, "ソニー表示", 80m)], Query.ScanCsv<売上>(path, new() { Encoding = encoding }).Where(static x => x.顧客名.StartsWith("ソ")).ToList());
        File.WriteAllBytes(path, [.. "番号,顧客名,金額\n1,"u8, 0xFF, .. ",5\n"u8]);
        Assert.Contains("UTF-8", Assert.ThrowsAny<Exception>(() => Query.ScanCsv<売上>(path).ToList()).Message);
        Assert.Equal([new(1, "\uFFFD", 5m)], Query.ScanCsv<売上>(path, new() { Encoding = CsvEncoding.LossyUTF8 }).ToList());
    }

    public sealed record Doubt(int Id, int? Amount, string Name);

    [Theory]
    [InlineData("csv")]
    [InlineData("json")]
    public void AValueThatIsNoneOfItsMembers_FailsTheQuery_OrIsNullWhereTheOptionsSaySo(string format)
    {
        string path = Path.Combine(_directory, $"doubt.{format}");
        File.WriteAllText(path, format == "csv"
            ? """
              Id,Amount,Name
              1,10,a
              2,ten,b
              """
            : """
              {"Id":1,"Amount":10,"Name":"a"}
              {"Id":2,"Amount":"ten","Name":"b"}
              """);
        Assert.Contains("Amount", Assert.ThrowsAny<Exception>(() => ScannedRows.Scan<Doubt>(format, path).ToList()).Message);
        Query<Doubt> query = format == "csv" ? Query.ScanCsv<Doubt>(path, new() { IgnoreErrors = true }) : Query.ScanJson<Doubt>(path, new() { IgnoreErrors = true });
        Assert.Equal([new(1, 10, "a"), new(2, null, "b")], query.ToList());
        Assert.Equal([new(2, null, "b")], query.Where(static x => x.Amount == null).ToList());
        Assert.Equal(10, query.Sum(static x => x.Amount));
    }

    public sealed record Sourced(int Id, string File, long Row);

    [Theory]
    [InlineData("parquet")]
    public void ThePathAndTheNumbersOfRows_AreMembersWhereAskedFor(string format)
    {
        string path = Write(format, [.. Enumerable.Range(0, 250).Select(static i => new Sale(i, i))]);
        Query<Sourced> query = Query.ScanParquet<Sourced>(path, new() { FilePathColumn = "File", FileRowIndexColumn = "Row" });
        Assert.Equal([new(120, path, 120)], query.Where(static x => x.Row == 120).ToList());
        Assert.Equal([new(200, path, 200)], query.Where(static x => x.Row == x.Id && x.Row == 200).ToList());
    }

    [Fact]
    public void TheOrderFilesDeclare_IsSaidUnderTheMembersNames_AndTrusted()
    {
        // (It is a false one, within a row group: what comes back in the files' order was not sorted.)
        string path = Path.Combine(_directory, "sorted.parquet");
        Written[] rows = [.. Enumerable.Range(0, 400).Select(static i => new Written(i ^ 1, $"n{i}", i, i))];
        using (ParquetWriter<Written> writer = ParquetWriter<Written>.Create(path, new ParquetWriteOptions { RowGroupRows = 100, SortingColumns = [new("id")] }))
            writer.WriteRows(rows);
        Query<Named> query = Query.ScanParquet<Named>(path);
        Assert.Equal("Id", Assert.Single(((ISourceOrdering)((QueryProvider)query.Provider).Root).RowOrder).Column);
        Assert.Equal(rows.Select(static r => r.id), query.OrderBy(static x => x.Id).Select(static x => x.Id).ToList());
        Assert.Equal([398, 399], query.OrderByDescending(static x => x.Id).Take(2).Select(static x => x.Id).ToList());
    }

    [Theory]
    [MemberData(nameof(Formats))]
    public async Task AwaitedScans_GiveTheSame(string format)
    {
        Sale[] rows = [.. Enumerable.Range(0, 300).Select(static i => new Sale(i, i * 0.5))];
        string path = Write(format, rows);
        Query<Sale> query = format switch
        {
            "parquet" => await Query.ScanParquetAsync<Sale>(path),
            "csv" => await Query.ScanCsvAsync<Sale>(path),
            "json" => await Query.ScanJsonAsync<Sale>(path),
            "ipc" => await Query.ScanIpcAsync<Sale>(path),
            "orc" => await Query.ScanOrcAsync<Sale>(path),
            _ => await Query.ScanAvroAsync<Sale>(path),
        };
        Assert.Equal(rows.Where(static x => x.Price > 20), await query.Where(static x => x.Price > 20).ToListAsync());
        Assert.Equal(rows[^1], await query.OrderBy(static x => x.Id).LastAsync());
        Assert.Equal(300, await query.CountAsync());
        Assert.Equal(rows[0], await query.FirstAsync());
    }

    public sealed record Place(string City, int Zip);

    public sealed record Person(int Id, Place Home, Place[] Others);

    [Theory]
    [MemberData(nameof(Formats))]
    public void Records_InRecordsAndLists(string format)
    {
        Person[] rows = [.. Enumerable.Range(0, 80).Select(static i => new Person(i, new($"c{i % 5}", i), [.. Enumerable.Range(0, i % 3).Select(static j => new Place($"o{j}", j))]))];
        if (format == "csv")
        {
            Assert.Contains("a CSV field holds one value", Assert.Throws<NotSupportedException>(() => Query.ScanCsv<Person>(Path.Combine(_directory, "any.csv"))).Message);
            return;
        }
        Query<Person> query = ScannedRows.Scan<Person>(format, Write(format, rows));
        Assert.Equivalent(rows, query.ToList(), strict: true);
        Assert.Equal(rows.Where(static x => x.Home.City == "c3").Select(static x => x.Home.Zip), query.Where(static x => x.Home.City == "c3").Select(static x => x.Home.Zip).ToList());
        Assert.Equal(rows.Sum(static x => x.Others.Length), query.Sum(static x => x.Others.Length));
    }

    [Fact]
    public void ANullForAMemberThatHoldsNone_FailsAsItIsRead_NamingIt()
    {
        string path = Write("parquet", new Lacked(1, 5), new Lacked(2, null));
        Assert.Contains("'Weight'", Assert.Throws<InvalidOperationException>(() => Query.ScanParquet<Heavy>(path).ToList()).Message);
        Assert.Equal(1, Query.ScanParquet<Heavy>(path).Count(static x => x.Weight > 1));
    }

    public sealed record Heavy(int Id, int Weight);
}
