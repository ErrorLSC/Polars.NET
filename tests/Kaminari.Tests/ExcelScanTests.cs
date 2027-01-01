using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Linq;
using Kaminari.Sql;
using Kaminari.Seseragi.Files.Excel;

namespace Kaminari.Tests;

/// <summary>Queries over a sheet of a workbook: what the shapes over files (<see cref="ExcelScanShapes"/>) cannot tell.</summary>
public sealed class ExcelScanTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("kaminari-excel").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    private string At(string name) => Path.Combine(_directory, name);

    internal static string Fixture(string name) => Path.Combine(AppContext.BaseDirectory, "TestData", "excel", name);

    private string Written<T>(params T[] rows)
    {
        string path = At($"{Guid.NewGuid():N}.xlsx");
        rows.AsQuery().WriteExcel(path);
        return path;
    }

    public enum Size { Small, Large }

    public sealed record Everything(int Id, long? Many, byte Few, double Real, float Single, decimal Price, string? Name, bool Is, DateOnly Day, DateTime At, TimeOnly Clock, TimeSpan Length, DateTimeOffset Instant, Guid Key, Size Size, Size? Other);

    [Fact]
    public async Task WhatAQueryWrote_IsReadAgain()
    {
        Everything[] rows =
        [
            new(1, 5_000_000_000, 255, 0.1, 1.5f, 12.34m, "a", true, new(2024, 2, 29), new(2024, 2, 29, 13, 14, 15), new(23, 59, 58), TimeSpan.FromHours(30), new(2024, 1, 1, 12, 0, 0, TimeSpan.Zero), Guid.NewGuid(), Size.Large, null),
            new(2, null, 0, -1e300, -0.25f, -1m, null, false, new(1999, 12, 31), new(2000, 1, 1), default, TimeSpan.FromMinutes(-90), new(2030, 6, 1, 0, 0, 0, TimeSpan.Zero), Guid.Empty, Size.Small, Size.Large),
        ];
        string path = Written(rows);
        Assert.Equal(rows, Query.ScanExcel<Everything>(path).ToList());
        Assert.Equal(rows, await (await Query.ScanExcelAsync<Everything>(path)).ToListAsync());
        Guid key = rows[0].Key;
        Assert.Equal([1], Query.ScanExcel<Everything>(path).Where(r => r.Key == key && r.Size == Size.Large).Select(static r => r.Id).ToList());
        Query untyped = await Query.ScanExcelAsync(path, sortedBy: "Id");
        SqlCatalog catalog = new();
        catalog.Add("t", untyped);
        Assert.Equal([(2L, -1.0)], catalog.Query("SELECT id, price FROM t WHERE few = 0").ToList<(long, double)>());
    }

    public sealed record Sparse(string? A, int? B, int? C);

    /// <summary>A row is one where any column has a value, whichever a query needs.</summary>
    [Fact]
    public void Rows_AreTheSame_WhicheverColumnsAreRead()
    {
        Sparse[] rows = [new("x", null, 1), new(null, null, 2), new("y", 3, null), new(null, 4, null)];
        Query<Sparse> query = Query.ScanExcel<Sparse>(Written(rows));
        Assert.Equal(rows, query.ToList());
        Assert.Equal(["x", null, "y", null], query.Select(static r => r.A).ToList());
        Assert.Equal([null, null, 3, 4], query.Select(static r => r.B).ToList());
        Assert.Equal(4, query.Count());
        Assert.Equal(2, query.Count(static r => r.C == null));
        SqlCatalog catalog = new();
        catalog.Add("t", Query.ScanExcel(Written(rows)));
        Assert.Equal([(4L, 2L, 2L)], catalog.Query("SELECT count(*), count(a), count(*) - count(b) FROM t").ToList<(long, long, long)>());
    }

    public sealed record Coded(string Code, long Postal);

    [Theory]
    [InlineData("xlsx")]
    [InlineData("xls")]
    [InlineData("ods")]
    [InlineData("fods")]
    public void EveryFormat_AndTheMembersTypes(string format)
    {
        string path = Fixture($"leading_zeros.{format}");
        // Shown as 0001, a code is a text; as a number where the member is one.
        Assert.Equal([new("0001", 600001), new("1234", 1000001), new("12345", 9999999)], Query.ScanExcel<Coded>(path).ToList());
        SqlCatalog catalog = new();
        catalog.Add("codes", Query.ScanExcel(path));
        Assert.Equal(["0001"], catalog.Query("SELECT code FROM codes WHERE amount = 1.5").ToList<string>());
    }

    public sealed record Region(string region, int Units);

    [Fact]
    public void ASheet_OrATable_IsNamedByTheOptions()
    {
        string path = Fixture("workbook_xlsxwriter.xlsx");
        Assert.Equal([new("east", 1), new("west", 2)], Query.ScanExcel<Region>(path, new() { TableName = "Sales" }).ToList());
        Assert.Equal([1], Query.ScanExcel<int>(path, new() { SheetName = "hidden" }).ToList());
        Assert.Equal(4, Query.ScanExcel(path).ToList<(long, string, string)>().Count);
        Assert.Contains("SkipRows passes over a title above it. A table of the workbook is read by its name, TableName: it has Sales.", Assert.Throws<ArgumentException>(() => Query.ScanExcel<Region>(path, new() { SheetName = "Tables" })).Message); // a title is above the table
        Assert.Contains("sheets: Data, Hidden, Tables", Assert.Throws<ArgumentException>(() => Query.ScanExcel(path, new() { SheetName = "Dat" })).Message);
        Assert.Contains("tables: Sales", Assert.Throws<ArgumentException>(() => Query.ScanExcel(path, new() { TableName = "Sale" })).Message);
    }

    /// <summary>A title above the header, and values that are none of their column's type.</summary>
    [Fact]
    public void RowsAboveTheHeader_AndValuesThatDoNotFit()
    {
        string path = Fixture("workbook_xlsxwriter.xlsx");
        Assert.Equal([new("east", 1), new("west", 2)], Query.ScanExcel<Region>(path, new() { SheetName = "Tables", SkipRows = 2 }).Take(2).ToList());
        Assert.Throws<ArgumentException>(() => Query.ScanExcel(path, new() { TableName = "Sales", SkipRows = 2 }));
        Region[] rows = [new("1", 1), new("n/a", 2), new(" 3 ", 3), new("2.5", 4)];
        string doubtful = Written(rows);
        Query<Numbered> query = Query.ScanExcel<Numbered>(doubtful, new() { IgnoreErrors = true });
        Assert.Equal([new(1, 1), new(null, 2), new(3, 3), new(null, 4)], query.ToList());
        Assert.Equal(4, query.Count());
        Assert.Equal([2, 4], query.Where(static r => r.Region == null).Select(static r => r.Units).ToList());
        SqlCatalog catalog = new() { AllowFileReads = true };
        Assert.Equal([(6.5, 4L)], catalog.Query("SELECT sum(region), count(*) FROM read_xlsx(@p, types := {region: DOUBLE}, ignore_errors := true)", ("p", doubtful)).ToList<(double, long)>());
        Assert.Equal([(1L, "west")], catalog.Query("SELECT count(*), min(region) FROM read_xlsx(@p, sheet := 'Tables', skip := 2) WHERE units = 2", ("p", path)).ToList<(long, string)>());
        Assert.Contains("ignore_errors", Assert.Throws<ExcelValueException>(() => catalog.Query("SELECT * FROM read_xlsx(@p, sample_size := 1, types := {Units: BIGINT})", ("p", Mixed()))
            .ToList<(long, long)>()).Message);
        // Inferred from the first row, a text that says a number is one.
        Assert.Equal([(1L, 1L), (null, 2L), (3L, 3L)], catalog.Query("SELECT * FROM read_xlsx(@p, sample_size := 1, ignore_errors := true)", ("p", Mixed())).ToList<(long?, long)>());

        string Mixed()
        {
            string mixed = At("mixed.xlsx");
            if (!File.Exists(mixed)) Workbook(mixed, "<row><c><v>1</v></c><c><v>1</v></c></row><row><c t=\"inlineStr\"><is><t>n/a</t></is></c><c><v>2</v></c></row><row><c t=\"inlineStr\"><is><t>3</t></is></c><c><v>3</v></c></row>");
            return mixed;
        }
    }

    // A workbook whose columns are of several types, which the writer makes none of.
    private static void Workbook(string path, string rows)
    {
        ((Region[])[new("x", 1)]).AsQuery().WriteExcel(path);
        using System.IO.Compression.ZipArchive zip = System.IO.Compression.ZipFile.Open(path, System.IO.Compression.ZipArchiveMode.Update);
        System.IO.Compression.ZipArchiveEntry sheet = zip.Entries.Single(static e => e.FullName.EndsWith("sheet1.xml", StringComparison.Ordinal));
        string name = sheet.FullName;
        sheet.Delete();
        using StreamWriter text = new(zip.CreateEntry(name).Open());
        text.Write($"""<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData><row><c t="inlineStr"><is><t>region</t></is></c><c t="inlineStr"><is><t>Units</t></is></c></row>{rows}</sheetData></worksheet>""");
    }

    public sealed record Numbered(int? Region, int Units);

    public sealed record Doubt(int Id, Size Size);

    public sealed record Listed(int Id, int[] Numbers);

    [Fact]
    public void WhatIsWrong_IsTold()
    {
        string path = Written((Region[])[new("Small", 1), new("large", 2), new("huge", 3)]);
        Assert.Contains("no column for 'Id'", Assert.Throws<ArgumentException>(() => Query.ScanExcel<Doubt>(path)).Message);
        Assert.Contains("a cell of a sheet holds one value", Assert.Throws<NotSupportedException>(() => Query.ScanExcel<Listed>(path)).Message);
        Assert.Contains("SchemaOverrides", Assert.Throws<ArgumentException>(() => Query.ScanExcel<Region>(path, new() { SchemaOverrides = new Dictionary<string, IArrowType> { ["Units"] = Int32Type.Default } })).Message);
        Query<Sized> sized = Query.ScanExcel<Sized>(path);
        Assert.Equal([Size.Small, Size.Large], sized.Take(2).Select(static s => s.Region).ToList());
        Assert.Contains("Cell A4", Assert.ThrowsAny<Exception>(() => sized.ToList()).ToString());
        Assert.Equal(3, sized.Count()); // (counted without a look at the cells)
        Assert.Throws<FileNotFoundException>(() => Query.ScanExcel(At("none.xlsx")));
        Assert.Contains("is a directory", Assert.Throws<ArgumentException>(() => Query.ScanExcel(_directory)).Message);
        Assert.Contains("copy it here", Assert.Throws<ArgumentException>(() => Query.ScanExcel("s3://bucket/a.xlsx")).Message);
    }

    public sealed record Sized(Size Region);

    [Fact]
    public void ASheetChanged_AfterTheQueryWasMade_IsReadAsItIs()
    {
        string path = Written(new Region("a", 1));
        Query query = Query.ScanExcel(path);
        ((Coded[])[new("b", 2), new("c", 3)]).AsQuery().Select(static c => new { region = c.Code, Units = c.Code }).WriteExcel(path);
        Assert.Contains("'Units'", Assert.Throws<ArgumentException>(() => query.ToList<Region>()).Message); // (a text now)
        Assert.Equal([("b", "b"), ("c", "c")], query.ToList<(string, string)>());
    }

    /// <summary>Rows of several batches, read again by each run and by both sides of a join; a limit ends the read.</summary>
    [Fact]
    public void ALongSheet()
    {
        Coded[] rows = [.. Enumerable.Range(0, 3000).Select(static i => new Coded($"c{i % 10}", i))];
        Query<Coded> query = Query.ScanExcel<Coded>(Written(rows), new() { BatchSize = 256 });
        Assert.Equal(rows.Skip(990).Take(20), query.Skip(990).Take(20).ToList());
        Assert.Equal(rows[^3..], query.OrderByDescending(static r => r.Postal).Take(3).ToList().OrderBy(static r => r.Postal));
        Assert.Equal(10, query.Join(query.Where(static r => r.Postal < 10), static r => r.Postal, static r => r.Postal, static (a, _) => a).Count());
        Assert.Equal(rows.GroupBy(static r => r.Code).Select(static g => (g.Key, g.Sum(static r => r.Postal))).Order(), query.GroupBy(static r => r.Code).Select(static g => new { g.Key, Sum = g.Sum(static r => r.Postal) }).AsEnumerable().Select(static g => (g.Key, g.Sum)).Order());
    }
}
