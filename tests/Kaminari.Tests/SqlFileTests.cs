using System.Text;
using Kaminari.Samidare.Sql;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>Files a query's text names itself: <c>FROM 'sales.parquet'</c>, <c>FROM read_csv(...)</c>; only where the program lets it.</summary>
public sealed class SqlFileTests : IDisposable
{
    public sealed record Sale(int Id, string Shop, double Amount);

    private static readonly Sale[] Sales = [new(1, "oslo", 1.5), new(2, "lima", 20), new(3, "東京", 3), new(4, "oslo", 4.25)];

    private readonly string _directory = Directory.CreateTempSubdirectory("kaminari-sql-files").FullName;

    private readonly SqlCatalog _catalog = new() { AllowFileReads = true };

    public SqlFileTests() => _catalog.Add("sales", Query.ScanRows(Sales));

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    private string At(string name) => Path.Combine(_directory, name);

    // A path of the tests' directory for each ~/.
    private Query Read(string sql) => _catalog.Query(sql.Replace("~", _directory));

    private void Copy(string name, string options = "", string rows = "sales") => _catalog.Execute("COPY " + rows + " TO @path " + options, ("path", At(name)));

    private string Told(string sql) => Assert.Throws<SqlException>(() => Read(sql)).Message;

    [Theory]
    [InlineData("a.parquet", "read_parquet")]
    [InlineData("a.csv", "read_csv")]
    [InlineData("a.csv.gz", "read_csv_auto")]
    [InlineData("a.tsv", "READ_CSV")]
    [InlineData("a.jsonl", "read_json")]
    [InlineData("a.ndjson.zst", "read_ndjson")]
    [InlineData("a.arrow", "read_arrow")]
    [InlineData("a.avro", "read_avro")]
    public void APath_IsATable_AsAreTheFunctionsRows(string name, string function)
    {
        Copy(name);
        // Its name is that of the file without the extensions, in any case.
        Assert.Equal([(2, 20), (4, 4.25)], Read($"SELECT id, A.amount FROM '~/{name}' WHERE a.amount > 3 ORDER BY id").ToList<(int, double)>());
        Assert.Equal(Sales, Read($"SELECT * FROM {function}('~/{name}') ORDER BY id").ToList<Sale>());
        Assert.Equal(Sales, _catalog.Query("FROM " + function + "(@path) ORDER BY id", ("path", At(name))).ToList<Sale>());
    }

    [Fact]
    public void Files_AreTablesWhereverOneIs()
    {
        Copy("a.parquet");
        Copy("b.csv", rows: "(SELECT shop, id * 10 AS n FROM sales)");
        Assert.Equal(["lima"], Read("SELECT shop FROM '~/a.parquet' WHERE amount = (SELECT max(amount) FROM '~/a.parquet')").ToList<string>());
        Assert.Equal([(1, 10), (1, 40), (2, 20), (3, 30), (4, 10), (4, 40)], Read("SELECT a.id, b.n FROM '~/a.parquet' JOIN '~/b.csv' USING (shop) ORDER BY 1, 2").ToList<(int, long)>());
        Assert.Equal([2, 3], Read("WITH q AS (SELECT * FROM '~/a.parquet') SELECT s.id FROM sales s WHERE s.id IN (SELECT id FROM q WHERE shop <> 'oslo') ORDER BY 1").ToList<int>());
        Assert.Equal([1, 3], Read("SELECT x.k FROM '~/a.parquet' AS x(k) WHERE k IN (1, 3) ORDER BY k").ToList<int>());
        Assert.Equal([5.75], Read("SELECT sum(amount) FROM ((SELECT amount, shop FROM '~/a.parquet')) q WHERE shop = 'oslo'").ToList<double>());
        Assert.Equal([(4, 4.25)], Read("SELECT count(*)::INTEGER, max(oslo) FROM (PIVOT '~/a.parquet' ON shop IN ('oslo') USING sum(amount) GROUP BY id)").ToList<(int, double)>());
        // As COPY reads them, one format into another.
        Assert.Equal(4, _catalog.Execute($"COPY (FROM read_parquet({At("a.parquet")})) TO {At("c.csv")}"));
        Assert.Equal(Sales, Query.ScanCsv(At("c.csv")).ToList<Sale>());
        // A view reads the files itself, whatever the catalog that reads it lets a text do.
        SqlCatalog other = new();
        other.Add("v", Read("SELECT * FROM '~/a.parquet' WHERE id > 2"));
        Assert.Equal([3, 4], other.Query("SELECT id FROM v ORDER BY id").ToList<int>());
    }

    [Fact]
    public void Files_ReadAlike_AreOneTable()
    {
        Copy("a.parquet");
        string Plan(string sql) => Read(sql).As<long>().Plan;
        string twice = Plan("SELECT count(*) FROM '~/a.parquet' x JOIN '~/a.parquet' y USING (id)");
        Assert.Contains("[0]", twice);
        Assert.DoesNotContain("[1]", twice);
        Assert.Contains("[1]", Plan("SELECT count(*) FROM '~/a.parquet' x JOIN read_parquet('~/a.parquet', filename := true) y USING (id)"));
    }

    [Fact]
    public void SeveralFiles_AreOneTable()
    {
        Directory.CreateDirectory(At("d"));
        Copy("d/a.parquet", rows: "(SELECT id, shop FROM sales WHERE id < 3)");
        Copy("d/b.parquet", rows: "(SELECT id, amount FROM sales WHERE id > 2)");
        Copy("part", "(FORMAT parquet, PARTITION_BY (shop))");
        string[] paths = [At("d/b.parquet"), At("d/a.parquet")];
        Assert.Equal([1, 2, 3, 4], Read("SELECT id FROM '~/d/*.parquet' ORDER BY id").ToList<int>());
        Assert.Equal([1, 2, 3, 4], Read("SELECT id FROM read_parquet('~/d') ORDER BY id").ToList<int>());
        Assert.Equal([1, 2, 3, 4], _catalog.Query("SELECT id FROM read_parquet(@paths) ORDER BY id", ("paths", paths)).ToList<int>());
        Assert.Equal([1, 2, 3, 4], Read("SELECT id FROM read_parquet(['~/d/a.parquet', '~/d/b.parquet']) ORDER BY id").ToList<int>());
        Assert.Equal([(1, "oslo", null), (3, null, 3)], Read("SELECT id, shop, amount FROM read_parquet('~/d/*.parquet', union_by_name = true) WHERE id IN (1, 3) ORDER BY id").ToList<(int, string?, double?)>());
        Assert.Equal([(2, "lima")], Read("SELECT id, shop FROM read_parquet('~/part') WHERE shop = 'lima'").ToList<(int, string)>());
        Assert.Equal([(2, "lima")], Read("SELECT id, shop FROM read_parquet('~/part/*/*.parquet', hive_partitioning := true) WHERE shop = 'lima'").ToList<(int, string)>());
        Assert.Equal([(4, "b.parquet", 1L)], Read("SELECT id, regexp_extract(filename, '[^/]*$') AS f, n FROM read_parquet('~/d/*.parquet', filename := true, file_row_number := 'n') WHERE id = 4").ToList<(int, string, long)>());
    }

    [Fact]
    public void TheOptionsOfCsv()
    {
        File.WriteAllText(At("a.csv"), "made by hand\n# more\ncode;price;note\n0001;1.234,5;'x;y'\n0002;NA;-\n0003\n", Encoding.UTF8);
        List<(string, decimal?, string?)> read = Read("SELECT * FROM read_csv('~/a.csv', skip := 1, comment = '#', delim := ';', quote := '''', nullstr := ['NA', '-'], decimal_separator := ',', thousands := '.', types := {'price': 'DECIMAL(10, 2)'}, null_padding := true)")
            .ToList<(string, decimal?, string?)>();
        Assert.Equal([("0001", 1234.5m, "x;y"), ("0002", null, null), ("0003", null, null)], read);
        File.WriteAllText(At("b.csv"), "1,2024-01-01\n2,x\n");
        Assert.Equal([("1", "2024-01-01"), ("2", "x")], Read("SELECT * FROM read_csv('~/b.csv', header := false, all_varchar := true)").ToList<(string, string)>());
        Assert.Equal([(1L, (DateOnly?)new DateOnly(2024, 1, 1)), (2L, null)], Read("SELECT a, d FROM read_csv('~/b.csv', header := false, sample_size := 1, ignore_errors := true) t(a, d)").ToList<(long, DateOnly?)>());
        Encoding.RegisterProvider(CodePagesEncodingProvider.Instance);
        File.WriteAllText(At("c.csv"), "店\n東京\n", Encoding.GetEncoding(932));
        Assert.Equal(["東京"], Read("SELECT 店 FROM read_csv('~/c.csv', encoding := 932)").ToList<string>());
        Assert.Equal(["東京"], _catalog.Query($"SELECT * FROM read_csv({At("c.csv")}, encoding := {"shift_jis"})").ToList<string>());
    }

    [Fact]
    public void TheOptionsOfJson()
    {
        File.WriteAllText(At("a.json"), "[{\"id\": 1}, {\"id\": 2}]");
        File.WriteAllText(At("b.json"), "{\n  \"id\": 7\n}\n");
        File.WriteAllText(At("c.json"), "{\"id\": 1}\nnothing\n");
        // Without a format said, objects on lines or one document, whichever it is.
        Assert.Equal([1, 2], Read("SELECT id FROM '~/a.json' ORDER BY id").ToList<long>());
        Assert.Equal([7], Read("SELECT id FROM read_json('~/b.json')").ToList<long>());
        Assert.Contains("c.json", Assert.Throws<Kaminari.Seseragi.Files.Json.JsonFormatException>(() => Read("FROM '~/c.json'")).Message);
        Assert.ThrowsAny<Exception>(() => Read("FROM read_json('~/a.json', format := 'newline_delimited')"));
        Assert.Equal([1.0, 2.0], Read("SELECT id FROM read_json('~/a.json', format := 'array', types := {id: DOUBLE}) ORDER BY id").ToList<double>());
    }

    [Fact]
    public void AWorkbook_IsATable()
    {
        Copy("a.xlsx", "(SHEET 'Sales')");
        Assert.Equal([(2, 20), (4, 4.25)], Read("SELECT id, A.amount FROM '~/a.xlsx' WHERE a.amount > 3 ORDER BY id").ToList<(int, double)>());
        Assert.Equal(Sales, Read("FROM read_xlsx('~/a.xlsx', sheet := 'sales') ORDER BY id").ToList<Sale>());
        Assert.Equal(Sales, _catalog.Query("FROM read_excel(@path) ORDER BY id", ("path", At("a.xlsx"))).ToList<Sale>());
        Assert.Equal([(4L, "20")], Read("SELECT count(*), max(amount) FILTER (id = '2') FROM read_xlsx('~/a.xlsx', all_varchar := true)").ToList<(long, string)>());
        Assert.Equal([1.5m], Read("SELECT amount FROM read_xlsx('~/a.xlsx', types := {Amount: 'DECIMAL(9, 2)'}, sample_size := -1) WHERE id = 1").ToList<decimal>());
        Assert.Equal([("Id", 5L)], Read("SELECT first(column_1 ORDER BY column_1 DESC), count(*) FROM read_xlsx('~/a.xlsx', header := false)").ToList<(string, long)>());
        Assert.Equal([("east", 10.5), ("west", 20.25)], _catalog.Query("SELECT region, amount FROM read_xlsx(@path, table := 'sales') ORDER BY region", ("path", ExcelScanTests.Fixture("workbook_xlsxwriter.xlsx"))).ToList<(string, double)>());
        Assert.Contains(".xlsx alone", Assert.Throws<SqlException>(() => Copy("a.xls")).Message);
        Assert.Contains("'//' divides integers", Told("SELECT amount // 2 FROM '~/a.xlsx'"));
        Assert.Contains("trunc(x / y)", Told("SELECT 7 // 2.5"));
    }

    [Fact]
    public async Task Queries_WaitForTheirFiles()
    {
        Copy("a.parquet");
        string path = At("a.parquet");
        Assert.Equal([2], await (await _catalog.QueryAsync("SELECT id FROM read_parquet(@p) WHERE shop = 'lima'", ("p", path))).ToListAsync<int>());
        Assert.Equal([2], await (await _catalog.QueryAsync($"SELECT id FROM read_parquet({path}) WHERE shop = {"lima"}")).ToListAsync<int>());
        Assert.Equal([2], await (await _catalog.QueryInterpolatedAsync($"SELECT id FROM read_parquet({path}) WHERE shop = {"lima"}")).ToListAsync<int>());
        Assert.Equal(4, await _catalog.ExecuteAsync($"COPY (FROM read_parquet({path})) TO {At("b.csv")}"));
        await Assert.ThrowsAsync<OperationCanceledException>(() => _catalog.QueryAsync("SELECT 1", new CancellationToken(canceled: true)));
    }

    /// <summary>Unless the program lets it, no text reads a file, nor is told whether there is one.</summary>
    [Fact]
    public void AText_ReadsNoFile_UnlessTheProgramLetsIt()
    {
        SqlCatalog closed = new();
        closed.Add("sales", Query.ScanRows(Sales));
        foreach (string from in (string[])["'there-is-none.parquet'", "read_csv('/etc/passwd', delim := ':')", "sales WHERE id IN (SELECT id FROM 'x.csv')", "sales UNION ALL (WITH q AS (FROM 'x.csv') FROM q)"])
        {
            Assert.Contains("AllowFileReads = true", Assert.Throws<SqlException>(() => closed.Query("SELECT * FROM " + from)).Message);
            Assert.Contains("AllowFileReads = true", Assert.Throws<SqlException>(() => closed.Execute("COPY (SELECT * FROM " + from + ") TO @out", ("out", At("out.csv")))).Message);
        }
        Assert.False(File.Exists(At("out.csv")));
        Assert.Throws<FileNotFoundException>(() => Read("FROM '~/there-is-none.parquet'"));
    }

    [Theory]
    [InlineData("FROM '~/a'", "The path does not say the format")]
    [InlineData("FROM ''", "The path is empty")]
    [InlineData("FROM read_csv([])", "read_csv names no file")]
    [InlineData("FROM read_xlsx(['~/a.xlsx', '~/b.xlsx'])", "one workbook at a time")]
    [InlineData("FROM '~/*.xlsx'", "is a pattern, and a query reads one workbook")]
    [InlineData("FROM read_xlsx('~/a.xlsx', sheet := 'Sales')", "no sheet named 'Sales' (sheets: Sheet1)")]
    [InlineData("FROM read_xlsx('~/a.xlsx', table := 'Sales')", "no table named 'Sales' (it has none)")]
    [InlineData("FROM read_xlsx('~/a.xlsx', table := 'Sales', header := false)", "header does not go with table")]
    [InlineData("FROM read_xlsx('~/a.xlsx', types := {'idd': 'BIGINT'})", "does not have: idd (its columns: Id, Shop, Amount)")]
    [InlineData("FROM read_xlsx('~/a.xlsx', range := 'A1:B2')", "range is no option of reading Excel")]
    [InlineData("FROM 's3://bucket/a.parquet'", "Those of a store are added")]
    [InlineData("FROM read_csv('~/a.csv', hearder := true)", "hearder is no option of reading CSV")]
    [InlineData("FROM read_parquet('~/a.parquet', delim := ';')", "delim is no option of reading Parquet")]
    [InlineData("FROM read_csv('~/a.csv', sep := ';', delim := ';')", "delim is given twice")]
    [InlineData("FROM read_csv('~/a.csv', '~/b.csv')", "Several paths are one list")]
    [InlineData("FROM read_csv('~/a.csv', header := 'maybe')", "header is true or false, not 'maybe'")]
    [InlineData("FROM read_csv('~/a.csv', types := {'Id': 'NUMBERS'})", "There is no type 'NUMBERS'")]
    [InlineData("FROM read_csv('~/a.csv', types := {'idd': 'BIGINT'})", "The files have no column idd")]
    [InlineData("FROM read_csv('~/a.csv', types := ['BIGINT'])", "types gives columns their types by name")]
    [InlineData("FROM read_xml('~/a.xml')", "There is no function read_xml() that gives rows")]
    [InlineData("FROM \"~/a.csv\"", "write a file's path in single quotes")]
    [InlineData("SELECT a.nope FROM '~/a.csv'", "nope")]
    public void WhatIsWrong_IsToldAtItsPlace(string sql, string message)
    {
        Copy("a.csv");
        Copy("a.xlsx");
        Assert.Contains(message, Told(sql));
    }

    [Fact]
    public void AValue_IsNoTable()
    {
        Assert.Contains("read_parquet(@p)", Assert.Throws<SqlException>(() => _catalog.Query("SELECT * FROM @p", ("p", At("a.parquet")))).Message);
        Assert.Contains("one value", Assert.Throws<SqlException>(() => _catalog.Query("SELECT * FROM read_csv(@p)", ("p", null))).Message);
    }
}
