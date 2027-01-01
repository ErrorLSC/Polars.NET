using System.Text;
using Kaminari.Samidare.Sql;
using Kaminari.Seseragi.Files.Excel;
using Kaminari.Seseragi.Files.Parquet;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>SQL's <c>COPY ... TO</c>: what is written, by which options, and what is told of a wrong one.</summary>
public sealed class CopyTests : IDisposable
{
    public sealed record Sale(int Id, string Shop, DateOnly Day, double Amount, bool? Paid);

    private static readonly Sale[] Sales =
    [
        new(1, "oslo", new(2025, 12, 31), 1.5, true), new(2, "lima", new(2026, 1, 1), 20, false),
        new(3, "東京", new(2026, 1, 2), 3, null), new(4, "oslo", new(2026, 2, 1), 4.25, true),
    ];

    private readonly string _directory = Directory.CreateTempSubdirectory("kaminari-copy").FullName;

    private readonly SqlCatalog _catalog = new();

    public CopyTests() => _catalog.Add("sales", Query.ScanRows(Sales));

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    private string At(string name) => Path.Combine(_directory, name);

    private string Text(string name) => File.ReadAllText(At(name));

    // The statement with a path of the tests' directory for each 'name.
    private long Copy(string sql) => _catalog.Execute(sql.Replace("TO '", $"TO '{_directory}/"));

    private static List<(int, string)> Rows(Query query)
    {
        SqlCatalog read = new();
        read.Add("t", query);
        return read.Query("SELECT id, shop FROM t ORDER BY id").ToList<(int, string)>();
    }

    [Theory]
    [InlineData("a.parquet", "")]
    [InlineData("b", "(FORMAT parquet, COMPRESSION zstd, COMPRESSION_LEVEL 9, ROW_GROUP_SIZE 2)")]
    [InlineData("c.csv", "")]
    [InlineData("d.csv.gz", "")]
    [InlineData("e.tsv", "")]
    [InlineData("f.json", "")]
    [InlineData("g.jsonl.zst", "")]
    [InlineData("h.arrow", "(COMPRESSION lz4)")]
    [InlineData("i.avro", "WITH (COMPRESSION 'deflate')")]
    public void ATable_IsWrittenInEachFormat(string name, string options)
    {
        Assert.Equal(4, Copy($"COPY sales TO '{name}' {options};"));
        Query read = name[0] switch
        {
            'a' or 'b' => Query.ScanParquet(At(name)),
            'c' or 'd' => Query.ScanCsv(At(name)),
            'e' => Query.ScanCsv(At(name), new() { Separator = '\t' }),
            'f' or 'g' => Query.ScanJson(At(name)),
            'h' => Query.ScanIpc(At(name)),
            _ => Query.ScanAvro(At(name)),
        };
        Assert.Equal(Sales.Select(static s => (s.Id, s.Shop)), Rows(read));
        if (name[0] != 'b') return;
        using ParquetFile file = ParquetFile.Open(At(name));
        Assert.Equal(2, file.Metadata.RowGroups.Count);
    }

    [Fact]
    public void Excel()
    {
        Assert.Equal(4, Copy("COPY sales TO 's.xlsx' (SHEET 'Sales', HEADER false)"));
        using ExcelWorkbook book = ExcelWorkbook.Open(At("s.xlsx"));
        Assert.Equal(["Sales"], book.Sheets.Select(static s => s.Name));
        using ExcelReader reader = book.OpenSheet(new() { HasHeader = false });
        Assert.Equal(4, reader.ReadBatches().Sum(static b => { using (b) return b.Length; }));
    }

    [Fact]
    public void AQuery_AndSomeColumns()
    {
        Assert.Equal(2, Copy("COPY (SELECT shop, sum(amount) AS total FROM sales WHERE paid GROUP BY shop UNION ALL SELECT 'all', 0 ORDER BY shop) TO 'q.csv'"));
        Assert.Equal("shop,total\nall,0.0\noslo,5.75\n", Text("q.csv"));
        Assert.Equal(4, Copy("copy sales (shop, \"Id\") TO 'c.csv' (header false)"));
        Assert.Equal("oslo,1\nlima,2\n東京,3\noslo,4\n", Text("c.csv"));
    }

    [Fact]
    public void Csv_AsTheOptionsSay()
    {
        Copy("COPY (SELECT id, shop, day, paid FROM sales WHERE id < 4) TO 'o.csv' (FORMAT csv, HEADER, DELIMITER ';', NULLSTR 'NA', DATEFORMAT '%d/%m/%Y', ENCODING 'shift_jis')");
        Assert.Equal("Id;Shop;Day;Paid\n1;oslo;31/12/2025;true\n2;lima;01/01/2026;false\n3;東京;02/01/2026;NA\n", CodePages(932).GetString(File.ReadAllBytes(At("o.csv"))), ignoreCase: true);
        Copy("COPY (SELECT 'a''b,c' AS x) TO 'p.csv' (QUOTE '''', DELIM ',', ENCODING 932)");
        Assert.Equal("x\n'a''b,c'\n", Text("p.csv"));

        static Encoding CodePages(int page)
        {
            Encoding.RegisterProvider(CodePagesEncodingProvider.Instance);
            return Encoding.GetEncoding(page);
        }
    }

    [Fact]
    public void Json_AsAnArray()
    {
        Copy("COPY (SELECT id AS i FROM sales WHERE id < 3) TO 'a.json' (ARRAY true)");
        Assert.Equal("""[{"i":1},{"i":2}]""", string.Concat(Text("a.json").Where(static c => !char.IsWhiteSpace(c))));
    }

    [Fact]
    public void Partitions_AreFilesUnderADirectory()
    {
        const string copy = "COPY (SELECT *, year(day) AS y FROM sales) TO 'parts' (FORMAT parquet, PARTITION_BY (y, SHOP)";
        Assert.Equal(4, Copy(copy + ")"));
        Assert.Equal(["y=2025", "y=2026"], Directory.GetDirectories(At("parts")).Select(static d => Path.GetFileName(d)).Order());
        Assert.Equal(["Shop=lima", "Shop=oslo"], Directory.GetDirectories(At("parts/y=2026")).Select(static d => Path.GetFileName(d)).Where(static d => char.IsAscii(d[^1])).Order());
        Assert.Equal(Sales.Select(static s => (s.Id, s.Shop)), Rows(Query.ScanParquet(At("parts"))));
        // Files are there: added to only where that is said.
        Assert.ThrowsAny<IOException>(() => Copy(copy + ")"));
        Assert.Equal(4, Copy(copy + ", APPEND)"));
        Assert.Equal(8, Rows(Query.ScanParquet(At("parts"))).Count);
    }

    /// <summary>OVERWRITE leaves nothing of what was there, once the new files are; a run that fails leaves all of it.</summary>
    [Fact]
    public void Partitions_AreReplaced()
    {
        Copy("COPY (SELECT *, year(day) AS y FROM sales) TO 'parts' (FORMAT csv, PARTITION_BY y)");
        Assert.ThrowsAny<Exception>(() => Copy("COPY (SELECT CAST(shop AS INTEGER) AS a, year(day) AS y FROM sales) TO 'parts' (FORMAT csv, PARTITION_BY y, OVERWRITE)"));
        Assert.Equal(4, Rows(Query.ScanCsv(At("parts"))).Count);
        Assert.Equal(1, Copy("COPY (SELECT *, year(day) AS y FROM sales WHERE id = 1) TO 'parts' (FORMAT csv, PARTITION_BY y, OVERWRITE)"));
        Assert.Equal([(1, "oslo")], Rows(Query.ScanCsv(At("parts"))));
        Assert.Single(Directory.GetFiles(At("parts"), "*", SearchOption.AllDirectories));
        Assert.ThrowsAny<IOException>(() => Copy("COPY (SELECT *, year(day) AS y FROM sales) TO 'parts' (FORMAT csv, PARTITION_BY y, OVERWRITE false)"));
    }

    [Fact]
    public async Task Values_ArePathsAndOptionsToo()
    {
        string path = At("it's here.csv");
        int from = 3;
        char separator = '|';
        Assert.Equal(2, _catalog.Execute($"COPY (SELECT id, shop FROM sales WHERE id >= {from}) TO {path} (DELIMITER {separator.ToString()})"));
        Assert.Equal("Id|Shop\n3|東京\n4|oslo\n", File.ReadAllText(path), ignoreCase: true);
        Assert.Equal(1, _catalog.Execute("COPY (SELECT id FROM sales WHERE id = @id) TO @path", ("id", 2), ("path", path)));
        Assert.Equal(3, await _catalog.ExecuteAsync("COPY (SELECT id FROM sales WHERE id > @id) TO @path", ("id", 1), ("path", path)));
        Assert.Equal(2, await _catalog.ExecuteAsync($"COPY (SELECT id FROM sales WHERE id >= {from}) TO {path}"));
        Assert.Equal(2, _catalog.ExecuteInterpolated($"COPY (SELECT id FROM sales WHERE id >= {from}) TO {path}"));
        Assert.Equal(2, await _catalog.ExecuteInterpolatedAsync($"COPY (SELECT id FROM sales WHERE id >= {from}) TO {path}"));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => _catalog.ExecuteAsync("COPY sales TO @path", new CancellationToken(canceled: true), ("path", path)));
        Assert.Equal("Id\n3\n4\n", File.ReadAllText(path), ignoreCase: true);
    }

    /// <summary>A file is there whole or not at all, also the one that is read.</summary>
    [Fact]
    public void AFailedRun_LeavesTheFileThere()
    {
        File.WriteAllText(At("own.csv"), "a\n1\n2\n");
        _catalog.Add("own", Query.ScanCsv(At("own.csv")));
        Copy("COPY (SELECT a + 1 AS a FROM own) TO 'own.csv'");
        Assert.Equal("a\n2\n3\n", Text("own.csv"));
        Assert.ThrowsAny<Exception>(() => Copy("COPY (SELECT CAST(shop AS INTEGER) AS a FROM sales) TO 'own.csv'"));
        Assert.Equal("a\n2\n3\n", Text("own.csv"));
        Assert.Single(Directory.GetFiles(_directory));
    }

    [Fact]
    public void AQuery_NeverWrites()
    {
        Assert.Contains("Execute", Assert.Throws<SqlException>(() => _catalog.Query($"COPY sales TO {At("n.csv")}")).Message);
        Assert.Contains("Query(sql)", Assert.Throws<SqlException>(() => _catalog.Execute("SELECT * FROM sales")).Message);
        Assert.Empty(Directory.GetFileSystemEntries(_directory));
    }

    [Theory]
    [InlineData("COPY sales TO 'x'", "FORMAT parquet")]
    [InlineData("COPY sales TO x.csv", "single quotes")]
    [InlineData("COPY sales 'x.csv'", "Expected TO")]
    [InlineData("COPY sale TO 'x.csv'", "sales")]
    [InlineData("COPY sales (shops) TO 'x.csv'", "shops")]
    [InlineData("COPY sales FROM 'x.csv'", "INSERT INTO sales SELECT * FROM read_csv('sales.csv')")]
    [InlineData("COPY sales TO 'x.csv' (FORMAT orc)", "AVRO")]
    [InlineData("COPY sales TO 'x.csv' (HEADR)", "HEADER, DELIMITER")]
    [InlineData("COPY sales TO 'x.csv' (HEADER maybe)", "true or false")]
    [InlineData("COPY sales TO 'x.csv' (HEADER, header false)", "twice")]
    [InlineData("COPY sales TO 'x.csv' (DELIMITER ';;')", "one ASCII character")]
    [InlineData("COPY sales TO 'x.csv' (ENCODING 'klingon')", "klingon")]
    [InlineData("COPY sales TO 'x.csv' (COMPRESSION snappy)", "gzip, zstd")]
    [InlineData("COPY sales TO 'x.parquet' (COMPRESSION_LEVEL 3)", "COMPRESSION zstd")]
    [InlineData("COPY sales TO 'x.parquet' (COMPRESSION snappy, COMPRESSION_LEVEL 3)", "has none")]
    [InlineData("COPY sales TO 'x.parquet' (COMPRESSION zstd, COMPRESSION_LEVEL -3)", "from 1 to 22, not '-3'")]
    [InlineData("COPY sales TO 'x.parquet' (APPEND)", "PARTITION_BY")]
    [InlineData("COPY sales TO 'x.parquet' (OVERWRITE)", "PARTITION_BY")]
    [InlineData("COPY sales TO 'x' (FORMAT csv, PARTITION_BY shop, APPEND, OVERWRITE)", "does not go with APPEND")]
    [InlineData("COPY (SELECT * FROM sales WHERE id = $id) TO 'x.csv'", "parameter $id")]
    [InlineData("COPY sales TO $path", "parameter $path")]
    [InlineData("COPY sales TO 'x.parquet' (PARTITION_BY (town))", "Shop")]
    [InlineData("COPY sales TO 'x.xlsx' (PARTITION_BY shop)", "one file")]
    [InlineData("COPY sales TO 'x.csv' HEADER", "end of the text")]
    [InlineData("COPY sales TO 'x.csv'; COPY sales TO 'y.csv'", "A second statement begins here")]
    public void Mistakes_AreNamed(string sql, string named)
    {
        SqlException wrong = Assert.Throws<SqlException>(() => Copy(sql));
        Assert.Contains(named, wrong.Message);
        Assert.Empty(Directory.GetFileSystemEntries(_directory));
    }

    [Fact]
    public void AStore_IsAMethodOfTheQuery() => Assert.Contains("WriteParquetDataset", Assert.Throws<SqlException>(() => _catalog.Execute("COPY sales TO 's3://bucket/x.parquet'")).Message);
}
