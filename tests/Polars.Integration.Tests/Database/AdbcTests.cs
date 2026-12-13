using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.C;
using System.Numerics;
using System.Runtime.InteropServices;
using DuckDB.NET.Data;
using Polars.CSharp;


namespace Polars.Integration.Tests;

public class AdbcLocalTests
{
    private readonly AdbcDriver _driver;
    private readonly AdbcDatabase _database;
    private readonly AdbcConnection _connection;

    /// <summary>
    /// Load DuckDB C++ Driver
    /// </summary>
    /// <exception cref="FileNotFoundException"></exception>
    public AdbcLocalTests()
    {
        // DuckDB.NET's library: beside the tests, or under runtimes/<rid>/native.
        string soPath = Path.Combine(AppContext.BaseDirectory, "libduckdb.so");
        if (!File.Exists(soPath)) soPath = Path.Combine(AppContext.BaseDirectory, "runtimes", RuntimeInformation.ProcessArchitecture is Architecture.Arm64 ? "linux-arm64" : "linux-x64", "native", "libduckdb.so");
        if (!File.Exists(soPath))
        {
            throw new FileNotFoundException($"Cannot find driver file: {soPath} Please download DuckDB driver");
        }

        _driver = CAdbcDriverImporter.Load(soPath, entryPoint: "duckdb_adbc_init");

        _database = _driver.Open(new Dictionary<string, string>
        {
            { "path", ":memory:" }
        });

        _connection = _database.Connect(new Dictionary<string, string>());
    }
    /// <summary>
    /// Load SQLite C++ Driver
    /// </summary>
    // public AdbcLocalTests()
    // {
    //     string soPath = Path.GetFullPath("libadbc_driver_sqlite.so"); 

    //     if (!File.Exists(soPath))
    //     {
    //         throw new FileNotFoundException($"annot find driver file: {soPath}。Please download SQLite driver");
    //     }

    //     _driver = CAdbcDriverImporter.Load(soPath, entryPoint: "AdbcDriverInit");

    //     _database = _driver.Open(new Dictionary<string, string> 
    //     { 
    //         { "uri", ":memory:" } 
    //     });

    //     _connection = _database.Connect(new Dictionary<string, string>());
    // }
    [Fact]
    [Trait("ADBC", "DuckDBRead")]
    public void Test_DuckDb_Adbc_To_Polars_E2E()
    {
        using var statementInsert = _connection.CreateStatement();
        statementInsert.SqlQuery = @"
            CREATE TABLE developers (
                id INTEGER, 
                name VARCHAR, 
                language VARCHAR
            );
            INSERT INTO developers VALUES 
            (1, 'Alice', 'C#'),
            (2, 'Bob', 'Rust'),
            (3, 'Charlie', 'F#'),
            (4, null, null);";
        statementInsert.ExecuteUpdate();

        string query = "SELECT * FROM developers ORDER BY id;";

        var df = DataFrame.ReadAdbc(_connection, query);

        // shape: (4, 3)
        // ┌─────┬─────────┬──────────┐
        // │ id  ┆ name    ┆ language │
        // │ --- ┆ ---     ┆ ---      │
        // │ i32 ┆ str     ┆ str      │
        // ╞═════╪═════════╪══════════╡
        // │ 1   ┆ Alice   ┆ C#       │
        // │ 2   ┆ Bob     ┆ Rust     │
        // │ 3   ┆ Charlie ┆ F#       │
        // │ 4   ┆ null    ┆ null     │
        // └─────┴─────────┴──────────┘

        Assert.NotNull(df);
        Assert.Equal(4, df.Height);
        Assert.Equal(3, df.Width);

        var columns = df.ColumnNames;
        Assert.Contains("id", columns);
        Assert.Contains("name", columns);
        Assert.Contains("language", columns);

        Assert.Equal("Alice", df["name"][0]);
    }
    [Fact]
    [Trait("ADBC", "DuckDBE2E")]
    public void Test_Polars_To_Adbc_DuckDb_E2E()
    {
        var records = new[]
        {
            new { id = 101, name = "Data", language = "C" },
            new { id = 102, name = "Frame", language = "C++" },
            new { id = 103, name = "Engine", language = "Rust" }
        };
        var df = DataFrame.FromEnumerable(records);

        var updateResult = df.WriteToAdbc(_connection, "polars_e2e_test");
        Console.WriteLine($"[Write] -> Success! Rows: {updateResult.AffectedRows}");

        DataFrame verifyDf = DataFrame.ReadAdbc(_connection, "SELECT * FROM polars_e2e_test ORDER BY id"); ;

        // Console.WriteLine("====== Read back from DuckDB ======");
        // shape: (3, 3)
        // ┌─────┬────────┬──────────┐
        // │ id  ┆ name   ┆ language │
        // │ --- ┆ ---    ┆ ---      │
        // │ i32 ┆ str    ┆ str      │
        // ╞═════╪════════╪══════════╡
        // │ 101 ┆ Data   ┆ C        │
        // │ 102 ┆ Frame  ┆ C++      │
        // │ 103 ┆ Engine ┆ Rust     │
        // └─────┴────────┴──────────┘     

        Assert.NotNull(verifyDf);
        Assert.Equal(3, verifyDf.Height);
        Assert.Equal(3, verifyDf.Width);
    }
    [Fact]
    [Trait("ADBC", "Decimals")]
    public void Decimals_HaveTheSameType_ByBothPaths()
    {
        const string query = "SELECT 1.25::DECIMAL(18,2) AS a, 99999999999999999999999999.99::DECIMAL(38,2) AS wide, sum(x) AS total FROM (VALUES (1.5::DECIMAL(5,1))) t(x)";
        using var adbc = DataFrame.ReadAdbc(_connection, query);
        using var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = query;
        using var reader = command.ExecuteReader();
        using var ado = DataFrame.ReadDatabase(reader);
        Assert.Equal("decimal[18,2]", ado.Schema["a"].ToString());
        Assert.Equal("decimal[38,2]", ado.Schema["wide"].ToString());
        Assert.True(ado.Equals(adbc));
    }

    public sealed record Wide(int Id, Int128? Signed, UInt128 Unsigned, List<Int128> Many, Inner Nested);

    public sealed record Inner(UInt128 Value);

    [Fact]
    [Trait("ADBC", "WideIntegers")]
    public void HugeInts_AreRead_ByBothPaths()
    {
        const string query = "SELECT sum(i) AS total, [1::HUGEINT, -2::HUGEINT] AS many FROM (VALUES (1), (2)) t(i)";

        // DuckDB's ADBC driver declares a HUGEINT a decimal(38, 0).
        using var adbc = DataFrame.ReadAdbc(_connection, query);
        Assert.Equal("decimal[38,0]", adbc.Schema["total"].ToString());
        Assert.Equal(3m, adbc["total"].GetValue<decimal>(0));

        using var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = query;
        using var reader = command.ExecuteReader();
        using var ado = DataFrame.ReadDatabase(reader);
        Assert.Equal("i128", ado.Schema["total"].ToString());
        Assert.Equal("list[i128]", ado.Schema["many"].ToString());
        Assert.Equal((Int128)3, ado["total"].GetValue<Int128>(0));
    }

    [Fact]
    [Trait("ADBC", "WideIntegers")]
    public void WideIntegers_AreIngested_AsDecimals()
    {
        Int128 widest = Int128.Parse("99999999999999999999999999999999999999"); // 38 digits
        using var df = DataFrame.From<Wide>([new(1, widest, 5, [1, -2], new(7)), new(2, null, (UInt128)widest, [], new(8))]);
        df.WriteToAdbc(_connection, "wide_integers");

        using var types = DataFrame.ReadAdbc(_connection, "SELECT data_type FROM information_schema.columns WHERE table_name = 'wide_integers' ORDER BY ordinal_position");
        Assert.Equal("INTEGER|DECIMAL(38,0)|DECIMAL(38,0)|DECIMAL(38,0)[]|STRUCT(\"Value\" DECIMAL(38,0))", string.Join('|', Enumerable.Range(0, (int)types.Height).Select(i => types["data_type"][i])));
        using var read = DataFrame.ReadAdbc(_connection, "SELECT Signed::VARCHAR AS s, Unsigned::VARCHAR AS u, Many::VARCHAR AS m, Nested.Value::VARCHAR AS n FROM wide_integers ORDER BY Id");
        Assert.Equal(widest.ToString(), read["s"][0]);
        Assert.Null(read["s"][1]);
        Assert.Equal(widest.ToString(), read["u"][1]);
        Assert.Equal("[1, -2]", read["m"][0]);
        Assert.Equal("7", read["n"][0]);
        Assert.Equal("i128", df.Schema["Signed"].ToString()); // the frame written keeps its types
    }

    [Fact]
    [Trait("ADBC", "WideIntegers")]
    public void WideIntegers_AreAppended_ToHugeInts()
    {
        using (var create = _connection.CreateStatement())
        {
            create.SqlQuery = "CREATE TABLE huge (v HUGEINT)";
            create.ExecuteUpdate();
        }
        using var df = DataFrame.From<One>([new(Int128.Parse("-12345678901234567890123456789"))]);
        df.WriteToAdbc(_connection, "huge", AdbcIngestMode.Append);
        using var read = DataFrame.ReadAdbc(_connection, "SELECT v::VARCHAR AS v FROM huge");
        Assert.Equal("-12345678901234567890123456789", read["v"][0]);
    }

    public sealed record One(Int128 V);

    [Fact]
    [Trait("ADBC", "WideIntegers")]
    public void WideIntegers_Of39Digits_AreRefused_NotCut()
    {
        using var df = DataFrame.From<One>([new(Int128.MaxValue)]);
        var refusal = Assert.ThrowsAny<Exception>(() => df.WriteToAdbc(_connection, "too_wide"));
        Assert.Contains("'V'", refusal.Message);

        // The ADO.NET path holds them all: DuckDB.NET takes and gives a HUGEINT as a BigInteger.
        using var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "CREATE TABLE huge (v HUGEINT)";
        command.ExecuteNonQuery();
        using (var rows = df.AsDataReader(typeOverrides: new() { ["V"] = typeof(BigInteger) }))
        using (var appender = connection.CreateAppender("huge"))
        {
            while (rows.Read()) appender.CreateRow().AppendValue(rows.GetFieldValue<BigInteger>(0)).EndRow();
        }
        command.CommandText = "SELECT v FROM huge";
        using var reader = command.ExecuteReader();
        using var read = DataFrame.ReadDatabase(reader);
        Assert.Equal(Int128.MaxValue, read["v"].GetValue<Int128>(0));
    }

    [Fact]
    [Trait("ADBC", "IsolateRustStream")]
    public async Task Test_Manual_Read_Rust_Stream()
    {
        var records = new[]
        {
            new { id = 101, code = 1, type = 2 },
            new { id = 102, code = 3, type = 4 }
        };
        var df = DataFrame.FromEnumerable(records);

        using var arrowStream = df.ToArrowStream();

        var schema = arrowStream.Schema;

        int chunkCount = 0;
        while (true)
        {

            var batch = await arrowStream.ReadNextRecordBatchAsync();

            if (batch == null)
            {
                break;
            }

            batch.Dispose();
            chunkCount++;
        }
    }
    [Fact]
    [Trait("ADBC", "DuckDBBehavior")]
    public void Test_DuckDb_RowsAffected_Behavior()
    {
        var records = new[]
        {
            new { id = 101, name = "Data", language = "C" },
            new { id = 102, name = "Frame", language = "C++" },
            new { id = 103, name = "Engine", language = "Rust" }
        };
        var df = DataFrame.FromRows(records);

        var ingestResult = df.WriteToAdbc(_connection, "polars_update_test");
        Console.WriteLine($"[Bulk Ingest] Rows affected: {ingestResult.AffectedRows} (Expected 0 or -1 due to Bulk Load)");

        using var updateStmt = _connection.CreateStatement();

        updateStmt.SqlQuery = "UPDATE polars_update_test SET language = 'C#' WHERE id = 101;";

        var updateResult = updateStmt.ExecuteUpdate();
        Console.WriteLine($"[SQL Update] Rows affected: {updateResult.AffectedRows} (Expected 0)");

        var newUpdates = new[] { new { id = 102, new_lang = "C# .NET 10" } };
        var updateDf = DataFrame.FromRows(newUpdates);

        updateDf.WriteToAdbc(_connection, "temp_updates");

        using var eltStmt = _connection.CreateStatement();
        eltStmt.SqlQuery = @"
            UPDATE polars_update_test 
            SET language = temp_updates.new_lang 
            FROM temp_updates 
            WHERE polars_update_test.id = temp_updates.id;";

        var eltResult = eltStmt.ExecuteUpdate();
        Console.WriteLine($"[ELT Update from DF] Rows affected: {eltResult.AffectedRows} (Expected 0)");

        var finalDf = DataFrame.ReadAdbc(_connection, "SELECT * FROM polars_update_test ORDER BY id");
        // shape: (3, 3)
        // ┌─────┬────────┬────────────┐
        // │ id  ┆ name   ┆ language   │
        // │ --- ┆ ---    ┆ ---        │
        // │ i32 ┆ str    ┆ str        │
        // ╞═════╪════════╪════════════╡
        // │ 101 ┆ Data   ┆ C#         │
        // │ 102 ┆ Frame  ┆ C# .NET 10 │
        // │ 103 ┆ Engine ┆ Rust       │
        // └─────┴────────┴────────────┘
    }
    [Fact]
    [Trait("ADBC", "DuckDBE2EToxicPayload")]
    public void Test_Polars_To_Adbc_DuckDb_E2E_Toxic_Payload()
    {
        var records = new[]
        {
            new {
                id = 101,
                name = "Data 🚀",
                is_active = true,
                score = 99.5d,
                created_at = new DateTime(2023, 1, 1, 12, 0, 0, DateTimeKind.Utc),
                optional_code = (int?)42
            },
            new {
                id = 102,
                name = "Frame \0 \n \b \r Null",
                is_active = false,
                score = double.NaN,
                created_at = new DateTime(2023, 12, 31, 23, 59, 59, DateTimeKind.Utc),
                optional_code = (int?)null
            },
            new {
                id = 103,
                name = string.Empty,
                is_active = true,
                score = double.PositiveInfinity,
                created_at = DateTime.UtcNow,
                optional_code = (int?)999
            }
        };
        var df = DataFrame.FromRows(records);

        // df.Show();
        // shape: (3, 6)
        // ┌─────┬──────────────┬───────────┬───────┬────────────────────────────┬───────────────┐
        // │ id  ┆ name         ┆ is_active ┆ score ┆ created_at                 ┆ optional_code │
        // │ --- ┆ ---          ┆ ---       ┆ ---   ┆ ---                        ┆ ---           │
        // │ i32 ┆ str          ┆ bool      ┆ f64   ┆ datetime[μs]               ┆ i32           │
        // ╞═════╪══════════════╪═══════════╪═══════╪════════════════════════════╪═══════════════╡
        // │ 101 ┆ Data 🚀      ┆ true      ┆ 99.5  ┆ 2023-01-01 12:00:00        ┆ 42            │
        // │ 102 ┆ Frame ␀ Null ┆ false     ┆ NaN   ┆ 2023-12-31 23:59:59        ┆ null          │
        // │ 103 ┆              ┆ true      ┆ inf   ┆ 2026-03-20 04:40:46.531433 ┆ 999           │
        // └─────┴──────────────┴───────────┴───────┴────────────────────────────┴───────────────┘
        df.WriteToAdbc(_connection, "polars_toxic_test");

        var verifyDf = DataFrame.ReadAdbc(_connection, "SELECT * FROM polars_toxic_test ORDER BY id;");

        // Console.WriteLine("====== Read From DuckDB ======");
        // verifyDf.Show();
        // shape: (3, 6)
        // ┌─────┬──────────────┬───────────┬───────┬────────────────────────────┬───────────────┐
        // │ id  ┆ name         ┆ is_active ┆ score ┆ created_at                 ┆ optional_code │
        // │ --- ┆ ---          ┆ ---       ┆ ---   ┆ ---                        ┆ ---           │
        // │ i32 ┆ str          ┆ bool      ┆ f64   ┆ datetime[μs]               ┆ i32           │
        // ╞═════╪══════════════╪═══════════╪═══════╪════════════════════════════╪═══════════════╡
        // │ 101 ┆ Data 🚀      ┆ true      ┆ 99.5  ┆ 2023-01-01 12:00:00        ┆ 42            │
        // │ 102 ┆ Frame ␀ Null ┆ false     ┆ NaN   ┆ 2023-12-31 23:59:59        ┆ null          │
        // │ 103 ┆              ┆ true      ┆ inf   ┆ 2026-03-20 04:40:46.531433 ┆ 999           │
        // └─────┴──────────────┴───────────┴───────┴────────────────────────────┴───────────────┘
        verifyDf.Show();
        Assert.NotNull(verifyDf);
        Assert.Equal(3, verifyDf.Height);
        Assert.Equal(6, verifyDf.Width);
    }
    [Fact]
    [Trait("ADBC", "DotNetSpecific")]
    public void Test_DotNet_Specific_Poison()
    {
        PolarsConfig.SetEnvVar("POLARS_IMPORT_INTERVAL_AS_STRUCT", "1");

        var records = new[]
        {
            new {
                id = 1,
                money = 12345.6789m,
                uuid = Guid.Parse("12345678-1234-1234-1234-1234567890ab"),
                birthday = new DateOnly(1990, 1, 1),
                alarm = new TimeOnly(8, 30, 0),
                duration = TimeSpan.FromDays(11456)
            },
            new {
                id = 2,
                money = -999.99m,
                uuid = Guid.NewGuid(),
                birthday = new DateOnly(2026, 3, 10),
                alarm = new TimeOnly(23, 59, 59),
                duration = TimeSpan.FromMilliseconds(12345)
            }
        };

        var df = DataFrame.FromRows(records);

        // shape: (2, 6)
        // ┌─────┬──────────────────────────┬──────────────────────────┬────────────┬──────────┬──────────────┐
        // │ id  ┆ money                    ┆ uuid                     ┆ birthday   ┆ alarm    ┆ duration     │
        // │ --- ┆ ---                      ┆ ---                      ┆ ---        ┆ ---      ┆ ---          │
        // │ i32 ┆ decimal[38,18]           ┆ binary                   ┆ date       ┆ time     ┆ duration[μs] │
        // ╞═════╪══════════════════════════╪══════════════════════════╪════════════╪══════════╪══════════════╡
        // │ 1   ┆ 12345.678900000000000000 ┆ b"xV4\x124\x124\x12\x124 ┆ 1990-01-01 ┆ 08:30:00 ┆ 11456d       │
        // │     ┆                          ┆ \x124V…                  ┆            ┆          ┆              │
        // │ 2   ┆ -999.990000000000000000  ┆ b"\xf1\x9f\x82\x04\xbc!\ ┆ 2026-03-10 ┆ 23:59:59 ┆ 12s 345ms    │
        // │     ┆                          ┆ x02B\x…                  ┆            ┆          ┆              │
        // └─────┴──────────────────────────┴──────────────────────────┴────────────┴──────────┴──────────────┘


        df.WriteToAdbc(_connection, "polars_dotnet_poison", ingestMode: AdbcIngestMode.Create);
        var verifyDf = DataFrame.ReadAdbc(_connection, "SELECT * FROM polars_dotnet_poison ORDER BY id;");

        // shape: (2, 6)
        // ┌─────┬─────────────────────────┬────────────────────────┬────────────┬──────────┬─────────────────┐
        // │ id  ┆ money                   ┆ uuid                   ┆ birthday   ┆ alarm    ┆ duration        │
        // │ --- ┆ ---                     ┆ ---                    ┆ ---        ┆ ---      ┆ ---             │
        // │ i32 ┆ decimal[38,18]          ┆ binary                 ┆ date       ┆ time     ┆ struct[3]       │
        // ╞═════╪═════════════════════════╪════════════════════════╪════════════╪══════════╪═════════════════╡
        // │ 1   ┆ 12345.67890000000000000 ┆ b"xV4\x124\x124\x12\x1 ┆ 1990-01-01 ┆ 08:30:00 ┆ {0,0,11456d}    │
        // │     ┆ 0                       ┆ 24\x124V…              ┆            ┆          ┆                 │
        // │ 2   ┆ -999.990000000000000000 ┆ b"\xf1\x9f\x82\x04\xbc ┆ 2026-03-10 ┆ 23:59:59 ┆ {0,0,12s 345ms} │
        // │     ┆                         ┆ !\x02B\x…              ┆            ┆          ┆                 │
        // └─────┴─────────────────────────┴────────────────────────┴────────────┴──────────┴─────────────────┘
    }
}