using System.Data;
using Microsoft.Data.SqlClient;
using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using Polars.NET.Core.Data;
using Kaminari.Sazanami.Data.Database;

namespace Polars.Integration.Tests;

public class MsSqlTests : IClassFixture<MsSqlFixture>
{
    private readonly MsSqlFixture _fixture;

    public MsSqlTests(MsSqlFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    [Trait("MSSQL", "Decimals")]
    public async Task Decimals_KeepTheDeclaredType()
    {
        using var conn = new SqlConnection(_fixture.ConnectionString);
        await conn.OpenAsync();
        using var cmd = new SqlCommand("SELECT CAST(1.25 AS DECIMAL(10,2)) AS a, CAST(99999999999999999999999999.99 AS DECIMAL(38,2)) AS wide, CAST(3.5 AS MONEY) AS cash", conn);
        using var reader = await cmd.ExecuteReaderAsync();
        using var df = DataFrame.ReadDatabase(reader);
        Assert.Equal("decimal[10,2]", df.Schema["a"].ToString());
        Assert.Equal("decimal[38,2]", df.Schema["wide"].ToString());
        Assert.Equal("decimal[38,18]", df.Schema["cash"].ToString()); // money declares no scale
        Assert.Equal(99999999999999999999999999.99m, df["wide"].GetValue<decimal>(0));
        Assert.Equal(3.5m, df["cash"].GetValue<decimal>(0));
    }

    [Fact]
    [Trait("MSSQL", "E2E")]
    public async Task Test_RealSqlServer_ETL_EndToEnd_WithNulls()
    {
        var tableName = "Orders_" + Guid.NewGuid().ToString("N");

        var setupSql = $@"
            CREATE TABLE {tableName} (
                OrderId INT PRIMARY KEY,
                Region NVARCHAR(50) NULL,
                Amount FLOAT NULL,
                OrderDate DATETIME2 NULL
            );";

        using (var conn = new SqlConnection(_fixture.ConnectionString))
        {
            await conn.OpenAsync();
            using var cmd = new SqlCommand(setupSql, conn);
            await cmd.ExecuteNonQueryAsync();
        }

        int totalRows = 10000;
        var baseTime = DateTime.UtcNow.Date;

        using var df = DataFrame.FromColumns(new
        {
            OrderId = Enumerable.Range(0, totalRows).ToArray(),

            Region = Enumerable.Range(0, totalRows)
                .Select(i => i % 100 == 0 ? null : "US")
                .ToArray(),

            Amount = Enumerable.Range(0, totalRows)
                .Select(i => i % 50 == 0 ? (double?)null : 100.5)
                .ToArray(),

            OrderDate = Enumerable.Range(0, totalRows)
                .Select(i => i % 10 == 0 ? (DateTime?)null : baseTime)
                .ToArray()
        });

        // ---------------------------------------------------------
        // SinkTo -> SqlBulkCopy)
        // ---------------------------------------------------------
        await Task.Run(() =>
        {
            var overrides = new Dictionary<string, Type>
            {
                { "OrderDate", typeof(DateTime) }
            };

            df.Lazy().SinkTo(reader =>
            {
                using var bulk = new SqlBulkCopy(_fixture.ConnectionString);
                bulk.DestinationTableName = tableName;

                bulk.EnableStreaming = true;
                bulk.BatchSize = 2000;

                bulk.ColumnMappings.Add("OrderId", "OrderId");
                bulk.ColumnMappings.Add("Region", "Region");
                bulk.ColumnMappings.Add("Amount", "Amount");
                bulk.ColumnMappings.Add("OrderDate", "OrderDate");

                try
                {
                    bulk.WriteToServer(reader);
                }
                catch (Exception ex)
                {
                    throw new Exception($"Bulk Copy Failed: {ex.Message}", ex);
                }

            }, bufferSize: 100, typeOverrides: overrides);
        });

        using (var conn = new SqlConnection(_fixture.ConnectionString))
        {
            await conn.OpenAsync();

            using var cmdCount = new SqlCommand($"SELECT COUNT(*) FROM {tableName}", conn);
            var count = Convert.ToInt32(await cmdCount.ExecuteScalarAsync());
            Assert.Equal(totalRows, count);

            using var cmdNullCheck = new SqlCommand(
                $"SELECT Region, Amount, OrderDate FROM {tableName} WHERE OrderId = 0", conn);

            using var reader = await cmdNullCheck.ExecuteReaderAsync();
            Assert.True(await reader.ReadAsync(), "Should find row with OrderId = 0");

            Assert.True(await reader.IsDBNullAsync(0), "Region should be NULL for ID 0");
            Assert.True(await reader.IsDBNullAsync(1), "Amount should be NULL for ID 0");
            Assert.True(await reader.IsDBNullAsync(2), "OrderDate should be NULL for ID 0");
            reader.Close();

            using var cmdValueCheck = new SqlCommand(
                $"SELECT Region, Amount, OrderDate FROM {tableName} WHERE OrderId = 1", conn);

            using var valResult = await cmdValueCheck.ExecuteReaderAsync();
            Assert.True(await valResult.ReadAsync(), "Should find row with OrderId = 1");

            Assert.Equal("US", valResult["Region"]);

            Assert.Equal(100.5, Convert.ToDouble(valResult["Amount"]));
            Assert.Equal(baseTime, valResult["OrderDate"]);
        }
    }
    [Fact]
    [Trait("MSSQL", "DataReader")]
    public async Task Test_RealSqlServer_ETL_EndToEnd_With_AsDataReader()
    {
        var tableName = "Orders_" + Guid.NewGuid().ToString("N");

        var setupSql = $@"
            CREATE TABLE {tableName} (
                OrderId INT PRIMARY KEY,
                Region NVARCHAR(50) NULL,
                Amount FLOAT NULL,
                OrderDate DATETIME2 NULL
            );";

        using (var conn = new SqlConnection(_fixture.ConnectionString))
        {
            await conn.OpenAsync();
            using var cmd = new SqlCommand(setupSql, conn);
            await cmd.ExecuteNonQueryAsync();
        }

        int totalRows = 10000;
        var baseTime = DateTime.UtcNow.Date;

        using var df = DataFrame.FromColumns(new
        {
            OrderId = Enumerable.Range(0, totalRows),
            Region = Enumerable.Range(0, totalRows).Select(i => i % 100 == 0 ? null : "US"),
            Amount = Enumerable.Range(0, totalRows).Select(i => i % 50 == 0 ? (double?)null : 100.5),
            OrderDate = Enumerable.Range(0, totalRows).Select(i => i % 10 == 0 ? (DateTime?)null : baseTime)
        });

        var overrides = new Dictionary<string, Type>
        {
            { "OrderDate", typeof(DateTime) }
        };
        using (var testReader = df.AsDataReader(bufferSize: 10, typeOverrides: overrides) as ArrowDataReader)
        {
            Assert.NotNull(testReader);

            Assert.True(testReader.Read());
            Assert.Equal(0, testReader.GetFieldValue<int>(0));
            Assert.True(testReader.IsDBNull(1));
            Assert.Null(testReader.GetFieldValue<string?>(1));

            Assert.True(testReader.Read());
            Assert.Equal(1, testReader.GetFieldValue<int>(0));

            Assert.Equal("US", testReader.GetFieldValue<string>(1));
            Assert.Equal(100.5, testReader.GetFieldValue<double>(2));
            Assert.Equal(baseTime, testReader.GetFieldValue<DateTime>(3));

            var utf8Span = testReader.GetBytesSpan(1);
            Assert.Equal(2, utf8Span.Length);
            Assert.Equal((byte)'U', utf8Span[0]);
            Assert.Equal((byte)'S', utf8Span[1]);
        }

        using var bulkReader = df.AsDataReader(bufferSize: 100, typeOverrides: overrides);

        using var bulk = new SqlBulkCopy(_fixture.ConnectionString);
        bulk.DestinationTableName = tableName;
        bulk.EnableStreaming = true;
        bulk.BatchSize = 2000;

        bulk.ColumnMappings.Add("OrderId", "OrderId");
        bulk.ColumnMappings.Add("Region", "Region");
        bulk.ColumnMappings.Add("Amount", "Amount");
        bulk.ColumnMappings.Add("OrderDate", "OrderDate");

        try
        {
            await bulk.WriteToServerAsync(bulkReader);
        }
        catch (Exception ex)
        {
            throw new Exception($"Bulk Copy Failed: {ex.Message}", ex);
        }

        using (var conn = new SqlConnection(_fixture.ConnectionString))
        {
            await conn.OpenAsync();

            using var cmdCount = new SqlCommand($"SELECT COUNT(*) FROM {tableName}", conn);
            var count = Convert.ToInt32(await cmdCount.ExecuteScalarAsync());
            Assert.Equal(totalRows, count);

            using var cmdNullCheck = new SqlCommand($"SELECT Region, Amount, OrderDate FROM {tableName} WHERE OrderId = 0", conn);
            using var resultReader = await cmdNullCheck.ExecuteReaderAsync();
            Assert.True(await resultReader.ReadAsync(), "Should find row with OrderId = 0");

            Assert.True(await resultReader.IsDBNullAsync(0), "Region should be NULL for ID 0");
            Assert.True(await resultReader.IsDBNullAsync(1), "Amount should be NULL for ID 0");
            Assert.True(await resultReader.IsDBNullAsync(2), "OrderDate should be NULL for ID 0");
            resultReader.Close();

            using var cmdValueCheck = new SqlCommand($"SELECT Region, Amount, OrderDate FROM {tableName} WHERE OrderId = 1", conn);
            using var valResult = await cmdValueCheck.ExecuteReaderAsync();
            Assert.True(await valResult.ReadAsync(), "Should find row with OrderId = 1");

            Assert.Equal("US", valResult["Region"]);
            Assert.Equal(100.5, Convert.ToDouble(valResult["Amount"]));
            Assert.Equal(baseTime, valResult["OrderDate"]);
        }
    }

    public record OrderRecord(int OrderId, string? Region, double? Amount, DateTime? OrderDate);

    [Fact]
    [Trait("MSSQL", "BackpressureBatch")]
    public async Task Test_RealSqlServer_ETL_BackpressureBatch_With_StackRowCursor()
    {
        var tableName = "Orders_" + Guid.NewGuid().ToString("N");

        var setupSql = $@"
            CREATE TABLE {tableName} (
                OrderId INT PRIMARY KEY,
                Region NVARCHAR(50) NULL,
                Amount FLOAT NULL,
                OrderDate DATETIME2 NULL
            );";

        using (var conn = new SqlConnection(_fixture.ConnectionString))
        {
            await conn.OpenAsync();
            using var cmd = new SqlCommand(setupSql, conn);
            await cmd.ExecuteNonQueryAsync();
        }

        int totalRows = 10000;
        var baseTime = DateTime.UtcNow.Date;

        using var df = DataFrame.FromColumns(new
        {
            OrderId = Enumerable.Range(0, totalRows).ToArray(),
            Region = Enumerable.Range(0, totalRows).Select(i => i % 100 == 0 ? null : "US").ToArray(),
            Amount = Enumerable.Range(0, totalRows).Select(i => i % 50 == 0 ? (double?)null : 100.5).ToArray(),
            OrderDate = Enumerable.Range(0, totalRows).Select(i => i % 10 == 0 ? (DateTime?)null : baseTime).ToArray()
        });

        using var lazyDf = df.Lazy();

        // Reusable in-memory buffer: bounded to chunkSize, clear on each iteration
        using var batchTable = new DataTable();
        batchTable.Columns.Add("OrderId", typeof(int));
        batchTable.Columns.Add("Region", typeof(string));
        batchTable.Columns.Add("Amount", typeof(double));
        batchTable.Columns.Add("OrderDate", typeof(DateTime));

        using var bulk = new SqlBulkCopy(_fixture.ConnectionString);
        bulk.DestinationTableName = tableName;
        bulk.ColumnMappings.Add("OrderId", "OrderId");
        bulk.ColumnMappings.Add("Region", "Region");
        bulk.ColumnMappings.Add("Amount", "Amount");
        bulk.ColumnMappings.Add("OrderDate", "OrderDate");

        int batchCount = 0;
        long processedRows = 0;

        // Outer loop: Backpressure-bounded asynchronous batch streaming from Polars
        await foreach (var chunkDf in lazyDf.ToBatchAsyncEnumerableWithBackpressure(boundedCapacity: 4, chunkSize: 2500))
        {
            using (chunkDf)
            {
                batchCount++;
                batchTable.Clear();

                // Inner loop: Zero-allocation stack row cursor enumerating strongly-typed POCO records
                foreach (var order in chunkDf.Rows<OrderRecord>())
                {
                    batchTable.Rows.Add(
                        order.OrderId,
                        (object?)order.Region ?? DBNull.Value,
                        (object?)order.Amount ?? DBNull.Value,
                        (object?)order.OrderDate ?? DBNull.Value
                    );
                    processedRows++;
                }

                // Flush chunk to SQL Server
                await bulk.WriteToServerAsync(batchTable);
            }
        }

        Assert.True(batchCount >= 1, "Should have received at least one batch from Polars");
        Assert.Equal(totalRows, processedRows);

        // Verify SQL Server persisted data
        using (var conn = new SqlConnection(_fixture.ConnectionString))
        {
            await conn.OpenAsync();

            using var cmdCount = new SqlCommand($"SELECT COUNT(*) FROM {tableName}", conn);
            var count = Convert.ToInt32(await cmdCount.ExecuteScalarAsync());
            Assert.Equal(totalRows, count);

            using var cmdNullCheck = new SqlCommand($"SELECT Region, Amount, OrderDate FROM {tableName} WHERE OrderId = 0", conn);
            using var reader = await cmdNullCheck.ExecuteReaderAsync();
            Assert.True(await reader.ReadAsync(), "Should find row with OrderId = 0");
            Assert.True(await reader.IsDBNullAsync(0), "Region should be NULL for ID 0");
            Assert.True(await reader.IsDBNullAsync(1), "Amount should be NULL for ID 0");
            Assert.True(await reader.IsDBNullAsync(2), "OrderDate should be NULL for ID 0");
            reader.Close();

            using var cmdValueCheck = new SqlCommand($"SELECT Region, Amount, OrderDate FROM {tableName} WHERE OrderId = 1", conn);
            using var valResult = await cmdValueCheck.ExecuteReaderAsync();
            Assert.True(await valResult.ReadAsync(), "Should find row with OrderId = 1");

            Assert.Equal("US", valResult["Region"]);
            Assert.Equal(100.5, Convert.ToDouble(valResult["Amount"]));
            Assert.Equal(baseTime, valResult["OrderDate"]);
        }
    }
}