using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Parquet;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>Columns a file marks as dictionaries (pandas' categoricals): to a query they are columns of the dictionary's values, in what it takes and in what it gives.</summary>
public sealed class DictionaryColumnTests : IDisposable
{
    public sealed record Marked(int Id, string? Town, long? Size);

    public enum Place { Oslo, Lima, Cairo }

    public sealed record Placed(int Id, Place? Town);

    private static readonly string[] Towns = ["Oslo", "Lima", "Cairo", "Straße 17 in the old town"];

    private static readonly long[] Sizes = [30, 10, 20];

    private static readonly Marked[] Rows = [.. Enumerable.Range(0, 200).Select(static i => new Marked(i, i % 7 == 3 ? null : Towns[i % 4], i % 5 == 2 ? null : Sizes[i % 3]))];

    private readonly string _directory = Directory.CreateTempSubdirectory("kaminari-dictionaries").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    private string Write(string name, Marked[] rows)
    {
        PooledArrowAllocator memory = PooledArrowAllocator.Instance;
        Int32Array.Builder ids = new(), towns = new(), sizes = new();
        foreach (Marked row in rows)
        {
            ids.Append(row.Id);
            _ = row.Town is null ? towns.AppendNull() : towns.Append(System.Array.IndexOf(Towns, row.Town));
            _ = row.Size is { } size ? sizes.Append(System.Array.IndexOf(Sizes, size)) : sizes.AppendNull();
        }
        DictionaryType text = new(Int32Type.Default, StringType.Default, false), number = new(Int32Type.Default, Int64Type.Default, false);
        Schema schema = new([new Field("Id", Int32Type.Default, false), new Field("Town", text, true), new Field("Size", number, true)], null);
        using RecordBatch batch = new(schema,
        [
            ids.Build(memory),
            new DictionaryArray(text, towns.Build(memory), new StringArray.Builder().AppendRange(Towns).Build(memory)),
            new DictionaryArray(number, sizes.Build(memory), new Int64Array.Builder().AppendRange(Sizes).Build(memory)),
        ], rows.Length);
        string path = Path.Combine(_directory, name);
        if (name.EndsWith(".parquet", StringComparison.Ordinal))
        {
            using ParquetWriter writer = ParquetWriter.Create(path, schema);
            writer.Write(batch);
        }
        else
        {
            using IpcWriter writer = IpcWriter.Create(path, schema);
            writer.Write(batch);
        }
        return path;
    }

    private static Query Scan(string path) => path.EndsWith(".parquet", StringComparison.Ordinal) ? Query.ScanParquet(path) : Query.ScanIpc(path);

    [Theory]
    [InlineData("a.parquet")]
    [InlineData("a.arrow")]
    public void ToSql_TheyAreTheirValues(string name)
    {
        SqlCatalog marked = new(), plain = new();
        marked.Add("t", Scan(Write(name, Rows)));
        plain.Add("t", Query.ScanRows(Rows));
        string path = Path.Combine(_directory, name);
        Schema files = name == "a.arrow" ? IpcDataset.Open(path).Schema : ParquetDataset.Open(path).Schema;
        Assert.IsType<DictionaryType>(files.GetFieldByName("Town").DataType);
        Assert.Equal([ArrowTypeId.Int32, ArrowTypeId.StringView, ArrowTypeId.Int64], marked.Query("SELECT * FROM t").Schema.FieldsList.Select(static f => f.DataType.TypeId));
        Assert.Equal(Rows, marked.Query("SELECT * FROM t ORDER BY id").ToList<Marked>());

        Same<string?>("upper(town)");
        Same<long?>("length(town)");
        Same<string?>("town || '!' || size::VARCHAR");
        Same<string?>("concat(town, '/', id::VARCHAR)");
        Same<string?>("substring(trim(town), 2, 3)");
        Same<string?>("replace(town, 'o', '0')");
        Same<string?>("CASE WHEN town LIKE '%o' THEN lower(town) ELSE coalesce(town, 'none') END");
        Same<bool?>("town IS NFC NORMALIZED");
        Same<bool?>("starts_with(town, 'L') OR town = 'Cairo'");
        Same<long?>("size * 2 + id");
        Same<string?>("size::VARCHAR");

        SameRows<int>("SELECT id FROM t WHERE upper(town) = 'LIMA' AND size > 10 ORDER BY id");
        SameRows<int>("SELECT id FROM t WHERE town IN ('Lima', 'Cairo') ORDER BY id");
        SameRows<int>("SELECT id FROM t WHERE town < 'M' OR town IS NULL ORDER BY id");
        SameRows<(string?, long, long?)>("SELECT town, count(*), sum(size)::BIGINT FROM t GROUP BY town ORDER BY town NULLS FIRST");
        SameRows<(string?, string?)>("SELECT min(town), max(town || 'x') FROM t");
        SameRows<string?>("SELECT DISTINCT town FROM t UNION SELECT 'Quito' ORDER BY 1");
        SameRows<long>("SELECT count(*) FROM t a JOIN t b ON lower(a.town) = lower(b.town) AND a.size = b.size");
        SameRows<string>("SELECT string_agg(town, ',' ORDER BY id) FROM t WHERE id < 20");

        void Same<T>(string value) => SameRows<T>($"SELECT {value} FROM t ORDER BY id");

        void SameRows<T>(string sql) => Assert.Equal(plain.Query(sql).ToList<T>(), marked.Query(sql).ToList<T>());
    }

    [Theory]
    [InlineData("a.parquet")]
    [InlineData("a.arrow")]
    public void ToLinq_TheyAreTheMembersValues(string name)
    {
        string path = Write(name, Rows);
        Query<Marked> query = name == "a.arrow" ? Query.ScanIpc<Marked>(path) : Query.ScanParquet<Marked>(path);
        foreach (Query<Marked> q in (Query<Marked>[])[query, Scan(path).As<Marked>()])
        {
            Assert.Equal(Rows, q.OrderBy(static r => r.Id).ToList());
            Assert.Equal(Rows.Where(static r => r.Town != null).Select(static r => r.Town!.ToUpperInvariant() + r.Town.Length), q.Where(static r => r.Town != null).OrderBy(static r => r.Id).Select(static r => r.Town!.ToUpperInvariant() + r.Town.Length).ToList());
            Assert.Equal(Rows.Where(static r => r.Town == "Lima" && r.Size > 10).Select(static r => r.Id), q.Where(static r => r.Town == "Lima" && r.Size > 10).OrderBy(static r => r.Id).Select(static r => r.Id).ToList());
        }
        // Names of an enum's members.
        Marked[] named = [.. Rows.Where(static r => r.Town is not "Straße 17 in the old town")];
        path = Write("named" + name, named);
        foreach (Query<Placed> q in (Query<Placed>[])[name == "a.arrow" ? Query.ScanIpc<Placed>(path) : Query.ScanParquet<Placed>(path), Scan(path).As<Placed>()])
        {
            Assert.Equal(named.Where(static r => r.Town == "Cairo").Select(static r => new Placed(r.Id, Place.Cairo)), q.Where(static r => r.Town == Place.Cairo).OrderBy(static r => r.Id).ToList());
        }
    }

    /// <summary>More entries than a block has rows: what functions make of them is kept from block to block, and read by what keeps the rows (a sort, groups, a join).</summary>
    [Fact]
    public void OfManyValues_FunctionsGiveWhatTheyGiveOfEachRow()
    {
        string?[] values = [.. Enumerable.Range(0, 2500).Select(static i => i % 50 == 7 ? null : i % 3 == 0 ? $"straße {i}" : $"a name too long for a view {i % 1700}")];
        SqlCatalog marked = new(), plain = new();
        PooledArrowAllocator memory = PooledArrowAllocator.Instance;
        DictionaryType text = new(Int32Type.Default, StringType.Default, false);
        Schema schema = new([new Field("Id", Int32Type.Default, false), new Field("Town", text, true)], null);
        string path = Path.Combine(_directory, "many.parquet");
        List<Marked> rows = [];
        using (ParquetWriter writer = ParquetWriter.Create(path, schema, new ParquetWriteOptions { RowGroupRows = 9000 }))
        {
            // (Two row groups: a dictionary each, the second's the other way round.)
            for (int b = 0; b < 2; b++)
            {
                Int32Array.Builder ids = new(), places = new();
                StringArray.Builder entries = new();
                string?[] own = b == 0 ? values : [.. values.Reverse()];
                foreach (string? value in own) _ = value is null ? entries.AppendNull() : entries.Append(value);
                for (int i = 0; i < 9000; i++)
                {
                    int at = (int)(i * 7919L % 2500);
                    ids.Append(rows.Count);
                    places.Append(at);
                    rows.Add(new(rows.Count, own[at], null));
                }
                using RecordBatch batch = new(schema, [ids.Build(memory), new DictionaryArray(text, places.Build(memory), entries.Build(memory))], 9000);
                writer.Write(batch);
            }
        }
        marked.Add("t", Query.ScanParquet(path));
        plain.Add("t", Query.ScanRows(rows));
        Same<(int, string?)>("SELECT id, upper(trim(town)) FROM t ORDER BY 2 NULLS FIRST, 1");
        Same<(string?, long)>("SELECT replace(upper(town), 'NAME', 'Name of old'), count(*) FROM t GROUP BY 1 ORDER BY 1 NULLS FIRST");
        Same<(int, int?, bool?)>("SELECT id, TRY_CAST(right(town, 4) AS INTEGER), town IS NFD NORMALIZED FROM t ORDER BY id");
        Same<(int, string?)>("SELECT id, town FROM t ORDER BY town DESC NULLS LAST, id LIMIT 40");
        Same<string?>("SELECT town FROM t WHERE id > 100 ORDER BY town NULLS FIRST LIMIT 900");
        Same<long>("SELECT count(*) FROM t WHERE id % 3 = 1 AND lower(upper(town)) LIKE '%9_' AND regexp_matches(lpad(town, 40, 'a'), 'a.*1')");
        Same<(string?, int)>("SELECT DISTINCT reverse(a.town), length(b.town)::INTEGER FROM t a JOIN t b ON lower(a.town) = reverse(reverse(b.town)) WHERE a.id < 3000 AND b.id > 15000 ORDER BY 1, 2");

        void Same<T>(string sql) => Assert.Equal(plain.Query(sql).ToList<T>(), marked.Query(sql).ToList<T>());
    }

    /// <summary>
    /// Columns no file marks, which Parquet stores by a dictionary all the same: where functions alone read one, it is read as that dictionary; the rows are those of the same table in memory,
    /// whatever else the query does with the column, and in files that store it otherwise.
    /// </summary>
    [Fact]
    public void PlainColumnsOfParquet_GiveTheRowsOfTheTableInMemory()
    {
        Marked[] rows = [.. Enumerable.Range(0, 3000).Select(static i => new Marked(i, i % 7 == 3 ? null : i < 2000 ? Towns[i % 4] + i % 90 : $"a town of row {i} alone", i % 5))];
        SqlCatalog files = new(), memory = new();
        memory.Add("t", Query.ScanRows(rows));
        for (int f = 0; f < 3; f++) memory.Execute($"COPY (SELECT * FROM t WHERE id / 1000 = {f} ORDER BY id) TO @path (ROW_GROUP_SIZE 400)", ("path", Path.Combine(_directory, $"p{f}.parquet")));
        files.Add("t", Query.ScanParquet(Path.Combine(_directory, "p*.parquet")));
        Same<long?>("SELECT sum(length(upper(town))) FROM t");
        Same<(int, string?, string?)>("SELECT id, town, upper(town) FROM t ORDER BY id");
        Same<(int, string?, string?)>("SELECT id, trim(town, 'Oa'), regexp_extract(town, '[0-9]+') FROM t WHERE size > 1 ORDER BY id");
        Same<(string?, string?)>("SELECT min(town), max(reverse(town)) FROM t WHERE id % 10 = 3");
        Same<(int, string?, string?)>("SELECT id, town, lower(town) FROM t ORDER BY town DESC NULLS LAST, id LIMIT 60");
        Same<(int, string?)>("SELECT a.id, upper(a.town) FROM t a JOIN t b ON a.town = b.town AND b.id = a.id + 180 WHERE a.id < 1500 ORDER BY 1");
        Same<int>("SELECT id FROM t WHERE lower(town) LIKE '%o1_' AND town <> 'Oslo12' ORDER BY id");
        Same<(string?, long)>("SELECT upper(town), count(*) FROM t GROUP BY 1 ORDER BY 1 NULLS LAST");
        Same<(string?, long?)>("SELECT town, sum(length(reverse(town))) FROM t GROUP BY town ORDER BY 1 NULLS LAST");
        Same<long>("SELECT count(*) FROM t a JOIN t b ON upper(a.town) = upper(b.town) AND a.id < b.id");
        Same<(int, long?)>("SELECT id, TRY_CAST(right(trim(town), 1) AS BIGINT) FROM t ORDER BY id DESC LIMIT 1200");
        Same<string?>("SELECT DISTINCT replace(town, 'o', '0') FROM t WHERE upper(town) IS NOT NULL ORDER BY 1 LIMIT 50 OFFSET 20");
        Same<(int, bool?)>("SELECT id, town IS NFC NORMALIZED FROM t WHERE id BETWEEN 900 AND 2100 ORDER BY id");

        void Same<T>(string sql) => Assert.Equal(memory.Query(sql).ToList<T>(), files.Query(sql).ToList<T>());
    }

    [Fact]
    public void AQueryThatWritesThem_WritesTheirValues()
    {
        SqlCatalog catalog = new();
        catalog.Add("t", Scan(Write("a.parquet", Rows)));
        string to = Path.Combine(_directory, "b.parquet");
        catalog.Execute("COPY t TO @path", ("path", to));
        Assert.Equal(Rows, Query.ScanParquet<Marked>(to).OrderBy(static r => r.Id).ToList());
        Assert.Equal(["Id", "Town", "Size"], Query.ScanParquet(to).Schema.FieldsList.Select(static f => f.Name));
    }
}
