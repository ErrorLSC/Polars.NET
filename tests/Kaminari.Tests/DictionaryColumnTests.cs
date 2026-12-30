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
