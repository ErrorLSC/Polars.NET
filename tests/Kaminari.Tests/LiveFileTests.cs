using Kaminari.Linq;
using Kaminari.Samidare.Sql;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>A query over files is a statement: each run reads the files there are then, as they are then (as DuckDB's prepared statements do).</summary>
public sealed class LiveFileTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("kaminari-live").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    public sealed record Item(int Id);

    public sealed record Named(int Id, string Name);

    private string At(string name) => Path.Combine(_directory, name);

    private void Write<T>(string format, string name, params T[] rows) => ScannedRows.Write(format, At($"{name}.{format}"), rows);

    /// <summary>A file more, one written again, one gone, all gone and there again; through LINQ, without a type, and as a table of a catalog.</summary>
    [Theory]
    [InlineData("parquet")]
    [InlineData("csv")]
    public async Task ARun_ReadsTheFilesThereAre(string format)
    {
        Write(format, "a", new Item(1));
        string glob = At($"*.{format}");
        Query<Item> items = ScannedRows.Scan<Item>(format, glob);
        IQueryable<int> steps = items.Where(static x => x.Id > 0).Select(static x => x.Id);
        using SqlCatalog catalog = new() { AllowFileReads = true };
        catalog.Add("items", items);
        catalog.Execute($"CREATE VIEW seen AS SELECT * FROM '{glob}'".ToString());
        Query sql = catalog.Query("SELECT Id FROM items ORDER BY Id"), text = catalog.Query("SELECT sum(Id)::INTEGER FROM seen");
        await Check(1);

        Write(format, "b", new Item(20));
        await Check(1, 20);
        Write(format, "a", new Item(300));
        await Check(20, 300);
        File.Delete(At($"b.{format}"));
        await Check(300);
        File.Delete(At($"a.{format}"));
        Assert.Throws<FileNotFoundException>(() => items.ToList());
        Assert.Throws<FileNotFoundException>(() => sql.ToList<int>());
        Write(format, "a", new Item(4));
        await Check(4);

        async Task Check(params int[] ids)
        {
            Assert.Equal(ids, steps.Order().ToList());
            Assert.Equal(ids.Sum(), steps.Sum());
            Assert.Equal(ids, (await items.ToListAsync()).Select(static x => x.Id).Order());
            Assert.Equal(ids, await sql.ToListAsync<int>());
            Assert.Equal([ids.Sum()], text.ToList<int>());
            Assert.Equal(ids.Length, catalog.Execute("CREATE OR REPLACE TABLE copied AS SELECT * FROM items"));
        }
    }

    [Fact]
    public void Columns_AreThoseTheFilesHaveThen()
    {
        Write("parquet", "a", new Item(1));
        Query all = Query.ScanParquet(At("a.parquet"));
        using SqlCatalog catalog = new();
        catalog.Add("items", all);
        Query id = catalog.Query("SELECT Id FROM items");
        Assert.Throws<SqlException>(() => catalog.Query("SELECT Name FROM items"));

        Write("parquet", "a", new Named(2, "two"));
        // (A column there was not as the table was added: the files are looked at before the text is bound.)
        Query name = catalog.Query("SELECT Name FROM items");
        Assert.Equal(["Id", "Name"], all.Schema.Select(static c => c.Name));
        Assert.Equal([new Named(2, "two")], all.ToList<Named>());
        Assert.Equal(["two"], name.ToList<string>());

        Write("parquet", "a", new Item(3));
        Assert.Equal([3], id.ToList<int>());
        Assert.Equal("Unknown column Name", Assert.Throws<SqlException>(() => name.ToList<string>()).Reason);
    }

    /// <summary>Files that are the same are listed once for a run, and opened for their rows alone, not for their columns again; of a query that reads them twice too.</summary>
    [Fact]
    public async Task FilesThatAreTheSame_AreListedAlone()
    {
        Write("parquet", "a", new Item(1));
        CountedStore store = new();
        Query<Item> items = Query.ScanParquet<Item>(At("*.parquet"), new ParquetDatasetOptions { Store = store });
        Assert.Equal(1, items.Count());
        (store.Listed, store.Opened) = (0, 0);
        Assert.Equal(1, items.Count());
        Assert.Equal((1, 1), (store.Listed, store.Opened));
        Assert.Single(await items.Join(items, static x => x.Id, static y => y.Id, static (x, y) => x.Id + y.Id).ToListAsync());
        Assert.Equal(2, store.Listed);
    }

    private sealed class CountedStore : IFileStore
    {
        private readonly LocalFileStore _files = new();

        public int Listed { get; set; }

        public int Opened { get; set; }

        public bool CanList => true;

        public async IAsyncEnumerable<StoredFile> ListAsync(string prefix, bool recursive, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            Listed++;
            await foreach (StoredFile file in _files.ListAsync(prefix, recursive, cancellationToken)) yield return file;
        }

        public ValueTask<StoredFile?> StatAsync(string path, CancellationToken cancellationToken = default) => _files.StatAsync(path, cancellationToken);

        public ValueTask<IRandomAccess> OpenAsync(StoredFile file, CancellationToken cancellationToken = default)
        {
            Opened++;
            return _files.OpenAsync(file, cancellationToken);
        }

        public ValueTask<IRandomAccess?> OpenAsync(string path, CancellationToken cancellationToken = default)
        {
            Opened++;
            return _files.OpenAsync(path, cancellationToken);
        }
    }
}
