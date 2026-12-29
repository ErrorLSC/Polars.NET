using Kaminari.Inazuma;
using Kaminari.Inazuma.Files;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Files.Parquet;

namespace Kaminari.Linq;

/// <summary>
/// Queries over files, run by the managed engine: <c>Query.ScanParquet&lt;Sale&gt;("sales/*.parquet").Where(s => s.Amount > 100).ToList()</c>.
/// A path names a file, a directory (every file below it; its <c>key=value</c> directories are columns) or a glob (<c>*</c>, <c>?</c>,
/// <c>[...]</c>, <c>**</c>), local or a URL; the options say the rest, another store among it.
/// </summary>
/// <remarks>
/// <para>
/// Without a row type (<c>Query.ScanParquet("sales/*.parquet")</c>), and from SQL (<see cref="Kaminari.Sql.SqlCatalog"/>), a query is an instance of this class: its columns are known when it is made
/// (<see cref="Schema"/>), not when the program is compiled. <see cref="As{T}"/> goes on in LINQ.
/// </para>
/// <para>
/// The columns are found by the names of the row type's members (its public properties), ignoring case where none is equal, and underscores where
/// that finds none either and one column is meant (<c>sale_id</c> for <c>SaleId</c>); <c>[JsonPropertyName]</c> gives a member another name: <c>record Sale([property: JsonPropertyName("sale_id")] long Id, double Price)</c>. The directory <c>year=2024</c> is a column too, for a member <c>int Year</c>. Those no member names are not read, and of the others a query reads the ones it needs.
/// A <c>Scan</c> method lists the files and reads what tells their columns, no rows: that a path has no files, a member no
/// column, or one whose values it cannot hold (a column of <c>double</c> for a member of <c>int</c>) is told there. Whole numbers are read into any
/// member of whole numbers, a column of <c>long</c> into an <c>int</c>: a number beyond its range fails the query that reads it (<see cref="OverflowException"/>), and so does a null for a member that holds none.
/// </para>
/// <para>
/// The files are those there were when the query was made; their rows are read each time it runs. There is nothing to dispose.
/// </para>
/// <para>
/// Who knows the order the rows are stored in, all files' one after the other by their paths, says it with <c>sortedBy</c>: <c>Query.ScanCsv&lt;Entry&gt;("logs/*.csv", sortedBy: rows => rows.OrderBy(r => r.Time))</c>.
/// A query then need not sort them by it, reads the last ones from the end where the format has one, joins by it and groups by it as the rows come. It is believed without a
/// look, in place of an order the files declare: where the rows do not come so, results are wrong.
/// </para>
/// </remarks>
public sealed partial class Query
{
    /// <summary>A query over the rows of Parquet files. An order the files declare of their rows is trusted.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as the query that would sort them so: <c>rows => rows.OrderBy(r => r.Day)</c>. See <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="ArgumentException">A member of <typeparamref name="T"/> has no column, or one whose values it cannot hold.</exception>
    public static Query<T> ScanParquet<T>(string path, ParquetDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null) => Of(DualMode.Sync(FileTables.ParquetAsync<T>(path, options, async: false, default)), sortedBy);

    /// <inheritdoc cref="ScanParquet{T}(string, ParquetDatasetOptions, Func{IQueryable{T}, IOrderedQueryable{T}})"/>
    public static async Task<Query<T>> ScanParquetAsync<T>(string path, ParquetDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null, CancellationToken cancellationToken = default) =>
        Of(await FileTables.ParquetAsync<T>(path, options, async: true, cancellationToken).ConfigureAwait(false), sortedBy);

    /// <summary>A query over the records of delimited text files (CSV, TSV), whose values are read as the members' types: none is guessed. The options say how they are written (<c>new() { Separator = ';', Encoding = 932 }</c>; header, null values, ...), and whether a value that is none of its member's type fails the query, as it does by default, or reads null (<see cref="CsvDatasetOptions.IgnoreErrors"/>); files without a header have the columns <c>column_1</c>, <c>column_2</c>, ..., or those of a <c>Schema</c> given.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as the query that would sort them so: <c>rows => rows.OrderBy(r => r.Day)</c>. See <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="ArgumentException">A member of <typeparamref name="T"/> has no column.</exception>
    /// <exception cref="NotSupportedException">A member CSV cannot hold (a list, a record).</exception>
    public static Query<T> ScanCsv<T>(string path, CsvDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null) => Of(DualMode.Sync(FileTables.CsvAsync<T>(path, options, async: false, default)), sortedBy);

    /// <inheritdoc cref="ScanCsv{T}(string, CsvDatasetOptions, Func{IQueryable{T}, IOrderedQueryable{T}})"/>
    public static async Task<Query<T>> ScanCsvAsync<T>(string path, CsvDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null, CancellationToken cancellationToken = default) =>
        Of(await FileTables.CsvAsync<T>(path, options, async: true, cancellationToken).ConfigureAwait(false), sortedBy);

    /// <summary>A query over the records of JSON files, an object a line or, with <see cref="JsonDatasetOptions.Format"/>, a document each. The values are read as the members' types; one that is none of its member's fails the query, or reads null (<see cref="JsonDatasetOptions.IgnoreErrors"/>). A field a record lacks is null; only where not one member is a field of the first records is that told here.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as the query that would sort them so: <c>rows => rows.OrderBy(r => r.Day)</c>. See <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="ArgumentException">Not one member of <typeparamref name="T"/> is a field of the files.</exception>
    public static Query<T> ScanJson<T>(string path, JsonDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null) => Of(DualMode.Sync(FileTables.JsonAsync<T>(path, options, async: false, default)), sortedBy);

    /// <inheritdoc cref="ScanJson{T}(string, JsonDatasetOptions, Func{IQueryable{T}, IOrderedQueryable{T}})"/>
    public static async Task<Query<T>> ScanJsonAsync<T>(string path, JsonDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null, CancellationToken cancellationToken = default) =>
        Of(await FileTables.JsonAsync<T>(path, options, async: true, cancellationToken).ConfigureAwait(false), sortedBy);

    /// <summary>A query over the rows of Arrow IPC (Feather) files.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as the query that would sort them so: <c>rows => rows.OrderBy(r => r.Day)</c>. See <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="ArgumentException">A member of <typeparamref name="T"/> has no column, or one whose values it cannot hold.</exception>
    public static Query<T> ScanIpc<T>(string path, IpcDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null) => Of(DualMode.Sync(FileTables.IpcAsync<T>(path, options, async: false, default)), sortedBy);

    /// <inheritdoc cref="ScanIpc{T}(string, IpcDatasetOptions, Func{IQueryable{T}, IOrderedQueryable{T}})"/>
    public static async Task<Query<T>> ScanIpcAsync<T>(string path, IpcDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null, CancellationToken cancellationToken = default) =>
        Of(await FileTables.IpcAsync<T>(path, options, async: true, cancellationToken).ConfigureAwait(false), sortedBy);

    /// <summary>A query over the rows of ORC files.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as the query that would sort them so: <c>rows => rows.OrderBy(r => r.Day)</c>. See <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="ArgumentException">A member of <typeparamref name="T"/> has no column, or one whose values it cannot hold.</exception>
    public static Query<T> ScanOrc<T>(string path, OrcDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null) => Of(DualMode.Sync(FileTables.OrcAsync<T>(path, options, async: false, default)), sortedBy);

    /// <inheritdoc cref="ScanOrc{T}(string, OrcDatasetOptions, Func{IQueryable{T}, IOrderedQueryable{T}})"/>
    public static async Task<Query<T>> ScanOrcAsync<T>(string path, OrcDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null, CancellationToken cancellationToken = default) =>
        Of(await FileTables.OrcAsync<T>(path, options, async: true, cancellationToken).ConfigureAwait(false), sortedBy);

    /// <summary>A query over the records of Avro files.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as the query that would sort them so: <c>rows => rows.OrderBy(r => r.Day)</c>. See <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="ArgumentException">A member of <typeparamref name="T"/> has no column, or one whose values it cannot hold.</exception>
    public static Query<T> ScanAvro<T>(string path, AvroDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null) => Of(DualMode.Sync(FileTables.AvroAsync<T>(path, options, async: false, default)), sortedBy);

    /// <inheritdoc cref="ScanAvro{T}(string, AvroDatasetOptions, Func{IQueryable{T}, IOrderedQueryable{T}})"/>
    public static async Task<Query<T>> ScanAvroAsync<T>(string path, AvroDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null, CancellationToken cancellationToken = default) =>
        Of(await FileTables.AvroAsync<T>(path, options, async: true, cancellationToken).ConfigureAwait(false), sortedBy);

    // Without a row type: every column of the files, under its name and in its type.

    /// <summary>A query over the rows of Parquet files. An order the files declare of their rows is trusted.</summary>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as an <c>ORDER BY</c> of SQL says it, by columns alone: <c>"day, id DESC"</c>. It is believed without a look; see <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException"><paramref name="sortedBy"/> is no order by columns of the files.</exception>
    public static Query ScanParquet(string path, ParquetDatasetOptions? options = null, string? sortedBy = null) => Of(DualMode.Sync(FileTables.ParquetAsync(path, options, async: false, default)), sortedBy);

    /// <inheritdoc cref="ScanParquet(string, ParquetDatasetOptions, string)"/>
    public static async Task<Query> ScanParquetAsync(string path, ParquetDatasetOptions? options = null, string? sortedBy = null, CancellationToken cancellationToken = default) =>
        Of(await FileTables.ParquetAsync(path, options, async: true, cancellationToken).ConfigureAwait(false), sortedBy);

    /// <summary>A query over the records of delimited text files (CSV, TSV). The types of the columns are inferred from the first records, unless the options say them (<see cref="CsvDatasetOptions"/>); <see cref="ScanCsv{T}"/> reads the values as the members' types, and guesses none.</summary>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as an <c>ORDER BY</c> of SQL says it, by columns alone: <c>"day, id DESC"</c>. It is believed without a look; see <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException"><paramref name="sortedBy"/> is no order by columns of the files.</exception>
    public static Query ScanCsv(string path, CsvDatasetOptions? options = null, string? sortedBy = null) => Of(DualMode.Sync(FileTables.CsvAsync(path, options, async: false, default)), sortedBy);

    /// <inheritdoc cref="ScanCsv(string, CsvDatasetOptions, string)"/>
    public static async Task<Query> ScanCsvAsync(string path, CsvDatasetOptions? options = null, string? sortedBy = null, CancellationToken cancellationToken = default) =>
        Of(await FileTables.CsvAsync(path, options, async: true, cancellationToken).ConfigureAwait(false), sortedBy);

    /// <summary>A query over the records of JSON files. The columns and their types are inferred from the first records, unless the options say them (<see cref="JsonDatasetOptions"/>); <see cref="ScanJson{T}"/> reads the values as the members' types, and guesses none.</summary>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as an <c>ORDER BY</c> of SQL says it, by columns alone: <c>"day, id DESC"</c>. It is believed without a look; see <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException"><paramref name="sortedBy"/> is no order by columns of the files.</exception>
    public static Query ScanJson(string path, JsonDatasetOptions? options = null, string? sortedBy = null) => Of(DualMode.Sync(FileTables.JsonAsync(path, options, async: false, default)), sortedBy);

    /// <inheritdoc cref="ScanJson(string, JsonDatasetOptions, string)"/>
    public static async Task<Query> ScanJsonAsync(string path, JsonDatasetOptions? options = null, string? sortedBy = null, CancellationToken cancellationToken = default) =>
        Of(await FileTables.JsonAsync(path, options, async: true, cancellationToken).ConfigureAwait(false), sortedBy);

    /// <summary>A query over the rows of Arrow IPC (Feather) files.</summary>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as an <c>ORDER BY</c> of SQL says it, by columns alone: <c>"day, id DESC"</c>. It is believed without a look; see <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException"><paramref name="sortedBy"/> is no order by columns of the files.</exception>
    public static Query ScanIpc(string path, IpcDatasetOptions? options = null, string? sortedBy = null) => Of(DualMode.Sync(FileTables.IpcAsync(path, options, async: false, default)), sortedBy);

    /// <inheritdoc cref="ScanIpc(string, IpcDatasetOptions, string)"/>
    public static async Task<Query> ScanIpcAsync(string path, IpcDatasetOptions? options = null, string? sortedBy = null, CancellationToken cancellationToken = default) =>
        Of(await FileTables.IpcAsync(path, options, async: true, cancellationToken).ConfigureAwait(false), sortedBy);

    /// <summary>A query over the rows of ORC files.</summary>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as an <c>ORDER BY</c> of SQL says it, by columns alone: <c>"day, id DESC"</c>. It is believed without a look; see <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException"><paramref name="sortedBy"/> is no order by columns of the files.</exception>
    public static Query ScanOrc(string path, OrcDatasetOptions? options = null, string? sortedBy = null) => Of(DualMode.Sync(FileTables.OrcAsync(path, options, async: false, default)), sortedBy);

    /// <inheritdoc cref="ScanOrc(string, OrcDatasetOptions, string)"/>
    public static async Task<Query> ScanOrcAsync(string path, OrcDatasetOptions? options = null, string? sortedBy = null, CancellationToken cancellationToken = default) =>
        Of(await FileTables.OrcAsync(path, options, async: true, cancellationToken).ConfigureAwait(false), sortedBy);

    /// <summary>A query over the records of Avro files.</summary>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as an <c>ORDER BY</c> of SQL says it, by columns alone: <c>"day, id DESC"</c>. It is believed without a look; see <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException"><paramref name="sortedBy"/> is no order by columns of the files.</exception>
    public static Query ScanAvro(string path, AvroDatasetOptions? options = null, string? sortedBy = null) => Of(DualMode.Sync(FileTables.AvroAsync(path, options, async: false, default)), sortedBy);

    /// <inheritdoc cref="ScanAvro(string, AvroDatasetOptions, string)"/>
    public static async Task<Query> ScanAvroAsync(string path, AvroDatasetOptions? options = null, string? sortedBy = null, CancellationToken cancellationToken = default) =>
        Of(await FileTables.AvroAsync(path, options, async: true, cancellationToken).ConfigureAwait(false), sortedBy);

    private static Query Of(IBatchSource table, string? sortedBy) =>
        new(SqlFrontend.Table(table.Name, LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), table.Schema), [SourceBinding.NewTable(sortedBy is null ? table : new OrderedBatchSource(table, SqlFrontend.Order(table.Schema, sortedBy)))]));

    private static Query<T> Of<T>(IBatchSource table, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy) => new(new QueryProvider(StoredOrder.Of(table, sortedBy), null), null);
}
