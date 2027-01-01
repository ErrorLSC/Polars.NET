using System.ComponentModel;
using System.Diagnostics.CodeAnalysis;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Files;
using Kaminari.Inazuma.Lakehouse;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Excel;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Files.Parquet;

namespace Kaminari;

/// <summary>
/// Queries over files and rows in memory, run by the managed engine: <c>Query.ScanParquet&lt;Sale&gt;("sales/*.parquet").Where(s => s.Amount > 100).ToList()</c>.
/// A path names a file, a directory (every file below it; its <c>key=value</c> directories are columns) or a glob (<c>*</c>, <c>?</c>,
/// <c>[...]</c>, <c>**</c>), local or a URL; the options say the rest, another store among it. <see cref="ScanRows{T}"/> is over rows in memory.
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
/// A query is a statement: each time it runs the files are looked for anew, those written since read again, and where their columns are others it is planned over those. Rows that are to stay as they are now are
/// a frame (<see cref="ToDataFrame"/>). There is nothing to dispose.
/// </para>
/// <para>
/// Who knows the order the rows are stored in, all files' one after the other by their paths, says it with <c>sortedBy</c>: <c>Query.ScanCsv&lt;Entry&gt;("logs/*.csv", sortedBy: rows => rows.OrderBy(r => r.Time))</c>.
/// A query then need not sort them by it, reads the last ones from the end where the format has one, joins by it and groups by it as the rows come. It is believed without a
/// look, in place of an order the files declare: where the rows do not come so, results are wrong.
/// </para>
/// </remarks>
public sealed partial class Query
{
    /// <summary>
    /// A query over rows in memory, whose steps (<c>Where</c>, <c>Select</c>, <c>GroupBy</c>, <c>Join</c>, ...) or SQL (<see cref="Kaminari.Sql.SqlCatalog"/>) the managed engine runs when the
    /// query's rows are asked for. A record, class or struct gives one column for each of its public readable properties; any other type one column named <c>value</c>.
    /// <c>rows.AsQuery()</c> of <c>Kaminari.Linq</c> is the same.
    /// <para>
    /// The rows are not enumerated here, and not held: each run of a query enumerates them once for each time the query
    /// reads them (a query that joins them with themselves enumerates twice, perhaps at the same time), on threads of the
    /// engine's, and what the enumeration throws is the run's failure.
    /// </para>
    /// </summary>
    /// <param name="rows">The rows; a query is given back as it is.</param>
    /// <param name="sortedBy">The order the rows come in, as the query that would sort them so: <c>rows => rows.OrderBy(r => r.Day)</c>. It is believed without a look; see <see cref="Query"/>.</param>
    /// <exception cref="ArgumentException"><paramref name="sortedBy"/> is more than an order by members of the rows, or the rows are a query's.</exception>
    /// <exception cref="NotSupportedException">The type of the rows has no columns (one that contains itself).</exception>
    public static Query<T> ScanRows<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(IEnumerable<T> rows, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null)
    {
        ArgumentNullException.ThrowIfNull(rows);
        if (rows is DataFrame<T> frame) return sortedBy is null ? frame.Query : Of(frame.Table, sortedBy);
        if (rows is not Query<T> query) return Of(new RowsSource<T>(rows), sortedBy);
        return sortedBy is null ? query : throw new ArgumentException("The rows are a query's, which gives them in the order its steps make: sort them with OrderBy.", nameof(rows));
    }

    // A text is a sequence of characters, and would be taken as rows: the compiler tells who meant a path.
    internal const string TextIsNoRows = "A text is no rows. Files are read by their format: Query.ScanParquet(path), ScanCsv(path), ScanJson(path), ... Where its characters are the rows, name their type: <char>.";

    /// <summary>Not to be called: files are read by <see cref="ScanParquet(string, ParquetDatasetOptions, string)"/> and its like.</summary>
    [Obsolete(TextIsNoRows, error: true), EditorBrowsable(EditorBrowsableState.Never)]
    public static Query ScanRows(string path, string? sortedBy = null) => throw new NotSupportedException(TextIsNoRows);

    /// <summary>A query over the rows of Parquet files. An order the files declare of their rows is trusted.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as the query that would sort them so: <c>rows => rows.OrderBy(r => r.Day)</c>. See <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="ArgumentException">A member of <typeparamref name="T"/> has no column, or one whose values it cannot hold.</exception>
    public static Query<T> ScanParquet<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, ParquetDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null) => DualMode.Sync(ParquetAsync(path, options, sortedBy, async: false, default));

    /// <inheritdoc cref="ScanParquet{T}(string, ParquetDatasetOptions, Func{IQueryable{T}, IOrderedQueryable{T}})"/>
    public static async Task<Query<T>> ScanParquetAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, ParquetDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null, CancellationToken cancellationToken = default) =>
        await ParquetAsync(path, options, sortedBy, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>A query over the records of delimited text files (CSV, TSV), whose values are read as the members' types: none is guessed. The options say how they are written (<c>new() { Separator = ';', Encoding = 932 }</c>; header, null values, ...), and whether a value that is none of its member's type fails the query, as it does by default, or reads null (<see cref="CsvDatasetOptions.IgnoreErrors"/>); files without a header have the columns <c>column_1</c>, <c>column_2</c>, ..., or those of a <c>Schema</c> given.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as the query that would sort them so: <c>rows => rows.OrderBy(r => r.Day)</c>. See <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="ArgumentException">A member of <typeparamref name="T"/> has no column.</exception>
    /// <exception cref="NotSupportedException">A member CSV cannot hold (a list, a record).</exception>
    public static Query<T> ScanCsv<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, CsvDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null) => DualMode.Sync(CsvAsync(path, options, sortedBy, async: false, default));

    /// <inheritdoc cref="ScanCsv{T}(string, CsvDatasetOptions, Func{IQueryable{T}, IOrderedQueryable{T}})"/>
    public static async Task<Query<T>> ScanCsvAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, CsvDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null, CancellationToken cancellationToken = default) =>
        await CsvAsync(path, options, sortedBy, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>A query over the records of JSON files, an object a line or, with <see cref="JsonDatasetOptions.Format"/>, a document each. The values are read as the members' types; one that is none of its member's fails the query, or reads null (<see cref="JsonDatasetOptions.IgnoreErrors"/>). A field a record lacks is null; only where not one member is a field of the first records is that told here.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as the query that would sort them so: <c>rows => rows.OrderBy(r => r.Day)</c>. See <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="ArgumentException">Not one member of <typeparamref name="T"/> is a field of the files.</exception>
    public static Query<T> ScanJson<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, JsonDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null) => DualMode.Sync(JsonAsync(path, options, sortedBy, async: false, default));

    /// <inheritdoc cref="ScanJson{T}(string, JsonDatasetOptions, Func{IQueryable{T}, IOrderedQueryable{T}})"/>
    public static async Task<Query<T>> ScanJsonAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, JsonDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null, CancellationToken cancellationToken = default) =>
        await JsonAsync(path, options, sortedBy, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>A query over the rows of Arrow IPC (Feather) files.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as the query that would sort them so: <c>rows => rows.OrderBy(r => r.Day)</c>. See <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="ArgumentException">A member of <typeparamref name="T"/> has no column, or one whose values it cannot hold.</exception>
    public static Query<T> ScanIpc<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, IpcDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null) => DualMode.Sync(IpcAsync(path, options, sortedBy, async: false, default));

    /// <inheritdoc cref="ScanIpc{T}(string, IpcDatasetOptions, Func{IQueryable{T}, IOrderedQueryable{T}})"/>
    public static async Task<Query<T>> ScanIpcAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, IpcDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null, CancellationToken cancellationToken = default) =>
        await IpcAsync(path, options, sortedBy, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>A query over the rows of ORC files.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as the query that would sort them so: <c>rows => rows.OrderBy(r => r.Day)</c>. See <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="ArgumentException">A member of <typeparamref name="T"/> has no column, or one whose values it cannot hold.</exception>
    public static Query<T> ScanOrc<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, OrcDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null) => DualMode.Sync(OrcAsync(path, options, sortedBy, async: false, default));

    /// <inheritdoc cref="ScanOrc{T}(string, OrcDatasetOptions, Func{IQueryable{T}, IOrderedQueryable{T}})"/>
    public static async Task<Query<T>> ScanOrcAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, OrcDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null, CancellationToken cancellationToken = default) =>
        await OrcAsync(path, options, sortedBy, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>A query over the records of Avro files.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as the query that would sort them so: <c>rows => rows.OrderBy(r => r.Day)</c>. See <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="ArgumentException">A member of <typeparamref name="T"/> has no column, or one whose values it cannot hold.</exception>
    public static Query<T> ScanAvro<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, AvroDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null) => DualMode.Sync(AvroAsync(path, options, sortedBy, async: false, default));

    /// <inheritdoc cref="ScanAvro{T}(string, AvroDatasetOptions, Func{IQueryable{T}, IOrderedQueryable{T}})"/>
    public static async Task<Query<T>> ScanAvroAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, AvroDatasetOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null, CancellationToken cancellationToken = default) =>
        await AvroAsync(path, options, sortedBy, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// A query over the rows of one sheet of an Excel or OpenDocument workbook (<c>.xlsx</c>, <c>.xlsb</c>, <c>.xls</c>, <c>.ods</c>): the first one unless the options name another
    /// (<see cref="ExcelReadOptions.SheetName"/>) or a table (<see cref="ExcelReadOptions.TableName"/>). The values are read as the members' types: a cell that is none of its member's fails the query that reads it, by the
    /// cell's name. Each run reads the sheet from its first row, whatever a filter keeps.
    /// </summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">A workbook's file on this machine; one, not a directory or a glob.</param>
    /// <param name="options">Which sheet is read, and how; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as the query that would sort them so: <c>rows => rows.OrderBy(r => r.Day)</c>. See <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">There is no such file.</exception>
    /// <exception cref="ArgumentException">A member of <typeparamref name="T"/> has no column, or the workbook no such sheet or table.</exception>
    /// <exception cref="NotSupportedException">A member a cell cannot hold (a list, a record).</exception>
    public static Query<T> ScanExcel<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, ExcelReadOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null) => DualMode.Sync(ExcelAsync(path, options, sortedBy, async: false, default));

    /// <inheritdoc cref="ScanExcel{T}(string, ExcelReadOptions, Func{IQueryable{T}, IOrderedQueryable{T}})"/>
    public static async Task<Query<T>> ScanExcelAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, ExcelReadOptions? options = null, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null, CancellationToken cancellationToken = default) =>
        await ExcelAsync(path, options, sortedBy, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// A query over the rows of a Delta table: each run reads the newest version there is then, unless the options name one. The files that the table's log rules out by the query's
    /// filters, by their partition values or statistics, are not opened.
    /// </summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">The table's directory, which holds its log (<c>_delta_log</c>), on this machine.</param>
    /// <param name="options">Which version is read; null for the newest.</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Delta.DeltaTableNotFoundException">There is no Delta table.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Delta.DeltaException">There is no such version, or the table's log is damaged or asks for what is not supported.</exception>
    /// <exception cref="ArgumentException">A member of <typeparamref name="T"/> has no column, or one whose values it cannot hold; or the options name both a version and a time.</exception>
    /// <exception cref="NotSupportedException">The table has a column of a type that is not read yet (<c>VARIANT</c>), or is in an object store.</exception>
    public static Query<T> ScanDelta<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, DeltaOptions? options = null) => DualMode.Sync(DeltaAsync<T>(path, options, async: false, default));

    /// <inheritdoc cref="ScanDelta{T}(string, DeltaOptions)"/>
    public static async Task<Query<T>> ScanDeltaAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, DeltaOptions? options = null, CancellationToken cancellationToken = default) =>
        await DeltaAsync<T>(path, options, async: true, cancellationToken).ConfigureAwait(false);

    // Without a row type: every column of the files, under its name and in its type.

    /// <summary>
    /// A query over the rows of a Delta table: each run reads the newest version there is then, unless the options name one. The files that the table's log rules out by the query's
    /// filters, by their partition values or statistics, are not opened.
    /// </summary>
    /// <param name="path">The table's directory, which holds its log (<c>_delta_log</c>), on this machine.</param>
    /// <param name="options">Which version is read; null for the newest.</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Delta.DeltaTableNotFoundException">There is no Delta table.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Delta.DeltaException">There is no such version, or the table's log is damaged or asks for what is not supported.</exception>
    /// <exception cref="ArgumentException">The options name both a version and a time.</exception>
    /// <exception cref="NotSupportedException">The table has a column of a type that is not read yet (<c>VARIANT</c>), or is in an object store.</exception>
    public static Query ScanDelta(string path, DeltaOptions? options = null) => DualMode.Sync(DeltaAsync(path, options, async: false, default));

    /// <inheritdoc cref="ScanDelta(string, DeltaOptions)"/>
    public static async Task<Query> ScanDeltaAsync(string path, DeltaOptions? options = null, CancellationToken cancellationToken = default) =>
        await DeltaAsync(path, options, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>A query over the rows of Parquet files. An order the files declare of their rows is trusted.</summary>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as an <c>ORDER BY</c> of SQL says it, by columns alone: <c>"day, id DESC"</c>. It is believed without a look; see <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException"><paramref name="sortedBy"/> is no order by columns of the files.</exception>
    public static Query ScanParquet(string path, ParquetDatasetOptions? options = null, string? sortedBy = null) => DualMode.Sync(ParquetAsync(path, options, sortedBy, async: false, default));

    /// <inheritdoc cref="ScanParquet(string, ParquetDatasetOptions, string)"/>
    public static async Task<Query> ScanParquetAsync(string path, ParquetDatasetOptions? options = null, string? sortedBy = null, CancellationToken cancellationToken = default) =>
        await ParquetAsync(path, options, sortedBy, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>A query over the records of delimited text files (CSV, TSV). The types of the columns are inferred from the first records, a column with a code such as <c>0001</c> in them as text, unless the options say them (<see cref="CsvDatasetOptions.SchemaOverrides"/>); <see cref="ScanCsv{T}"/> reads the values as the members' types, and guesses none.</summary>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as an <c>ORDER BY</c> of SQL says it, by columns alone: <c>"day, id DESC"</c>. It is believed without a look; see <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException"><paramref name="sortedBy"/> is no order by columns of the files.</exception>
    public static Query ScanCsv(string path, CsvDatasetOptions? options = null, string? sortedBy = null) => DualMode.Sync(CsvAsync(path, options, sortedBy, async: false, default));

    /// <inheritdoc cref="ScanCsv(string, CsvDatasetOptions, string)"/>
    public static async Task<Query> ScanCsvAsync(string path, CsvDatasetOptions? options = null, string? sortedBy = null, CancellationToken cancellationToken = default) =>
        await CsvAsync(path, options, sortedBy, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>A query over the records of JSON files. The columns and their types are inferred from the first records, unless the options say them (<see cref="JsonDatasetOptions"/>); <see cref="ScanJson{T}"/> reads the values as the members' types, and guesses none.</summary>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as an <c>ORDER BY</c> of SQL says it, by columns alone: <c>"day, id DESC"</c>. It is believed without a look; see <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException"><paramref name="sortedBy"/> is no order by columns of the files.</exception>
    public static Query ScanJson(string path, JsonDatasetOptions? options = null, string? sortedBy = null) => DualMode.Sync(JsonAsync(path, options, sortedBy, async: false, default));

    /// <inheritdoc cref="ScanJson(string, JsonDatasetOptions, string)"/>
    public static async Task<Query> ScanJsonAsync(string path, JsonDatasetOptions? options = null, string? sortedBy = null, CancellationToken cancellationToken = default) =>
        await JsonAsync(path, options, sortedBy, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>A query over the rows of Arrow IPC (Feather) files.</summary>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as an <c>ORDER BY</c> of SQL says it, by columns alone: <c>"day, id DESC"</c>. It is believed without a look; see <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException"><paramref name="sortedBy"/> is no order by columns of the files.</exception>
    public static Query ScanIpc(string path, IpcDatasetOptions? options = null, string? sortedBy = null) => DualMode.Sync(IpcAsync(path, options, sortedBy, async: false, default));

    /// <inheritdoc cref="ScanIpc(string, IpcDatasetOptions, string)"/>
    public static async Task<Query> ScanIpcAsync(string path, IpcDatasetOptions? options = null, string? sortedBy = null, CancellationToken cancellationToken = default) =>
        await IpcAsync(path, options, sortedBy, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>A query over the rows of ORC files.</summary>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as an <c>ORDER BY</c> of SQL says it, by columns alone: <c>"day, id DESC"</c>. It is believed without a look; see <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException"><paramref name="sortedBy"/> is no order by columns of the files.</exception>
    public static Query ScanOrc(string path, OrcDatasetOptions? options = null, string? sortedBy = null) => DualMode.Sync(OrcAsync(path, options, sortedBy, async: false, default));

    /// <inheritdoc cref="ScanOrc(string, OrcDatasetOptions, string)"/>
    public static async Task<Query> ScanOrcAsync(string path, OrcDatasetOptions? options = null, string? sortedBy = null, CancellationToken cancellationToken = default) =>
        await OrcAsync(path, options, sortedBy, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>A query over the records of Avro files.</summary>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as an <c>ORDER BY</c> of SQL says it, by columns alone: <c>"day, id DESC"</c>. It is believed without a look; see <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException"><paramref name="sortedBy"/> is no order by columns of the files.</exception>
    public static Query ScanAvro(string path, AvroDatasetOptions? options = null, string? sortedBy = null) => DualMode.Sync(AvroAsync(path, options, sortedBy, async: false, default));

    /// <inheritdoc cref="ScanAvro(string, AvroDatasetOptions, string)"/>
    public static async Task<Query> ScanAvroAsync(string path, AvroDatasetOptions? options = null, string? sortedBy = null, CancellationToken cancellationToken = default) =>
        await AvroAsync(path, options, sortedBy, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// A query over the rows of one sheet of an Excel or OpenDocument workbook (<c>.xlsx</c>, <c>.xlsb</c>, <c>.xls</c>, <c>.ods</c>): the first one unless the options name another
    /// (<see cref="ExcelReadOptions.SheetName"/>) or a table (<see cref="ExcelReadOptions.TableName"/>). The types of the columns are inferred from the first rows, unless the options say them
    /// (<see cref="ExcelReadOptions.SchemaOverrides"/>); a later cell that does not fit fails the query that reads it. Each run reads the sheet from its first row, whatever a filter keeps.
    /// </summary>
    /// <param name="path">A workbook's file on this machine; one, not a directory or a glob.</param>
    /// <param name="options">Which sheet is read, and how; null for the defaults.</param>
    /// <param name="sortedBy">The order the rows are stored in, as an <c>ORDER BY</c> of SQL says it, by columns alone: <c>"day, id DESC"</c>. It is believed without a look; see <see cref="Query"/>.</param>
    /// <exception cref="FileNotFoundException">There is no such file.</exception>
    /// <exception cref="ArgumentException">The workbook has no such sheet, table or column.</exception>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException"><paramref name="sortedBy"/> is no order by columns of the sheet.</exception>
    public static Query ScanExcel(string path, ExcelReadOptions? options = null, string? sortedBy = null) => DualMode.Sync(ExcelAsync(path, options, sortedBy, async: false, default));

    /// <inheritdoc cref="ScanExcel(string, ExcelReadOptions, string)"/>
    public static async Task<Query> ScanExcelAsync(string path, ExcelReadOptions? options = null, string? sortedBy = null, CancellationToken cancellationToken = default) =>
        await ExcelAsync(path, options, sortedBy, async: true, cancellationToken).ConfigureAwait(false);

    // The files of each format, looked up anew each time the query runs.

    private static ValueTask<Query<T>> ParquetAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, ParquetDatasetOptions? options, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy, bool async, CancellationToken cancellationToken) =>
        OfAsync<T, FileTable>(FileTable.OpenAsync(path, options ?? new(), async (o, a, ct) => StoredOrder.Of(await FileTables.ParquetAsync<T>(path, o, a, ct).ConfigureAwait(false), sortedBy), async, cancellationToken));

    private static ValueTask<Query> ParquetAsync(string path, ParquetDatasetOptions? options, string? sortedBy, bool async, CancellationToken cancellationToken) =>
        OfAsync(FileTable.OpenAsync(path, options ?? new(), async (o, a, ct) => Ordered(await FileTables.ParquetAsync(path, o, a, ct).ConfigureAwait(false), sortedBy), async, cancellationToken));

    private static ValueTask<Query<T>> CsvAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, CsvDatasetOptions? options, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy, bool async, CancellationToken cancellationToken) =>
        OfAsync<T, FileTable>(FileTable.OpenAsync(path, options ?? new(), async (o, a, ct) => StoredOrder.Of(await FileTables.CsvAsync<T>(path, o, a, ct).ConfigureAwait(false), sortedBy), async, cancellationToken));

    private static ValueTask<Query> CsvAsync(string path, CsvDatasetOptions? options, string? sortedBy, bool async, CancellationToken cancellationToken) =>
        OfAsync(FileTable.OpenAsync(path, options ?? new(), async (o, a, ct) => Ordered(await FileTables.CsvAsync(path, o, a, ct).ConfigureAwait(false), sortedBy), async, cancellationToken));

    private static ValueTask<Query<T>> JsonAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, JsonDatasetOptions? options, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy, bool async, CancellationToken cancellationToken) =>
        OfAsync<T, FileTable>(FileTable.OpenAsync(path, options ?? new(), async (o, a, ct) => StoredOrder.Of(await FileTables.JsonAsync<T>(path, o, a, ct).ConfigureAwait(false), sortedBy), async, cancellationToken));

    private static ValueTask<Query> JsonAsync(string path, JsonDatasetOptions? options, string? sortedBy, bool async, CancellationToken cancellationToken) =>
        OfAsync(FileTable.OpenAsync(path, options ?? new(), async (o, a, ct) => Ordered(await FileTables.JsonAsync(path, o, a, ct).ConfigureAwait(false), sortedBy), async, cancellationToken));

    private static ValueTask<Query<T>> IpcAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, IpcDatasetOptions? options, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy, bool async, CancellationToken cancellationToken) =>
        OfAsync<T, FileTable>(FileTable.OpenAsync(path, options ?? new(), async (o, a, ct) => StoredOrder.Of(await FileTables.IpcAsync<T>(path, o, a, ct).ConfigureAwait(false), sortedBy), async, cancellationToken));

    private static ValueTask<Query> IpcAsync(string path, IpcDatasetOptions? options, string? sortedBy, bool async, CancellationToken cancellationToken) =>
        OfAsync(FileTable.OpenAsync(path, options ?? new(), async (o, a, ct) => Ordered(await FileTables.IpcAsync(path, o, a, ct).ConfigureAwait(false), sortedBy), async, cancellationToken));

    private static ValueTask<Query<T>> OrcAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, OrcDatasetOptions? options, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy, bool async, CancellationToken cancellationToken) =>
        OfAsync<T, FileTable>(FileTable.OpenAsync(path, options ?? new(), async (o, a, ct) => StoredOrder.Of(await FileTables.OrcAsync<T>(path, o, a, ct).ConfigureAwait(false), sortedBy), async, cancellationToken));

    private static ValueTask<Query> OrcAsync(string path, OrcDatasetOptions? options, string? sortedBy, bool async, CancellationToken cancellationToken) =>
        OfAsync(FileTable.OpenAsync(path, options ?? new(), async (o, a, ct) => Ordered(await FileTables.OrcAsync(path, o, a, ct).ConfigureAwait(false), sortedBy), async, cancellationToken));

    private static ValueTask<Query<T>> AvroAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, AvroDatasetOptions? options, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy, bool async, CancellationToken cancellationToken) =>
        OfAsync<T, FileTable>(FileTable.OpenAsync(path, options ?? new(), async (o, a, ct) => StoredOrder.Of(await FileTables.AvroAsync<T>(path, o, a, ct).ConfigureAwait(false), sortedBy), async, cancellationToken));

    private static ValueTask<Query> AvroAsync(string path, AvroDatasetOptions? options, string? sortedBy, bool async, CancellationToken cancellationToken) =>
        OfAsync(FileTable.OpenAsync(path, options ?? new(), async (o, a, ct) => Ordered(await FileTables.AvroAsync(path, o, a, ct).ConfigureAwait(false), sortedBy), async, cancellationToken));

    private static ValueTask<Query<T>> ExcelAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, ExcelReadOptions? options, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy, bool async, CancellationToken cancellationToken) =>
        OfAsync<T, FileTable>(FileTable.OpenAsync(path, async (a, ct) => StoredOrder.Of(await FileTables.ExcelAsync<T>(path, options, a, ct).ConfigureAwait(false), sortedBy), async, cancellationToken));

    private static ValueTask<Query> ExcelAsync(string path, ExcelReadOptions? options, string? sortedBy, bool async, CancellationToken cancellationToken) =>
        OfAsync(FileTable.OpenAsync(path, async (a, ct) => Ordered(await FileTables.ExcelAsync(path, options, a, ct).ConfigureAwait(false), sortedBy), async, cancellationToken));

    private static ValueTask<Query<T>> DeltaAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, DeltaOptions? options, bool async, CancellationToken cancellationToken)
    {
        Check(options);
        return OfAsync<T, DeltaTable>(DeltaTable.OpenAsync<T>(path, options?.Version, options?.AsOf, async, cancellationToken));
    }

    private static ValueTask<Query> DeltaAsync(string path, DeltaOptions? options, bool async, CancellationToken cancellationToken)
    {
        Check(options);
        return OfAsync(DeltaTable.OpenAsync(path, options?.Version, options?.AsOf, async, cancellationToken));
    }

    private static void Check(DeltaOptions? options)
    {
        if (options is { Version: not null, AsOf: not null }) throw new ArgumentException("A version is named by its number or by a time, not by both.", nameof(options));
        if (options is { Version: < 0 }) throw new ArgumentOutOfRangeException(nameof(options), options.Version, "Versions are numbered from 0.");
    }

    private static async ValueTask<Query<T>> OfAsync<T, TTable>(ValueTask<TTable> table) where TTable : OutsideTable => new(new QueryProvider(await table.ConfigureAwait(false), null), null);

    private static async ValueTask<Query> OfAsync<TTable>(ValueTask<TTable> files) where TTable : OutsideTable
    {
        TTable table = await files.ConfigureAwait(false);
        return new((PlannedTable)LiveTable.Of(() => TableAsk.Latest(table)));
    }

    internal static Query Of(IBatchSource table, string? sortedBy) => Of(Ordered(table, sortedBy));

    /// <summary>The rows of a table, or of the plan it stands for.</summary>
    internal static Query Of(ILogicalTableSource table) => new(table as PlannedTable ?? SqlFrontend.Table(table.Name, LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), table.Schema), [SourceBinding.NewTable(table)]));

    private static IBatchSource Ordered(IBatchSource table, string? sortedBy) => sortedBy is null ? table : new OrderedBatchSource(table, SqlFrontend.Order(table.Schema, sortedBy));

    private static Query<T> Of<T>(IBatchSource table, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy) => new(new QueryProvider(StoredOrder.Of(table, sortedBy), null), null);
}
