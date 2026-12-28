using Kaminari.Inazuma;
using Kaminari.Inazuma.Files;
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
/// The columns are found by the names of the row type's members (its public properties), ignoring case where none is equal, and underscores where
/// that finds none either and one column is meant (<c>sale_id</c> for <c>SaleId</c>); <c>[JsonPropertyName]</c> gives a member another name: <c>record Sale([property: JsonPropertyName("sale_id")] long Id, double Price)</c>. The directory <c>year=2024</c> is a column too, for a member <c>int Year</c>. Those no member names are not read, and of the others a query reads the ones it needs.
/// A <c>Scan</c> method lists the files and reads what tells their columns, no rows: that a path has no files, a member no
/// column, or one whose values it cannot hold (a column of <c>double</c> for a member of <c>int</c>) is told there. Whole numbers are read into any
/// member of whole numbers, a column of <c>long</c> into an <c>int</c>: a number beyond its range fails the query that reads it (<see cref="OverflowException"/>), and so does a null for a member that holds none.
/// </para>
/// <para>
/// The files are those there were when the query was made; their rows are read each time it runs. There is nothing to dispose.
/// </para>
/// </remarks>
public static class Query
{
    /// <summary>A query over the rows of Parquet files. An order the files declare of their rows is trusted.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="ArgumentException">A member of <typeparamref name="T"/> has no column, or one whose values it cannot hold.</exception>
    public static Query<T> ScanParquet<T>(string path, ParquetDatasetOptions? options = null) => Of<T>(DualMode.Sync(FileTables.ParquetAsync<T>(path, options, async: false, default)));

    /// <inheritdoc cref="ScanParquet{T}(string, ParquetDatasetOptions?)"/>
    public static async Task<Query<T>> ScanParquetAsync<T>(string path, ParquetDatasetOptions? options = null, CancellationToken cancellationToken = default) =>
        Of<T>(await FileTables.ParquetAsync<T>(path, options, async: true, cancellationToken).ConfigureAwait(false));

    /// <summary>A query over the records of delimited text files (CSV, TSV), whose values are read as the members' types: none is guessed. The options say how they are written (<c>new() { Separator = ';', Encoding = 932 }</c>; header, null values, ...), and whether a value that is none of its member's type fails the query, as it does by default, or reads null (<see cref="CsvDatasetOptions.IgnoreErrors"/>); files without a header have the columns <c>column_1</c>, <c>column_2</c>, ..., or those of a <c>Schema</c> given.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="ArgumentException">A member of <typeparamref name="T"/> has no column.</exception>
    /// <exception cref="NotSupportedException">A member CSV cannot hold (a list, a record).</exception>
    public static Query<T> ScanCsv<T>(string path, CsvDatasetOptions? options = null) => Of<T>(DualMode.Sync(FileTables.CsvAsync<T>(path, options, async: false, default)));

    /// <inheritdoc cref="ScanCsv{T}(string, CsvDatasetOptions?)"/>
    public static async Task<Query<T>> ScanCsvAsync<T>(string path, CsvDatasetOptions? options = null, CancellationToken cancellationToken = default) =>
        Of<T>(await FileTables.CsvAsync<T>(path, options, async: true, cancellationToken).ConfigureAwait(false));

    /// <summary>A query over the records of JSON files, an object a line or, with <see cref="JsonDatasetOptions.Format"/>, a document each. The values are read as the members' types; one that is none of its member's fails the query, or reads null (<see cref="JsonDatasetOptions.IgnoreErrors"/>). A field a record lacks is null; only where not one member is a field of the first records is that told here.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="ArgumentException">Not one member of <typeparamref name="T"/> is a field of the files.</exception>
    public static Query<T> ScanJson<T>(string path, JsonDatasetOptions? options = null) => Of<T>(DualMode.Sync(FileTables.JsonAsync<T>(path, options, async: false, default)));

    /// <inheritdoc cref="ScanJson{T}(string, JsonDatasetOptions?)"/>
    public static async Task<Query<T>> ScanJsonAsync<T>(string path, JsonDatasetOptions? options = null, CancellationToken cancellationToken = default) =>
        Of<T>(await FileTables.JsonAsync<T>(path, options, async: true, cancellationToken).ConfigureAwait(false));

    /// <summary>A query over the rows of Arrow IPC (Feather) files.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="ArgumentException">A member of <typeparamref name="T"/> has no column, or one whose values it cannot hold.</exception>
    public static Query<T> ScanIpc<T>(string path, IpcDatasetOptions? options = null) => Of<T>(DualMode.Sync(FileTables.IpcAsync<T>(path, options, async: false, default)));

    /// <inheritdoc cref="ScanIpc{T}(string, IpcDatasetOptions?)"/>
    public static async Task<Query<T>> ScanIpcAsync<T>(string path, IpcDatasetOptions? options = null, CancellationToken cancellationToken = default) =>
        Of<T>(await FileTables.IpcAsync<T>(path, options, async: true, cancellationToken).ConfigureAwait(false));

    /// <summary>A query over the rows of ORC files.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="ArgumentException">A member of <typeparamref name="T"/> has no column, or one whose values it cannot hold.</exception>
    public static Query<T> ScanOrc<T>(string path, OrcDatasetOptions? options = null) => Of<T>(DualMode.Sync(FileTables.OrcAsync<T>(path, options, async: false, default)));

    /// <inheritdoc cref="ScanOrc{T}(string, OrcDatasetOptions?)"/>
    public static async Task<Query<T>> ScanOrcAsync<T>(string path, OrcDatasetOptions? options = null, CancellationToken cancellationToken = default) =>
        Of<T>(await FileTables.OrcAsync<T>(path, options, async: true, cancellationToken).ConfigureAwait(false));

    /// <summary>A query over the records of Avro files.</summary>
    /// <typeparam name="T">The type of the rows: a record, class or struct with a member for each column wanted.</typeparam>
    /// <param name="path">A file, a directory or a glob.</param>
    /// <param name="options">How the files are found and their columns read; null for the defaults.</param>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="ArgumentException">A member of <typeparamref name="T"/> has no column, or one whose values it cannot hold.</exception>
    public static Query<T> ScanAvro<T>(string path, AvroDatasetOptions? options = null) => Of<T>(DualMode.Sync(FileTables.AvroAsync<T>(path, options, async: false, default)));

    /// <inheritdoc cref="ScanAvro{T}(string, AvroDatasetOptions?)"/>
    public static async Task<Query<T>> ScanAvroAsync<T>(string path, AvroDatasetOptions? options = null, CancellationToken cancellationToken = default) =>
        Of<T>(await FileTables.AvroAsync<T>(path, options, async: true, cancellationToken).ConfigureAwait(false));

    private static Query<T> Of<T>(IBatchSource table) => new(new QueryProvider(table, null), null);
}
