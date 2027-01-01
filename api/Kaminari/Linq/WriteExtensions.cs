using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Excel;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Parquet;

namespace Kaminari.Linq;

/// <summary>
/// The rows of a query written to files: <c>sales.Where(s => s.Year == 2026).OrderBy(s => s.Time).WriteParquet("sales-2026.parquet")</c>. Each method ends the query and runs it there
/// and then; the rows go from the engine to the file as they come, in the order <c>ToList()</c> has them, and no object is made of one.
/// <para>
/// The columns are the members of the rows, by their names or those <c>[JsonPropertyName]</c> gives, so that <c>Query.ScanParquet&lt;T&gt;</c> and its like read what was written; rows that are
/// one value each have the column <c>value</c>. A row that is null (of a <c>LeftJoin</c>, handed on as it is) is one of nulls. A <see cref="Guid"/> is a UUID, or text where the format has none,
/// an enum the names of its members.
/// </para>
/// <para>
/// A path names one file on this machine. <c>WriteParquetDataset</c> and its like write files under a directory or into a store, split by values, rows or size.
/// </para>
/// </summary>
public static class WriteExtensions
{
    /// <summary>Runs the query and writes its rows to a Parquet file, whole or not at all: a file there, also one the query reads, is replaced once the last row is written, and stays as it was where the run fails. Where the rows are known to come sorted by columns of theirs (<c>OrderBy</c>, <c>ORDER BY</c>), the file says so, unless the options name <see cref="ParquetWriteOptions.SortingColumns"/>, and a query over it need not sort them again.</summary>
    /// <param name="source">The query.</param>
    /// <param name="path">The file, on this machine; its directory is made where there is none.</param>
    /// <param name="options">How the file is written: <c>new() { Compression = Compression.Zstd(9) }</c>, row groups, encodings, ... Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public static long WriteParquet<T>(this IQueryable<T> source, string path, ParquetWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToPathAsync(DualMode.Sync(AsyncQueryExtensions.Of(source).PlannedAsync(false, CancellationToken.None)), new ParquetFiles(options), path, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteParquet{T}(IQueryable{T}, string, ParquetWriteOptions)"/>
    public static async Task<long> WriteParquetAsync<T>(this IQueryable<T> source, string path, ParquetWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToPathAsync(await AsyncQueryExtensions.Of(source).PlannedAsync(true, cancellationToken).ConfigureAwait(false), new ParquetFiles(options), path, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to a Parquet file in a stream, from where it stands; the stream stays open. Where the run fails, it holds a part.</summary>
    /// <param name="source">The query.</param>
    /// <param name="stream">The stream written to.</param>
    /// <param name="options">How the file is written: <c>new() { Compression = Compression.Zstd(9) }</c>, row groups, encodings, ... Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public static long WriteParquet<T>(this IQueryable<T> source, Stream stream, ParquetWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToStreamAsync(DualMode.Sync(AsyncQueryExtensions.Of(source).PlannedAsync(false, CancellationToken.None)), new ParquetFiles(options), stream, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteParquet{T}(IQueryable{T}, Stream, ParquetWriteOptions)"/>
    public static async Task<long> WriteParquetAsync<T>(this IQueryable<T> source, Stream stream, ParquetWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToStreamAsync(await AsyncQueryExtensions.Of(source).PlannedAsync(true, cancellationToken).ConfigureAwait(false), new ParquetFiles(options), stream, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Runs the query and writes its rows as Parquet files under a directory, or a prefix of a store: one file, or as <paramref name="dataset"/> says, one or more for each value of
    /// columns (<c>dataset: new() { PartitionBy = ["Year"] }</c>) and of so many rows or bytes at most. Files there already fail the write unless <see cref="DatasetWriteOptions.ExistingData"/> says what
    /// becomes of them. A write that fails leaves nothing of its own. Each file says the order of its rows, as <c>WriteParquet</c> has it.
    /// </summary>
    /// <param name="source">The query.</param>
    /// <param name="path">The directory, or the prefix in <see cref="DatasetWriteOptions.Store"/>.</param>
    /// <param name="options">How each file is written: compression, row groups, encodings, ... Null for the defaults.</param>
    /// <param name="dataset">Where the files go, how the rows are split among them, what becomes of files there. Null for the defaults.</param>
    /// <returns>The files written; none where the query has no rows.</returns>
    /// <exception cref="IOException">Files are there already.</exception>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public static DatasetWriteResult<ParquetWrittenFile> WriteParquetDataset<T>(this IQueryable<T> source, string path, ParquetWriteOptions? options = null, DatasetWriteOptions? dataset = null) =>
        DualMode.Sync(FileWrites.ToDatasetAsync(DualMode.Sync(AsyncQueryExtensions.Of(source).PlannedAsync(false, CancellationToken.None)), new ParquetFiles(options), path, dataset, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteParquetDataset{T}(IQueryable{T}, string, ParquetWriteOptions, DatasetWriteOptions)"/>
    public static async Task<DatasetWriteResult<ParquetWrittenFile>> WriteParquetDatasetAsync<T>(this IQueryable<T> source, string path, ParquetWriteOptions? options = null, DatasetWriteOptions? dataset = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToDatasetAsync(await AsyncQueryExtensions.Of(source).PlannedAsync(true, cancellationToken).ConfigureAwait(false), new ParquetFiles(options), path, dataset, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to a CSV file, whole or not at all: a file there, also one the query reads, is replaced once the last row is written, and stays as it was where the run fails. The first line names the columns. A path that ends in <c>.gz</c> or <c>.zst</c> is compressed so, unless the options name a compression.</summary>
    /// <param name="source">The query.</param>
    /// <param name="path">The file, on this machine; its directory is made where there is none.</param>
    /// <param name="options">How the text is written: <c>new() { Separator = ';' }</c>, quoting, formats, encoding, compression, ... Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column CSV has no place for (a list, a record, bytes), or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public static long WriteCsv<T>(this IQueryable<T> source, string path, CsvWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToPathAsync(DualMode.Sync(AsyncQueryExtensions.Of(source).PlannedAsync(false, CancellationToken.None)), new CsvFiles(options), path, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteCsv{T}(IQueryable{T}, string, CsvWriteOptions)"/>
    public static async Task<long> WriteCsvAsync<T>(this IQueryable<T> source, string path, CsvWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToPathAsync(await AsyncQueryExtensions.Of(source).PlannedAsync(true, cancellationToken).ConfigureAwait(false), new CsvFiles(options), path, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to a CSV file in a stream, from where it stands; the stream stays open. Where the run fails, it holds a part.</summary>
    /// <param name="source">The query.</param>
    /// <param name="stream">The stream written to.</param>
    /// <param name="options">How the text is written: <c>new() { Separator = ';' }</c>, quoting, formats, encoding, compression, ... Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column CSV has no place for (a list, a record, bytes), or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public static long WriteCsv<T>(this IQueryable<T> source, Stream stream, CsvWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToStreamAsync(DualMode.Sync(AsyncQueryExtensions.Of(source).PlannedAsync(false, CancellationToken.None)), new CsvFiles(options), stream, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteCsv{T}(IQueryable{T}, Stream, CsvWriteOptions)"/>
    public static async Task<long> WriteCsvAsync<T>(this IQueryable<T> source, Stream stream, CsvWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToStreamAsync(await AsyncQueryExtensions.Of(source).PlannedAsync(true, cancellationToken).ConfigureAwait(false), new CsvFiles(options), stream, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Runs the query and writes its rows as CSV files under a directory, or a prefix of a store: one file, or as <paramref name="dataset"/> says, one or more for each value of
    /// columns (<c>dataset: new() { PartitionBy = ["Year"] }</c>) and of so many rows or bytes at most. Files there already fail the write unless <see cref="DatasetWriteOptions.ExistingData"/> says what
    /// becomes of them. A write that fails leaves nothing of its own.
    /// </summary>
    /// <param name="source">The query.</param>
    /// <param name="path">The directory, or the prefix in <see cref="DatasetWriteOptions.Store"/>.</param>
    /// <param name="options">How the text of each is written: separator, quoting, formats, encoding, compression, ... Null for the defaults.</param>
    /// <param name="dataset">Where the files go, how the rows are split among them, what becomes of files there. Null for the defaults.</param>
    /// <returns>The files written; none where the query has no rows.</returns>
    /// <exception cref="IOException">Files are there already.</exception>
    /// <exception cref="NotSupportedException">A column CSV has no place for (a list, a record, bytes), or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public static DatasetWriteResult<DatasetWrittenFile> WriteCsvDataset<T>(this IQueryable<T> source, string path, CsvWriteOptions? options = null, DatasetWriteOptions? dataset = null) =>
        DualMode.Sync(FileWrites.ToDatasetAsync(DualMode.Sync(AsyncQueryExtensions.Of(source).PlannedAsync(false, CancellationToken.None)), new CsvFiles(options), path, dataset, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteCsvDataset{T}(IQueryable{T}, string, CsvWriteOptions, DatasetWriteOptions)"/>
    public static async Task<DatasetWriteResult<DatasetWrittenFile>> WriteCsvDatasetAsync<T>(this IQueryable<T> source, string path, CsvWriteOptions? options = null, DatasetWriteOptions? dataset = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToDatasetAsync(await AsyncQueryExtensions.Of(source).PlannedAsync(true, cancellationToken).ConfigureAwait(false), new CsvFiles(options), path, dataset, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to a JSON file, whole or not at all: a file there, also one the query reads, is replaced once the last row is written, and stays as it was where the run fails. Each row is an object on a line of its own (newline-delimited JSON), or one of an array with <see cref="JsonWriteOptions.Format"/>. A path that ends in <c>.gz</c> or <c>.zst</c> is compressed so, unless the options name a compression.</summary>
    /// <param name="source">The query.</param>
    /// <param name="path">The file, on this machine; its directory is made where there is none.</param>
    /// <param name="options">How the text is written: lines or a document, compression. Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public static long WriteJson<T>(this IQueryable<T> source, string path, JsonWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToPathAsync(DualMode.Sync(AsyncQueryExtensions.Of(source).PlannedAsync(false, CancellationToken.None)), new JsonFiles(options), path, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteJson{T}(IQueryable{T}, string, JsonWriteOptions)"/>
    public static async Task<long> WriteJsonAsync<T>(this IQueryable<T> source, string path, JsonWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToPathAsync(await AsyncQueryExtensions.Of(source).PlannedAsync(true, cancellationToken).ConfigureAwait(false), new JsonFiles(options), path, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to a JSON file in a stream, from where it stands; the stream stays open. Where the run fails, it holds a part.</summary>
    /// <param name="source">The query.</param>
    /// <param name="stream">The stream written to.</param>
    /// <param name="options">How the text is written: lines or a document, compression. Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public static long WriteJson<T>(this IQueryable<T> source, Stream stream, JsonWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToStreamAsync(DualMode.Sync(AsyncQueryExtensions.Of(source).PlannedAsync(false, CancellationToken.None)), new JsonFiles(options), stream, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteJson{T}(IQueryable{T}, Stream, JsonWriteOptions)"/>
    public static async Task<long> WriteJsonAsync<T>(this IQueryable<T> source, Stream stream, JsonWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToStreamAsync(await AsyncQueryExtensions.Of(source).PlannedAsync(true, cancellationToken).ConfigureAwait(false), new JsonFiles(options), stream, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Runs the query and writes its rows as JSON files under a directory, or a prefix of a store: one file, or as <paramref name="dataset"/> says, one or more for each value of
    /// columns (<c>dataset: new() { PartitionBy = ["Year"] }</c>) and of so many rows or bytes at most. Files there already fail the write unless <see cref="DatasetWriteOptions.ExistingData"/> says what
    /// becomes of them. A write that fails leaves nothing of its own.
    /// </summary>
    /// <param name="source">The query.</param>
    /// <param name="path">The directory, or the prefix in <see cref="DatasetWriteOptions.Store"/>.</param>
    /// <param name="options">How the text of each is written: lines or a document, compression. Null for the defaults.</param>
    /// <param name="dataset">Where the files go, how the rows are split among them, what becomes of files there. Null for the defaults.</param>
    /// <returns>The files written; none where the query has no rows.</returns>
    /// <exception cref="IOException">Files are there already.</exception>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public static DatasetWriteResult<DatasetWrittenFile> WriteJsonDataset<T>(this IQueryable<T> source, string path, JsonWriteOptions? options = null, DatasetWriteOptions? dataset = null) =>
        DualMode.Sync(FileWrites.ToDatasetAsync(DualMode.Sync(AsyncQueryExtensions.Of(source).PlannedAsync(false, CancellationToken.None)), new JsonFiles(options), path, dataset, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteJsonDataset{T}(IQueryable{T}, string, JsonWriteOptions, DatasetWriteOptions)"/>
    public static async Task<DatasetWriteResult<DatasetWrittenFile>> WriteJsonDatasetAsync<T>(this IQueryable<T> source, string path, JsonWriteOptions? options = null, DatasetWriteOptions? dataset = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToDatasetAsync(await AsyncQueryExtensions.Of(source).PlannedAsync(true, cancellationToken).ConfigureAwait(false), new JsonFiles(options), path, dataset, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to an Arrow IPC (Feather) file, whole or not at all: a file there, also one the query reads, is replaced once the last row is written, and stays as it was where the run fails.</summary>
    /// <param name="source">The query.</param>
    /// <param name="path">The file, on this machine; its directory is made where there is none.</param>
    /// <param name="options">How the file is written: the file or the stream format, compression. Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public static long WriteIpc<T>(this IQueryable<T> source, string path, IpcWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToPathAsync(DualMode.Sync(AsyncQueryExtensions.Of(source).PlannedAsync(false, CancellationToken.None)), new IpcFiles(options), path, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteIpc{T}(IQueryable{T}, string, IpcWriteOptions)"/>
    public static async Task<long> WriteIpcAsync<T>(this IQueryable<T> source, string path, IpcWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToPathAsync(await AsyncQueryExtensions.Of(source).PlannedAsync(true, cancellationToken).ConfigureAwait(false), new IpcFiles(options), path, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to an Arrow IPC (Feather) file in a stream, from where it stands; the stream stays open. Where the run fails, it holds a part.</summary>
    /// <param name="source">The query.</param>
    /// <param name="stream">The stream written to.</param>
    /// <param name="options">How the file is written: the file or the stream format, compression. Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public static long WriteIpc<T>(this IQueryable<T> source, Stream stream, IpcWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToStreamAsync(DualMode.Sync(AsyncQueryExtensions.Of(source).PlannedAsync(false, CancellationToken.None)), new IpcFiles(options), stream, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteIpc{T}(IQueryable{T}, Stream, IpcWriteOptions)"/>
    public static async Task<long> WriteIpcAsync<T>(this IQueryable<T> source, Stream stream, IpcWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToStreamAsync(await AsyncQueryExtensions.Of(source).PlannedAsync(true, cancellationToken).ConfigureAwait(false), new IpcFiles(options), stream, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Runs the query and writes its rows as Arrow IPC files under a directory, or a prefix of a store: one file, or as <paramref name="dataset"/> says, one or more for each value of
    /// columns (<c>dataset: new() { PartitionBy = ["Year"] }</c>) and of so many rows or bytes at most. Files there already fail the write unless <see cref="DatasetWriteOptions.ExistingData"/> says what
    /// becomes of them. A write that fails leaves nothing of its own.
    /// </summary>
    /// <param name="source">The query.</param>
    /// <param name="path">The directory, or the prefix in <see cref="DatasetWriteOptions.Store"/>.</param>
    /// <param name="options">How each file is written: the file or the stream format, compression. Null for the defaults.</param>
    /// <param name="dataset">Where the files go, how the rows are split among them, what becomes of files there. Null for the defaults.</param>
    /// <returns>The files written; none where the query has no rows.</returns>
    /// <exception cref="IOException">Files are there already.</exception>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public static DatasetWriteResult<DatasetWrittenFile> WriteIpcDataset<T>(this IQueryable<T> source, string path, IpcWriteOptions? options = null, DatasetWriteOptions? dataset = null) =>
        DualMode.Sync(FileWrites.ToDatasetAsync(DualMode.Sync(AsyncQueryExtensions.Of(source).PlannedAsync(false, CancellationToken.None)), new IpcFiles(options), path, dataset, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteIpcDataset{T}(IQueryable{T}, string, IpcWriteOptions, DatasetWriteOptions)"/>
    public static async Task<DatasetWriteResult<DatasetWrittenFile>> WriteIpcDatasetAsync<T>(this IQueryable<T> source, string path, IpcWriteOptions? options = null, DatasetWriteOptions? dataset = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToDatasetAsync(await AsyncQueryExtensions.Of(source).PlannedAsync(true, cancellationToken).ConfigureAwait(false), new IpcFiles(options), path, dataset, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to an Avro file, whole or not at all: a file there, also one the query reads, is replaced once the last row is written, and stays as it was where the run fails.</summary>
    /// <param name="source">The query.</param>
    /// <param name="path">The file, on this machine; its directory is made where there is none.</param>
    /// <param name="options">How the file is written: compression, the size of its blocks, names. Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public static long WriteAvro<T>(this IQueryable<T> source, string path, AvroWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToPathAsync(DualMode.Sync(AsyncQueryExtensions.Of(source).PlannedAsync(false, CancellationToken.None)), new AvroFiles(options), path, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteAvro{T}(IQueryable{T}, string, AvroWriteOptions)"/>
    public static async Task<long> WriteAvroAsync<T>(this IQueryable<T> source, string path, AvroWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToPathAsync(await AsyncQueryExtensions.Of(source).PlannedAsync(true, cancellationToken).ConfigureAwait(false), new AvroFiles(options), path, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to an Avro file in a stream, from where it stands; the stream stays open. Where the run fails, it holds a part.</summary>
    /// <param name="source">The query.</param>
    /// <param name="stream">The stream written to.</param>
    /// <param name="options">How the file is written: compression, the size of its blocks, names. Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public static long WriteAvro<T>(this IQueryable<T> source, Stream stream, AvroWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToStreamAsync(DualMode.Sync(AsyncQueryExtensions.Of(source).PlannedAsync(false, CancellationToken.None)), new AvroFiles(options), stream, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteAvro{T}(IQueryable{T}, Stream, AvroWriteOptions)"/>
    public static async Task<long> WriteAvroAsync<T>(this IQueryable<T> source, Stream stream, AvroWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToStreamAsync(await AsyncQueryExtensions.Of(source).PlannedAsync(true, cancellationToken).ConfigureAwait(false), new AvroFiles(options), stream, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Runs the query and writes its rows as Avro files under a directory, or a prefix of a store: one file, or as <paramref name="dataset"/> says, one or more for each value of
    /// columns (<c>dataset: new() { PartitionBy = ["Year"] }</c>) and of so many rows or bytes at most. Files there already fail the write unless <see cref="DatasetWriteOptions.ExistingData"/> says what
    /// becomes of them. A write that fails leaves nothing of its own.
    /// </summary>
    /// <param name="source">The query.</param>
    /// <param name="path">The directory, or the prefix in <see cref="DatasetWriteOptions.Store"/>.</param>
    /// <param name="options">How each file is written: compression, the size of its blocks, names. Null for the defaults.</param>
    /// <param name="dataset">Where the files go, how the rows are split among them, what becomes of files there. Null for the defaults.</param>
    /// <returns>The files written; none where the query has no rows.</returns>
    /// <exception cref="IOException">Files are there already.</exception>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public static DatasetWriteResult<DatasetWrittenFile> WriteAvroDataset<T>(this IQueryable<T> source, string path, AvroWriteOptions? options = null, DatasetWriteOptions? dataset = null) =>
        DualMode.Sync(FileWrites.ToDatasetAsync(DualMode.Sync(AsyncQueryExtensions.Of(source).PlannedAsync(false, CancellationToken.None)), new AvroFiles(options), path, dataset, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteAvroDataset{T}(IQueryable{T}, string, AvroWriteOptions, DatasetWriteOptions)"/>
    public static async Task<DatasetWriteResult<DatasetWrittenFile>> WriteAvroDatasetAsync<T>(this IQueryable<T> source, string path, AvroWriteOptions? options = null, DatasetWriteOptions? dataset = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToDatasetAsync(await AsyncQueryExtensions.Of(source).PlannedAsync(true, cancellationToken).ConfigureAwait(false), new AvroFiles(options), path, dataset, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to an Excel workbook of one sheet, whole or not at all: a file there, also one the query reads, is replaced once the last row is written, and stays as it was where the run fails.</summary>
    /// <param name="source">The query.</param>
    /// <param name="path">The file, on this machine; its directory is made where there is none.</param>
    /// <param name="options"><c>new() { SheetName = "Totals" }</c>, the header, the formats of dates, ... Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column a cell cannot hold (a list, a record, bytes), or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public static long WriteExcel<T>(this IQueryable<T> source, string path, ExcelWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToPathAsync(DualMode.Sync(AsyncQueryExtensions.Of(source).PlannedAsync(false, CancellationToken.None)), new ExcelFiles(options), path, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteExcel{T}(IQueryable{T}, string, ExcelWriteOptions)"/>
    public static async Task<long> WriteExcelAsync<T>(this IQueryable<T> source, string path, ExcelWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToPathAsync(await AsyncQueryExtensions.Of(source).PlannedAsync(true, cancellationToken).ConfigureAwait(false), new ExcelFiles(options), path, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to an Excel workbook of one sheet in a stream, from where it stands; the stream stays open. Where the run fails, it holds a part.</summary>
    /// <param name="source">The query.</param>
    /// <param name="stream">The stream written to.</param>
    /// <param name="options"><c>new() { SheetName = "Totals" }</c>, the header, the formats of dates, ... Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column a cell cannot hold (a list, a record, bytes), or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public static long WriteExcel<T>(this IQueryable<T> source, Stream stream, ExcelWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToStreamAsync(DualMode.Sync(AsyncQueryExtensions.Of(source).PlannedAsync(false, CancellationToken.None)), new ExcelFiles(options), stream, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteExcel{T}(IQueryable{T}, Stream, ExcelWriteOptions)"/>
    public static async Task<long> WriteExcelAsync<T>(this IQueryable<T> source, Stream stream, ExcelWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToStreamAsync(await AsyncQueryExtensions.Of(source).PlannedAsync(true, cancellationToken).ConfigureAwait(false), new ExcelFiles(options), stream, async: true, cancellationToken).ConfigureAwait(false);
}
