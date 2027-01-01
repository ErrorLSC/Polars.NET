using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Excel;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Parquet;

namespace Kaminari;

// The rows written to files: the same methods as those of LINQ's queries (Kaminari.Linq.WriteExtensions), under the names of the columns.
public sealed partial class Query
{
    /// <summary>Runs the query and writes its rows to a Parquet file, whole or not at all: a file there, also one the query reads, is replaced once the last row is written, and stays as it was where the run fails. Where the rows are known to come sorted by columns of theirs (<c>OrderBy</c>, <c>ORDER BY</c>), the file says so, unless the options name <see cref="ParquetWriteOptions.SortingColumns"/>, and a query over it need not sort them again.</summary>
    /// <param name="path">The file, on this machine; its directory is made where there is none.</param>
    /// <param name="options">How the file is written: <c>new() { Compression = Compression.Zstd(9) }</c>, row groups, encodings, ... Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public long WriteParquet(string path, ParquetWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToPathAsync(DualMode.Sync(PlannedAsync(false, CancellationToken.None)), new ParquetFiles(options), path, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteParquet(string, ParquetWriteOptions)"/>
    public async Task<long> WriteParquetAsync(string path, ParquetWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToPathAsync(await PlannedAsync(true, cancellationToken).ConfigureAwait(false), new ParquetFiles(options), path, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to a Parquet file in a stream, from where it stands; the stream stays open. Where the run fails, it holds a part.</summary>
    /// <param name="stream">The stream written to.</param>
    /// <param name="options">How the file is written: <c>new() { Compression = Compression.Zstd(9) }</c>, row groups, encodings, ... Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public long WriteParquet(Stream stream, ParquetWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToStreamAsync(DualMode.Sync(PlannedAsync(false, CancellationToken.None)), new ParquetFiles(options), stream, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteParquet(Stream, ParquetWriteOptions)"/>
    public async Task<long> WriteParquetAsync(Stream stream, ParquetWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToStreamAsync(await PlannedAsync(true, cancellationToken).ConfigureAwait(false), new ParquetFiles(options), stream, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Runs the query and writes its rows as Parquet files under a directory, or a prefix of a store: one file, or as <paramref name="dataset"/> says, one or more for each value of
    /// columns (<c>dataset: new() { PartitionBy = ["Year"] }</c>) and of so many rows or bytes at most. Files there already fail the write unless <see cref="DatasetWriteOptions.ExistingData"/> says what
    /// becomes of them. A write that fails leaves nothing of its own. Each file says the order of its rows, as <c>WriteParquet</c> has it.
    /// </summary>
    /// <param name="path">The directory, or the prefix in <see cref="DatasetWriteOptions.Store"/>.</param>
    /// <param name="options">How each file is written: compression, row groups, encodings, ... Null for the defaults.</param>
    /// <param name="dataset">Where the files go, how the rows are split among them, what becomes of files there. Null for the defaults.</param>
    /// <returns>The files written; none where the query has no rows.</returns>
    /// <exception cref="IOException">Files are there already.</exception>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public DatasetWriteResult<ParquetWrittenFile> WriteParquetDataset(string path, ParquetWriteOptions? options = null, DatasetWriteOptions? dataset = null) =>
        DualMode.Sync(FileWrites.ToDatasetAsync(DualMode.Sync(PlannedAsync(false, CancellationToken.None)), new ParquetFiles(options), path, dataset, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteParquetDataset(string, ParquetWriteOptions, DatasetWriteOptions)"/>
    public async Task<DatasetWriteResult<ParquetWrittenFile>> WriteParquetDatasetAsync(string path, ParquetWriteOptions? options = null, DatasetWriteOptions? dataset = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToDatasetAsync(await PlannedAsync(true, cancellationToken).ConfigureAwait(false), new ParquetFiles(options), path, dataset, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to a CSV file, whole or not at all: a file there, also one the query reads, is replaced once the last row is written, and stays as it was where the run fails. The first line names the columns. A path that ends in <c>.gz</c> or <c>.zst</c> is compressed so, unless the options name a compression.</summary>
    /// <param name="path">The file, on this machine; its directory is made where there is none.</param>
    /// <param name="options">How the text is written: <c>new() { Separator = ';' }</c>, quoting, formats, encoding, compression, ... Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column CSV has no place for (a list, a record, bytes), or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public long WriteCsv(string path, CsvWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToPathAsync(DualMode.Sync(PlannedAsync(false, CancellationToken.None)), new CsvFiles(options), path, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteCsv(string, CsvWriteOptions)"/>
    public async Task<long> WriteCsvAsync(string path, CsvWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToPathAsync(await PlannedAsync(true, cancellationToken).ConfigureAwait(false), new CsvFiles(options), path, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to a CSV file in a stream, from where it stands; the stream stays open. Where the run fails, it holds a part.</summary>
    /// <param name="stream">The stream written to.</param>
    /// <param name="options">How the text is written: <c>new() { Separator = ';' }</c>, quoting, formats, encoding, compression, ... Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column CSV has no place for (a list, a record, bytes), or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public long WriteCsv(Stream stream, CsvWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToStreamAsync(DualMode.Sync(PlannedAsync(false, CancellationToken.None)), new CsvFiles(options), stream, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteCsv(Stream, CsvWriteOptions)"/>
    public async Task<long> WriteCsvAsync(Stream stream, CsvWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToStreamAsync(await PlannedAsync(true, cancellationToken).ConfigureAwait(false), new CsvFiles(options), stream, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Runs the query and writes its rows as CSV files under a directory, or a prefix of a store: one file, or as <paramref name="dataset"/> says, one or more for each value of
    /// columns (<c>dataset: new() { PartitionBy = ["Year"] }</c>) and of so many rows or bytes at most. Files there already fail the write unless <see cref="DatasetWriteOptions.ExistingData"/> says what
    /// becomes of them. A write that fails leaves nothing of its own.
    /// </summary>
    /// <param name="path">The directory, or the prefix in <see cref="DatasetWriteOptions.Store"/>.</param>
    /// <param name="options">How the text of each is written: separator, quoting, formats, encoding, compression, ... Null for the defaults.</param>
    /// <param name="dataset">Where the files go, how the rows are split among them, what becomes of files there. Null for the defaults.</param>
    /// <returns>The files written; none where the query has no rows.</returns>
    /// <exception cref="IOException">Files are there already.</exception>
    /// <exception cref="NotSupportedException">A column CSV has no place for (a list, a record, bytes), or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public DatasetWriteResult<DatasetWrittenFile> WriteCsvDataset(string path, CsvWriteOptions? options = null, DatasetWriteOptions? dataset = null) =>
        DualMode.Sync(FileWrites.ToDatasetAsync(DualMode.Sync(PlannedAsync(false, CancellationToken.None)), new CsvFiles(options), path, dataset, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteCsvDataset(string, CsvWriteOptions, DatasetWriteOptions)"/>
    public async Task<DatasetWriteResult<DatasetWrittenFile>> WriteCsvDatasetAsync(string path, CsvWriteOptions? options = null, DatasetWriteOptions? dataset = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToDatasetAsync(await PlannedAsync(true, cancellationToken).ConfigureAwait(false), new CsvFiles(options), path, dataset, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to a JSON file, whole or not at all: a file there, also one the query reads, is replaced once the last row is written, and stays as it was where the run fails. Each row is an object on a line of its own (newline-delimited JSON), or one of an array with <see cref="JsonWriteOptions.Format"/>. A path that ends in <c>.gz</c> or <c>.zst</c> is compressed so, unless the options name a compression.</summary>
    /// <param name="path">The file, on this machine; its directory is made where there is none.</param>
    /// <param name="options">How the text is written: lines or a document, compression. Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public long WriteJson(string path, JsonWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToPathAsync(DualMode.Sync(PlannedAsync(false, CancellationToken.None)), new JsonFiles(options), path, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteJson(string, JsonWriteOptions)"/>
    public async Task<long> WriteJsonAsync(string path, JsonWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToPathAsync(await PlannedAsync(true, cancellationToken).ConfigureAwait(false), new JsonFiles(options), path, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to a JSON file in a stream, from where it stands; the stream stays open. Where the run fails, it holds a part.</summary>
    /// <param name="stream">The stream written to.</param>
    /// <param name="options">How the text is written: lines or a document, compression. Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public long WriteJson(Stream stream, JsonWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToStreamAsync(DualMode.Sync(PlannedAsync(false, CancellationToken.None)), new JsonFiles(options), stream, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteJson(Stream, JsonWriteOptions)"/>
    public async Task<long> WriteJsonAsync(Stream stream, JsonWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToStreamAsync(await PlannedAsync(true, cancellationToken).ConfigureAwait(false), new JsonFiles(options), stream, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Runs the query and writes its rows as JSON files under a directory, or a prefix of a store: one file, or as <paramref name="dataset"/> says, one or more for each value of
    /// columns (<c>dataset: new() { PartitionBy = ["Year"] }</c>) and of so many rows or bytes at most. Files there already fail the write unless <see cref="DatasetWriteOptions.ExistingData"/> says what
    /// becomes of them. A write that fails leaves nothing of its own.
    /// </summary>
    /// <param name="path">The directory, or the prefix in <see cref="DatasetWriteOptions.Store"/>.</param>
    /// <param name="options">How the text of each is written: lines or a document, compression. Null for the defaults.</param>
    /// <param name="dataset">Where the files go, how the rows are split among them, what becomes of files there. Null for the defaults.</param>
    /// <returns>The files written; none where the query has no rows.</returns>
    /// <exception cref="IOException">Files are there already.</exception>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public DatasetWriteResult<DatasetWrittenFile> WriteJsonDataset(string path, JsonWriteOptions? options = null, DatasetWriteOptions? dataset = null) =>
        DualMode.Sync(FileWrites.ToDatasetAsync(DualMode.Sync(PlannedAsync(false, CancellationToken.None)), new JsonFiles(options), path, dataset, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteJsonDataset(string, JsonWriteOptions, DatasetWriteOptions)"/>
    public async Task<DatasetWriteResult<DatasetWrittenFile>> WriteJsonDatasetAsync(string path, JsonWriteOptions? options = null, DatasetWriteOptions? dataset = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToDatasetAsync(await PlannedAsync(true, cancellationToken).ConfigureAwait(false), new JsonFiles(options), path, dataset, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to an Arrow IPC (Feather) file, whole or not at all: a file there, also one the query reads, is replaced once the last row is written, and stays as it was where the run fails.</summary>
    /// <param name="path">The file, on this machine; its directory is made where there is none.</param>
    /// <param name="options">How the file is written: the file or the stream format, compression. Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public long WriteIpc(string path, IpcWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToPathAsync(DualMode.Sync(PlannedAsync(false, CancellationToken.None)), new IpcFiles(options), path, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteIpc(string, IpcWriteOptions)"/>
    public async Task<long> WriteIpcAsync(string path, IpcWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToPathAsync(await PlannedAsync(true, cancellationToken).ConfigureAwait(false), new IpcFiles(options), path, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to an Arrow IPC (Feather) file in a stream, from where it stands; the stream stays open. Where the run fails, it holds a part.</summary>
    /// <param name="stream">The stream written to.</param>
    /// <param name="options">How the file is written: the file or the stream format, compression. Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public long WriteIpc(Stream stream, IpcWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToStreamAsync(DualMode.Sync(PlannedAsync(false, CancellationToken.None)), new IpcFiles(options), stream, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteIpc(Stream, IpcWriteOptions)"/>
    public async Task<long> WriteIpcAsync(Stream stream, IpcWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToStreamAsync(await PlannedAsync(true, cancellationToken).ConfigureAwait(false), new IpcFiles(options), stream, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Runs the query and writes its rows as Arrow IPC files under a directory, or a prefix of a store: one file, or as <paramref name="dataset"/> says, one or more for each value of
    /// columns (<c>dataset: new() { PartitionBy = ["Year"] }</c>) and of so many rows or bytes at most. Files there already fail the write unless <see cref="DatasetWriteOptions.ExistingData"/> says what
    /// becomes of them. A write that fails leaves nothing of its own.
    /// </summary>
    /// <param name="path">The directory, or the prefix in <see cref="DatasetWriteOptions.Store"/>.</param>
    /// <param name="options">How each file is written: the file or the stream format, compression. Null for the defaults.</param>
    /// <param name="dataset">Where the files go, how the rows are split among them, what becomes of files there. Null for the defaults.</param>
    /// <returns>The files written; none where the query has no rows.</returns>
    /// <exception cref="IOException">Files are there already.</exception>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public DatasetWriteResult<DatasetWrittenFile> WriteIpcDataset(string path, IpcWriteOptions? options = null, DatasetWriteOptions? dataset = null) =>
        DualMode.Sync(FileWrites.ToDatasetAsync(DualMode.Sync(PlannedAsync(false, CancellationToken.None)), new IpcFiles(options), path, dataset, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteIpcDataset(string, IpcWriteOptions, DatasetWriteOptions)"/>
    public async Task<DatasetWriteResult<DatasetWrittenFile>> WriteIpcDatasetAsync(string path, IpcWriteOptions? options = null, DatasetWriteOptions? dataset = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToDatasetAsync(await PlannedAsync(true, cancellationToken).ConfigureAwait(false), new IpcFiles(options), path, dataset, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to an Avro file, whole or not at all: a file there, also one the query reads, is replaced once the last row is written, and stays as it was where the run fails.</summary>
    /// <param name="path">The file, on this machine; its directory is made where there is none.</param>
    /// <param name="options">How the file is written: compression, the size of its blocks, names. Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public long WriteAvro(string path, AvroWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToPathAsync(DualMode.Sync(PlannedAsync(false, CancellationToken.None)), new AvroFiles(options), path, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteAvro(string, AvroWriteOptions)"/>
    public async Task<long> WriteAvroAsync(string path, AvroWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToPathAsync(await PlannedAsync(true, cancellationToken).ConfigureAwait(false), new AvroFiles(options), path, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to an Avro file in a stream, from where it stands; the stream stays open. Where the run fails, it holds a part.</summary>
    /// <param name="stream">The stream written to.</param>
    /// <param name="options">How the file is written: compression, the size of its blocks, names. Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public long WriteAvro(Stream stream, AvroWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToStreamAsync(DualMode.Sync(PlannedAsync(false, CancellationToken.None)), new AvroFiles(options), stream, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteAvro(Stream, AvroWriteOptions)"/>
    public async Task<long> WriteAvroAsync(Stream stream, AvroWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToStreamAsync(await PlannedAsync(true, cancellationToken).ConfigureAwait(false), new AvroFiles(options), stream, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Runs the query and writes its rows as Avro files under a directory, or a prefix of a store: one file, or as <paramref name="dataset"/> says, one or more for each value of
    /// columns (<c>dataset: new() { PartitionBy = ["Year"] }</c>) and of so many rows or bytes at most. Files there already fail the write unless <see cref="DatasetWriteOptions.ExistingData"/> says what
    /// becomes of them. A write that fails leaves nothing of its own.
    /// </summary>
    /// <param name="path">The directory, or the prefix in <see cref="DatasetWriteOptions.Store"/>.</param>
    /// <param name="options">How each file is written: compression, the size of its blocks, names. Null for the defaults.</param>
    /// <param name="dataset">Where the files go, how the rows are split among them, what becomes of files there. Null for the defaults.</param>
    /// <returns>The files written; none where the query has no rows.</returns>
    /// <exception cref="IOException">Files are there already.</exception>
    /// <exception cref="NotSupportedException">A column the format has no place for, or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public DatasetWriteResult<DatasetWrittenFile> WriteAvroDataset(string path, AvroWriteOptions? options = null, DatasetWriteOptions? dataset = null) =>
        DualMode.Sync(FileWrites.ToDatasetAsync(DualMode.Sync(PlannedAsync(false, CancellationToken.None)), new AvroFiles(options), path, dataset, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteAvroDataset(string, AvroWriteOptions, DatasetWriteOptions)"/>
    public async Task<DatasetWriteResult<DatasetWrittenFile>> WriteAvroDatasetAsync(string path, AvroWriteOptions? options = null, DatasetWriteOptions? dataset = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToDatasetAsync(await PlannedAsync(true, cancellationToken).ConfigureAwait(false), new AvroFiles(options), path, dataset, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to an Excel workbook of one sheet, whole or not at all: a file there, also one the query reads, is replaced once the last row is written, and stays as it was where the run fails.</summary>
    /// <param name="path">The file, on this machine; its directory is made where there is none.</param>
    /// <param name="options"><c>new() { SheetName = "Totals" }</c>, the header, the formats of dates, ... Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column a cell cannot hold (a list, a record, bytes), or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public long WriteExcel(string path, ExcelWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToPathAsync(DualMode.Sync(PlannedAsync(false, CancellationToken.None)), new ExcelFiles(options), path, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteExcel(string, ExcelWriteOptions)"/>
    public async Task<long> WriteExcelAsync(string path, ExcelWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToPathAsync(await PlannedAsync(true, cancellationToken).ConfigureAwait(false), new ExcelFiles(options), path, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Runs the query and writes its rows to an Excel workbook of one sheet in a stream, from where it stands; the stream stays open. Where the run fails, it holds a part.</summary>
    /// <param name="stream">The stream written to.</param>
    /// <param name="options"><c>new() { SheetName = "Totals" }</c>, the header, the formats of dates, ... Null for the defaults.</param>
    /// <returns>How many rows were written.</returns>
    /// <exception cref="NotSupportedException">A column a cell cannot hold (a list, a record, bytes), or a query the engine does not run as a whole. Nothing was read or written.</exception>
    public long WriteExcel(Stream stream, ExcelWriteOptions? options = null) =>
        DualMode.Sync(FileWrites.ToStreamAsync(DualMode.Sync(PlannedAsync(false, CancellationToken.None)), new ExcelFiles(options), stream, async: false, CancellationToken.None));

    /// <inheritdoc cref="WriteExcel(Stream, ExcelWriteOptions)"/>
    public async Task<long> WriteExcelAsync(Stream stream, ExcelWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        await FileWrites.ToStreamAsync(await PlannedAsync(true, cancellationToken).ConfigureAwait(false), new ExcelFiles(options), stream, async: true, cancellationToken).ConfigureAwait(false);
}
