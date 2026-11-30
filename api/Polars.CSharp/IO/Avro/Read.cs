using Polars.NET.Core;
using Polars.NET.Core.Avro;
using Polars.NET.Core.Wrappers;

namespace Polars.CSharp;

public partial class DataFrame : IDisposable, IEnumerable<Series>, IPolarsDataFrame
{
    /// <summary>
    /// Read Avro files into a DataFrame: a file, a directory (every file below it), a glob, local or in a cloud store,
    /// read as one table (see <see cref="LazyFrame.ScanAvro(string, ulong?, string[], int[], bool, IntoSchema?, bool, string?, uint, string?, bool, IntoSchema?, bool, CloudOptions?)"/>).
    /// </summary>
    /// <param name="path">The path to the Avro file (or directory, glob, cloud URL).</param>
    /// <param name="nRows">Stop reading when `nRows` are read.</param>
    /// <param name="columns">Columns to select/project by name.</param>
    /// <param name="projection">Columns to select/project by index.</param>
    /// <param name="parallel">Decode the files' blocks on several threads (row order is kept).</param>
    /// <param name="schema">The dataset's columns, given: no file is read to find them (files' columns convert to their types).</param>
    /// <param name="glob">Whether a path with <c>*</c>, <c>?</c> or <c>[</c> is a glob (the default).</param>
    /// <param name="rowIndexName">Adds a first column of this name numbering the rows across the files, from <paramref name="rowIndexOffset"/>.</param>
    /// <param name="rowIndexOffset">The row index's first number.</param>
    /// <param name="includePathColumn">Adds a last column of this name holding each row's file path.</param>
    /// <param name="hivePartitioning">Whether the <c>key=value</c> directories under the path give partition columns.</param>
    /// <param name="hivePartitionSchema">The partition columns' types (inferred when null).</param>
    /// <param name="tryParseHiveDates">Whether partition values written as dates and timestamps are read as such.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication (a cloud URL as the path).</param>
    /// <returns>A new DataFrame.</returns>
    public static DataFrame ReadAvro(
        string path,
        ulong? nRows = null,
        string[]? columns = null,
        int[]? projection = null,
        bool parallel = true,
        IntoSchema? schema = null,
        bool glob = true,
        string? rowIndexName = null,
        uint rowIndexOffset = 0,
        string? includePathColumn = null,
        bool hivePartitioning = false,
        IntoSchema? hivePartitionSchema = null,
        bool tryParseHiveDates = true,
        CloudOptions? cloudOptions = null)
    {
        using LazyFrame lf = LazyFrame.ScanAvro(path, nRows, columns, projection, parallel, schema, glob, rowIndexName, rowIndexOffset, includePathColumn,
            hivePartitioning, hivePartitionSchema, tryParseHiveDates, cloudOptions);
        return lf.CollectEagerRead();
    }

    /// <summary>
    /// Read an Avro memory buffer into a DataFrame.
    /// </summary>
    /// <param name="buffer">The bytes, read in place during the call.</param>
    /// <param name="nRows">Stop reading when `nRows` are read.</param>
    /// <param name="columns">Columns to select/project by name.</param>
    /// <param name="projection">Columns to select/project by index.</param>
    /// <param name="parallel">Decode the file's blocks on several threads (row order is kept).</param>
    /// <returns>A new DataFrame.</returns>
    public static DataFrame ReadAvro(
        byte[] buffer,
        ulong? nRows = null,
        string[]? columns = null,
        int[]? projection = null,
        bool parallel = true)
        => ReadAvro(buffer.AsSpan(), nRows, columns, projection, parallel);

    /// <summary>
    /// Read an Avro memory buffer into a DataFrame.
    /// </summary>
    /// <param name="buffer">The bytes, read in place during the call.</param>
    /// <param name="nRows">Stop reading when `nRows` are read.</param>
    /// <param name="columns">Columns to select/project by name.</param>
    /// <param name="projection">Columns to select/project by index.</param>
    /// <param name="parallel">Decode the file's blocks on several threads (row order is kept).</param>
    /// <returns>A new DataFrame.</returns>
    public static DataFrame ReadAvro(
        ReadOnlySpan<byte> buffer,
        ulong? nRows = null,
        string[]? columns = null,
        int[]? projection = null,
        bool parallel = true)
        => new(PolarsWrapper.ReadAvro(buffer, nRows, columns, projection, parallel));

    /// <summary>
    /// Read an Avro memory buffer into a DataFrame.
    /// </summary>
    /// <param name="buffer">The bytes, read in place during the call.</param>
    /// <param name="nRows">Stop reading when `nRows` are read.</param>
    /// <param name="columns">Columns to select/project by name.</param>
    /// <param name="projection">Columns to select/project by index.</param>
    /// <param name="parallel">Decode the file's blocks on several threads (row order is kept).</param>
    /// <returns>A new DataFrame.</returns>
    public static DataFrame ReadAvro(
        ReadOnlyMemory<byte> buffer,
        ulong? nRows = null,
        string[]? columns = null,
        int[]? projection = null,
        bool parallel = true)
        => ReadAvro(buffer.Span, nRows, columns, projection, parallel);

    /// <summary>
    /// Read Avro data from a stream into a DataFrame. The stream is read block by block (not buffered whole)
    /// and left open.
    /// </summary>
    /// <param name="stream">The stream containing Avro data.</param>
    /// <param name="nRows">Stop reading when `nRows` are read.</param>
    /// <param name="columns">Columns to select/project by name.</param>
    /// <param name="projection">Columns to select/project by index.</param>
    /// <param name="parallel">Decode the file's blocks on several threads (row order is kept).</param>
    /// <returns>A new DataFrame.</returns>
    public static DataFrame ReadAvro(
        Stream stream,
        ulong? nRows = null,
        string[]? columns = null,
        int[]? projection = null,
        bool parallel = true)
        => new(PolarsWrapper.ReadAvro(stream, nRows, columns, projection, parallel));
}

public partial class LazyFrame
{
    /// <summary>
    /// Lazily scan Avro files: a file, a directory (every file below it), a glob, local or in a cloud store, read as one
    /// table by Polars.NET's own Avro reader. The first file's header is read now for the columns (unless
    /// <paramref name="schema"/> gives them); each time the query runs, the files are streamed in units of whole blocks,
    /// decoded side by side, only the columns and leading rows the query uses: the rows a filter rules out are left out as
    /// they are decoded, and with Hive partitions a filter over partition columns decides which files are read. Files'
    /// columns convert to the dataset's types by lossless widenings (a column a file lacks is an error).
    /// </summary>
    /// <param name="path">The path to the Avro file (or directory, glob, cloud URL).</param>
    /// <param name="nRows">Stop reading when `nRows` are read.</param>
    /// <param name="columns">Columns to select/project by name.</param>
    /// <param name="projection">Columns to select/project by index.</param>
    /// <param name="parallel">Decode the files' blocks on several threads (row order is kept).</param>
    /// <param name="schema">The dataset's columns, given: no file is read to find them (files' columns convert to their types).</param>
    /// <param name="glob">Whether a path with <c>*</c>, <c>?</c> or <c>[</c> is a glob (the default).</param>
    /// <param name="rowIndexName">Adds a first column of this name numbering the rows across the files, from <paramref name="rowIndexOffset"/>.</param>
    /// <param name="rowIndexOffset">The row index's first number.</param>
    /// <param name="includePathColumn">Adds a last column of this name holding each row's file path.</param>
    /// <param name="hivePartitioning">Whether the <c>key=value</c> directories under the path give partition columns.</param>
    /// <param name="hivePartitionSchema">The partition columns' types (inferred when null).</param>
    /// <param name="tryParseHiveDates">Whether partition values written as dates and timestamps are read as such.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication (a cloud URL as the path).</param>
    /// <returns>A new LazyFrame.</returns>
    public static LazyFrame ScanAvro(
        string path,
        ulong? nRows = null,
        string[]? columns = null,
        int[]? projection = null,
        bool parallel = true,
        IntoSchema? schema = null,
        bool glob = true,
        string? rowIndexName = null,
        uint rowIndexOffset = 0,
        string? includePathColumn = null,
        bool hivePartitioning = false,
        IntoSchema? hivePartitionSchema = null,
        bool tryParseHiveDates = true,
        CloudOptions? cloudOptions = null)
    {
        try
        {
            return new(ManagedAvro.ScanAvro(path, nRows, columns, projection, parallel, schema?.Consume().Handle, glob, rowIndexName,
                rowIndexOffset, includePathColumn, hivePartitioning, hivePartitionSchema?.Consume().Handle, tryParseHiveDates, CloudOptions.ToCloudArgs(cloudOptions)));
        }
        finally
        {
            schema?.DisposeTempSchema();
            hivePartitionSchema?.DisposeTempSchema();
        }
    }
}
