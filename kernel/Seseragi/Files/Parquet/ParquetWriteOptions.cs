using System.Collections.ObjectModel;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.Parquet.Writing;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Files.Parquet;

/// <summary>The layout of data pages.</summary>
public enum ParquetPageVersion
{
    /// <summary>Format 1 data pages (levels and values compressed together); what every reader reads.</summary>
    V1,

    /// <summary>Format 2 data pages (levels uncompressed ahead of the values, row counts in the header).</summary>
    V2,
}

/// <summary>Options for <see cref="ParquetWriter"/>.</summary>
public sealed record ParquetWriteOptions
{
    /// <summary>
    /// The page compression (<see cref="SnappyCompression"/> by default, as Spark writes; also
    /// <see cref="NoCompression"/>, <see cref="ZstandardCompression"/>, <see cref="GzipCompression"/>,
    /// <see cref="BrotliCompression"/> and <see cref="Lz4RawCompression"/>).
    /// </summary>
    public IParquetCompression Compression { get; init; } = SnappyCompression.Instance;

    /// <summary>The layout of data pages (<see cref="ParquetPageVersion.V1"/> by default).</summary>
    public ParquetPageVersion DataPageVersion { get; init; } = ParquetPageVersion.V1;

    /// <summary>
    /// A row group is closed once it holds this many rows (or <see cref="RowGroupBytes"/>, whichever comes first;
    /// <see cref="DefaultRowGroupRows"/> by default).
    /// </summary>
    public int RowGroupRows { get; init; } = DefaultRowGroupRows;

    /// <summary>
    /// The rows of a row group unless set (as DuckDB and other engines' sinks cut them): readers spread a file's row
    /// groups over their threads and skip them by their statistics, so row groups of a million rows read slower (a fifth
    /// to two thirds, other engines' readers and ours alike), while writes are as fast down to about this size and
    /// slower below it.
    /// </summary>
    internal const int DefaultRowGroupRows = 122_880;

    /// <summary>
    /// A row group is closed once its encoded pages reach about this many bytes (128 MiB by default); with
    /// <see cref="BatchOwnership.Writer"/>, once its rows' logical Arrow bytes do (what a compact copy of them would
    /// take, however their buffers are shared; known before encoding, so row groups are laid out before they are
    /// encoded, and the same on any number of threads).
    /// </summary>
    public long RowGroupBytes { get; init; } = 128L << 20;

    /// <summary>A data page is closed once its values reach about this many bytes before compression (1 MiB by default).</summary>
    public int DataPageBytes { get; init; } = 1 << 20;

    /// <summary>A data page holds at most this many rows.</summary>
    public int DataPageRows { get; init; } = 20_000;

    /// <summary>
    /// Whether columns are dictionary-encoded (booleans never are). A column chunk whose first page holding values shows that the
    /// dictionary does not pay is written plainly: the dictionary and its indices must take fewer bytes than the plain
    /// values, and for fixed-width values (numbers, dates and times, fixed-length bytes) compressed afterwards at most
    /// three quarters of them (bit-packed indices hardly compress where plain values do). One whose dictionary outgrows
    /// <see cref="DictionaryPageBytes"/> goes on plainly from the next page.
    /// </summary>
    public bool Dictionary { get; init; } = true;

    /// <summary>The largest dictionary (its plain-encoded values) a column chunk builds (1 MiB by default).</summary>
    public int DictionaryPageBytes { get; init; } = 1 << 20;

    /// <summary>Whether column chunks carry statistics (bounds, null counts, NaN counts).</summary>
    public bool Statistics { get; init; } = true;

    /// <summary>
    /// String and binary bounds longer than this many bytes are cut to it in the statistics (the upper bound rounded
    /// up so that it still bounds the values; marked inexact); null keeps them whole.
    /// </summary>
    public int? StatisticsTruncateLength { get; init; } = 64;

    /// <summary>
    /// Whether column chunks carry a page index: where each data page lies and the row it starts at (OffsetIndex),
    /// and, with <see cref="Statistics"/>, each page's bounds and null count (ColumnIndex), which readers such as
    /// Spark use to skip pages. A chunk whose values hold a NaN, or whose type has no order (INT96, INTERVAL), gets
    /// no ColumnIndex.
    /// </summary>
    public bool PageIndex { get; init; } = true;

    /// <summary>
    /// Whether column chunks (and their pages, in the page index) carry size statistics: the bytes of string and
    /// binary values, and how many values each repetition and definition level has where that says more than the
    /// null count.
    /// </summary>
    public bool SizeStatistics { get; init; } = true;

    /// <summary>
    /// Settings by column, keyed by the column's path in the Parquet schema, its names joined by dots: <c>"id"</c>,
    /// <c>"s.x"</c> (a struct field), <c>"l.list.element"</c> (list items), <c>"m.key_value.key"</c> and
    /// <c>"m.key_value.value"</c> (map keys and values). A path to a struct, list or map applies to every leaf column
    /// under it, the longest path that names a leaf winning. A path naming no column, or settings a leaf's type cannot
    /// take (an encoding of another type, a Bloom filter on booleans), are refused when the writer is created.
    /// </summary>
    public IReadOnlyDictionary<string, ParquetColumnOptions>? Columns { get; init; }

    /// <summary>
    /// The order the rows are sorted in, declared in every row group (<c>sorting_columns</c>), its keys in order: each a
    /// leaf column by its path in the Parquet schema (<c>["id"]</c>, <c>["s", "x"]</c> for a struct field), not inside a
    /// list or a map, not INT96 or INTERVAL, none twice; refused otherwise when the writer is created. Readers that
    /// use the declaration believe it (query engines mark the first key's column sorted and skip sorts): unless
    /// <see cref="VerifySortingColumns"/> is on, the writer does not check it, as pyarrow and arrow-rs do not. A
    /// declaration orders the rows within each row group. Null (the default) declares none.
    /// </summary>
    public IReadOnlyList<ParquetSortingColumn>? SortingColumns { get; init; }

    /// <summary>
    /// Whether the writer checks that the rows follow <see cref="SortingColumns"/>, each against the one before it
    /// (from one batch to the next, until <see cref="ParquetWriter.EndRowGroup"/> starts over), values compared as
    /// Arrow orders them (numbers by value, NaN above every number; strings and binary by their bytes; dictionary
    /// values by their values). The first row out of order fails the write and gives the file up, naming the row,
    /// the key and both values. NaN is above every number in either direction, as DuckDB and Spark sort it
    /// (pyarrow sorts it beside the nulls). Off by default.
    /// </summary>
    public bool VerifySortingColumns { get; init; }

    /// <summary>Whether every page carries the CRC32 of its bytes (as Spark writes).</summary>
    public bool WriteChecksums { get; init; } = true;

    /// <summary>
    /// The unit timestamps are stored in (null keeps each column's own; seconds, which Parquet lacks, are stored in
    /// milliseconds). Coarser units take only values they hold exactly. Spark reads milliseconds and microseconds,
    /// not nanoseconds.
    /// </summary>
    public TimeUnit? TimestampUnit { get; init; }

    /// <summary>
    /// The unit times of day of 64-bit columns (Arrow <c>time64</c>) are stored in: microseconds or nanoseconds (null
    /// keeps each column's own). Microseconds take only values they hold exactly; Iceberg's <c>time</c> is stored in
    /// microseconds, and engines may hold nanoseconds.
    /// </summary>
    public TimeUnit? TimeOfDayUnit { get; init; }

    /// <summary>Whether timestamps are stored as INT96 (the legacy layout of old Spark and Hive), without statistics.</summary>
    public bool Int96Timestamps { get; init; }

    /// <summary>
    /// Whether the Arrow schema is stored in the <c>ARROW:schema</c> key, so that Arrow readers restore what Parquet
    /// cannot say: time zone names, durations, INT96 units, dictionary columns, large and view types, field metadata.
    /// A timestamp reads back in the unit it is stored in (seconds as milliseconds, see <see cref="TimestampUnit"/>).
    /// </summary>
    public bool StoreArrowSchema { get; init; } = true;

    /// <summary>Extra key-value metadata of the file (<c>ARROW:schema</c> is reserved while <see cref="StoreArrowSchema"/> is on).</summary>
    public IReadOnlyDictionary<string, string>? Metadata { get; init; }

    /// <summary>
    /// Encrypt the file with Parquet modular encryption (see <see cref="ParquetEncryptionOptions"/>); null (the
    /// default) writes it in plain. Each file a writer or sink writes gets a file id and nonces of its own.
    /// </summary>
    public ParquetEncryptionOptions? Encryption { get; init; }

    /// <summary>
    /// The most threads the writer keeps busy encoding column chunks and compressing pages (the processor count by
    /// default; 1 writes on the caller's thread alone). The file is the same, byte for byte, whatever the number.
    /// </summary>
    public int MaxDegreeOfParallelism { get; init; } = Environment.ProcessorCount;

    /// <summary>
    /// Who owns the batches, which is a choice of speed or memory. <see cref="BatchOwnership.Caller"/> (the default):
    /// each batch is encoded before Write returns, its columns side by side; the least memory. With
    /// <see cref="BatchOwnership.Writer"/> and more than one thread, row groups are encoded side by side, straight from
    /// the batches handed over, which the writer holds until their rows are encoded: faster where a batch's columns
    /// alone keep few threads busy (few or cheap columns: measured up to twice as fast), for some hundreds of MiB more
    /// (row groups waiting and encoding; <see cref="RowGroupBytes"/> then counts the rows' logical Arrow bytes). Typed
    /// rows (<see cref="ParquetWriter{T}"/>) follow it too.
    /// </summary>
    public BatchOwnership BatchOwnership { get; init; } = BatchOwnership.Caller;

    /// <summary>
    /// With <see cref="BatchOwnership.Writer"/>, the logical Arrow bytes of the row groups encoded at once, at
    /// most, two row groups being always allowed; and of the rows handed over and not encoded yet (one segment at
    /// least). Measured (16 threads): row groups of 7 MB (128 Ki rows of a nested
    /// table) wrote fastest eight at a time, of 210 MB (1 Mi rows of eight flat columns) two at a time; of 85 MB (1 Mi
    /// typed rows of seven columns, 2026-11-20) three at a time: 330 ms, where six (512 MiB) took 380 ms and held
    /// 200 MiB more, one (128 MiB) 420 ms. More held memory and slowed the writes. Tests set less.
    /// </summary>
    internal long InFlightBytes { get; init; } = 256L << 20;

    /// <summary>
    /// Columns that are lists of key/value structs (the shape engines without a map type hold maps
    /// in) to be written as Parquet MAP groups, keys required: their paths as the writer names columns in its
    /// messages (struct fields joined by '.', a list's element as <c>[]</c>, a map's key and value as <c>.key</c> /
    /// <c>.value</c>), for example <c>m</c>, <c>s.m</c>, <c>a[]</c>. Null for none.
    /// </summary>
    internal IReadOnlySet<string>? MapColumns { get; init; }

    /// <summary>
    /// The threads the writer keeps busy, shared with other writers (files written side by side, such as one per
    /// partition: together they keep its <see cref="WorkBudget.Max"/> busy at most); null for a budget of
    /// <see cref="MaxDegreeOfParallelism"/> of its own. Its maximum should be <see cref="MaxDegreeOfParallelism"/>.
    /// </summary>
    internal WorkBudget? SharedBudget { get; init; }

    /// <summary>
    /// Where a batch's order check beside its encoding is scheduled (<see cref="VerifySortingColumns"/>); null for the
    /// thread pool. Tests hold its tasks back, so that the writer's thread checks the rows itself.
    /// </summary>
    internal TaskScheduler? CheckScheduler { get; init; }

    /// <summary>When data pages are compressed, with more than one thread (for tests: the bytes are the same either way).</summary>
    internal ParquetPageTiming PageTiming { get; init; }

    /// <summary>The spare page jobs the writer's pages take (for tests: a pool of their own; null: the process's).</summary>
    internal Writing.PageJobPool? PageJobs { get; init; }

    /// <summary>Leave the stream open when the writer is disposed.</summary>
    public bool LeaveOpen { get; init; }

    internal void Validate()
    {
        ArgumentNullException.ThrowIfNull(Compression, nameof(Compression));
        if (RowGroupRows <= 0) throw new ArgumentOutOfRangeException(nameof(RowGroupRows), RowGroupRows, "RowGroupRows must be positive.");
        if (RowGroupBytes <= 0) throw new ArgumentOutOfRangeException(nameof(RowGroupBytes), RowGroupBytes, "RowGroupBytes must be positive.");
        if (DataPageBytes <= 0) throw new ArgumentOutOfRangeException(nameof(DataPageBytes), DataPageBytes, "DataPageBytes must be positive.");
        if (DataPageRows <= 0) throw new ArgumentOutOfRangeException(nameof(DataPageRows), DataPageRows, "DataPageRows must be positive.");
        if (!Enum.IsDefined(BatchOwnership)) throw new ArgumentOutOfRangeException(nameof(BatchOwnership), BatchOwnership, "Unknown batch ownership.");
        if (MaxDegreeOfParallelism <= 0)
            throw new ArgumentOutOfRangeException(nameof(MaxDegreeOfParallelism), MaxDegreeOfParallelism, "The degree of parallelism must be positive.");
        if (DictionaryPageBytes <= 0) throw new ArgumentOutOfRangeException(nameof(DictionaryPageBytes), DictionaryPageBytes, "DictionaryPageBytes must be positive.");
        if (StatisticsTruncateLength is <= 0)
            throw new ArgumentOutOfRangeException(nameof(StatisticsTruncateLength), StatisticsTruncateLength, "StatisticsTruncateLength must be positive (null keeps bounds whole).");
        if (DataPageVersion is not (ParquetPageVersion.V1 or ParquetPageVersion.V2))
            throw new ArgumentOutOfRangeException(nameof(DataPageVersion), DataPageVersion, "Unknown page version.");
        foreach (var (path, column) in Columns ?? ReadOnlyDictionary<string, ParquetColumnOptions>.Empty)
        {
            if (column is null) throw new ArgumentNullException(nameof(Columns), $"The settings of column '{path}' are null.");
            if (!Enum.IsDefined(column.Encoding)) throw new ArgumentOutOfRangeException(nameof(Columns), column.Encoding, $"Unknown encoding for column '{path}'.");
            if (column.BloomFilter is { } bloom)
            {
                if (bloom.FalsePositiveRate is not (> 0 and < 1))
                    throw new ArgumentOutOfRangeException(nameof(Columns), bloom.FalsePositiveRate, $"The Bloom filter false positive rate of column '{path}' must lie between 0 and 1.");
                if (bloom.DistinctValues is <= 0)
                    throw new ArgumentOutOfRangeException(nameof(Columns), bloom.DistinctValues, $"The Bloom filter of column '{path}' must be sized for a positive number of distinct values.");
                if (bloom.MaxBytes < 32)
                    throw new ArgumentOutOfRangeException(nameof(Columns), bloom.MaxBytes, $"The Bloom filter of column '{path}' needs at least 32 bytes (one block).");
            }
        }
        if (SortingColumns is { } sorting)
        {
            foreach (ParquetSortingColumn? key in sorting)
            {
                if (key is null) throw new ArgumentNullException(nameof(SortingColumns), "A sorting column is null.");
                if (key.Path is null || key.Path.Count == 0 || key.Path.Any(string.IsNullOrEmpty))
                    throw new ArgumentException("A sorting column needs a path of names (its leaf column's path in the Parquet schema).", nameof(SortingColumns));
            }
        }
        if (VerifySortingColumns && SortingColumns is not { Count: > 0 })
            throw new ArgumentException("VerifySortingColumns checks the order SortingColumns declares: declare one.", nameof(VerifySortingColumns));
        if (StoreArrowSchema && Metadata?.ContainsKey(Schema.ArrowMapping.ArrowSchemaKey) == true)
            throw new ArgumentException($"The metadata key '{Schema.ArrowMapping.ArrowSchemaKey}' is written by the writer while StoreArrowSchema is on.", nameof(Metadata));
    }
}
