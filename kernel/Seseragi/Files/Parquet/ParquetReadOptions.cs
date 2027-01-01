using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Rows;

namespace Kaminari.Seseragi.Files.Parquet;

/// <summary>How <see cref="ParquetFile.OpenReader"/> reads a file.</summary>
public sealed record ParquetReadOptions
{
    /// <summary>The top-level columns to read, by name, returned in file order; null reads all of them unless <see cref="ColumnPaths"/> selects some.</summary>
    public IReadOnlyList<string>? Columns { get; init; }

    /// <summary>
    /// Parts of top-level columns to read, each a path of field names from a top-level column down (<c>["add",
    /// "path"]</c>): the column is returned with only the struct fields on the paths. Paths go through lists to
    /// their elements' fields and through maps by <c>key</c> and <c>value</c>. Leaves off every path are not read.
    /// Combines with <see cref="Columns"/> (a column named there is read whole); null selects nothing by path.
    /// </summary>
    public IReadOnlyList<string[]>? ColumnPaths { get; init; }

    /// <summary>
    /// Values taken out of top-level VARIANT columns as columns of their own, after the selected columns in the order
    /// given (Spark's <c>try_variant_get</c>: see <see cref="VariantField"/>). Of a shredded column only the leaves the
    /// path needs are read: following its shredded fields and elements, a level's <c>value</c> only where the path may
    /// go on in it, the whole group where the path ends. The variant column itself is read only when selected too.
    /// A dataset takes them out of each file as that file shreds its values (after its columns, before the file path
    /// column); a file without the column holds nulls where the dataset reads missing columns as nulls. The filter
    /// cannot read them.
    /// </summary>
    public IReadOnlyList<VariantField>? VariantFields { get; init; }

    /// <summary>The row groups to read, by index, in the order given; null reads all of them.</summary>
    public IReadOnlyList<int>? RowGroups { get; init; }

    /// <summary>
    /// A row filter in the query compiler's IR, used as a hint: row groups whose statistics show that no row can
    /// pass it are not read, nor pages whose column index shows it (the pages of every column read for those rows are
    /// then skipped by the offset index, never read). Unless <see cref="FilterRows"/> is on, rows are not filtered, so
    /// the batches may still hold rows the filter drops; the caller applies it (as a plan keeps its filter above the scan). Columns are the file's top-level names, struct fields
    /// are reached with <c>StructFieldByName</c>; the semantics are the IR's (Kleene logic, NaN greater than every
    /// number). What cannot be decided from statistics keeps the row group. Null reads every row group.
    /// </summary>
    public ScalarExpr? Filter { get; init; }

    /// <summary>
    /// Whether only the rows where <see cref="Filter"/> is true are delivered (off by default: the filter only prunes).
    /// The columns the filter reads are decoded first, row group by row group, and the other columns only for the rows
    /// it keeps (late materialization). Comparisons of columns with literals or with each other, integer and floating
    /// arithmetic (operands of one type), casts between numbers and IN lists are evaluated here; conjuncts the reader
    /// cannot evaluate (functions, powers, …) are left out, so the rows delivered may still include some the filter drops:
    /// <see cref="ParquetReader.FiltersExactly"/> tells. Columns the filter reads are read even when not selected, so
    /// damage in them fails the read. Batches may then hold fewer rows than <see cref="BatchSize"/>.
    /// </summary>
    public bool FilterRows { get; init; }

    /// <summary>
    /// Whether <see cref="Filter"/>'s equality tests (<c>=</c>, null-safe <c>=</c>, <c>IN</c>) also consult the column
    /// chunks' Bloom filters (on by default): a row group whose filter rules the value out is not read. Each filter is
    /// read once per file.
    /// </summary>
    public bool BloomFilters { get; init; } = true;

    /// <summary>
    /// The rows to read, by their numbers in the file (from 0, row groups in file order); null reads every row. A row
    /// group without a selected row is not read; pages wholly between selected rows are passed over unread where their
    /// headers tell their rows. Combines with <see cref="RowGroups"/> and <see cref="Filter"/> (rows of the row groups
    /// they keep). A deletion vector is <c>RowRanges.FromIndices(deleted).Complement(rowCount)</c>.
    /// </summary>
    public RowRanges? Rows { get; init; }

    /// <summary>
    /// The name of an Int64 column put first in the batches, holding each row's number in the file (as
    /// <see cref="Rows"/> numbers them, before any filter); null adds none. It must differ from the names of the
    /// columns read.
    /// </summary>
    public string? RowIndexColumn { get; init; }

    /// <summary>
    /// The most rows to read, in the order they are delivered, counted after <see cref="Filter"/> and <see cref="Rows"/>
    /// left out what they could (with <see cref="FilterRows"/>, the rows delivered after filtering: row groups ahead
    /// of the consumer may then be decoded beyond the last row delivered); null reads them all.
    /// </summary>
    public long? MaxRows { get; init; }

    /// <summary>The largest number of rows per record batch. Batches never span row groups.</summary>
    public int BatchSize { get; init; } = 65_536;

    /// <summary>
    /// How many threads decode at once (all cores by default; 1 reads on the calling thread). The columns of a row
    /// group are decoded side by side, and several row groups at once; batches still come in order. Up to this many
    /// decoded row groups (fewer when they are large) are held in memory ahead of the consumer. <see
    /// cref="ParquetReader{T}"/> also turns up to this many batches into rows at once.
    /// </summary>
    public int MaxDegreeOfParallelism { get; init; } = Environment.ProcessorCount;

    /// <summary>
    /// Whether a local file is read through a memory mapping (<see cref="ParquetMemoryMap"/>; <see
    /// cref="ParquetMemoryMap.Auto"/> by default). Only files opened by path are mapped: other sources (streams, even
    /// file streams, memory, stores) ignore it.
    /// </summary>
    public ParquetMemoryMap MemoryMap { get; init; } = ParquetMemoryMap.Auto;

    /// <summary>Whether to check the CRC32 of every page that carries one (a mismatch is an error).</summary>
    public bool VerifyChecksums { get; init; }

    /// <summary>
    /// Whether the rows of each row group that declares an order (<see cref="ParquetRowGroup.SortingColumns"/>) are
    /// checked to follow it, as <see cref="ParquetWriteOptions.VerifySortingColumns"/> checks them when writing: each
    /// row read against the one read before it in its row group, values compared as Arrow orders them (numbers by value,
    /// NaN above every number; strings and binary by their bytes; dictionary values by their values). The first row
    /// out of order fails the read, naming the row group, the row (numbered in its row group), the key and both values.
    /// Off by default: readers that use declarations believe them (query engines mark the first key's column sorted).
    /// </summary>
    /// <remarks>
    /// The rows checked are the rows read: with <see cref="Rows"/>, page pruning or <see cref="FilterRows"/> they are
    /// some of the row group's, which still follow its order when it holds, and the others are not read to check them.
    /// Key columns not selected are read for the check and left out of the batches. Keys whose values have no order
    /// here end the keys checked (the declaration's keys before them still are): INT96 and INTERVAL values, fields in a
    /// list, a map or a variant, columns the file lacks or whose key was not given, and a key named twice. Row groups
    /// without a declaration are not checked, nor the order of row groups among themselves (see
    /// <see cref="ParquetMetadata.FileOrder"/>).
    /// NaN is above every number in either direction, as DuckDB and Spark sort it: descending it comes first.
    /// pyarrow sorts NaN beside the nulls instead, so its float keys holding NaN, sorted descending or with nulls first,
    /// fail the check. With <see cref="FilterRows"/> and <see cref="MaxRows"/>, the rows a row group's filter keeps are
    /// checked whole, also those after the last row delivered.
    /// </remarks>
    public bool VerifySortingColumns { get; init; }

    /// <summary>Whether unannotated BYTE_ARRAY columns are read as strings (as old Impala and Hive files need).</summary>
    public bool BinaryAsString { get; init; }

    /// <summary>
    /// Whether strings and binaries are returned in Arrow's view layout (<c>Utf8View</c>, <c>BinaryView</c>; the
    /// default): 16 bytes per value, short values inline, longer ones pointing into data buffers, so that values of a
    /// dictionary-encoded column share the dictionary's bytes instead of being copied per row. Vectorized engines
    /// (DuckDB and others) work in this layout. False returns <c>Utf8</c> and <c>Binary</c> (offsets and contiguous bytes). Columns the
    /// file's Arrow schema marks as dictionaries are returned as dictionaries either way.
    /// </summary>
    public bool ViewTypes { get; init; } = true;

    /// <summary>
    /// The unit INT96 timestamps are read in when the file's Arrow schema does not give one: microseconds (the
    /// default; years 1 to 9999 fit) or nanoseconds (years 1677 to 2262; values outside are an error).
    /// </summary>
    public TimeUnit Int96Unit { get; init; } = TimeUnit.Microsecond;

    /// <summary>
    /// The time zone INT96 timestamps are read in when the file's Arrow schema does not give one: null (the default)
    /// reads them as wall-clock values, as Arrow readers do; "UTC" reads them as the instants Spark, Hive and Impala
    /// store in them (a Spark TIMESTAMP column).
    /// </summary>
    public string? Int96Timezone { get; init; }

    /// <summary>
    /// With <see cref="FilterRows"/>: tests that leave out rows no one needs, beside the filter. Without a filter their columns are read
    /// first, as a filter's are; beside one, those of their columns that it does not read are read after it, for the rows it keeps, and the
    /// tests asked of those rows. A test is asked where the file has its columns as flat columns of the types it names (a dataset: where
    /// they are the files' own columns, read as they are); elsewhere its rows are all delivered. Nor is it asked where nothing is read
    /// after it (every selected column is the filter's or a test's), nor, where a row group's columns decode side by side, beside a
    /// filter that keeps few of its rows (<see cref="ParquetReader.LateTestsFrom"/>): the rows are then the filter's.
    /// <see cref="ParquetReader.FiltersExactly"/> speaks of the filter alone.
    /// </summary>
    internal IReadOnlyList<Kaminari.Sazanami.Filters.IRowTest> RowTests { get; init; } = [];

    /// <summary>
    /// With <see cref="VerifySortingColumns"/>, how many of each declaration's keys are checked at most, from the first on; null: all that
    /// can be. For a reader that leans on a prefix of the declared order: keys behind it are not its concern.
    /// </summary>
    internal int? SortingKeysVerified { get; init; }

    /// <summary>
    /// With <see cref="VerifySortingColumns"/>, what a row out of order tells its reader to do, in place of the advice to read without the
    /// check: for a reader that asked for the check on behalf of someone who cannot set this option.
    /// </summary>
    internal string? SortingBreakAdvice { get; init; }

    /// <summary>Whether whoever reads may stop long before the end: a dataset begins with one row group and reads ahead by more as they are taken, as it does for <see cref="MaxRows"/> behind a filter.</summary>
    internal bool MayEnd { get; init; }

    /// <summary>
    /// Whether the rows are read from the last to the first: the row groups backwards (a dataset's files too), the rows of each turned round
    /// by whoever decodes it, <see cref="MaxRows"/> counted from the end. The numbers and paths of rows are those they have. An order
    /// verified is still the file's, looked at before the rows are turned. A dataset does not number its rows so (<see cref="RowIndexColumn"/>).
    /// </summary>
    internal bool FromEnd { get; init; }

    /// <summary>
    /// Flat columns of strings and binaries that may come as dictionaries (Int32 indices) where a chunk is one in the file, whatever type the schema says: for
    /// who computes with each entry once. Null: none.
    /// </summary>
    internal IReadOnlyList<string>? KeepDictionaries { get; init; }

    /// <summary>
    /// Top-level columns of decimals of at most 18 digits that are read as Arrow's decimals of 64 bits, for who computes with those; a column that is none
    /// is read as it is. Null: none.
    /// </summary>
    internal IReadOnlyCollection<string>? NarrowDecimals { get; init; }

    /// <summary>
    /// Whether long strings and binaries read as views may stay in the pages they were decompressed to, which the batches then share (on by default; off to compare against, in tests).
    /// </summary>
    internal bool SharePages { get; init; } = true;

    /// <summary>
    /// A dataset's: the rows passed over, that many of the first it would deliver (<see cref="FromEnd"/>: the last ones of the files), before <see cref="MaxRows"/>
    /// are counted. Of the files they fill the footers alone are read. Not beside a filter or tests of rows, numbers across the files, or files that leave rows out
    /// by their keys.
    /// </summary>
    internal long SkipRows { get; init; }

    /// <summary>Added to the numbers in <see cref="RowIndexColumn"/> (a dataset numbers rows across its files).</summary>
    internal long RowIndexOffset { get; init; }

    /// <summary>How column chunks are read (tests and measurements force one; the default follows the source).</summary>
    internal ChunkReading Reading { get; init; }

    /// <summary>Whether the definition levels of flat optional columns are decoded as validity bits (tests turn it off to compare).</summary>
    internal bool LevelsAsBits { get; init; } = true;

    /// <summary>
    /// Fetched pieces of column chunks closer than this come in one read (the bytes between are read and unused): on
    /// an object store each read is a request. Tests set 0 to see that skipped pages are never requested.
    /// </summary>
    internal long FetchGap { get; init; } = IO.CoalescedReads.Gap;

    /// <summary>How the rows a filter keeps are read (<see cref="FilterRows"/>; tests force each way).</summary>
    internal LateMaterialization LateMaterialization { get; init; }

    /// <summary>Row groups are started ahead of the consumer while their uncompressed sizes stay within this (at least one is).</summary>
    internal long InFlightBytes { get; init; } = 512L << 20;

    /// <summary>The rows a slice of a row group decoded in slices holds at least (whole batches; tests use small ones).</summary>
    internal int SliceTarget { get; init; } = ParquetReader.SliceTarget;

    /// <summary>Whether a column's slices that start in one page decode as one (for measurements).</summary>
    internal bool MergeCoarseSlices { get; init; } = true;

    /// <summary>What a typed reader asks of its plan: these options' columns (or paths), filter and rows.</summary>
    internal TypedRequest TypedRequest => new(Columns, ColumnPaths is not null, Filter, MaxRows, "Parquet");

    /// <summary>The options a typed reader reads its batches with: the plan's columns, rows and filter.</summary>
    internal ParquetReadOptions Typed<T>(TypedPlan<T> plan)
    {
        ParquetReadOptions chosen = this with { Columns = plan.Columns, MaxRows = plan.MaxRows };
        return plan.FilterRows ? chosen with { Filter = plan.Filter, FilterRows = true } : chosen;
    }

    internal void Validate()
    {
        if (BatchSize <= 0) throw new ArgumentOutOfRangeException(nameof(BatchSize), BatchSize, "The batch size must be positive.");
        if (MaxRows < 0) throw new ArgumentOutOfRangeException(nameof(MaxRows), MaxRows, "The most rows to read cannot be negative.");
        if (SkipRows < 0) throw new ArgumentOutOfRangeException(nameof(SkipRows), SkipRows, "The rows passed over cannot be negative.");
        if (RowIndexColumn is "") throw new ArgumentException("The row index column needs a name.", nameof(RowIndexColumn));
        if (MaxDegreeOfParallelism <= 0)
            throw new ArgumentOutOfRangeException(nameof(MaxDegreeOfParallelism), MaxDegreeOfParallelism, "The degree of parallelism must be positive.");
        if (!Enum.IsDefined(MemoryMap)) throw new ArgumentOutOfRangeException(nameof(MemoryMap), MemoryMap, "Unknown memory map mode.");
        if (!Enum.IsDefined(LateMaterialization)) throw new ArgumentOutOfRangeException(nameof(LateMaterialization), LateMaterialization, "Unknown mode.");
        if (Int96Unit is not (TimeUnit.Microsecond or TimeUnit.Nanosecond))
            throw new ArgumentOutOfRangeException(nameof(Int96Unit), Int96Unit, "INT96 timestamps are read in microseconds or nanoseconds.");
    }
}

/// <summary>
/// How the columns a filter does not read are read for the rows it keeps (<see cref="ParquetReadOptions.FilterRows"/>): the selected
/// ones, and before them those of the tests of rows beside it.
/// </summary>
internal enum LateMaterialization
{
    /// <summary>
    /// <see cref="Masked"/> when nearly every page read holds a kept row (<see cref="ParquetReader.MaskedPagesFrom"/>;
    /// without offset indexes, by runs of kept rows: <see cref="ParquetReader.MaskedRunsFrom"/>), else <see cref="Sparse"/>.
    /// </summary>
    Auto,

    /// <summary>Decoded for the rows the filter read and filtered batch by batch (batches keep the filter's boundaries).</summary>
    Dense,

    /// <summary>
    /// Decoded for the rows kept only, passing over the others (short gaps between many runs are read with them and left out): in the
    /// filter's batches where a selected column is decoded already, for the filter or a test (it is not read again), else every selected
    /// column in full batches; also whenever a selected column is nested.
    /// </summary>
    Sparse,

    /// <summary>
    /// Decoded for the rows the filter read, appending the rows kept only (the filter's mask goes into decoding; the
    /// batches keep the filter's boundaries); columns whose values are bits or none are read as <see cref="Dense"/> does.
    /// </summary>
    Masked,
}

/// <summary>How a reader gets the bytes of column chunks.</summary>
internal enum ChunkReading
{
    /// <summary>As the source suits: sliced from memory, page by page from a local file, else fetched.</summary>
    Auto,

    /// <summary>A row group's chunks fetched with few ranged reads before decoding.</summary>
    Fetch,

    /// <summary>Sliced from the source's memory (when it has none: as <see cref="Auto"/>).</summary>
    Slice,

    /// <summary>Read page by page from the source.</summary>
    Stream,
}

/// <summary>
/// How the bytes of a Parquet file opened by path are read. Reads through a mapping skip the copy of each page out of
/// the operating system's page cache: in our measurements that pays for uncompressed fixed-width columns, for
/// uncompressed short strings and for Snappy-compressed columns, and costs on uncompressed long strings and
/// Zstandard-compressed columns read on many threads, which <see cref="Auto"/> therefore keeps reading the ordinary way.
/// </summary>
/// <remarks>
/// While a file is mapped, it must not be truncated by another process: reading pages that no longer exist ends the
/// process (SIGBUS on Unix, an access violation on Windows), which no exception handler can catch. Batches never point
/// into the mapping: their values are copied, so they outlive the file.
/// </remarks>
public enum ParquetMemoryMap
{
    /// <summary>Ordinary reads, page by page.</summary>
    Off,

    /// <summary>Every column chunk decoded straight from the mapping.</summary>
    On,

    /// <summary>
    /// Decoded from the mapping: Snappy-compressed column chunks, uncompressed fixed-width ones, and uncompressed string
    /// and binary ones without a dictionary averaging 16 bytes a value or less (by the footer's sizes); the others read
    /// page by page (the default).
    /// </summary>
    Auto,
}

/// <summary>A value taken out of a VARIANT column (<see cref="ParquetReadOptions.VariantFields"/>).</summary>
/// <param name="Name">The name of the column it becomes.</param>
/// <param name="Column">The top-level VARIANT column it is taken from.</param>
/// <param name="Path">Where in each value, in Spark's syntax: <c>$</c>, <c>.name</c>, <c>['name']</c>, <c>[n]</c>
/// (<see cref="Kaminari.Sazanami.Variants.VariantPath"/>).</param>
/// <param name="Type">The type to convert to as Spark's <c>try_variant_get</c> does (null where the path finds
/// nothing or the value does not convert): boolean, 8- to 64-bit integers, float, double, decimal, string, binary,
/// date, timestamp of microseconds (with a zone: an instant; without: a wall time). Null: the value as a variant.</param>
public sealed record VariantField(string Name, string Column, string Path, IArrowType? Type = null);
