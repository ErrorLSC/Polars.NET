using Kaminari.Samidare.IR;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>How <see cref="OrcFile.OpenReader"/> reads an ORC file.</summary>
public sealed record OrcReadOptions
{
    /// <summary>
    /// The top-level columns to read, by name, returned in schema order (a name several columns share selects them
    /// all); null reads every column. The streams of the other columns are not decompressed or decoded (nor read,
    /// unless they lie between those read: a stripe read whole is read as one range, the pieces of a stripe read from
    /// its row groups' positions as coalesced ranges).
    /// </summary>
    public IReadOnlyList<string>? Columns { get; init; }

    /// <summary>
    /// The most rows to read, in order: the rows delivered (with <see cref="FilterRows"/>, after filtering; with a
    /// <see cref="Filter"/>, of the stripes and row groups its statistics do not rule out); null reads them all.
    /// </summary>
    public long? MaxRows { get; init; }

    /// <summary>Whether whoever reads may stop long before the end, no one knows when: a dataset begins with one stripe and reads ahead by more as they are taken, as it does for a small <see cref="MaxRows"/>.</summary>
    internal bool MayEnd { get; init; }

    /// <summary>
    /// A row filter in the query compiler's IR: stripes whose statistics show that no row can pass it are not read, nor
    /// the row groups of a stripe whose row index (its groups' statistics) or Bloom filters show it (a stripe's index
    /// streams of the filter's columns are read first, its data only when a group is left); what the statistics cannot
    /// decide is kept. With <see cref="FilterRows"/> the rows are filtered; without, the rows of the stripes and groups left are delivered.
    /// Columns are the top-level names, struct fields are reached with <c>StructFieldByName</c>; the semantics are the
    /// IR's (Kleene logic, NaN greater than every number).
    /// </summary>
    public ScalarExpr? Filter { get; init; }

    /// <summary>
    /// Whether only the rows where <see cref="Filter"/> is true are delivered (off by default). Conjuncts the reader
    /// cannot evaluate are left out, so the rows delivered may still include some the filter drops:
    /// <see cref="OrcReader.FiltersExactly"/> tells. Columns the filter reads are read even when not selected.
    /// </summary>
    public bool FilterRows { get; init; }

    /// <summary>
    /// The name of an Int64 column put first in the batches, numbering each row from 0 in the order of the file (before
    /// any filter: a row keeps its number); null adds none.
    /// </summary>
    public string? RowIndexColumn { get; init; }

    /// <summary>
    /// How many threads an <see cref="OrcDatasetReader"/> reads and decodes with at once (by default one per processor;
    /// -1 says the same): above 1, stripes of the dataset's files side by side on the thread pool, each stripe's
    /// columns side by side too, delivered in file order; 1, one stripe after the other. An <see cref="OrcReader"/> (one
    /// file) reads one stripe at a time, its columns one after another, whatever it says.
    /// </summary>
    public int MaxDegreeOfParallelism { get; init; } = Environment.ProcessorCount;

    /// <summary>Added to the numbers in <see cref="RowIndexColumn"/> (a dataset numbers rows across its files).</summary>
    internal long RowIndexOffset { get; init; }

    /// <summary>
    /// The Arrow types columns are read as, by top-level name (struct fields, list items and map entries matched below
    /// it, struct fields by name): where a value decodes straight into the type, it is read so; elsewhere the file's
    /// own type is kept (a dataset converts it). Decoded straight: a timestamp into another unit of the same kind (zoned
    /// or not; seconds, milliseconds and microseconds reach years 1 to 9999; a value with a finer fraction is refused),
    /// a decimal into one holding every value of its type (a decimal without a precision, Hive 0.11's, into any: values
    /// brought to it exactly, else refused), a BINARY into a fixed-size binary (a value of another length is refused), a
    /// LONG into microseconds of the day (Iceberg's time: a value outside a day is refused), a string or BINARY into its
    /// view type (Utf8View, BinaryView). A dataset sets it from its schema.
    /// </summary>
    internal IReadOnlyDictionary<string, Apache.Arrow.Types.IArrowType>? Types { get; init; }

    /// <summary>
    /// The file's columns under other names, as a dataset names them (matched by field id): the file's schema of the
    /// same shape, its top-level columns and struct fields renamed. <see cref="Columns"/>, <see cref="Types"/> and
    /// <see cref="Filter"/> then name them so.
    /// </summary>
    internal Apache.Arrow.Schema? Names { get; init; }

    /// <summary>
    /// With <see cref="FilterRows"/>, tests of rows beside the filter, by whoever knows more of the rows needed: rows they leave out are not delivered, nor their other
    /// columns decoded. A test of a column the file does not hold as the test reads it is not asked.
    /// </summary>
    internal IReadOnlyList<Sazanami.Filters.IRowTest> RowTests { get; init; } = [];

    /// <summary>
    /// The rows to read, by their numbers in the file (a dataset's selection of a file's rows); null reads every row.
    /// Stripes holding none of them are not read.
    /// </summary>
    internal Sazanami.Rows.RowRanges? Rows { get; init; }

    /// <summary>
    /// The rows a dataset's read passes over, those it would give first, before <see cref="MaxRows"/> are counted: found by the files' footers, the stripes and row groups before them not read.
    /// Not beside a filter, a row index across the files, or files that leave rows out by key.
    /// </summary>
    internal long SkipRows { get; init; }

    /// <summary>
    /// A dataset's: whether the rows are read from the last to the first, the files and the stripes of each backwards, the rows turned round by whoever decodes them, <see cref="MaxRows"/>
    /// counted from the end. Not beside a row index across the files (a file's own numbers its rows keep), nor rows passed over.
    /// </summary>
    internal bool FromEnd { get; init; }

    /// <summary>
    /// Whether, with a <see cref="Filter"/>, the row groups of a stripe its row index and Bloom filters rule out are left
    /// out (on by default; off only to compare against, in tests).
    /// </summary>
    internal bool PruneRowGroups { get; init; } = true;

    /// <summary>
    /// Whether a stripe with row groups ruled out is decoded as runs of the groups left, from their positions, reading
    /// only their bytes (on by default; off decodes it front to back, as tests compare against).
    /// </summary>
    internal bool SeekRowGroups { get; init; } = true;

    /// <summary>The threads a dataset's read has for the file, for how it slices a stripe whose rows are filtered as they are decoded.</summary>
    internal int Threads { get; init; } = 1;

    /// <summary>The pieces of a stripe's streams closer than this are fetched in one read (tests: 0, each run's own).</summary>
    internal long FetchGap { get; init; } = IO.CoalescedReads.Gap;

    /// <summary>
    /// The rows of a slice at most (whole row groups; at least one): a stripe a dataset reads on several threads, of two
    /// slices or more, whose row index positions its groups, decodes its columns in slices side by side, a batch each
    /// (0: stripes decoded whole; tests, and compared against).
    /// </summary>
    internal long SliceRows { get; init; } = 262_144;

    /// <summary>
    /// Tests: the row groups of a stripe to keep (by stripe and number of groups; false: ruled out), in place of those
    /// a filter's row index leaves (no filter needed).
    /// </summary>
    internal Func<int, int, bool[]>? KeepGroups { get; init; }

    internal void Validate()
    {
        if (MaxRows is < 0) throw new ArgumentOutOfRangeException(nameof(MaxRows), MaxRows, "The row limit is negative.");
        if (RowIndexColumn is "") throw new ArgumentException("The row index column needs a name.", nameof(RowIndexColumn));
        if (MaxDegreeOfParallelism is 0 or < -1)
            throw new ArgumentOutOfRangeException(nameof(MaxDegreeOfParallelism), MaxDegreeOfParallelism, "MaxDegreeOfParallelism must be positive or -1 (one per processor).");
    }
}
