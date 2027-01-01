using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files;

/// <summary>
/// How a dataset (files of one format read as one table: <c>ParquetDataset</c>, <c>IpcDataset</c>) finds and
/// describes its files; each format's options derive from it.
/// </summary>
public abstract record DatasetOptions
{
    /// <summary>The files the paths name, listed already: they are not listed again.</summary>
    internal DatasetListing? Listing { get; init; }

    /// <summary>
    /// Where the files are; null for the local file system (a path naming a URL, <c>scheme://…</c>, then needs a store).
    /// </summary>
    /// <remarks>
    /// A blocking read over a store that is not local (an object store, HTTP) waits for workers of the thread pool to
    /// complete its requests, as a blocking HTTP request does: where the pool is busy (a server, parallel work), read
    /// such a store with the asynchronous methods.
    /// </remarks>
    public IFileStore? Store { get; init; }

    /// <summary>
    /// File names starting with one of these are left out of listings and globs (Spark's <c>_SUCCESS</c>, temporary
    /// files); null leaves nothing out: hidden files and files starting with '_' are read, as dataframe engines do.
    /// </summary>
    public IReadOnlyList<string>? IgnorePrefixes { get; init; }

    /// <summary>The name of a string column appended to the batches, holding each row's file path (as listed); null adds none.</summary>
    public string? FilePathColumn { get; init; }

    /// <summary>
    /// The name of an Int64 column appended to the batches (after <see cref="FilePathColumn"/>), holding each row's
    /// number in its own file: from 0, as the file's rows come before any filter and before the rows a file's selection
    /// (a deletion vector's complement) leaves out, so that a row keeps its position (Iceberg's <c>_pos</c>, Spark's
    /// <c>_metadata.row_index</c>, DuckDB's <c>file_row_number</c>). Filters may read it: comparisons with integers
    /// (and their <c>And</c>, <c>Or</c>, <c>Not</c>, <c>In</c>) select Parquet files' rows before they are read; any
    /// filter on it filters the rows delivered when rows are filtered. A conjunct reading it and other columns too is
    /// refused when rows are filtered. Null: none.
    /// </summary>
    public string? FileRowIndexColumn { get; init; }

    /// <summary>
    /// Whether paths with <c>*</c>, <c>?</c> or <c>[</c> are globs (the default); false reads them as names. HTTP(S)
    /// URLs are never globs.
    /// </summary>
    public bool Glob { get; init; } = true;

    /// <summary>
    /// Whether the <c>key=value</c> directories of the paths give partition columns (<see cref="HivePartitioning"/>;
    /// by default only for a directory given alone).
    /// </summary>
    public HivePartitioning Partitioning { get; init; } = HivePartitioning.Auto;

    /// <summary>
    /// The types of the partition columns (by name; it may name more than the paths hold); null infers them (a
    /// column the files have takes its type; else booleans, integers, floats, dates when
    /// <see cref="ParseHiveDates"/>, strings). Required with <see cref="DatasetFile.PartitionValues"/>.
    /// Types: booleans, integers, floats, decimal128, dates, times, timestamps, strings, binaries (the UTF-8 of their texts).
    /// </summary>
    public Apache.Arrow.Schema? PartitionSchema { get; init; }

    /// <summary>
    /// The types of the members rows are read into, by their names (matched ignoring case where none is equal, then underscores too): a partition column that
    /// <see cref="PartitionSchema"/> does not type takes its member's, not one inferred from the values of the paths ("01" stays a text for a text).
    /// Whole numbers of the files are then read into narrower ones too: a value beyond the type's range fails the read.
    /// </summary>
    internal Apache.Arrow.Schema? MemberTypes { get; init; }

    /// <summary>
    /// The columns whoever reads the dataset wants in another type than its own, by name, filled in before the first read: the batches then hold
    /// them so, converted by the threads that decode. The reader's schema, and filters, tests of rows and orders remain over the dataset's types.
    /// </summary>
    internal Dictionary<string, Kaminari.Sazanami.Arrow.Compute.ArrowConversion>? Given { get; init; }

    /// <summary>Whether partition values are read as dates and timestamps when they are written so (on by default).</summary>
    public bool ParseHiveDates { get; init; } = true;

    /// <summary>
    /// How the dataset's columns are found (<see cref="DatasetSchemaMode"/>; by default the first file's), when no
    /// <see cref="Schema"/> is given.
    /// </summary>
    public DatasetSchemaMode SchemaMode { get; init; } = DatasetSchemaMode.FirstFile;

    /// <summary>
    /// The dataset's columns, given (as a table's schema records them): no file is read to find them. Files'
    /// columns convert to their types (see each format's dataset reader); columns the files have beyond them are not
    /// read; a column a file lacks is an error unless <see cref="AllowMissingColumns"/>. Nullability is not enforced
    /// (a dataset's columns are nullable). Not with <see cref="DatasetSchemaMode.UnionByName"/>.
    /// </summary>
    public Apache.Arrow.Schema? Schema { get; init; }

    /// <summary>
    /// Whether a column or struct field the dataset has and a file lacks is read as nulls for that file's rows (off
    /// by default: an error naming the file and the column). <see cref="DatasetSchemaMode.UnionByName"/> always does.
    /// </summary>
    public bool AllowMissingColumns { get; init; }

    /// <summary>
    /// The values that columns and struct fields a file lacks read as (a table's defaults: columns added after files were
    /// written), instead of nulls; see <see cref="ColumnDefault"/>. A field with a default may be missing from files
    /// without <see cref="AllowMissingColumns"/>. A file's own <see cref="DatasetFile.Defaults"/> come first. Filters
    /// read a missing column as its default (a file whose default rules it out is not read). Null: none.
    /// </summary>
    public IReadOnlyList<ColumnDefault>? Defaults { get; init; }

    /// <summary>
    /// Whether the files' columns and struct fields (at any depth: lists' elements and maps' keys and values gone
    /// through) match the dataset's ignoring case, as Spark (by default) and DuckDB match them; off by default. A field
    /// takes the dataset's field of its own name, else the one equal to it ignoring case that no field of the file
    /// names exactly; two fields of a file matching one that way are an error naming them (in JSON, where every record
    /// names its fields, a record's later field matching one it gave already is passed over, as a repeated key is). Batches use the dataset's
    /// names: a given <see cref="Schema"/>'s, else those the first file (or with <see cref="DatasetSchemaMode.UnionByName"/>
    /// the first file holding the column) spells. A Hive partition key equal to a column ignoring case is that column
    /// (the path's value wins, as for an equal one). The dataset's columns at one level (the columns added included)
    /// may not differ in case alone. The names given to readers (columns, paths, filters, defaults) are the dataset's,
    /// as they are spelled.
    /// </summary>
    public bool CaseInsensitiveNames { get; init; }

    /// <summary>
    /// Whether files' columns may convert to the dataset's types by conversions that approximate values (off by
    /// default: only lossless widenings): integers and decimals into floats that cannot hold them exactly (the
    /// nearest float), floats into narrower floats, times, timestamps and durations into a coarser unit (rounded
    /// down). Never narrower integers, wall-clock times into instants or back, strings into numbers or back,
    /// timestamps into dates. <see cref="DatasetSchemaMode.UnionByName"/> then also finds types for mixes such as
    /// 64-bit integers and floats (doubles).
    /// </summary>
    public bool AllowLossyCasts { get; init; }

    /// <summary>
    /// Whether every dictionary column (at any depth) is read with one dictionary for the whole dataset (off by
    /// default: each batch keeps its file's — or row group's — own). The dictionary grows as the files are read: its
    /// values in the order first seen, every batch's indices remapped into it, each batch carrying the dictionary as
    /// it is when the batch is read. Indices are of the type <see cref="Schema"/> declares for the dictionary, else
    /// Int32; more distinct values than that type reaches (2^31 at most) are an error naming the column. Equal values
    /// then have equal indices across the dataset (joins, groupings and appends need not compare values). Values are
    /// strings, binaries or fixed-width values.
    /// </summary>
    public bool UnifyDictionaries { get; init; }

    /// <summary>
    /// The footers shared between scans (<see cref="Files.FooterCache"/>: Parquet and Arrow IPC files of a store that
    /// another scan opened); null (the default): each scan reads its files' footers (a dataset keeps them between its
    /// own reads).
    /// </summary>
    public FooterCache? FooterCache { get; init; }

    /// <summary>
    /// How many files are open at once: read, planned (their footers read, their units started as threads allow) or
    /// opened ahead; null decides it: from local files and memory enough that small files keep every thread busy,
    /// from other stores 1024, so that the files after one whose request is slow keep being read meanwhile (their
    /// requests bounded by <see cref="MaxRequestsInFlight"/>). Set, it bounds the requests too.
    /// </summary>
    public int? MaxFilesInFlight { get; init; }

    /// <summary>
    /// How many requests to the store run at once (files opened, units fetched), those of the files read first let
    /// in first; null: 64 for stores whose requests wait on the network (not local files or memory, which are not
    /// bounded). Fewer suit a store close by, more a distant one; many more at once lose packets on the way. Set for
    /// local files or memory read on one thread, it bounds the files opened ahead (their reads come one at a time).
    /// </summary>
    public int? MaxRequestsInFlight { get; init; }

    /// <summary>The name of the options' type, for messages that point at an option.</summary>
    internal string Name => GetType().Name;

    internal virtual void Validate()
    {
        if (MaxFilesInFlight is < 1) throw new ArgumentOutOfRangeException(nameof(MaxFilesInFlight), MaxFilesInFlight, "At least one file is opened at a time.");
        if (MaxRequestsInFlight is < 1) throw new ArgumentOutOfRangeException(nameof(MaxRequestsInFlight), MaxRequestsInFlight, "At least one request runs at a time.");
        if (!Enum.IsDefined(Partitioning)) throw new ArgumentOutOfRangeException(nameof(Partitioning), Partitioning, "Unknown partitioning.");
        if (!Enum.IsDefined(SchemaMode)) throw new ArgumentOutOfRangeException(nameof(SchemaMode), SchemaMode, "Unknown schema mode.");
        if (Schema is { } given)
        {
            if (SchemaMode == DatasetSchemaMode.UnionByName)
                throw new ArgumentException("A given schema names the columns itself: it does not go with SchemaMode.UnionByName.", nameof(Schema));
            if (given.FieldsList.Count == 0) throw new ArgumentException("The given schema has no column.", nameof(Schema));
            if (given.FieldsList.Select(f => f.Name).Distinct(StringComparer.Ordinal).Count() != given.FieldsList.Count)
                throw new ArgumentException("The given schema names a column twice.", nameof(Schema));
        }
        if (PartitionSchema is { } schema)
        {
            foreach (Apache.Arrow.Field field in schema.FieldsList)
            {
                if (!Partitions.Supported(field.DataType))
                    throw new ArgumentException($"The partition column '{field.Name}' is of type {field.DataType.Name}, which partitions cannot be.", nameof(PartitionSchema));
            }
            if (schema.FieldsList.Select(f => f.Name).Distinct(StringComparer.Ordinal).Count() != schema.FieldsList.Count)
                throw new ArgumentException("The partition schema names a column twice.", nameof(PartitionSchema));
        }
        foreach (ColumnDefault entry in Defaults ?? []) ColumnDefaults.CheckPath(entry, $"{Name}.Defaults");
        if (FilePathColumn is "") throw new ArgumentException("The file path column needs a name.", nameof(FilePathColumn));
        if (FileRowIndexColumn is "") throw new ArgumentException("The file row index column needs a name.", nameof(FileRowIndexColumn));
        if (FileRowIndexColumn is not null && FileRowIndexColumn == FilePathColumn)
            throw new ArgumentException("The file row index column and the file path column need names of their own.", nameof(FileRowIndexColumn));
        if (IgnorePrefixes?.Any(string.IsNullOrEmpty) == true)
            throw new ArgumentException("A prefix of files to leave out is empty (it would leave out every file).", nameof(IgnorePrefixes));
    }
}

/// <summary>
/// A file of a dataset: its path in the store, and what is known of it beforehand, so that opening it asks the store
/// for less; each format's file derives from it.
/// </summary>
/// <param name="Path">The path, as the store spells it.</param>
/// <param name="Size">The size in bytes, when known (else the store is asked).</param>
/// <param name="PartitionValues">
/// The file's partition values by column (as a table's log of files records them): values of the
/// <see cref="DatasetOptions.PartitionSchema"/> types' CLR kinds (bool, integers, floats, decimal, DateOnly,
/// TimeOnly, DateTime, DateTimeOffset, string), or strings read as Hive values; null values allowed. Every file then gives every
/// column of the schema.
/// </param>
/// <param name="Defaults">
/// The values of columns and struct fields this file lacks, over the dataset's <see cref="DatasetOptions.Defaults"/>
/// (Iceberg's identity-partition values of a file written without the column, e.g.); see <see cref="ColumnDefault"/>.
/// </param>
public abstract record DatasetFile(string Path, long? Size = null, IReadOnlyDictionary<string, object?>? PartitionValues = null,
    IReadOnlyList<ColumnDefault>? Defaults = null)
{
    /// <summary>The file as the store listed it (its version, when the listing tells one): what a footer cache checks.</summary>
    internal StoredFile? Listed { get; init; }

    /// <summary>
    /// Rows of this file left out by their key values (Iceberg's equality deletes), after its rows are converted to
    /// the dataset's columns; null leaves none out. Parquet and Avro datasets apply it.
    /// </summary>
    internal RowExclusion? Exclude { get; init; }
}

/// <summary>Whether the <c>key=value</c> directories of a dataset's paths give partition columns.</summary>
public enum HivePartitioning
{
    /// <summary>Only for a directory given alone (the default): its subdirectories' keys.</summary>
    Auto,

    /// <summary>For every input: the keys of a directory's subdirectories, of every directory of a glob's or a file's path.</summary>
    On,

    /// <summary>No partition columns from paths.</summary>
    Off,
}

/// <summary>How a dataset's columns are found when no <see cref="DatasetOptions.Schema"/> is given.</summary>
public enum DatasetSchemaMode
{
    /// <summary>
    /// The first file's columns (the default; read when the dataset opens): the other files' columns must convert
    /// to their types (a wider type in a later file is an error), columns beyond them are not read.
    /// </summary>
    FirstFile,

    /// <summary>
    /// Every file's columns, by name, in the order they first appear (every file's schema is read when the dataset
    /// opens): each column of the narrowest type every file's converts to; a file lacking a column reads nulls for it.
    /// Struct fields unite the same way.
    /// </summary>
    UnionByName,
}
