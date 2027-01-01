using Kaminari.Sazanami.Data.Generated;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Compute;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Schema;
using static Kaminari.Sazanami.Concurrency.DualMode;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Files.Parquet;

/// <summary>
/// Parquet files read as one table: files named, directories (every file below them), globs (<c>*</c>, <c>?</c>,
/// <c>[...]</c>, <c>**</c> as a whole segment), or a list of files known beforehand, from the local file system or a
/// store (<see cref="DatasetOptions.Store"/>). The columns are the first file's, every file's united
/// (<see cref="DatasetSchemaMode"/>), or given (<see cref="DatasetOptions.Schema"/>); files' columns convert
/// to the dataset's types by lossless widenings (<see cref="ParquetDatasetReader"/>), columns they have beyond them
/// are not read.
/// </summary>
/// <remarks>
/// Paths are expanded as dataframe engines expand them: each glob's or directory's files in path order, inputs in the order
/// given; directories and empty files are left out of listings; files of a directory given alone must share their
/// extension; hidden files and files starting with '_' are read unless <see cref="DatasetOptions.IgnorePrefixes"/>
/// says otherwise. A dataset's columns are nullable: its files may declare them differently.
/// </remarks>
public sealed class ParquetDataset : IDisposable, IAsyncDisposable
{
    private static readonly ParquetReadOptions DefaultRead = new();

    /// <summary>How many footers are read at once (a dataset united by name reads every one when it opens).</summary>
    internal const int FootersAtOnce = 16;

    /// <summary>The first file's footer, when the dataset's columns are that file's (kept: the schema came from it).</summary>
    private readonly ParquetMetadata? _first;

    /// <summary>How the files are read by field id (<see cref="ParquetFieldMatching.ByFieldId"/>); null by name.</summary>
    internal FileProjection? Projection { get; }

    private ParquetDataset(IFileStore store, ParquetDatasetOptions options, ParquetDatasetFile[] files, KeptFooters kept, FooterInterner interner,
        ParquetMetadata? first, Apache.Arrow.Schema fileSchema, Partitions? partitions)
    {
        Store = store;
        Options = options;
        Files = files;
        Footers = kept;
        Interner = interner;
        _first = first;
        // One dictionary per column for the dataset: read with Int32 indices, delivered with the given schema's (or Int32).
        if (options.UnifyDictionaries) fileSchema = DictionaryUnifier.Unified(fileSchema);
        FileSchema = fileSchema;
        if (options.UnifyDictionaries && options.Schema is { } declared) fileSchema = DictionaryUnifier.Declared(fileSchema, declared);
        Partitions = partitions;
        if (options.FieldMatching == ParquetFieldMatching.ByFieldId)
            Projection = new FieldIdProjection(options.Schema!, options.NameMapping, options.IdsByName, name => partitions?.IndexOf(name) >= 0 || name == options.FilePathColumn);
        else if (options.CaseInsensitiveNames)
            Projection = new NameProjection(FileSchema, name => partitions?.IndexOf(name) >= 0 || name == options.FilePathColumn);
        Schema = new Apache.Arrow.Schema(DatasetFiles.Columns(fileSchema, partitions, p => PartitionField(p, views: true), options, DatasetFiles.Nullable), fileSchema.Metadata);
        DatasetFiles.CheckNames(options, Schema, message => new ArgumentException(message, nameof(options)));
        PartitionSchema = partitions?.Schema(options.PartitionSchema);
    }

    /// <summary>The partition values of the files (one row per file), when the dataset is partitioned.</summary>
    internal Partitions? Partitions { get; }

    /// <summary>
    /// The partition columns, in the order of the keys, as read with default options: the type given in
    /// <see cref="DatasetOptions.PartitionSchema"/>, else the type inferred (strings in the view layout unless
    /// <see cref="ParquetReadOptions.ViewTypes"/> is off); null when the dataset is not partitioned.
    /// </summary>
    public Apache.Arrow.Schema? PartitionSchema { get; }

    /// <summary>Partition column <paramref name="index"/> as batches hold it: inferred strings follow the reader's layout.</summary>
    internal Field PartitionField(int index, bool views) => Partitions!.Field(index, Options.PartitionSchema, views);

    /// <summary>The store the files are read from.</summary>
    internal IFileStore Store { get; }

    internal ParquetDatasetOptions Options { get; }

    /// <summary>The dataset's columns from files (the first file's, united or given), read with default options.</summary>
    internal Apache.Arrow.Schema FileSchema { get; }

    /// <summary>
    /// The schema read with default options: the columns from files (the first file's, every file's united, or the
    /// given ones; nullable), then the partition columns the files do not have, then the file path column if asked
    /// (strings in the view layout; <see cref="ParquetReadOptions.ViewTypes"/> off makes them plain strings).
    /// </summary>
    public Apache.Arrow.Schema Schema { get; }

    /// <summary>
    /// The dataset's columns from files as a reader with <paramref name="options"/> reads them (their layouts and
    /// types follow the options): the given schema, the first file's, or every file's united.
    /// </summary>
    /// <exception cref="ParquetFormatException">A file's schema is damaged, or (united) no type holds a column's types in two files.</exception>
    internal Apache.Arrow.Schema ColumnsFor(ParquetReadOptions options)
    {
        Apache.Arrow.Schema columns = ArrowMapping.Narrowed(ColumnsOf(options), options.NarrowDecimals);
        return Options.UnifyDictionaries ? DictionaryUnifier.Unified(columns) : columns;
    }

    private Apache.Arrow.Schema ColumnsOf(ParquetReadOptions options)
    {
        if (Options.Schema is { } given) return Layout(given, options.ViewTypes);
        if (Options.SchemaMode == DatasetSchemaMode.UnionByName)
        {
            // United once with default options when the dataset opened; again only for other layouts.
            var layout = (options.ViewTypes, options.BinaryAsString, options.Int96Unit, options.Int96Timezone);
            if (layout == (DefaultRead.ViewTypes, DefaultRead.BinaryAsString, DefaultRead.Int96Unit, DefaultRead.Int96Timezone)) return FileSchema;
            lock (_unitedLock)
            {
                if (_united.TryGetValue(layout, out Apache.Arrow.Schema? known)) return known;
            }
            var footers = new ParquetMetadata?[Files.Count];
            for (int i = 0; i < footers.Length; i++) footers[i] = Footer(i);
            DualMode.Sync(ReadFootersAsync(Store, [.. Files], footers, Footers, Interner, Options.Decryption, useAsync: false, default, cache: Options.FooterCache)); // those not kept
            Apache.Arrow.Schema united = Union(Files, footers!, options, Options);
            lock (_unitedLock) _united[layout] = united;
            return united;
        }
        return SchemaOf(Files[0].Path, Footer(0)!, options);
    }

    // United by name, in layouts other than the default (read with other options): made once each, the footers read once.
    private readonly object _unitedLock = new();
    private readonly Dictionary<(bool, bool, TimeUnit, string?), Apache.Arrow.Schema> _united = [];

    /// <summary>
    /// The columns a filter reads, as a reader with <paramref name="options"/> filters them: the columns from files (a
    /// partition column of the same name in its place), then the other partition columns, then the file path column.
    /// </summary>
    internal Apache.Arrow.Schema FilterSchema(ParquetReadOptions options) =>
        new(DatasetFiles.Columns(ColumnsFor(options), Partitions, p => PartitionField(p, options.ViewTypes), Options, pathView: options.ViewTypes, refuseClashes: false), null);

    /// <summary>A file's schema as a reader with <paramref name="options"/> reads it.</summary>
    internal static Apache.Arrow.Schema SchemaOf(string path, ParquetMetadata footer, ParquetReadOptions options)
    {
        try
        {
            return SchemaShape.Of(footer.Thrift!).Mapping(options).Schema;
        }
        catch (ParquetFormatException e)
        {
            throw InFile(path, e);
        }
    }

    /// <summary>The files' columns united by name: first appearance order, each of the narrowest type holding the files'.</summary>
    private static Apache.Arrow.Schema Union(IReadOnlyList<ParquetDatasetFile> files, ParquetMetadata[] footers, ParquetReadOptions options, ParquetDatasetOptions dataset) =>
        DatasetFiles.Union([.. files.Select((f, i) => (f.Path, SchemaOf(f.Path, footers[i], options)))], dataset, message => new ParquetFormatException(message));

    /// <summary>
    /// A schema's strings and binaries (nested ones too) in the layout a reader returns: views, or plain offsets
    /// (dictionaries' values always plain).
    /// </summary>
    internal static Apache.Arrow.Schema Layout(Apache.Arrow.Schema schema, bool views) =>
        new([.. schema.FieldsList.Select(f => ArrowFields.Retyped(f, Layout(f.DataType, views)))], schema.Metadata);

    private static IArrowType Layout(IArrowType type, bool views) => type switch
    {
        StringType or LargeStringType or StringViewType => views ? StringViewType.Default : StringType.Default,
        BinaryType or LargeBinaryType or BinaryViewType => views ? BinaryViewType.Default : BinaryType.Default,
        DictionaryType d => new DictionaryType(d.IndexType, Layout(d.ValueType, views: false), d.Ordered), // a reader's dictionaries hold plain values
        StructType s => new StructType([.. s.Fields.Select(f => ArrowFields.Retyped(f, Layout(f.DataType, views)))]),
        ListType l => new ListType(ArrowFields.Retyped(l.ValueField, Layout(l.ValueDataType, views))),
        LargeListType l => new ListType(ArrowFields.Retyped(l.ValueField, Layout(l.ValueDataType, views))),
        FixedSizeListType l => new FixedSizeListType(ArrowFields.Retyped(l.ValueField, Layout(l.ValueDataType, views)), l.ListSize),
        MapType m => new MapType(ArrowFields.Retyped(m.KeyField, Layout(m.KeyField.DataType, views)), ArrowFields.Retyped(m.ValueField, Layout(m.ValueField.DataType, views)), m.KeySorted),
        _ => type,
    };

    /// <summary>The files, in the order read.</summary>
    public IReadOnlyList<ParquetDatasetFile> Files { get; }

    /// <summary>The footer of file <paramref name="index"/>, when given, kept (see <see cref="KeptFooters"/>), or the schema's.</summary>
    internal ParquetMetadata? Footer(int index) =>
        Files[index].Metadata ?? (index == 0 ? _first : null) ?? (Footers.Get(index) is { } kept ? ParquetMetadata.ParseFooter(kept.Span, Interner) : null);

    /// <summary>
    /// The order all the dataset's rows come in, as a read that checks declared orders
    /// (<see cref="ParquetReadOptions.VerifySortingColumns"/>) proves it. Of one file: the leading keys of its proven order
    /// (<see cref="ParquetMetadata.FileOrder"/>: the row groups follow each other by their statistics) that are columns
    /// themselves and that the check reads in every row group (it fails the read where a row group's rows do not
    /// follow them), up to the first that a partition column of its name stands in for (the dataset's column is then no
    /// column of the file). Of several: the leading keys that is so of in each (files without rows aside), held in the dataset's
    /// type, where each file's rows come behind those of the file before it: by the first and last rows the files tell
    /// (<see cref="Writing.FileOrderMark"/>), else by their statistics on the first key, and where
    /// two files tie there, that key alone. Empty where columns are given, or matched by field id or without case (they are
    /// not the files' own), of files not listed in that order, and of more than <see cref="ParquetDatasetStatistics.MostFooters"/>.
    /// </summary>
    /// <remarks>
    /// Asked for the first time it reads the footers that are not at hand: the first two files' before the others', for most
    /// datasets without an order show it there. A footer that cannot be read says no order: whoever reads that file is told.
    /// </remarks>
    internal IReadOnlyList<ParquetSortingColumn> CheckedOrder => (_order ??= Checked()).Keys;

    /// <summary>Whether the footers prove that a key of <see cref="CheckedOrder"/> is null in no row: every row group that has rows counts its nulls, and counts none.</summary>
    internal bool HoldsNoNull(ParquetSortingColumn key) => (_order ??= Checked()).WithoutNulls.Contains(key);

    private ProvenOrder? _order;

    private sealed record ProvenOrder(ParquetSortingColumn[] Keys, ParquetSortingColumn[] WithoutNulls)
    {
        public static readonly ProvenOrder None = new([], []);
    }

    private ProvenOrder Checked()
    {
        int count = Files.Count;
        if (count > ParquetDatasetStatistics.MostFooters || Options.Schema is not null || Projection is not null) return ProvenOrder.None;
        ParquetSortingColumn[]? keys = null;
        HashSet<ParquetSortingColumn> nullable = [];
        ParquetMetadata? before = null;
        var footers = new ParquetMetadata?[count];
        try
        {
            for (int from = 0, to = 1; from < count; (from, to) = (to, from == 0 ? Math.Min(2, count) : count))
            {
                for (int i = from; i < to; i++) footers[i] = Footer(i);
                DualMode.Sync(ReadFootersAsync(Store, [.. Files], footers, Footers, Interner, Options.Decryption, useAsync: false, default, [.. Enumerable.Range(from, to - from)], Options.FooterCache));
                for (int i = from; i < to; i++)
                {
                    ParquetMetadata footer = footers[i]!;
                    if (footer.Thrift is null) return ProvenOrder.None;
                    if (footer.RowGroups.All(static g => g.RowCount == 0)) continue;
                    ParquetSortingColumn[] own = OrderOf(footer);
                    keys = keys is null ? own : [.. keys.Zip(own).TakeWhile(static k => k.First.Equals(k.Second)).Select(static k => k.First)];
                    if (keys.Length > 0 && before is not null)
                    {
                        // (Of files that tell their first and last rows all keys are compared.)
                        int? marked = Writing.FileOrderMark.Between(before.Thrift!.OrderMark, footer.Thrift.OrderMark, keys);
                        keys = marked is not null ? marked <= 0 ? keys : [] : Pruning.SortOrders.Between(before.Thrift!, footer.Thrift, keys[0]) switch
                        {
                            < 0 => keys,
                            0 => keys[..1],
                            _ => [],
                        };
                    }
                    if (keys.Length == 0) return ProvenOrder.None;
                    nullable.UnionWith(keys.Where(key => !HoldsNoNull(footer, key)));
                    before = footer;
                }
            }
        }
        catch (Exception)
        {
            return ProvenOrder.None; // the read that comes to the file fails, naming it; one that does not is not kept from its rows
        }
        return keys is null ? ProvenOrder.None : new(keys, [.. keys.Where(key => !nullable.Contains(key))]);

        static bool HoldsNoNull(ParquetMetadata footer, ParquetSortingColumn key) =>
            footer.RowGroups.All(g => g.RowCount == 0 || g.Columns.FirstOrDefault(c => c.Path.SequenceEqual(key.Path)) is { Statistics.NullCount: 0 });
    }

    // The keys one file's rows come sorted by, as far as a read checks them and they are the dataset's columns as the file holds them.
    private ParquetSortingColumn[] OrderOf(ParquetMetadata footer)
    {
        IReadOnlyList<ParquetSortingColumn> proven = footer.FileOrder;
        if (proven.Count == 0) return [];
        FileMetaData meta = footer.Thrift!;
        ColumnMapping[] all = (meta.Shape ?? SchemaShape.Of(meta)).Mapping(DefaultRead).Columns;
        return [.. proven.Take(Reading.SortingChecks.CheckedColumns(meta, all, proven.Count)).TakeWhile(key => Partitions?.IndexOf(key.Path[0]) is not >= 0 && AsHeld(key.Path[0]))];

        // (Of several files one may hold a column in another type than the dataset has it in.)
        bool AsHeld(string name) => Files.Count == 1 || FileSchema.GetFieldByName(name) is { } field && ArrowTypes.SameType(field.DataType, all.First(c => c.Field.Name == name).Field.DataType);
    }

    /// <summary>The footers kept between reads.</summary>
    internal KeptFooters Footers { get; }

    /// <summary>What the files' footers share (their schemas), read once.</summary>
    internal FooterInterner Interner { get; }

    /// <summary>Opens the dataset at a path, a directory or a glob.</summary>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="ParquetFormatException">
    /// The first file (every file, united by name) is not a Parquet file, or (united) no type holds a column's types in two files.
    /// </exception>
    public static ParquetDataset Open(string pathOrGlob, ParquetDatasetOptions? options = null) =>
        Sync(OpenCoreAsync([pathOrGlob ?? throw new ArgumentNullException(nameof(pathOrGlob))], options, useAsync: false, default));

    /// <summary>Opens the dataset of several paths, directories or globs, read in the order given.</summary>
    /// <inheritdoc cref="Open(string, ParquetDatasetOptions?)"/>
    public static ParquetDataset Open(IEnumerable<string> pathsOrGlobs, ParquetDatasetOptions? options = null) =>
        Sync(OpenCoreAsync([.. pathsOrGlobs ?? throw new ArgumentNullException(nameof(pathsOrGlobs))], options, useAsync: false, default));

    /// <summary>Opens the dataset of files known beforehand (no listing): read in the order given.</summary>
    /// <inheritdoc cref="Open(string, ParquetDatasetOptions?)"/>
    public static ParquetDataset Open(IEnumerable<ParquetDatasetFile> files, ParquetDatasetOptions? options = null) =>
        Sync(OpenCoreAsync([.. files ?? throw new ArgumentNullException(nameof(files))], options, useAsync: false, default));

    /// <inheritdoc cref="Open(string, ParquetDatasetOptions?)"/>
    public static ValueTask<ParquetDataset> OpenAsync(string pathOrGlob, ParquetDatasetOptions? options = null, CancellationToken cancellationToken = default) =>
        OpenCoreAsync([pathOrGlob ?? throw new ArgumentNullException(nameof(pathOrGlob))], options, useAsync: true, cancellationToken);

    /// <inheritdoc cref="Open(IEnumerable{string}, ParquetDatasetOptions?)"/>
    public static ValueTask<ParquetDataset> OpenAsync(IEnumerable<string> pathsOrGlobs, ParquetDatasetOptions? options = null,
        CancellationToken cancellationToken = default) =>
        OpenCoreAsync([.. pathsOrGlobs ?? throw new ArgumentNullException(nameof(pathsOrGlobs))], options, useAsync: true, cancellationToken);

    /// <inheritdoc cref="Open(IEnumerable{ParquetDatasetFile}, ParquetDatasetOptions?)"/>
    public static ValueTask<ParquetDataset> OpenAsync(IEnumerable<ParquetDatasetFile> files, ParquetDatasetOptions? options = null,
        CancellationToken cancellationToken = default) =>
        OpenCoreAsync([.. files ?? throw new ArgumentNullException(nameof(files))], options, useAsync: true, cancellationToken);

    /// <summary>Opens a reader of the dataset's batches (see <see cref="ParquetDatasetReader"/> for how the options apply).</summary>
    /// <exception cref="ArgumentException">The options select rows or row groups by number (per file: <see cref="ParquetDatasetFile.Rows"/>), name columns the dataset lacks, or are out of range.</exception>
    public ParquetDatasetReader OpenReader(ParquetReadOptions? options = null) => new(this, options ?? new ParquetReadOptions());

    /// <summary>
    /// Opens a reader of the dataset's rows as <typeparamref name="T"/>, of the columns its members map (columns from
    /// files and partition columns), filtered by <paramref name="where"/> (pushed into the read: conjuncts over
    /// partition members decide which files are read; see <see cref="ParquetDatasetReader{T}"/>).
    /// </summary>
    /// <exception cref="ArgumentException">The dataset has no column for a member, or the options are out of range.</exception>
    /// <exception cref="NotSupportedException">A conjunct of <paramref name="where"/> cannot be pushed down and the client evaluation policy is Strict.</exception>
    public ParquetDatasetReader<T> OpenReader<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(Expression<Func<T, bool>>? where = null,
        ParquetReadOptions? options = null) => new(this, where, options);

    /// <summary>Reads the rows of the dataset at a path, a directory or a glob as <typeparamref name="T"/> (see <see cref="ParquetDatasetReader{T}"/>).</summary>
    /// <inheritdoc cref="OpenReader{T}(Expression{Func{T, bool}}?, ParquetReadOptions?)"/>
    public static List<T> ReadList<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string pathOrGlob, Expression<Func<T, bool>>? where = null,
        ParquetDatasetOptions? datasetOptions = null, ParquetReadOptions? readOptions = null)
    {
        using ParquetDataset dataset = Open(pathOrGlob, datasetOptions);
        using ParquetDatasetReader<T> reader = dataset.OpenReader(where, readOptions);
        return reader.ReadList();
    }

    /// <inheritdoc cref="ReadList{T}(string, Expression{Func{T, bool}}?, ParquetDatasetOptions?, ParquetReadOptions?)"/>
    public static async Task<List<T>> ReadListAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string pathOrGlob,
        Expression<Func<T, bool>>? where = null, ParquetDatasetOptions? datasetOptions = null, ParquetReadOptions? readOptions = null,
        CancellationToken cancellationToken = default)
    {
        ParquetDataset dataset = await OpenAsync(pathOrGlob, datasetOptions, cancellationToken).ConfigureAwait(false);
        await using var datasetDisposal = dataset.ConfigureAwait(false);
        ParquetDatasetReader<T> reader = dataset.OpenReader(where, readOptions);
        await using var readerDisposal = reader.ConfigureAwait(false);
        return await reader.ReadListAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The dataset over the same files whose columns from files are <paramref name="columns"/>, as if they had been given
    /// (<see cref="DatasetOptions.Schema"/>): nothing is listed or read again. What the files' columns united by name may lack stays allowed.
    /// </summary>
    internal ParquetDataset Retyped(Apache.Arrow.Schema columns) =>
        new(Store, Options with
        {
            Schema = columns,
            SchemaMode = DatasetSchemaMode.FirstFile,
            AllowMissingColumns = Options.AllowMissingColumns || Options.SchemaMode == DatasetSchemaMode.UnionByName,
        }, [.. Files], Footers, Interner, _first, Layout(columns, views: true), Partitions);

    /// <summary>
    /// The dataset of some rows of the same files, all of whose rows are read by this one: those of the numbers <see cref="ParquetReadOptions.RowIndexColumn"/>
    /// gives them. Nothing is listed or read again; a file without any is not opened.
    /// </summary>
    /// <param name="rows">The numbers.</param>
    /// <param name="footers">The files' footers.</param>
    internal ParquetDataset Picked(Sazanami.Rows.RowRanges rows, IReadOnlyList<ParquetMetadata> footers)
    {
        var files = new ParquetDatasetFile[Files.Count];
        long first = 0;
        for (int f = 0; f < files.Length; f++)
        {
            long count = ParquetDatasetReader.RowCount(footers[f]);
            files[f] = Files[f] with { Rows = rows.Slice(first, count), Metadata = footers[f] };
            first += count;
        }
        return new(Store, Options, files, Footers, Interner, _first, FileSchema, Partitions);
    }

    /// <summary>The dataset of some of the same files, by their places: nothing is listed or read again, and a file left out is not opened.</summary>
    internal ParquetDataset Only(ReadOnlySpan<bool> files)
    {
        var kept = new ParquetDatasetFile[Files.Count];
        for (int f = 0; f < kept.Length; f++) kept[f] = files[f] ? Files[f] : Files[f] with { Rows = Sazanami.Rows.RowRanges.Empty, RowsOf = null };
        return new(Store, Options, kept, Footers, Interner, _first, FileSchema, Partitions);
    }

    /// <summary>The dataset of some rows of the same files, which <paramref name="rowsOf"/> tells of each (<see cref="ParquetDatasetFile.RowsOf"/>) by its place; null: none of them, and the file is not opened.</summary>
    internal ParquetDataset Telling(Func<int, Func<long, bool, CancellationToken, ValueTask<Sazanami.Rows.RowRanges?>>?> rowsOf)
    {
        var files = new ParquetDatasetFile[Files.Count];
        for (int f = 0; f < files.Length; f++) files[f] = rowsOf(f) is { } rows ? Files[f] with { Rows = null, RowsOf = rows } : Files[f] with { Rows = Sazanami.Rows.RowRanges.Empty, RowsOf = null };
        return new(Store, Options, files, Footers, Interner, _first, FileSchema, Partitions);
    }

    /// <summary>
    /// The dataset of a table's files as its log lists them, perhaps none: its columns (<see cref="DatasetOptions.Schema"/>) and the types of its
    /// partition columns are given, and nothing is read.
    /// </summary>
    internal static ParquetDataset OfTable(IFileStore store, ParquetDatasetFile[] files, ParquetDatasetOptions options)
    {
        options.Validate();
        Apache.Arrow.Schema schema = Layout(options.Schema!, views: true);
        Partitions? partitions = options.PartitionSchema is { } types ? Partitions.FromValues(files, types) : null;
        return new(store, options, files, new KeptFooters(files.Length), new FooterInterner(), null, schema, partitions);
    }

    /// <summary>Nothing is held open between reads; kept for stores that will hold connections.</summary>
    public void Dispose() { }

    /// <inheritdoc/>
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private static async ValueTask<ParquetDataset> OpenCoreAsync(string[] inputs, ParquetDatasetOptions? options, bool useAsync, CancellationToken ct)
    {
        options ??= new ParquetDatasetOptions();
        options.Validate();
        var (store, files, hiveStart) = await DatasetFiles.ExpandAsync(inputs, options, ct).ConfigureAwait(false);
        return await FromFilesAsync(store, options, [.. files.Select(f => new ParquetDatasetFile(f.Path, f.Size) { Listed = f.Listed })], hiveStart, useAsync, ct).ConfigureAwait(false);
    }

    private static async ValueTask<ParquetDataset> OpenCoreAsync(ParquetDatasetFile[] files, ParquetDatasetOptions? options, bool useAsync, CancellationToken ct)
    {
        options ??= new ParquetDatasetOptions();
        options.Validate();
        var (store, hiveStart) = DatasetFiles.Given(files, options);
        return await FromFilesAsync(store, options, files, hiveStart, useAsync, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// The dataset of the files: the first one's footer is read for the schema; partitions from the values given with
    /// the files, else from the paths after <paramref name="hiveStart"/> when it is set.
    /// </summary>
    private static async ValueTask<ParquetDataset> FromFilesAsync(IFileStore store, ParquetDatasetOptions options, ParquetDatasetFile[] files, int? hiveStart,
        bool useAsync, CancellationToken ct)
    {
        var kept = new KeptFooters(files.Length);
        var interner = new FooterInterner();
        ParquetMetadata? firstFooter = null;
        Apache.Arrow.Schema schema;
        if (options.Schema is { } declared) schema = Layout(declared, views: true); // no file read
        else if (options.SchemaMode == DatasetSchemaMode.UnionByName)
        {
            var footers = new ParquetMetadata?[files.Length];
            await ReadFootersAsync(store, files, footers, kept, interner, options.Decryption, useAsync, ct, cache: options.FooterCache).ConfigureAwait(false);
            schema = Union(files, footers!, new ParquetReadOptions(), options);
        }
        else
        {
            // Kept as the other files' footers are (with its version, when worth it): reading it opens it without a request.
            ParquetFile first = await OpenFileAsync(store, files[0], files[0].Metadata, options.Decryption, useAsync, ct, kept, 0, interner, options.FooterCache).ConfigureAwait(false);
            await using var firstDisposal = first.ConfigureAwait(false);
            firstFooter = first.Metadata;
            schema = SchemaOf(files[0].Path, first.Metadata, new ParquetReadOptions());
        }
        Partitions? partitions = DatasetFiles.PartitionsOf(files, options, hiveStart, schema);
        DatasetShape.CheckDefaults(options, partitions, schema, files);
        return new ParquetDataset(store, options, files, kept, interner, firstFooter, schema, partitions);
    }

    /// <summary>
    /// Reads the footers of the files (those not given or already there; of the files <paramref name="needed"/> lists
    /// when given), <see cref="FootersAtOnce"/> at a time.
    /// </summary>
    internal static async ValueTask ReadFootersAsync(IFileStore store, ParquetDatasetFile[] files, ParquetMetadata?[] footers, KeptFooters kept, FooterInterner interner,
        ParquetDecryptionOptions? decryption, bool useAsync, CancellationToken ct, int[]? needed = null, FooterCache? cache = null)
    {
        useAsync |= DatasetLimits.Remote(store); // blocking work items only over reads that complete where they are made
        await WorkGroup.ForAsync(needed?.Length ?? files.Length, FootersAtOnce,
            async (n, token) =>
            {
                int i = needed?[n] ?? n;
                if (footers[i] is not null) return;
                if (files[i].Metadata is { } known)
                {
                    footers[i] = known;
                    return;
                }
                ParquetFile file = await OpenFileAsync(store, files[i], null, decryption, useAsync, token, kept, i, interner, cache).ConfigureAwait(false);
                await using var fileDisposal = file.ConfigureAwait(false);
                footers[i] = file.Metadata;
            }, useAsync, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Opens a file of the store (owned by the <see cref="ParquetFile"/>); errors name the file. A footer read is kept
    /// in <paramref name="kept"/> as file <paramref name="index"/> when that is worth it (see <see cref="KeptFooters"/>),
    /// and in <paramref name="cache"/> (shared between scans; a footer kept there is taken instead of read), and read
    /// sharing with <paramref name="interner"/>.
    /// </summary>
    internal static async ValueTask<ParquetFile> OpenFileAsync(IFileStore store, ParquetDatasetFile file, ParquetMetadata? footer, ParquetDecryptionOptions? decryption,
        bool useAsync, CancellationToken ct,
        KeptFooters? kept = null, int index = 0, FooterInterner? interner = null, FooterCache? cache = null)
    {
        FooterLease lease = default;
        bool shared = false;
        try
        {
            try
            {
                // A footer another scan read, for a file of this size and version.
                if (footer is null && cache is not null && file.Size is long listed && cache.TryGet(store, FooterCache.Format.Parquet, file.Path, listed, file.Listed, out lease))
                {
                    shared = true;
                    footer = ParquetMetadata.ParseFooter(lease.Span, interner);
                    kept?.Keep(index, lease.Span, lease.Version);
                }
            }
            catch (Exception e) when (Named(e, file.Path) is { } named)
            {
                throw named;
            }
            // A kept footer comes with the file's size and version: opened without a request, read at that version.
            StoredFile? known = shared ? lease.Version with { Path = file.Path }
                : footer is not null && kept?.Version(index) is { } version ? version with { Path = file.Path }
                : file.Size is long size ? new StoredFile(file.Path, size) : null;
            IRandomAccess source;
            try
            {
                source = known is { } stored
                    ? await store.OpenAsync(stored, ct).ConfigureAwait(false)
                    : await store.OpenAsync(file.Path, ct).ConfigureAwait(false) ?? throw new FileNotFoundException($"'{file.Path}' does not exist.", file.Path);
            }
            catch (Exception e) when (Named(e, file.Path) is { } named)
            {
                throw named;
            }
            // A file named alone (its size learned now): its footer taken only at a version the store tells.
            if (footer is null && cache is not null && file.Size is null && DatasetFiles.TellsVersion(source) is { } told
                && cache.TryGet(store, FooterCache.Format.Parquet, file.Path, source.Length, told, out lease))
            {
                shared = true;
                try
                {
                    footer = ParquetMetadata.ParseFooter(lease.Span, interner);
                }
                catch (Exception e) when (Named(e, file.Path) is { } named)
                {
                    (source as IDisposable)?.Dispose();
                    throw named;
                }
            }
            FooterRead? keep = footer is null && (kept is not null || cache is not null) && KeptFooters.Worth(source, ParquetMetadata.TailGuess)
                ? bytes =>
                {
                    kept?.Keep(index, bytes, (source as IStoredSource)?.Stored);
                    cache?.Put(store, FooterCache.Format.Parquet, DatasetFiles.VersionOf(source, file), bytes);
                }
                : null;
            try
            {
                return await ParquetFile.OpenOwnedAsync(source, footer, decryption, useAsync, ct, keep, interner).ConfigureAwait(false);
            }
            catch (Exception e) when (Named(e, file.Path) is { } named)
            {
                throw named;
            }
        }
        finally
        {
            if (shared) lease.Dispose();
        }
    }

    /// <summary>The error with the file it is about.</summary>
    internal static ParquetFormatException InFile(string path, ParquetFormatException e) => new($"{path}: {e.Message}", e);

    /// <summary>A store's failure (a network's, a disk's) with the file it is about.</summary>
    internal static IOException InFile(string path, IOException e) => DatasetFiles.InFile(path, e);

    /// <summary>Whether a store's failure does not name the file yet (a missing file's does).</summary>
    private static bool Unnamed(IOException e, string path) => DatasetFiles.Unnamed(e, path);

    /// <summary>
    /// A failure with the file it is about: a format error, or a store's failure that does not name the file yet; null
    /// for any other (thrown as it is). For <c>catch (Exception e) when (Named(e, path) is { } named)</c>.
    /// </summary>
    internal static Exception? Named(Exception e, string path) => e switch
    {
        ParquetFormatException format => InFile(path, format),
        IOException io when Unnamed(io, path) => InFile(path, io),
        _ => null,
    };
}
