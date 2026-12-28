using Kaminari.Sazanami.Data.Generated;
using Kaminari.Sazanami.Arrow.Ipc;
using Kaminari.Sazanami.Arrow.TypeSystem;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Compute;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Files.Ipc;

/// <summary>
/// Arrow IPC files (<c>.arrow</c>, Feather v2) read as one table: files named, directories (every file below them),
/// globs (<c>*</c>, <c>?</c>, <c>[...]</c>, <c>**</c> as a whole segment), or a list of files known beforehand, from the
/// local file system or a store (<see cref="DatasetOptions.Store"/>). The columns are the first file's, every file's
/// united (<see cref="DatasetSchemaMode"/>), or given (<see cref="DatasetOptions.Schema"/>); files' columns convert to
/// the dataset's types by lossless widenings (<see cref="IpcDatasetReader"/>), columns they have beyond them are not
/// read. Partition columns come from <c>key=value</c> directories (<see cref="DatasetOptions.Partitioning"/>).
/// </summary>
/// <remarks>
/// Paths are expanded as dataframe engines expand them (see <see cref="DatasetOptions"/>). A dataset's columns are
/// nullable: its files may declare them differently. Partition strings and the file path column are string views.
/// </remarks>
public sealed class IpcDataset : IDisposable, IAsyncDisposable
{
    /// <summary>How many footers are read at once (a dataset united by name reads every one when it opens).</summary>
    internal const int FootersAtOnce = 16;

    private IpcDataset(IFileStore store, IpcDatasetOptions options, IpcDatasetFile[] files, KeptFooters kept, Schema fileSchema, Partitions? partitions)
    {
        Store = store;
        Options = options;
        Files = files;
        Footers = kept;
        // One dictionary per column for the dataset: read with Int32 indices, delivered with the given schema's (or Int32).
        if (options.UnifyDictionaries) fileSchema = DictionaryUnifier.Unified(fileSchema);
        FileSchema = fileSchema;
        if (options.UnifyDictionaries && options.Schema is { } declared) fileSchema = DictionaryUnifier.Declared(fileSchema, declared);
        Partitions = partitions;
        Schema = new Schema(Columns(fileSchema), fileSchema.Metadata);
        DatasetFiles.CheckNames(options, Schema, message => new ArgumentException(message, nameof(options)));
        PartitionSchema = partitions?.Schema(options.PartitionSchema);
    }

    /// <summary>The partition values of the files (one row per file), when the dataset is partitioned.</summary>
    internal Partitions? Partitions { get; }

    /// <summary>
    /// The partition columns, in the order of the keys: the type given in <see cref="DatasetOptions.PartitionSchema"/>,
    /// else the type inferred (strings as views); null when the dataset is not partitioned.
    /// </summary>
    public Schema? PartitionSchema { get; }

    /// <summary>Partition column <paramref name="index"/> as batches hold it: inferred strings as views when <paramref name="views"/>.</summary>
    internal Field PartitionField(int index, bool views) => Partitions!.Field(index, Options.PartitionSchema, views);

    /// <summary>The store the files are read from.</summary>
    internal IFileStore Store { get; }

    internal IpcDatasetOptions Options { get; }

    /// <summary>The dataset's columns from files (the first file's, united or given; nullable).</summary>
    internal Schema FileSchema { get; }

    /// <summary>
    /// The schema of the batches read with default options: the columns from files (the first file's, every file's
    /// united, or the given ones; nullable), then the partition columns the files do not have, then the file path
    /// column if asked.
    /// </summary>
    public Schema Schema { get; }

    /// <summary>The files, in the order read.</summary>
    public IReadOnlyList<IpcDatasetFile> Files { get; }

    /// <summary>The footers kept between reads (of files on stores: see <see cref="KeptFooters"/>).</summary>
    internal KeptFooters Footers { get; }

    /// <summary>Opens the dataset at a path, a directory or a glob.</summary>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="IpcFormatException">
    /// The first file (every file, united by name) is not an Arrow IPC file, or (united) no type holds a column's types in two files.
    /// </exception>
    public static IpcDataset Open(string pathOrGlob, IpcDatasetOptions? options = null) =>
        DualMode.Sync(OpenCoreAsync([pathOrGlob ?? throw new ArgumentNullException(nameof(pathOrGlob))], options, useAsync: false, default));

    /// <summary>Opens the dataset of several paths, directories or globs, read in the order given.</summary>
    /// <inheritdoc cref="Open(string, IpcDatasetOptions?)"/>
    public static IpcDataset Open(IEnumerable<string> pathsOrGlobs, IpcDatasetOptions? options = null) =>
        DualMode.Sync(OpenCoreAsync([.. pathsOrGlobs ?? throw new ArgumentNullException(nameof(pathsOrGlobs))], options, useAsync: false, default));

    /// <summary>Opens the dataset of files known beforehand (no listing): read in the order given.</summary>
    /// <inheritdoc cref="Open(string, IpcDatasetOptions?)"/>
    public static IpcDataset Open(IEnumerable<IpcDatasetFile> files, IpcDatasetOptions? options = null) =>
        DualMode.Sync(OpenCoreAsync([.. files ?? throw new ArgumentNullException(nameof(files))], options, useAsync: false, default));

    /// <inheritdoc cref="Open(string, IpcDatasetOptions?)"/>
    public static ValueTask<IpcDataset> OpenAsync(string pathOrGlob, IpcDatasetOptions? options = null, CancellationToken cancellationToken = default) =>
        OpenCoreAsync([pathOrGlob ?? throw new ArgumentNullException(nameof(pathOrGlob))], options, useAsync: true, cancellationToken);

    /// <inheritdoc cref="Open(IEnumerable{string}, IpcDatasetOptions?)"/>
    public static ValueTask<IpcDataset> OpenAsync(IEnumerable<string> pathsOrGlobs, IpcDatasetOptions? options = null, CancellationToken cancellationToken = default) =>
        OpenCoreAsync([.. pathsOrGlobs ?? throw new ArgumentNullException(nameof(pathsOrGlobs))], options, useAsync: true, cancellationToken);

    /// <inheritdoc cref="Open(IEnumerable{IpcDatasetFile}, IpcDatasetOptions?)"/>
    public static ValueTask<IpcDataset> OpenAsync(IEnumerable<IpcDatasetFile> files, IpcDatasetOptions? options = null, CancellationToken cancellationToken = default) =>
        OpenCoreAsync([.. files ?? throw new ArgumentNullException(nameof(files))], options, useAsync: true, cancellationToken);

    /// <summary>Opens a reader of the dataset's batches (see <see cref="IpcDatasetReader"/> for how the options apply).</summary>
    /// <exception cref="ArgumentException">The options name columns the dataset lacks, or are out of range.</exception>
    public IpcDatasetReader OpenReader(IpcReadOptions? options = null) => new(this, options ?? new IpcReadOptions());

    /// <summary>
    /// Opens a reader of the dataset's rows as <typeparamref name="T"/>, of the columns its members map (columns from
    /// files and partition columns), filtered by <paramref name="where"/> (pushed into the read: conjuncts over
    /// partition members decide which files are read; see <see cref="IpcDatasetReader{T}"/>).
    /// </summary>
    /// <exception cref="ArgumentException">The dataset has no column for a member, or the options are out of range.</exception>
    /// <exception cref="NotSupportedException">A conjunct of <paramref name="where"/> cannot be pushed down and the client evaluation policy is Strict.</exception>
    public IpcDatasetReader<T> OpenReader<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(Expression<Func<T, bool>>? where = null,
        IpcReadOptions? options = null) => new(this, where, options);

    /// <summary>Reads the rows of the dataset at a path, a directory or a glob as <typeparamref name="T"/> (see <see cref="IpcDatasetReader{T}"/>).</summary>
    /// <inheritdoc cref="OpenReader{T}(Expression{Func{T, bool}}?, IpcReadOptions?)"/>
    public static List<T> ReadList<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string pathOrGlob, Expression<Func<T, bool>>? where = null,
        IpcDatasetOptions? datasetOptions = null, IpcReadOptions? readOptions = null)
    {
        using IpcDataset dataset = Open(pathOrGlob, datasetOptions);
        using IpcDatasetReader<T> reader = dataset.OpenReader(where, readOptions);
        return reader.ReadList();
    }

    /// <inheritdoc cref="ReadList{T}(string, Expression{Func{T, bool}}?, IpcDatasetOptions?, IpcReadOptions?)"/>
    public static async Task<List<T>> ReadListAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string pathOrGlob,
        Expression<Func<T, bool>>? where = null, IpcDatasetOptions? datasetOptions = null, IpcReadOptions? readOptions = null,
        CancellationToken cancellationToken = default)
    {
        IpcDataset dataset = await OpenAsync(pathOrGlob, datasetOptions, cancellationToken).ConfigureAwait(false);
        await using var datasetDisposal = dataset.ConfigureAwait(false);
        IpcDatasetReader<T> reader = dataset.OpenReader(where, readOptions);
        await using var readerDisposal = reader.ConfigureAwait(false);
        return await reader.ReadListAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The columns a filter reads: the columns from files (a partition column of the same name in its place), then the
    /// other partition columns, then the file path column.
    /// </summary>
    internal Schema FilterSchema() => new(Columns(FileSchema), null);

    /// <summary>
    /// The dataset's columns over <paramref name="fileSchema"/>: the files' columns (a partition column of the same name
    /// in its place: the path's value wins), then the other partition columns, then the file path and the file row
    /// index columns.
    /// </summary>
    /// <exception cref="ArgumentException">The file path or file row index column has the name of a column before it.</exception>
    private List<Field> Columns(Schema fileSchema) => DatasetFiles.Columns(fileSchema, Partitions, p => PartitionField(p, views: true), Options);

    /// <summary>
    /// The dataset over the same files whose columns from files are <paramref name="columns"/>, as if they had been given
    /// (<see cref="DatasetOptions.Schema"/>): nothing is listed or read again. What the files' columns united by name may lack stays allowed.
    /// </summary>
    internal IpcDataset Retyped(Schema columns) =>
        new(Store, Options with
        {
            Schema = columns,
            SchemaMode = DatasetSchemaMode.FirstFile,
            AllowMissingColumns = Options.AllowMissingColumns || Options.SchemaMode == DatasetSchemaMode.UnionByName,
        }, [.. Files], Footers, DatasetFiles.Nullable(columns), Partitions);

    /// <summary>Nothing is held open between reads; kept for stores that will hold connections.</summary>
    public void Dispose() { }

    /// <inheritdoc/>
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private static async ValueTask<IpcDataset> OpenCoreAsync(string[] inputs, IpcDatasetOptions? options, bool useAsync, CancellationToken ct)
    {
        options ??= new IpcDatasetOptions();
        options.Validate();
        var (store, files, hiveStart) = await DatasetFiles.ExpandAsync(inputs, options, ct).ConfigureAwait(false);
        return await FromFilesAsync(store, options, [.. files.Select(f => new IpcDatasetFile(f.Path, f.Size) { Listed = f.Listed })], hiveStart, useAsync, ct).ConfigureAwait(false);
    }

    private static async ValueTask<IpcDataset> OpenCoreAsync(IpcDatasetFile[] files, IpcDatasetOptions? options, bool useAsync, CancellationToken ct)
    {
        options ??= new IpcDatasetOptions();
        options.Validate();
        var (store, hiveStart) = DatasetFiles.Given(files, options);
        return await FromFilesAsync(store, options, files, hiveStart, useAsync, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// The dataset of the files: the first one's footer read for the schema (every one's, united by name; none, given);
    /// partitions from the values given with the files, else from the paths after <paramref name="hiveStart"/> when set.
    /// </summary>
    private static async ValueTask<IpcDataset> FromFilesAsync(IFileStore store, IpcDatasetOptions options, IpcDatasetFile[] files, int? hiveStart,
        bool useAsync, CancellationToken ct)
    {
        var kept = new KeptFooters(files.Length);
        Schema schema;
        if (options.Schema is { } declared) schema = DatasetFiles.Nullable(declared); // no file read
        else if (options.SchemaMode == DatasetSchemaMode.UnionByName)
        {
            bool fanOutAsync = useAsync || DatasetLimits.Remote(store); // blocking work items only over reads that complete where they are made
            var schemas = new Schema[files.Length];
            await WorkGroup.ForAsync(files.Length, FootersAtOnce,
                async (i, token) =>
                {
                    IpcFile file = await OpenFileAsync(store, files[i], kept, i, map: true, fanOutAsync, token, options.FooterCache).ConfigureAwait(false);
                    await using var fileDisposal = file.ConfigureAwait(false);
                    schemas[i] = file.Schema;
                }, async: fanOutAsync, ct).ConfigureAwait(false);
            schema = DatasetFiles.Union([.. files.Select((f, i) => (f.Path, schemas[i]))], options, message => new IpcFormatException(message), IpcDatasetTypes.Common);
        }
        else
        {
            IpcFile first = await OpenFileAsync(store, files[0], kept, 0, map: true, useAsync, ct, options.FooterCache).ConfigureAwait(false);
            await using var firstDisposal = first.ConfigureAwait(false);
            schema = DatasetFiles.Nullable(first.Schema);
        }
        DatasetFiles.CheckUnique(schema, files[0].Path, message => new IpcFormatException(message), "read the file with IpcFile instead");
        Partitions? partitions = DatasetFiles.PartitionsOf(files, options, hiveStart, schema);
        DatasetShape.CheckDefaults(options, partitions, schema, files);
        return new IpcDataset(store, options, files, kept, schema, partitions);
    }

    /// <summary>
    /// A file's schema with its fields (at any depth) named as the dataset's they match ignoring case
    /// (<see cref="ArrowNames.Respell"/>): the Arrow schema and the top-level fields the batches are decoded by (their
    /// types give the nested arrays theirs, names included).
    /// </summary>
    internal static IpcSchema Respelled(IpcSchema schema, IReadOnlyList<Field> columns, Func<string, string, string, string, Exception> twice)
    {
        Schema renamed = ArrowNames.Respell(schema.Schema, columns, twice);
        IpcField[] fields = [.. schema.Fields.Select((f, i) => new IpcField(renamed.FieldsList[i], f.DictionaryId, f.Children, f.Conversion))];
        return new IpcSchema(renamed, fields, schema.Dictionaries, schema.Features);
    }

    /// <summary>
    /// Opens file <paramref name="index"/> of the store (owned by the <see cref="IpcFile"/>); errors name the file. Its
    /// footer comes from <paramref name="kept"/> when kept there (with its size and version: no request), else it is read
    /// and kept when that is worth it (see <see cref="KeptFooters"/>), in <paramref name="cache"/> too (shared between
    /// scans: a footer kept there is taken instead of read). A local stream file is scanned through its mapping when
    /// <paramref name="map"/> says so.
    /// </summary>
    internal static async ValueTask<IpcFile> OpenFileAsync(IFileStore store, IpcDatasetFile file, KeptFooters kept, int index, bool map, bool useAsync,
        CancellationToken ct, FooterCache? cache = null)
    {
        ReadOnlyMemory<byte>? footer = kept.Get(index);
        FooterLease lease = default;
        bool shared = false;
        // A footer another scan read, for a file of this size and version.
        if (footer is null && cache is not null && file.Size is long listed && cache.TryGet(store, FooterCache.Format.Ipc, file.Path, listed, file.Listed, out lease))
        {
            shared = true;
            footer = lease.Memory;
            kept.Keep(index, lease.Span, lease.Version);
        }
        try
        {
            StoredFile? known = shared ? lease.Version with { Path = file.Path }
                : footer is not null && kept.Version(index) is { } version ? version with { Path = file.Path }
                : file.Size is long size ? new StoredFile(file.Path, size) : null;
            IRandomAccess source;
            try
            {
                source = known is { } stored
                    ? await store.OpenAsync(stored, ct).ConfigureAwait(false)
                    : await store.OpenAsync(file.Path, ct).ConfigureAwait(false) ?? throw new FileNotFoundException($"'{file.Path}' does not exist.", file.Path);
            }
            catch (IOException e) when (DatasetFiles.Unnamed(e, file.Path))
            {
                throw DatasetFiles.InFile(file.Path, e);
            }
            // A file named alone (its size learned now): its footer taken only at a version the store tells.
            if (footer is null && cache is not null && file.Size is null && DatasetFiles.TellsVersion(source) is { } told
                && cache.TryGet(store, FooterCache.Format.Ipc, file.Path, source.Length, told, out lease))
            {
                shared = true;
                footer = lease.Memory;
            }
            // Kept from a store (not a local file or memory): a file's footer read apart, a stream's scan (IpcFile decides).
            FooterRead? keep = footer is null && source is not ILocalSource
                ? bytes =>
                {
                    kept.Keep(index, bytes, (source as IStoredSource)?.Stored);
                    cache?.Put(store, FooterCache.Format.Ipc, DatasetFiles.VersionOf(source, file), bytes);
                }
                : null;
            try
            {
                return await IpcFile.OpenOwnedAsync(source, footer, keep, map, useAsync, ct).ConfigureAwait(false);
            }
            catch (IpcFormatException e)
            {
                throw InFile(file.Path, e);
            }
            catch (IOException e) when (DatasetFiles.Unnamed(e, file.Path))
            {
                throw DatasetFiles.InFile(file.Path, e);
            }
        }
        finally
        {
            if (shared) lease.Dispose();
        }
    }

    /// <summary>The error with the file it is about.</summary>
    internal static IpcFormatException InFile(string path, IpcFormatException e) => new($"{path}: {e.Message}", e);
}
