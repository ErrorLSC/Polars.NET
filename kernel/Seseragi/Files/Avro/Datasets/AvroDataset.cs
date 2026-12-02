using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Files.Avro;

/// <summary>
/// Avro object container files (<c>.avro</c>) read as one table: files named, directories (every file below them),
/// globs (<c>*</c>, <c>?</c>, <c>[...]</c>, <c>**</c> as a whole segment), or a list of files known beforehand, from the
/// local file system or a store (<see cref="DatasetOptions.Store"/>). The columns are the first file's, every file's
/// united (<see cref="DatasetSchemaMode"/>), or given (<see cref="DatasetOptions.Schema"/>); files' columns convert to
/// the dataset's types by lossless widenings (<see cref="AvroDatasetReader"/>), columns they have beyond them are not
/// read. Files' columns match the dataset's by name, or by Iceberg field id (<see cref="AvroDatasetOptions.FieldMatching"/>).
/// Partition columns come from <c>key=value</c> directories (<see cref="DatasetOptions.Partitioning"/>).
/// </summary>
/// <remarks>
/// Paths are expanded as dataframe engines expand them (see <see cref="DatasetOptions"/>). A dataset's columns are
/// nullable: its files may declare them differently. Partition strings and the file path column are string views.
/// </remarks>
public sealed class AvroDataset : IDisposable, IAsyncDisposable
{
    /// <summary>How many headers are read at once (a dataset united by name reads every one when it opens).</summary>
    internal const int HeadsAtOnce = 16;

    private AvroDataset(IFileStore store, AvroDatasetOptions options, AvroDatasetFile[] files, FileVersions versions, Schema fileSchema, Partitions? partitions)
    {
        Store = store;
        Options = options;
        Files = files;
        Versions = versions;
        FileSchema = fileSchema;
        Partitions = partitions;
        // The files' columns (a partition column of the same name in its place: the path's value wins), then the
        // other partition columns, then the file path.
        List<Field> fields = [.. fileSchema.FieldsList.Select(f => partitions?.IndexOf(f.Name) is int p and >= 0 ? PartitionField(p, views: true) : f)];
        for (int p = 0; p < (partitions?.Fields.Length ?? 0); p++)
        {
            if (fileSchema.GetFieldIndex(partitions!.Fields[p].Name) < 0) fields.Add(PartitionField(p, views: true));
        }
        if (options.FilePathColumn is { } path)
        {
            if (fields.Any(f => f.Name == path)) throw new ArgumentException($"The file path column '{path}' has the name of a column of the files.", nameof(options));
            fields.Add(new Field(path, StringViewType.Default, nullable: false));
        }
        if (options.FileRowIndexColumn is { } position)
        {
            if (fields.Any(f => f.Name == position)) throw new ArgumentException($"The file row index column '{position}' has the name of a column of the files.", nameof(options));
            fields.Add(new Field(position, Int64Type.Default, nullable: false));
        }
        Schema = new Schema(fields, fileSchema.Metadata);
        DatasetFiles.CheckNames(options, Schema, message => new ArgumentException(message, nameof(options)));
        PartitionSchema = partitions is null ? null : new Schema([.. Enumerable.Range(0, partitions.Fields.Length).Select(p => PartitionField(p, views: true))], null);
        if (options.FieldMatching == AvroFieldMatching.ByFieldId)
            Ids = new FieldIdNames(fileSchema, options.NameMapping, name => partitions?.IndexOf(name) >= 0 || name == options.FilePathColumn || name == options.FileRowIndexColumn);
    }

    /// <summary>The partition values of the files (one row per file), when the dataset is partitioned.</summary>
    internal Partitions? Partitions { get; }

    /// <summary>
    /// The partition columns, in the order of the keys: the type given in <see cref="DatasetOptions.PartitionSchema"/>,
    /// else the type inferred (strings as views); null when the dataset is not partitioned.
    /// </summary>
    public Schema? PartitionSchema { get; }

    /// <summary>Partition column <paramref name="index"/> as batches hold it: inferred strings as views when <paramref name="views"/>.</summary>
    internal Field PartitionField(int index, bool views)
    {
        Field field = Partitions!.Fields[index];
        // As given, unless the given type was a temporal one read as strings.
        bool given = Options.PartitionSchema?.GetFieldByName(field.Name) is { } declared && declared.DataType.TypeId == field.DataType.TypeId;
        return field.DataType is StringType && !given && views ? new Field(field.Name, StringViewType.Default, nullable: true) : field;
    }

    /// <summary>The store the files are read from.</summary>
    internal IFileStore Store { get; }

    internal AvroDatasetOptions Options { get; }

    /// <summary>The versions of the files read (a store learns them reading), so that later reads read the same.</summary>
    internal FileVersions Versions { get; }

    /// <summary>The dataset's columns from files (the first file's, united or given; nullable).</summary>
    internal Schema FileSchema { get; }

    /// <summary>The renaming of files' fields to the dataset's by field id, when matched so.</summary>
    internal FieldIdNames? Ids { get; }

    /// <summary>
    /// The schema of the batches read with default options: the columns from files (the first file's, every file's
    /// united, or the given ones; nullable), then the partition columns the files do not have, then the file path
    /// column if asked.
    /// </summary>
    public Schema Schema { get; }

    /// <summary>The files, in the order read.</summary>
    public IReadOnlyList<AvroDatasetFile> Files { get; }

    /// <summary>Opens the dataset at a path, a directory or a glob.</summary>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="AvroFormatException">
    /// The first file (every file, united by name) is not an Avro object container file, or (united) no type holds a column's types in two files.
    /// </exception>
    public static AvroDataset Open(string pathOrGlob, AvroDatasetOptions? options = null) =>
        DualMode.Sync(OpenCoreAsync([pathOrGlob ?? throw new ArgumentNullException(nameof(pathOrGlob))], options, useAsync: false, default));

    /// <summary>Opens the dataset of several paths, directories or globs, read in the order given.</summary>
    /// <inheritdoc cref="Open(string, AvroDatasetOptions?)"/>
    public static AvroDataset Open(IEnumerable<string> pathsOrGlobs, AvroDatasetOptions? options = null) =>
        DualMode.Sync(OpenCoreAsync([.. pathsOrGlobs ?? throw new ArgumentNullException(nameof(pathsOrGlobs))], options, useAsync: false, default));

    /// <summary>Opens the dataset of files known beforehand (no listing): read in the order given.</summary>
    /// <inheritdoc cref="Open(string, AvroDatasetOptions?)"/>
    public static AvroDataset Open(IEnumerable<AvroDatasetFile> files, AvroDatasetOptions? options = null) =>
        DualMode.Sync(OpenCoreAsync([.. files ?? throw new ArgumentNullException(nameof(files))], options, useAsync: false, default));

    /// <inheritdoc cref="Open(string, AvroDatasetOptions?)"/>
    public static ValueTask<AvroDataset> OpenAsync(string pathOrGlob, AvroDatasetOptions? options = null, CancellationToken cancellationToken = default) =>
        OpenCoreAsync([pathOrGlob ?? throw new ArgumentNullException(nameof(pathOrGlob))], options, useAsync: true, cancellationToken);

    /// <inheritdoc cref="Open(IEnumerable{string}, AvroDatasetOptions?)"/>
    public static ValueTask<AvroDataset> OpenAsync(IEnumerable<string> pathsOrGlobs, AvroDatasetOptions? options = null, CancellationToken cancellationToken = default) =>
        OpenCoreAsync([.. pathsOrGlobs ?? throw new ArgumentNullException(nameof(pathsOrGlobs))], options, useAsync: true, cancellationToken);

    /// <inheritdoc cref="Open(IEnumerable{AvroDatasetFile}, AvroDatasetOptions?)"/>
    public static ValueTask<AvroDataset> OpenAsync(IEnumerable<AvroDatasetFile> files, AvroDatasetOptions? options = null, CancellationToken cancellationToken = default) =>
        OpenCoreAsync([.. files ?? throw new ArgumentNullException(nameof(files))], options, useAsync: true, cancellationToken);

    /// <summary>Opens a reader of the dataset's batches (see <see cref="AvroDatasetReader"/> for how the options apply).</summary>
    /// <exception cref="ArgumentException">The options name columns the dataset lacks, are out of range, or give a reader schema.</exception>
    public AvroDatasetReader OpenReader(AvroReadOptions? options = null) => new(this, options ?? new AvroReadOptions());

    /// <summary>
    /// Opens a reader of the dataset's rows as <typeparamref name="T"/>, of the columns its members map (columns from
    /// files and partition columns), filtered by <paramref name="where"/> (pushed into the read: conjuncts over
    /// partition members decide which files are read; see <see cref="AvroDatasetReader{T}"/>).
    /// </summary>
    /// <exception cref="ArgumentException">The dataset has no column for a member, or the options are out of range.</exception>
    /// <exception cref="NotSupportedException">A conjunct of <paramref name="where"/> cannot be pushed down and the client evaluation policy is Strict.</exception>
    public AvroDatasetReader<T> OpenReader<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(Expression<Func<T, bool>>? where = null,
        AvroReadOptions? options = null) => new(this, where, options);

    /// <summary>Reads the rows of the dataset at a path, a directory or a glob as <typeparamref name="T"/> (see <see cref="AvroDatasetReader{T}"/>).</summary>
    /// <inheritdoc cref="OpenReader{T}(Expression{Func{T, bool}}?, AvroReadOptions?)"/>
    public static List<T> ReadList<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string pathOrGlob, Expression<Func<T, bool>>? where = null,
        AvroDatasetOptions? datasetOptions = null, AvroReadOptions? readOptions = null)
    {
        using AvroDataset dataset = Open(pathOrGlob, datasetOptions);
        using AvroDatasetReader<T> reader = dataset.OpenReader(where, readOptions);
        return reader.ReadList();
    }

    /// <inheritdoc cref="ReadList{T}(string, Expression{Func{T, bool}}?, AvroDatasetOptions?, AvroReadOptions?)"/>
    public static async Task<List<T>> ReadListAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string pathOrGlob,
        Expression<Func<T, bool>>? where = null, AvroDatasetOptions? datasetOptions = null, AvroReadOptions? readOptions = null,
        CancellationToken cancellationToken = default)
    {
        await using AvroDataset dataset = await OpenAsync(pathOrGlob, datasetOptions, cancellationToken).ConfigureAwait(false);
        await using AvroDatasetReader<T> reader = dataset.OpenReader(where, readOptions);
        return await reader.ReadListAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The columns a filter reads: the columns from files (a partition column of the same name in its place), then the
    /// other partition columns, then the file path column.
    /// </summary>
    internal Schema FilterSchema()
    {
        List<Field> fields = [.. FileSchema.FieldsList.Select(f => Partitions?.IndexOf(f.Name) is int p and >= 0 ? PartitionField(p, views: true) : f)];
        for (int p = 0; p < (Partitions?.Fields.Length ?? 0); p++)
        {
            if (FileSchema.GetFieldIndex(Partitions!.Fields[p].Name) < 0) fields.Add(PartitionField(p, views: true));
        }
        if (Options.FilePathColumn is { } file && !fields.Any(f => f.Name == file)) fields.Add(new Field(file, StringViewType.Default, nullable: false));
        if (Options.FileRowIndexColumn is { } position && !fields.Any(f => f.Name == position)) fields.Add(new Field(position, Int64Type.Default, nullable: false));
        return new Schema(fields, null);
    }

    /// <summary>Nothing is held open between reads; kept for stores that will hold connections.</summary>
    public void Dispose() { }

    /// <inheritdoc/>
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private static async ValueTask<AvroDataset> OpenCoreAsync(string[] inputs, AvroDatasetOptions? options, bool useAsync, CancellationToken ct)
    {
        options ??= new AvroDatasetOptions();
        options.Validate();
        var (store, files, hiveStart) = await DatasetFiles.ExpandAsync(inputs, options, ct).ConfigureAwait(false);
        return await FromFilesAsync(store, options, [.. files.Select(f => new AvroDatasetFile(f.Path, f.Size) { Listed = f.Listed })], hiveStart, useAsync, ct).ConfigureAwait(false);
    }

    private static async ValueTask<AvroDataset> OpenCoreAsync(AvroDatasetFile[] files, AvroDatasetOptions? options, bool useAsync, CancellationToken ct)
    {
        options ??= new AvroDatasetOptions();
        options.Validate();
        var (store, hiveStart) = DatasetFiles.Given(files, options);
        return await FromFilesAsync(store, options, files, hiveStart, useAsync, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// The dataset of the files: the first one's header read for the schema (every one's, united by name; none, given);
    /// partitions from the values given with the files, else from the paths after <paramref name="hiveStart"/> when set.
    /// </summary>
    private static async ValueTask<AvroDataset> FromFilesAsync(IFileStore store, AvroDatasetOptions options, AvroDatasetFile[] files, int? hiveStart,
        bool useAsync, CancellationToken ct)
    {
        var versions = new FileVersions(files.Length);
        useAsync |= DatasetLimits.Remote(store); // blocking work items only over reads that complete where they are made
        Schema schema;
        if (options.Schema is { } declared) schema = Nullable(declared); // no file read
        else if (options.SchemaMode == DatasetSchemaMode.UnionByName)
        {
            var schemas = new Schema[files.Length];
            await WorkGroup.ForAsync(files.Length, HeadsAtOnce,
                async (i, token) => schemas[i] = await FileSchemaAsync(store, files[i], versions, i, options.Cache, useAsync, token).ConfigureAwait(false), useAsync, ct).ConfigureAwait(false);
            schema = DatasetFiles.Union([.. files.Select((f, i) => (f.Path, schemas[i]))], options, message => new AvroFormatException(message));
        }
        else schema = Nullable(await FileSchemaAsync(store, files[0], versions, 0, options.Cache, useAsync, ct).ConfigureAwait(false));
        if (schema.FieldsList.GroupBy(f => f.Name, StringComparer.Ordinal).FirstOrDefault(g => g.Count() > 1) is { } twice)
            throw new AvroFormatException($"{files[0].Path}: column '{twice.Key}' appears {twice.Count()} times: a dataset's columns have names of their own.");
        Partitions? partitions = DatasetFiles.PartitionsOf(files, options, hiveStart, schema);
        DatasetShape.CheckDefaults(options, partitions, schema, files);
        return new AvroDataset(store, options, files, versions, schema, partitions);

        static Schema Nullable(Schema schema) =>
            new([.. schema.FieldsList.Select(f => f.IsNullable ? f : new Field(f.Name, f.DataType, nullable: true, f.Metadata))], schema.Metadata);
    }

    /// <summary>A file's columns as its writer schema gives them (Arrow fields, ids kept), from its header.</summary>
    private static async ValueTask<Schema> FileSchemaAsync(IFileStore store, AvroDatasetFile file, FileVersions versions, int index, AvroReadCache? cache,
        bool useAsync, CancellationToken ct)
    {
        IRandomAccess source = await OpenSourceAsync(store, file, versions, index, ct).ConfigureAwait(false);
        try
        {
            AvroFileHead head = await Named(file.Path, AvroFileHead.ReadAsync(source, useAsync, ct)).ConfigureAwait(false);
            versions.Note(index, source);
            return ArrowOf(WriterSchema(head, cache, file.Path));
        }
        finally
        {
            await Close(source).ConfigureAwait(false);
        }
    }

    /// <summary>A file's writer schema, parsed (or taken from <paramref name="cache"/>); errors name the file.</summary>
    internal static AvroSchema WriterSchema(AvroFileHead head, AvroReadCache? cache, string path)
    {
        try
        {
            return cache is null ? Parse(head.SchemaBytes) : cache.GetOrAddWriter(head.SchemaBytes, () => Parse(head.SchemaBytes));
        }
        catch (AvroFormatException e)
        {
            throw InFile(path, e);
        }

        static AvroSchema Parse(byte[] bytes)
        {
            try
            {
                return AvroSchema.Parse(bytes);
            }
            catch (System.Text.Json.JsonException e)
            {
                throw new AvroFormatException("The avro.schema in the file header is not valid JSON.", e);
            }
        }
    }

    /// <summary>The Arrow fields of a writer schema's top-level fields (a non-record schema: one column <c>value</c>), ids kept.</summary>
    internal static Schema ArrowOf(AvroSchema writer) =>
        new([.. AvroReadSchema.TopLevelFields(writer).Select(f => AvroReadSchema.ToField(f.Name, f.Schema, f.FieldId))], null);

    /// <summary>Opens file <paramref name="index"/> of the store (at the version read before, when one was); errors name the file.</summary>
    internal static async ValueTask<IRandomAccess> OpenSourceAsync(IFileStore store, AvroDatasetFile file, FileVersions versions, int index, CancellationToken ct)
    {
        try
        {
            return versions.Get(index) is { } version ? await store.OpenAsync(version with { Path = file.Path }, ct).ConfigureAwait(false)
                : file.Size is long size ? await store.OpenAsync(new StoredFile(file.Path, size), ct).ConfigureAwait(false)
                : await store.OpenAsync(file.Path, ct).ConfigureAwait(false) ?? throw new FileNotFoundException($"'{file.Path}' does not exist.", file.Path);
        }
        catch (IOException e) when (DatasetFiles.Unnamed(e, file.Path))
        {
            throw DatasetFiles.InFile(file.Path, e);
        }
    }

    /// <summary>Closes a source a store opened (when it holds something).</summary>
    internal static async ValueTask Close(IRandomAccess source)
    {
        if (source is IAsyncDisposable asyncDisposable) await asyncDisposable.DisposeAsync().ConfigureAwait(false);
        else (source as IDisposable)?.Dispose();
    }

    /// <summary>Awaits a file's operation; its errors name the file.</summary>
    internal static async ValueTask<T> Named<T>(string path, ValueTask<T> operation)
    {
        try
        {
            return await operation.ConfigureAwait(false);
        }
        catch (AvroFormatException e) when (!e.Message.StartsWith(path + ": ", StringComparison.Ordinal))
        {
            throw InFile(path, e);
        }
        catch (IOException e) when (DatasetFiles.Unnamed(e, path))
        {
            throw DatasetFiles.InFile(path, e);
        }
    }

    /// <summary>The error with the file it is about.</summary>
    internal static AvroFormatException InFile(string path, AvroFormatException e) =>
        e.Message.StartsWith(path + ": ", StringComparison.Ordinal) ? e : new($"{path}: {e.Message}", e);
}
