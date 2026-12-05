using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// ORC files (<c>.orc</c>) read as one table: files named, directories (every file below them), globs (<c>*</c>,
/// <c>?</c>, <c>[...]</c>, <c>**</c> as a whole segment), or a list of files known beforehand, from the local file
/// system or a store (<see cref="DatasetOptions.Store"/>). The columns are the first file's, every file's united
/// (<see cref="DatasetSchemaMode"/>), or given (<see cref="DatasetOptions.Schema"/>); files' columns convert to the
/// dataset's types by lossless widenings (<see cref="OrcDatasetReader"/>), columns they have beyond them are not read.
/// Files' columns match the dataset's by name, or by Iceberg field id (<see cref="OrcDatasetOptions.FieldMatching"/>).
/// Partition columns come from <c>key=value</c> directories (<see cref="DatasetOptions.Partitioning"/>).
/// </summary>
/// <remarks>
/// Paths are expanded as dataframe engines expand them (see <see cref="DatasetOptions"/>). A dataset's columns are
/// nullable: its files may declare them differently. Partition strings and the file path column are string views.
/// </remarks>
public sealed class OrcDataset : IDisposable, IAsyncDisposable
{
    /// <summary>How many footers are read at once (a dataset united by name reads every one when it opens).</summary>
    internal const int FootersAtOnce = 16;

    private OrcDataset(IFileStore store, OrcDatasetOptions options, OrcDatasetFile[] files, FileVersions versions, Schema fileSchema, Partitions? partitions)
    {
        Store = store;
        Options = options;
        Files = files;
        Versions = versions;
        FileSchema = fileSchema;
        Partitions = partitions;
        // The files' columns (a partition column of the same name in its place: the path's value wins), then the
        // other partition columns, then the file path, then the file row index.
        Schema = new Schema(Columns(), fileSchema.Metadata);
        DatasetFiles.CheckNames(options, Schema, message => new ArgumentException(message, nameof(options)));
        PartitionSchema = partitions is null ? null : new Schema([.. Enumerable.Range(0, partitions.Fields.Length).Select(p => PartitionField(p, views: true))], null);
        if (options.FieldMatching == OrcFieldMatching.ByFieldId)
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

    internal OrcDatasetOptions Options { get; }

    /// <summary>The versions of the files read (a store learns them reading), so that later reads read the same.</summary>
    internal FileVersions Versions { get; }

    /// <summary>The dataset's columns from files (the first file's, united or given; nullable).</summary>
    internal Schema FileSchema { get; }

    /// <summary>The renaming of files' fields to the dataset's by field id, when matched so.</summary>
    internal FieldIdNames? Ids { get; }

    /// <summary>
    /// The schema of the batches read with default options: the columns from files (the first file's, every file's
    /// united, or the given ones; nullable), then the partition columns the files do not have, then the file path
    /// column and the file row index column if asked.
    /// </summary>
    public Schema Schema { get; }

    /// <summary>The files, in the order read.</summary>
    public IReadOnlyList<OrcDatasetFile> Files { get; }

    /// <summary>Opens the dataset at a path, a directory or a glob.</summary>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    /// <exception cref="OrcFormatException">
    /// The first file (every file, united by name) is not an ORC file this reader reads, or (united) no type holds a column's types in two files.
    /// </exception>
    public static OrcDataset Open(string pathOrGlob, OrcDatasetOptions? options = null) =>
        DualMode.Sync(OpenCoreAsync([pathOrGlob ?? throw new ArgumentNullException(nameof(pathOrGlob))], options, useAsync: false, default));

    /// <summary>Opens the dataset of several paths, directories or globs, read in the order given.</summary>
    /// <inheritdoc cref="Open(string, OrcDatasetOptions?)"/>
    public static OrcDataset Open(IEnumerable<string> pathsOrGlobs, OrcDatasetOptions? options = null) =>
        DualMode.Sync(OpenCoreAsync([.. pathsOrGlobs ?? throw new ArgumentNullException(nameof(pathsOrGlobs))], options, useAsync: false, default));

    /// <summary>Opens the dataset of files known beforehand (no listing): read in the order given.</summary>
    /// <inheritdoc cref="Open(string, OrcDatasetOptions?)"/>
    public static OrcDataset Open(IEnumerable<OrcDatasetFile> files, OrcDatasetOptions? options = null) =>
        DualMode.Sync(OpenCoreAsync([.. files ?? throw new ArgumentNullException(nameof(files))], options, useAsync: false, default));

    /// <inheritdoc cref="Open(string, OrcDatasetOptions?)"/>
    public static ValueTask<OrcDataset> OpenAsync(string pathOrGlob, OrcDatasetOptions? options = null, CancellationToken cancellationToken = default) =>
        OpenCoreAsync([pathOrGlob ?? throw new ArgumentNullException(nameof(pathOrGlob))], options, useAsync: true, cancellationToken);

    /// <inheritdoc cref="Open(IEnumerable{string}, OrcDatasetOptions?)"/>
    public static ValueTask<OrcDataset> OpenAsync(IEnumerable<string> pathsOrGlobs, OrcDatasetOptions? options = null, CancellationToken cancellationToken = default) =>
        OpenCoreAsync([.. pathsOrGlobs ?? throw new ArgumentNullException(nameof(pathsOrGlobs))], options, useAsync: true, cancellationToken);

    /// <inheritdoc cref="Open(IEnumerable{OrcDatasetFile}, OrcDatasetOptions?)"/>
    public static ValueTask<OrcDataset> OpenAsync(IEnumerable<OrcDatasetFile> files, OrcDatasetOptions? options = null, CancellationToken cancellationToken = default) =>
        OpenCoreAsync([.. files ?? throw new ArgumentNullException(nameof(files))], options, useAsync: true, cancellationToken);

    /// <summary>Opens a reader of the dataset's batches (see <see cref="OrcDatasetReader"/> for how the options apply).</summary>
    /// <exception cref="ArgumentException">The options name columns the dataset lacks, or are out of range.</exception>
    public OrcDatasetReader OpenReader(OrcReadOptions? options = null) => new(this, options ?? new OrcReadOptions());

    /// <summary>Nothing is held open between reads; kept for stores that will hold connections.</summary>
    public void Dispose() { }

    /// <inheritdoc/>
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    /// <summary>
    /// The columns from files (a partition column of the same name in its place), then the other partition columns,
    /// then the file path column and the file row index column if asked.
    /// </summary>
    private List<Field> Columns()
    {
        List<Field> fields = [.. FileSchema.FieldsList.Select(f => Partitions?.IndexOf(f.Name) is int p and >= 0 ? PartitionField(p, views: true) : f)];
        for (int p = 0; p < (Partitions?.Fields.Length ?? 0); p++)
        {
            if (FileSchema.GetFieldIndex(Partitions!.Fields[p].Name) < 0) fields.Add(PartitionField(p, views: true));
        }
        if (Options.FilePathColumn is { } path)
        {
            if (fields.Any(f => f.Name == path)) throw new ArgumentException($"The file path column '{path}' has the name of a column of the files.", "options");
            fields.Add(new Field(path, StringViewType.Default, nullable: false));
        }
        if (Options.FileRowIndexColumn is { } position)
        {
            if (fields.Any(f => f.Name == position)) throw new ArgumentException($"The file row index column '{position}' has the name of a column of the files.", "options");
            fields.Add(new Field(position, Int64Type.Default, nullable: false));
        }
        return fields;
    }

    private static async ValueTask<OrcDataset> OpenCoreAsync(string[] inputs, OrcDatasetOptions? options, bool useAsync, CancellationToken ct)
    {
        options ??= new OrcDatasetOptions();
        options.Validate();
        var (store, files, hiveStart) = await DatasetFiles.ExpandAsync(inputs, options, ct).ConfigureAwait(false);
        return await FromFilesAsync(store, options, [.. files.Select(f => new OrcDatasetFile(f.Path, f.Size) { Listed = f.Listed })], hiveStart, useAsync, ct).ConfigureAwait(false);
    }

    private static async ValueTask<OrcDataset> OpenCoreAsync(OrcDatasetFile[] files, OrcDatasetOptions? options, bool useAsync, CancellationToken ct)
    {
        options ??= new OrcDatasetOptions();
        options.Validate();
        var (store, hiveStart) = DatasetFiles.Given(files, options);
        return await FromFilesAsync(store, options, files, hiveStart, useAsync, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// The dataset of the files: the first one's footer read for the schema (every one's, united by name; none, given);
    /// partitions from the values given with the files, else from the paths after <paramref name="hiveStart"/> when set.
    /// </summary>
    private static async ValueTask<OrcDataset> FromFilesAsync(IFileStore store, OrcDatasetOptions options, OrcDatasetFile[] files, int? hiveStart,
        bool useAsync, CancellationToken ct)
    {
        var versions = new FileVersions(files.Length);
        useAsync |= DatasetLimits.Remote(store); // blocking work items only over reads that complete where they are made
        Schema schema;
        if (options.Schema is { } declared) schema = Nullable(declared); // no file read
        else if (options.SchemaMode == DatasetSchemaMode.UnionByName)
        {
            var schemas = new Schema[files.Length];
            await WorkGroup.ForAsync(files.Length, FootersAtOnce,
                async (i, token) => schemas[i] = await FileSchemaAsync(store, files[i], versions, i, useAsync, token).ConfigureAwait(false), useAsync, ct).ConfigureAwait(false);
            schema = DatasetFiles.Union([.. files.Select((f, i) => (f.Path, schemas[i]))], options, message => new OrcFormatException(message));
        }
        else schema = Nullable(await FileSchemaAsync(store, files[0], versions, 0, useAsync, ct).ConfigureAwait(false));
        if (schema.FieldsList.GroupBy(f => f.Name, StringComparer.Ordinal).FirstOrDefault(g => g.Count() > 1) is { } twice)
            throw new OrcFormatException($"{files[0].Path}: column '{twice.Key}' appears {twice.Count()} times: a dataset's columns have names of their own.");
        Partitions? partitions = DatasetFiles.PartitionsOf(files, options, hiveStart, schema);
        DatasetShape.CheckDefaults(options, partitions, schema, files);
        return new OrcDataset(store, options, files, versions, schema, partitions);

        static Schema Nullable(Schema schema) =>
            new([.. schema.FieldsList.Select(f => f.IsNullable ? f : new Field(f.Name, f.DataType, nullable: true, f.Metadata))], schema.Metadata);
    }

    /// <summary>A file's columns as its footer gives them (Arrow fields, ids kept).</summary>
    private static async ValueTask<Schema> FileSchemaAsync(IFileStore store, OrcDatasetFile file, FileVersions versions, int index, bool useAsync, CancellationToken ct)
    {
        IRandomAccess source = await DatasetFiles.OpenAsync(store, file, versions, index, ct).ConfigureAwait(false);
        try
        {
            using OrcFile orc = await Named(file.Path, OrcFile.OpenAsync(source, useAsync, ct)).ConfigureAwait(false);
            versions.Note(index, source);
            return orc.Schema;
        }
        finally
        {
            await DatasetFiles.CloseAsync(source).ConfigureAwait(false);
        }
    }

    /// <summary>Awaits a file's operation; its errors name the file.</summary>
    internal static async ValueTask<T> Named<T>(string path, ValueTask<T> operation)
    {
        try
        {
            return await operation.ConfigureAwait(false);
        }
        catch (OrcFormatException e) when (!e.Message.StartsWith(path + ": ", StringComparison.Ordinal))
        {
            throw InFile(path, e);
        }
        catch (IOException e) when (DatasetFiles.Unnamed(e, path))
        {
            throw DatasetFiles.InFile(path, e);
        }
    }

    /// <summary>The error with the file it is about.</summary>
    internal static OrcFormatException InFile(string path, OrcFormatException e) =>
        e.Message.StartsWith(path + ": ", StringComparison.Ordinal) ? e : new($"{path}: {e.Message}", e);
}
