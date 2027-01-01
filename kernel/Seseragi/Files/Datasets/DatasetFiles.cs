using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Rows;
using Kaminari.Sazanami.Text;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files;

/// <summary>
/// What datasets of every format share before their files are read: the store of the inputs, the files the inputs
/// name (paths, directories, globs), the partitions (from paths or given), the columns of every file united by name.
/// </summary>
/// <remarks>
/// Paths are expanded as dataframe engines expand them: each glob's or directory's files in path order, inputs in the
/// order given; directories and empty files are left out of listings; files of a directory given alone must share their
/// extension; hidden files and files starting with '_' are read unless <see cref="DatasetOptions.IgnorePrefixes"/> says
/// otherwise.
/// </remarks>
internal static class DatasetFiles
{
    private static readonly LocalFileStore LocalFiles = new();

    private static readonly Lazy<HttpFileStore> DefaultHttp = new(() => new HttpFileStore());

    private static readonly Lazy<HuggingFaceFileStore> DefaultHuggingFace = new(() => new HuggingFaceFileStore());

    /// <summary>The files the inputs name, in order; where Hive keys start in their paths (null: no partitions from paths).</summary>
    /// <exception cref="FileNotFoundException">No file is found.</exception>
    public static async ValueTask<(IFileStore Store, List<(string Path, long? Size, StoredFile? Listed)> Files, int? HiveStart)> ExpandAsync(string[] inputs, DatasetOptions options,
        CancellationToken ct)
    {
        if (options.Listing is { } listing) return (listing.Store, listing.Files, listing.HiveStart);
        if (inputs.Length == 0) throw new ArgumentException("No path is given.", nameof(inputs));
        foreach (string input in inputs)
        {
            if (string.IsNullOrEmpty(input)) throw new ArgumentException("A path is empty.", nameof(inputs));
        }
        IFileStore store = options.Store ?? StoreOf(inputs, options);
        List<(string Path, long? Size, StoredFile? Listed)> files = [];
        int hiveStart = int.MaxValue;
        bool directory = false;
        foreach (string input in inputs)
        {
            (bool isDirectory, int start) = await ExpandAsync(store, input, options, files, alone: inputs.Length == 1, ct).ConfigureAwait(false);
            hiveStart = Math.Min(hiveStart, start);
            directory |= isDirectory;
        }
        if (files.Count == 0) throw new FileNotFoundException($"No file is found at {string.Join(", ", inputs.Select(i => $"'{i}'"))}.");
        // Partitions from the paths: when asked, or for a directory given alone (the default).
        bool hive = options.Partitioning == HivePartitioning.On || options.Partitioning == HivePartitioning.Auto && inputs.Length == 1 && directory;
        return (store, files, hive ? hiveStart : null);
    }

    /// <summary>The same, with the version of each file as it is now; of one named by itself, which no listing tells of, the store is asked.</summary>
    public static async ValueTask<DatasetListing> ListAsync(string[] inputs, DatasetOptions options, CancellationToken ct)
    {
        var (store, files, hiveStart) = await ExpandAsync(inputs, options, ct).ConfigureAwait(false);
        StoredFile?[] versions = new StoredFile?[files.Count];
        for (int f = 0; f < versions.Length; f++) versions[f] = files[f].Listed ?? await store.StatAsync(files[f].Path, ct).ConfigureAwait(false);
        return new(store, files, hiveStart, versions);
    }

    /// <summary>
    /// The files of this machine themselves that paths and globs name, empty ones too, each input's in path order: none where there is none, and none for a directory.
    /// </summary>
    public static async ValueTask<DatasetListing> NamedAsync(string[] inputs, CancellationToken ct)
    {
        List<StoredFile> found = [];
        foreach (string input in inputs)
        {
            string path = Path.DirectorySeparatorChar != '/' ? input.Replace(Path.DirectorySeparatorChar, '/') : input;
            if (!GlobPattern.IsGlob(path))
            {
                if (await LocalFiles.StatAsync(input, ct).ConfigureAwait(false) is { } file) found.Add(file);
                continue;
            }
            GlobPattern glob = GlobPattern.Parse(path);
            int start = found.Count;
            await foreach (StoredFile file in LocalFiles.ListAsync(glob.Prefix, glob.Recursive, ct).ConfigureAwait(false))
            {
                string listed = Path.DirectorySeparatorChar != '/' ? file.Path.Replace(Path.DirectorySeparatorChar, '/') : file.Path;
                if (listed.StartsWith(glob.Prefix, StringComparison.Ordinal) && glob.IsMatch(listed.AsSpan(glob.Prefix.Length))) found.Add(file);
            }
            found.Sort(start, found.Count - start, Comparer<StoredFile>.Create(static (x, y) => string.CompareOrdinal(x.Path, y.Path)));
        }
        return new(LocalFiles, [.. found.Select(static f => (f.Path, (long?)f.Size, (StoredFile?)f))], null, [.. found.Select(static f => (StoredFile?)f)]);
    }

    /// <summary>A file of this machine by itself, as it is now.</summary>
    public static async ValueTask<DatasetListing> ListAsync(string path, CancellationToken ct) => new(LocalFiles, [(path, null, null)], null, [await LocalFiles.StatAsync(path, ct).ConfigureAwait(false)]);

    /// <summary>Checks files given (no listing); their store, and where Hive keys start (all of the path, when asked).</summary>
    public static (IFileStore Store, int? HiveStart) Given(IReadOnlyList<DatasetFile> files, DatasetOptions options)
    {
        if (files.Count == 0) throw new ArgumentException("No file is given.", nameof(files));
        foreach (DatasetFile file in files)
        {
            ArgumentNullException.ThrowIfNull(file, nameof(files));
            if (string.IsNullOrEmpty(file.Path)) throw new ArgumentException("A file has no path.", nameof(files));
            if (file.Size < 0) throw new ArgumentException($"'{file.Path}' has a negative size.", nameof(files));
        }
        return (options.Store ?? StoreOf([.. files.Select(f => f.Path)], options), options.Partitioning == HivePartitioning.On ? 0 : null);
    }

    /// <summary>
    /// The partitions of the files: from the values given with them, else from the paths after
    /// <paramref name="hiveStart"/> when it is set (typed by <paramref name="files"/>' columns where they have them).
    /// </summary>
    public static Partitions? PartitionsOf(IReadOnlyList<DatasetFile> files, DatasetOptions options, int? hiveStart, Schema fileSchema)
    {
        if (files.Any(f => f.PartitionValues is not null))
        {
            Schema given = options.PartitionSchema
                ?? throw new ArgumentException($"Files are given with partition values: give their types too ({options.Name}.PartitionSchema).", nameof(files));
            return Partitions.FromValues(files, given);
        }
        return hiveStart is int start && options.Partitioning != HivePartitioning.Off
            ? Partitions.FromHive([.. files.Select(f => f.Path)], start, options.PartitionSchema, fileSchema, options.ParseHiveDates, options.CaseInsensitiveNames, options.MemberTypes)
            : null;
    }

    /// <summary>
    /// The files' columns united by name: first appearance order, each of the narrowest type holding the files', nullable.
    /// </summary>
    /// <param name="files">Each file's path and columns.</param>
    /// <param name="options">The dataset's options (lossy conversions; their name in messages).</param>
    /// <param name="error">The format's error for a message (naming the file).</param>
    /// <param name="common">The narrowest type two types convert to (null: none), lossy conversions allowed or not; null for <see cref="ArrowWidening.Common"/>.</param>
    public static Schema Union(IReadOnlyList<(string Path, Schema Schema)> files, DatasetOptions options, Func<string, Exception> error,
        Func<IArrowType, IArrowType, bool, IArrowType?>? common = null)
    {
        common ??= ArrowWidening.Common;
        List<Field> fields = [];
        List<string> origins = [];
        Dictionary<string, int> index = new(StringComparer.Ordinal);
        foreach (var (path, given) in files)
        {
            // Ignoring case, each file's fields spelled as the columns so far (its own spelling for new ones).
            Schema schema = given;
            if (options.CaseInsensitiveNames)
            {
                if (ArrowNames.CaseTwins(given.FieldsList) is var (level, first, second))
                    throw error($"{path}: the file's {(level.Length == 0 ? "columns" : $"fields of '{level}'")} '{first}' and '{second}' differ in case alone: with CaseInsensitiveNames they cannot be told apart.");
                schema = ArrowNames.Respell(given, fields, (at, a, b, t) => error(TwiceMessage(path, at, a, b, t)));
            }
            foreach (Field field in schema.FieldsList)
            {
                if (!index.TryGetValue(field.Name, out int at))
                {
                    index[field.Name] = fields.Count;
                    fields.Add(field.IsNullable ? field : new Field(field.Name, field.DataType, nullable: true, field.Metadata));
                    origins.Add(path);
                    continue;
                }
                IArrowType current = fields[at].DataType;
                if (common(current, field.DataType, options.AllowLossyCasts) is not { } united)
                {
                    string hint = !options.AllowLossyCasts && common(current, field.DataType, true) is not null
                        ? $" without a lossy conversion ({options.Name}.AllowLossyCasts allows them)" : "";
                    throw error($"{path}: column '{field.Name}' is {ArrowTypes.Describe(field.DataType)} in this file but "
                        + $"{ArrowTypes.Describe(current)} in '{origins[at]}': no type holds both{hint}.");
                }
                fields[at] = new Field(field.Name, united, nullable: true, fields[at].Metadata);
            }
        }
        return new Schema(fields, null);
    }

    /// <summary>
    /// A file's size and version as a footer cache keeps them: what the store learned reading it, else what its listing
    /// told (its ETag, when it was written).
    /// </summary>
    internal static StoredFile VersionOf(IRandomAccess source, DatasetFile file)
    {
        StoredFile read = (source as IStoredSource)?.Stored ?? new StoredFile(file.Path, source.Length);
        return read with
        {
            Path = file.Path,
            ETag = read.ETag ?? file.Listed?.ETag,
            LastModified = read.LastModified ?? file.Listed?.LastModified,
        };
    }

    /// <summary>
    /// Opens file <paramref name="index"/> of a dataset's store: at the version it was first read at
    /// (<paramref name="versions"/>, noted by the caller once read), else at its size from the listing when known; errors
    /// name the file. Datasets whose files carry no footer cache (Avro, CSV, JSON, ORC) open their files with it.
    /// </summary>
    /// <exception cref="FileNotFoundException">The file does not exist.</exception>
    internal static async ValueTask<IRandomAccess> OpenAsync(IFileStore store, DatasetFile file, FileVersions versions, int index, CancellationToken ct)
    {
        try
        {
            return versions.Get(index) is { } version ? await store.OpenAsync(version with { Path = file.Path }, ct).ConfigureAwait(false)
                : file.Size is long size ? await store.OpenAsync(new StoredFile(file.Path, size), ct).ConfigureAwait(false)
                : await store.OpenAsync(file.Path, ct).ConfigureAwait(false) ?? throw new FileNotFoundException($"'{file.Path}' does not exist.", file.Path);
        }
        catch (IOException e) when (Unnamed(e, file.Path))
        {
            throw InFile(file.Path, e);
        }
    }

    /// <summary>Checks that a read can pass over its first <paramref name="skip"/> rows by the files' own counts of them.</summary>
    /// <exception cref="ArgumentException">Which rows are the first ones, or their numbers, only reading them would tell.</exception>
    internal static void CheckSkipped(long skip, bool filtered, bool indexed, IEnumerable<DatasetFile> files)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(skip);
        if (skip > 0 && (filtered || indexed || files.Any(static f => f.Exclude is not null)))
            throw new ArgumentException("Rows are passed over by the files' row counts: not beside a filter, numbers across the files, or files that leave rows out by key.", nameof(skip));
    }

    /// <summary>Checks that a read from the end neither passes over rows nor numbers them where only the rows before them would tell their numbers.</summary>
    /// <exception cref="ArgumentException">It does.</exception>
    internal static void CheckFromEnd(bool fromEnd, long skip, string? numbers)
    {
        if (fromEnd && skip > 0) throw new ArgumentException("Rows read from the end are not passed over: that takes the rows of the files' ends.", nameof(skip));
        if (fromEnd && numbers is not null) throw new ArgumentException($"Rows read from the end are not numbered ('{numbers}'): that takes the rows before them.", nameof(numbers));
    }

    /// <summary>
    /// The rows of <paramref name="batch"/>, which is no one else's, from the last to the first, and no more than <paramref name="most"/> of them (null: all): what
    /// a unit read from the end gives.
    /// </summary>
    internal static RecordBatch Turned(RecordBatch batch, long? most)
    {
        if (most < batch.Length) batch = ArrowBatches.Behind(batch, (int)(batch.Length - most.Value));
        using (batch)
        {
            // Each column as what it is: one converted for its reader (DatasetOptions.Given) is of another type than the batch's schema says.
            var turned = new IArrowArray[batch.ColumnCount];
            int made = 0;
            try
            {
                for (; made < turned.Length; made++) turned[made] = ArrowReverse.Reverse(batch.Column(made));
            }
            catch
            {
                foreach (IArrowArray column in turned.AsSpan(0, made)) column.Dispose();
                throw;
            }
            return new(batch.Schema, turned, batch.Length);
        }
    }

    /// <summary>
    /// The rows read of a file of <paramref name="rows"/> rows, of those <paramref name="selected"/> (null: all), where the first <paramref name="skip"/> are passed over
    /// and nobody looks at more than <paramref name="most"/>; null: all of them.
    /// </summary>
    internal static RowRanges? Wanted(RowRanges? selected, long rows, long skip, long? most)
    {
        long left = (selected?.RowCount ?? rows) - skip;
        if (skip == 0 && !(most < left)) return selected;
        RowRanges wanted = (selected ?? RowRanges.All(rows)).TakeLast(Math.Max(0, left));
        return most is { } first ? wanted.Take(first) : wanted;
    }

    /// <summary>
    /// Closes a source a store opened (when it holds something): asynchronously, its disposal awaited; else as
    /// <see cref="Close"/> does (never waiting for the pool).
    /// </summary>
    internal static async ValueTask CloseAsync(IRandomAccess source, bool useAsync)
    {
        if (!useAsync) Close(source);
        else if (source is IAsyncDisposable asyncDisposable) await asyncDisposable.DisposeAsync().ConfigureAwait(false);
        else (source as IDisposable)?.Dispose();
    }

    /// <summary>
    /// Closes a source a store opened (when it holds something) on this thread, never waiting for the thread pool: one
    /// that is <see cref="IDisposable"/> is disposed; one that is only <see cref="IAsyncDisposable"/> has its disposal
    /// started, not waited for (a failure is traced). For a file's last user, whichever thread lets it go.
    /// </summary>
    internal static void Close(IRandomAccess? source) => Owner(source)?.Dispose();

    /// <summary>What closes a source a store opened, as <see cref="Close"/> does (null when it holds nothing).</summary>
    internal static IDisposable? Owner(IRandomAccess? source) => source switch
    {
        IDisposable disposable => disposable,
        IAsyncDisposable asyncDisposable => new AsyncOwner(asyncDisposable),
        _ => null,
    };

    private sealed class AsyncOwner(IAsyncDisposable source) : IDisposable
    {
        private int _disposed;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
            ValueTask closing;
            try
            {
                closing = source.DisposeAsync();
            }
            catch (Exception e)
            {
                Traced(e);
                return;
            }
            if (closing.IsCompletedSuccessfully) return;
            _ = Observe(closing);

            static async Task Observe(ValueTask closing)
            {
                try
                {
                    await closing.ConfigureAwait(false);
                }
                catch (Exception e)
                {
                    Traced(e);
                }
            }

            static void Traced(Exception e) => System.Diagnostics.Trace.TraceWarning($"A source of a dataset failed to close: {e.Message}");
        }
    }

    /// <summary>The version an opened source tells (its ETag, when it was written), or null when it tells none.</summary>
    internal static StoredFile? TellsVersion(IRandomAccess source) =>
        source is IStoredSource { Stored: var stored } && (stored.ETag is not null || stored.LastModified is not null) ? stored : null;

    /// <summary>The error of two fields of a file matching one of the dataset's ignoring case, neither exactly.</summary>
    internal static string TwiceMessage(string path, string level, string first, string second, string target) =>
        $"{path}: the file's {(level.Length == 0 ? "columns" : $"fields of '{level}'")} '{first}' and '{second}' both match the dataset's '{target}' ignoring case "
        + "(CaseInsensitiveNames): rename one of them, or read the files with exact names.";

    /// <summary>A file's columns as a dataset's: every one nullable (the dataset's files may declare them differently).</summary>
    internal static Schema Nullable(Schema schema) => new([.. schema.FieldsList.Select(Nullable)], schema.Metadata);

    /// <summary>A column as a dataset's: nullable (a file may lack it, or declare it otherwise).</summary>
    internal static Field Nullable(Field field) => field.IsNullable ? field : new Field(field.Name, field.DataType, nullable: true, field.Metadata);

    /// <summary>
    /// Refuses columns sharing a name (a dataset's columns have names of their own), naming the file they come from and
    /// <paramref name="hint"/> when given.
    /// </summary>
    internal static void CheckUnique(Schema columns, string path, Func<string, Exception> error, string? hint = null)
    {
        if (columns.FieldsList.GroupBy(f => f.Name, StringComparer.Ordinal).FirstOrDefault(g => g.Count() > 1) is { } twice)
            throw error($"{path}: column '{twice.Key}' appears {twice.Count()} times: a dataset's columns have names of their own{(hint is null ? "" : $" ({hint})")}.");
    }

    /// <summary><paramref name="columns"/> without <paramref name="column"/> (as they are when it is not among them).</summary>
    internal static IReadOnlyList<string>? Without(IReadOnlyList<string>? columns, string? column) =>
        column is not null && columns is { } named && named.Contains(column) ? [.. named.Where(c => c != column)] : columns;

    /// <summary>
    /// A dataset's columns: the files' columns (a partition column of the same name in its place: the path's value wins),
    /// then the other partition columns, then the file path column, then the file row index column.
    /// </summary>
    /// <param name="files">The files' columns.</param>
    /// <param name="partitions">The partitions, if any.</param>
    /// <param name="partitionColumn">Partition column of an index, as the batches hold it.</param>
    /// <param name="options">The dataset's options (the file path and file row index columns they name).</param>
    /// <param name="fileColumn">A file's column as the dataset's (null: as it is).</param>
    /// <param name="pathView">Whether the file path column is a string view (else a string).</param>
    /// <param name="refuseClashes">Whether a file path or file row index column of the name of a column before it is refused
    /// (when a dataset opens); else it is left out (a filter's columns over a dataset that opened).</param>
    /// <exception cref="ArgumentException">The file path or file row index column has the name of a column before it.</exception>
    internal static List<Field> Columns(Schema files, Partitions? partitions, Func<int, Field> partitionColumn, DatasetOptions options,
        Func<Field, Field>? fileColumn = null, bool pathView = true, bool refuseClashes = true)
    {
        List<Field> fields = [.. files.FieldsList.Select(f => partitions?.IndexOf(f.Name) is int p and >= 0 ? partitionColumn(p) : fileColumn?.Invoke(f) ?? f)];
        for (int p = 0; p < (partitions?.Fields.Length ?? 0); p++)
        {
            if (files.GetFieldIndex(partitions!.Fields[p].Name) < 0) fields.Add(partitionColumn(p));
        }
        Add(options.FilePathColumn, pathView ? StringViewType.Default : StringType.Default, "file path");
        Add(options.FileRowIndexColumn, Int64Type.Default, "file row index");
        return fields;

        void Add(string? name, IArrowType type, string what)
        {
            if (name is null) return;
            if (fields.Any(f => f.Name == name))
            {
                if (refuseClashes) throw new ArgumentException($"The {what} column '{name}' has the name of a column of the files.", nameof(options));
                return;
            }
            fields.Add(new Field(name, type, nullable: false));
        }
    }

    /// <summary>
    /// Checks, ignoring case, the columns of a dataset that opens (<see cref="DatasetOptions.CaseInsensitiveNames"/>):
    /// none at one level may differ from another in case alone (the files could not be matched to them).
    /// </summary>
    internal static void CheckNames(DatasetOptions options, Schema columns, Func<string, Exception> error)
    {
        if (options.CaseInsensitiveNames && ArrowNames.CaseTwins(columns.FieldsList) is var (level, first, second))
            throw error($"The dataset's {(level.Length == 0 ? "columns" : $"fields of '{level}'")} '{first}' and '{second}' differ in case alone: "
                + "with CaseInsensitiveNames they cannot be told apart (rename one, or match exact names).");
    }

    /// <summary>
    /// The store of inputs given without one: the local file system for paths, a shared <see cref="HttpFileStore"/>
    /// for http(s) URLs, a shared <see cref="HuggingFaceFileStore"/> for hf:// ones; one store for all of them.
    /// </summary>
    /// <exception cref="ArgumentException">A URL of another scheme (its store must be given), or inputs of several stores.</exception>
    private static IFileStore StoreOf(IReadOnlyList<string> inputs, DatasetOptions options)
    {
        IFileStore? chosen = null;
        string? first = null;
        foreach (string input in inputs)
        {
            string? scheme = UrlParts.TryParse(input, out UrlParts url) ? url.LowerScheme : null;
            IFileStore store = scheme switch
            {
                null => LocalFiles,
                "http" or "https" => DefaultHttp.Value,
                "hf" => DefaultHuggingFace.Value,
                _ => throw new ArgumentException($"'{input}' is a {scheme}:// URL: give the store that reads it ({options.Name}.Store), "
                    + $"such as CloudFileStore.Open(\"{scheme}://…\") of Kaminari.Seseragi.Lakehouse.", nameof(inputs)),
            };
            if (chosen is null)
            {
                chosen = store;
                first = input;
            }
            else if (!ReferenceEquals(chosen, store))
                throw new ArgumentException($"'{first}' and '{input}' are read from different stores: a dataset reads from one.", nameof(inputs));
        }
        return chosen ?? LocalFiles;
    }

    /// <summary>
    /// Adds the files <paramref name="input"/> names: itself, the files below a directory, or a glob's matches. Tells
    /// whether it was a directory, and where Hive keys start in the paths (after a directory; everywhere for others).
    /// </summary>
    private static async ValueTask<(bool Directory, int HiveStart)> ExpandAsync(IFileStore store, string input, DatasetOptions options,
        List<(string Path, long? Size, StoredFile? Listed)> files, bool alone, CancellationToken ct)
    {
        bool local = store is LocalFileStore;
        // Local paths may use the platform's separator; patterns and listings are matched with '/'.
        string path = local && Path.DirectorySeparatorChar != '/' ? input.Replace(Path.DirectorySeparatorChar, '/') : input;
        int start = files.Count;
        if (options.Glob && GlobPattern.IsGlob(path) && !IsHttp(path))
        {
            GlobPattern glob = GlobPattern.Parse(path);
            if (!store.CanList) throw new NotSupportedException($"'{input}' is a glob, but the store cannot list its files.");
            await foreach (StoredFile file in store.ListAsync(glob.Prefix, glob.Recursive, ct).ConfigureAwait(false))
            {
                string listed = local && Path.DirectorySeparatorChar != '/' ? file.Path.Replace(Path.DirectorySeparatorChar, '/') : file.Path;
                if (file.Size > 0 && listed.StartsWith(glob.Prefix, StringComparison.Ordinal) && glob.IsMatch(listed.AsSpan(glob.Prefix.Length)) && Kept(file.Path, options))
                    files.Add((file.Path, file.Size, file));
            }
        }
        else if (path.EndsWith('/') || store is IDirectoryAware directories && directories.IsDirectory(input))
        {
            if (!store.CanList) throw new NotSupportedException($"'{input}' is a directory, but the store cannot list its files.");
            await foreach (StoredFile file in store.ListAsync(input, recursive: true, ct).ConfigureAwait(false))
            {
                if (file.Size > 0 && Kept(file.Path, options)) files.Add((file.Path, file.Size, file));
            }
            if (alone) SameExtension(input, files);
            files.Sort(start, files.Count - start, ByPath.Instance);
            return (true, input.Length);
        }
        else
        {
            if (Kept(input, options)) files.Add((input, null, null));
            return (false, 0);
        }
        files.Sort(start, files.Count - start, ByPath.Instance);
        return (false, 0);
    }

    /// <summary>HTTP(S) URLs are never globs: their '?' starts a query (as in signed URLs).</summary>
    private static bool IsHttp(string path) =>
        path.StartsWith("http://", StringComparison.OrdinalIgnoreCase) || path.StartsWith("https://", StringComparison.OrdinalIgnoreCase);

    /// <summary>Whether a file's name starts with none of the prefixes to leave out.</summary>
    private static bool Kept(string path, DatasetOptions options)
    {
        if (options.IgnorePrefixes is not { Count: > 0 } prefixes) return true;
        string name = path[(path.AsSpan().LastIndexOfAny('/', Path.DirectorySeparatorChar) + 1)..];
        return !prefixes.Any(p => name.StartsWith(p, StringComparison.Ordinal));
    }

    /// <summary>
    /// The files of a directory given alone must share an extension (a compressed file's being the one before its
    /// compression's: <c>a.jsonl.gz</c> is a <c>.jsonl</c>): a glob says which to read otherwise.
    /// </summary>
    private static void SameExtension(string directory, List<(string Path, long? Size, StoredFile? Listed)> files)
    {
        string? first = null;
        foreach (var (path, _, _) in files)
        {
            string extension = Extension(path);
            if (first is null) first = extension;
            else if (extension != first)
                throw new InvalidOperationException($"The directory '{directory}' holds files of different extensions ('{first}', '{extension}' in '{path}'): "
                    + $"give a glob that says which to read (such as '{directory.TrimEnd('/')}/**/*{first}').");
        }
    }

    // A file's extension, a compression's suffix (.gz, .zst) passed over.
    private static string Extension(string path)
    {
        string extension = Path.GetExtension(path);
        return extension is ".gz" or ".zst" ? Path.GetExtension(path[..^extension.Length]) : extension;
    }

    private sealed class ByPath : IComparer<(string Path, long? Size, StoredFile? Listed)>
    {
        public static readonly ByPath Instance = new();

        public int Compare((string Path, long? Size, StoredFile? Listed) x, (string Path, long? Size, StoredFile? Listed) y) => string.CompareOrdinal(x.Path, y.Path);
    }

    /// <summary>A store's failure (a network's, a disk's) with the file it is about.</summary>
    public static IOException InFile(string path, IOException e) => new($"{path}: {e.Message}", e);

    /// <summary>Whether a store's failure does not name the file yet (a missing file's does).</summary>
    public static bool Unnamed(IOException e, string path) => e is not FileNotFoundException && !e.Message.StartsWith(path + ": ", StringComparison.Ordinal);
}
