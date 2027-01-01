using System.Diagnostics.CodeAnalysis;
using Apache.Arrow;
using Kaminari.Sazanami.Data.Generated;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Excel;
using Kaminari.Seseragi.Files.Excel.Reading;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Files.Parquet;

namespace Kaminari.Inazuma.Files;

/// <summary>
/// Files at a path, a directory or a glob as a table of the members of a row type (<see cref="MemberColumns"/>): opened here, so that a
/// path without files and a member without a column are told before a query is made. The list of files is that of this moment.
/// </summary>
internal static class FileTables
{
    public static async ValueTask<IBatchSource> ParquetAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, ParquetDatasetOptions? options, bool async, CancellationToken cancellationToken)
    {
        RowMember[] members = MemberColumns.Of<T>();
        options = (options ?? new()) with { MemberTypes = MemberColumns.Types(members), Given = [] };
        ParquetDataset dataset = async ? await ParquetDataset.OpenAsync(path, options, cancellationToken).ConfigureAwait(false) : ParquetDataset.Open(path, options);
        var (columns, retyped) = MemberColumns.Match(typeof(T), members, dataset.Schema, dataset.FileSchema, dataset.PartitionSchema, options, MemberColumns.FilesAt(path));
        return new ParquetBatchSource(NameOf(path), retyped is null ? dataset : dataset.Retyped(retyped), columns: columns);
    }

    public static async ValueTask<IBatchSource> IpcAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, IpcDatasetOptions? options, bool async, CancellationToken cancellationToken)
    {
        RowMember[] members = MemberColumns.Of<T>();
        options = (options ?? new()) with { MemberTypes = MemberColumns.Types(members), Given = [] };
        IpcDataset dataset = async ? await IpcDataset.OpenAsync(path, options, cancellationToken).ConfigureAwait(false) : IpcDataset.Open(path, options);
        var (columns, retyped) = MemberColumns.Match(typeof(T), members, dataset.Schema, dataset.FileSchema, dataset.PartitionSchema, options, MemberColumns.FilesAt(path));
        return ReaderBatchSource.Of(NameOf(path), retyped is null ? dataset : dataset.Retyped(retyped), columns);
    }

    public static async ValueTask<IBatchSource> OrcAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, OrcDatasetOptions? options, bool async, CancellationToken cancellationToken)
    {
        RowMember[] members = MemberColumns.Of<T>();
        options = (options ?? new()) with { MemberTypes = MemberColumns.Types(members), Given = [] };
        OrcDataset dataset = async ? await OrcDataset.OpenAsync(path, options, cancellationToken).ConfigureAwait(false) : OrcDataset.Open(path, options);
        var (columns, retyped) = MemberColumns.Match(typeof(T), members, dataset.Schema, dataset.FileSchema, dataset.PartitionSchema, options, MemberColumns.FilesAt(path));
        return ReaderBatchSource.Of(NameOf(path), retyped is null ? dataset : dataset.Retyped(retyped), columns);
    }

    public static async ValueTask<IBatchSource> AvroAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, AvroDatasetOptions? options, bool async, CancellationToken cancellationToken)
    {
        RowMember[] members = MemberColumns.Of<T>();
        options = (options ?? new()) with { MemberTypes = MemberColumns.Types(members), Given = [] };
        AvroDataset dataset = async ? await AvroDataset.OpenAsync(path, options, cancellationToken).ConfigureAwait(false) : AvroDataset.Open(path, options);
        var (columns, retyped) = MemberColumns.Match(typeof(T), members, dataset.Schema, dataset.FileSchema, dataset.PartitionSchema, options, MemberColumns.FilesAt(path));
        return ReaderBatchSource.Of(NameOf(path), retyped is null ? dataset : dataset.Retyped(retyped), columns);
    }

    /// <summary>
    /// The files are opened for their columns' names; the values are read as the members' types, whatever they look like ("007" as the text it is for a text).
    /// </summary>
    public static async ValueTask<IBatchSource> CsvAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, CsvDatasetOptions? options, bool async, CancellationToken cancellationToken)
    {
        RowMember[] members = MemberColumns.Of<T>();
        Schema types = CsvRowSchema<T>.Read;
        options = (options ?? new()) with { MemberTypes = MemberColumns.Types(members), Given = [] };
        // (Columns no member reads may differ from file to file.)
        CsvDatasetOptions opened = options with { IgnoreExtraColumns = true, AllowMissingColumns = true };
        CsvDataset dataset = async ? await CsvDataset.OpenAsync(path, opened, cancellationToken).ConfigureAwait(false) : CsvDataset.Open(path, opened);
        string?[] found = MemberColumns.Find(typeof(T), members, dataset.Schema, MemberColumns.FilesAt(path));
        if (!options.AllowMissingColumns && members.Where((m, i) => found[i] is null && m.IsNeeded).Select(static m => m.Name).ToArray() is { Length: > 0 } lacking)
        {
            throw MemberColumns.Missing(typeof(T), lacking, dataset.Schema, MemberColumns.FilesAt(path), options.HasHeader
                ? $" ({nameof(CsvDatasetOptions)}.AllowMissingColumns reads a member without a column as nulls.)"
                : $" (The files are read as having no header: {nameof(CsvDatasetOptions)}.Schema names their columns.)");
        }
        // Without a header a given schema names the columns by their places: all of them stay.
        bool byPlace = !options.HasHeader && options.Schema is not null;
        var (columns, fields) = Typed(members, found, types);
        Schema read = byPlace
            ? new([.. dataset.FileSchema.FieldsList.Select(f => fields.FirstOrDefault(t => t.Name == f.Name) ?? f), .. fields.Where(t => dataset.FileSchema.GetFieldIndex(t.Name) < 0)], null)
            : new(fields, null);
        return ReaderBatchSource.Of(NameOf(path), dataset.Typed(read, options.AllowMissingColumns || options.SchemaMode == DatasetSchemaMode.UnionByName), columns);
    }

    /// <summary>
    /// The files are opened for their fields' names, but a record need not have every field, nor the first ones: a member none of them names is read as
    /// nulls, unless not one is named.
    /// </summary>
    public static async ValueTask<IBatchSource> JsonAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, JsonDatasetOptions? options, bool async, CancellationToken cancellationToken)
    {
        RowMember[] members = MemberColumns.Of<T>();
        Schema types = JsonRowSchema<T>.Read;
        options = (options ?? new()) with { MemberTypes = MemberColumns.Types(members), Given = [] };
        JsonDataset dataset = async ? await JsonDataset.OpenAsync(path, options, cancellationToken).ConfigureAwait(false) : JsonDataset.Open(path, options);
        // (Files without a record, as a query without rows is written, name no column at all: they have no rows.)
        bool empty = dataset.Schema.FieldsList.Count == 0;
        string?[] found = empty ? new string?[members.Length] : MemberColumns.Find(typeof(T), members, dataset.Schema, MemberColumns.FilesAt(path));
        if (!empty && found.All(static c => c is null)) throw MemberColumns.Missing(typeof(T), [.. members.Select(static m => m.Name)], dataset.Schema, MemberColumns.FilesAt(path));
        var (columns, fields) = Typed(members, found, types);
        return ReaderBatchSource.Of(NameOf(path), dataset.Typed(new Schema(fields, null)), columns);
    }

    /// <summary>
    /// The sheet is opened for its columns' names; the values are read as the members' types, whatever they look like, as those of CSV are.
    /// </summary>
    public static async ValueTask<IBatchSource> ExcelAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, ExcelReadOptions? options, bool async, CancellationToken cancellationToken)
    {
        RowMember[] members = MemberColumns.Of<T>();
        foreach (RowMember member in members)
        {
            if (CsvRowSchema.Refusal(typeof(T), member.Field, member.Node, "a cell of a sheet") is { } refusal) throw new NotSupportedException(refusal);
        }
        options ??= new();
        if (options.SchemaOverrides is not null)
            throw new ArgumentException($"The values are read as the types of {typeof(T).Name}'s members: declare those as needed, and leave out {nameof(ExcelReadOptions)}.{nameof(ExcelReadOptions.SchemaOverrides)}.", nameof(options));
        var (sheet, rows) = await SheetAsync(path, options, async, cancellationToken).ConfigureAwait(false);
        string source = $"sheet of '{path}'";
        string?[] found = MemberColumns.Find(typeof(T), members, sheet, source);
        if (members.Where((m, i) => found[i] is null && m.IsNeeded).Select(static m => m.Name).ToArray() is { Length: > 0 } lacking)
            throw MemberColumns.Missing(typeof(T), lacking, sheet, source, await HeaderAsync(path, options, async, cancellationToken).ConfigureAwait(false));
        List<TableColumn> columns = [];
        Dictionary<string, SheetMember> read = [];
        foreach (var (member, column) in members.Zip(found))
        {
            if (column is null) continue;
            columns.Add(new(member.Name, column));
            read.Add(column, SheetMember.Of(member.Field.DataType, member.Node.IsGuid, member.Node.EnumType));
        }
        Schema typed = new([.. sheet.FieldsList.Select(f => read.TryGetValue(f.Name, out SheetMember member) ? new Field(f.Name, member.Type, true) : f)], null);
        return new ExcelBatchSource(NameOf(path), path, options with { Members = read }, typed, columns, rows);
    }

    // The same files as a table of all their columns, as they are.

    public static async ValueTask<IBatchSource> ExcelAsync(string path, ExcelReadOptions? options, bool async, CancellationToken cancellationToken)
    {
        options ??= new();
        var (sheet, rows) = await SheetAsync(path, options, async, cancellationToken).ConfigureAwait(false);
        return new ExcelBatchSource(NameOf(path), path, options, sheet, columns: null, rows);
    }

    public static async ValueTask<IBatchSource> ParquetAsync(FilePaths paths, ParquetDatasetOptions? options, bool async, CancellationToken cancellationToken)
    {
        options = (options ?? new()) with { Given = [] };
        ParquetDataset dataset = async ? await ParquetDataset.OpenAsync(paths.All, options, cancellationToken).ConfigureAwait(false) : ParquetDataset.Open(paths.All, options);
        return new ParquetBatchSource(NameOf(paths.All[0]), dataset);
    }

    public static async ValueTask<IBatchSource> CsvAsync(FilePaths paths, CsvDatasetOptions? options, bool async, CancellationToken cancellationToken)
    {
        options = (options ?? new()) with { Given = [] };
        CsvDataset dataset = async ? await CsvDataset.OpenAsync(paths.All, options, cancellationToken).ConfigureAwait(false) : CsvDataset.Open(paths.All, options);
        return ReaderBatchSource.Of(NameOf(paths.All[0]), dataset);
    }

    public static async ValueTask<IBatchSource> JsonAsync(FilePaths paths, JsonDatasetOptions? options, bool async, CancellationToken cancellationToken)
    {
        options = (options ?? new()) with { Given = [] };
        JsonDataset dataset = async ? await JsonDataset.OpenAsync(paths.All, options, cancellationToken).ConfigureAwait(false) : JsonDataset.Open(paths.All, options);
        return ReaderBatchSource.Of(NameOf(paths.All[0]), dataset);
    }

    public static async ValueTask<IBatchSource> IpcAsync(FilePaths paths, IpcDatasetOptions? options, bool async, CancellationToken cancellationToken)
    {
        options = (options ?? new()) with { Given = [] };
        IpcDataset dataset = async ? await IpcDataset.OpenAsync(paths.All, options, cancellationToken).ConfigureAwait(false) : IpcDataset.Open(paths.All, options);
        return ReaderBatchSource.Of(NameOf(paths.All[0]), dataset);
    }

    public static async ValueTask<IBatchSource> OrcAsync(FilePaths paths, OrcDatasetOptions? options, bool async, CancellationToken cancellationToken)
    {
        options = (options ?? new()) with { Given = [] };
        OrcDataset dataset = async ? await OrcDataset.OpenAsync(paths.All, options, cancellationToken).ConfigureAwait(false) : OrcDataset.Open(paths.All, options);
        return ReaderBatchSource.Of(NameOf(paths.All[0]), dataset);
    }

    public static async ValueTask<IBatchSource> AvroAsync(FilePaths paths, AvroDatasetOptions? options, bool async, CancellationToken cancellationToken)
    {
        options = (options ?? new()) with { Given = [] };
        AvroDataset dataset = async ? await AvroDataset.OpenAsync(paths.All, options, cancellationToken).ConfigureAwait(false) : AvroDataset.Open(paths.All, options);
        return ReaderBatchSource.Of(NameOf(paths.All[0]), dataset);
    }

    // The members' columns, and those in the types text is read in for them, also of a member without one, which reads nulls, unless rows are made without it.
    private static (TableColumn[] Columns, Field[] Fields) Typed(RowMember[] members, string?[] found, Schema types)
    {
        List<TableColumn> columns = [];
        List<Field> fields = [];
        for (int i = 0; i < members.Length; i++)
        {
            if (found[i] is null && !members[i].IsNeeded) continue;
            string column = found[i] ?? members[i].Written;
            Field type = types.FieldsList[i];
            columns.Add(new(members[i].Name, column));
            fields.Add(new(column, type.DataType, true, type.Metadata));
        }
        return ([.. columns], [.. fields]);
    }

    // Where the names looked at come from, and what else has some: above a table there is often a title, which is then taken for the header.
    private static async ValueTask<string> HeaderAsync(string path, ExcelReadOptions options, bool async, CancellationToken cancellationToken)
    {
        if (options.TableName is not null) return "";
        if (!options.HasHeader) return " (The sheet is read as having no header.)";
        using ExcelWorkbook workbook = async ? await ExcelWorkbook.OpenAsync(path, cancellationToken).ConfigureAwait(false) : ExcelWorkbook.Open(path);
        string[] tables = [.. workbook.Tables.Select(static t => t.Name)];
        return $" (The header is the first row with a value: {nameof(ExcelReadOptions)}.{nameof(ExcelReadOptions.SkipRows)} passes over a title above it." + (tables.Length == 0 ? ")" : $" A table of the workbook is read by its name, {nameof(ExcelReadOptions.TableName)}: it has {string.Join(", ", tables)}.)");
    }

    // The columns of a workbook's sheet, and about how many rows it has.
    private static async ValueTask<(Schema Columns, long? Rows)> SheetAsync(string path, ExcelReadOptions options, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(path);
        if (path.Contains("://", StringComparison.Ordinal))
            throw new ArgumentException($"A workbook is read from a file of this machine, not from '{path}': copy it here first.", nameof(path));
        if (!File.Exists(path) && (Directory.Exists(path) ? "a directory" : path.AsSpan().ContainsAny("*?[") ? "a pattern" : null) is { } several)
            throw new ArgumentException($"'{path}' is {several}, and a query reads one workbook: name its file. Queries over several go together with Concat, or UNION ALL in SQL.", nameof(path));
        using ExcelReader reader = async ? await ExcelReader.OpenAsync(path, options, cancellationToken).ConfigureAwait(false) : ExcelReader.Open(path, options);
        return (reader.Schema, reader.EstimatedRows);
    }

    /// <summary>The name of the table of the files at a path: the file's, or the directory's.</summary>
    private static string NameOf(string path) => Path.GetFileNameWithoutExtension(path.TrimEnd('/', '\\')) is { Length: > 0 } name ? name : path;
}

/// <summary>The paths of the files of one table: files, directories and globs, read in this order.</summary>
internal readonly record struct FilePaths(string[] All)
{
    public static implicit operator FilePaths(string path) => new([path ?? throw new ArgumentNullException(nameof(path))]);
}
