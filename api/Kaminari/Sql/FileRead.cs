using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Files;
using Kaminari.Inazuma.Lakehouse;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Text;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Excel;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Files.Parquet;

namespace Kaminari.Sql;

/// <summary>
/// Files a query's text names as a table (<c>'sales/*.parquet'</c>, <c>read_csv('sales.csv', delim := ';')</c>), ready to be opened: what the options say as those of the
/// format's reader. The names are DuckDB's; one the format does not have, given twice or given what it does not take fails with its place in the text.
/// </summary>
internal sealed class FileRead
{
    private static readonly string[] s_common = ["filename", "file_row_number", "hive_partitioning", "union_by_name"];

    private readonly SqlFilesText _files;
    private readonly FilePaths _paths;
    private readonly Dictionary<string, SqlOptionText> _given = [];
    private readonly object _options; // those of the format's dataset, of a workbook's reader, or of a Delta table

    public FileRead(SqlFilesText files)
    {
        _files = files;
        if (files.Paths.Length == 0) throw files.Error(files.Span, $"{files.Function} names no file", null!);
        foreach (SqlOptionValue path in files.Paths)
        {
            if (path.Text.Length == 0) throw files.Error(path.Span, "The path is empty", null!);
            if (path.Text.Contains("://", StringComparison.Ordinal))
                throw files.Error(path.Span, "A query's text reads files of this machine", IsContent(files.Function) || files.Function == "delta_scan" ? null! : "Those of a store are added with it: catalog.Add(\"sales\", Query.ScanParquet(path, new() { Store = store })).");
        }
        _paths = new([.. files.Paths.Select(static p => p.Text)]);
        foreach (SqlOptionText option in files.Options)
        {
            // Other names of the same.
            string name = option.Name switch { "sep" or "delimiter" => "delim", "null" or "nulls" => "nullstr", "dtypes" or "column_types" => "types", var given => given };
            if (!_given.TryAdd(name, option)) throw option.Wrong("is given twice");
        }
        bool tabs = false;
        string format = files.Function switch
        {
            null => SqlOptions.FormatOf(files.Paths[0].Text, out tabs)
                ?? throw files.Error(files.Span, "The path does not say the format of the files", "Name it: read_parquet('path'), read_csv, read_json, read_arrow, read_avro, read_orc, read_xlsx. (A table's name stands without quotes, or in double ones.)"),
            "read_parquet" or "parquet_scan" => "parquet",
            "read_csv" or "read_csv_auto" => "csv",
            "read_avro" => "avro",
            "read_orc" => "orc",
            "read_xlsx" or "read_excel" => "xlsx",
            "read_arrow" or "read_ipc" or "read_feather" => "arrow",
            "delta_scan" => "delta",
            var function when IsContent(function) => "content",
            _ => "json",
        };
        if (format == "csv") SqlOptions.FormatOf(files.Paths[0].Text, out tabs);
        _options = format switch
        {
            "parquet" => Common(new ParquetDatasetOptions(), "Parquet"),
            "csv" => Csv(tabs),
            "json" => Json(),
            "arrow" => Common(new IpcDatasetOptions(), "Arrow"),
            "avro" => Common(new AvroDatasetOptions(), "Avro"),
            "orc" => Common(new OrcDatasetOptions(), "ORC"),
            "content" => Content(files.Function!),
            "delta" => Delta(),
            _ => Excel(),
        };
    }

    /// <summary>Finds the files and reads what tells their columns, now and again each time the table is looked up.</summary>
    public async ValueTask<OutsideTable> OpenAsync(bool async, CancellationToken cancellationToken) => _options switch
    {
        DeltaOptions delta => await DeltaTable.OpenAsync(_paths.All[0], delta.Version, delta.AsOf, async, cancellationToken).ConfigureAwait(false),
        DatasetOptions dataset => await FileTable.OpenAsync(_paths, dataset, OpenAsync, async, cancellationToken).ConfigureAwait(false),
        FileContentOptions content => await FileTable.OpenAsync(_paths, content, async, cancellationToken).ConfigureAwait(false),
        _ => await FileTable.OpenAsync(_paths.All[0], (async, ct) => OpenAsync(_options, async, ct), async, cancellationToken).ConfigureAwait(false),
    };

    private async ValueTask<ILogicalTableSource> OpenAsync(object options, bool async, CancellationToken cancellationToken)
    {
        IBatchSource source = await (options switch
        {
            ParquetDatasetOptions parquet => FileTables.ParquetAsync(_paths, parquet, async, cancellationToken),
            CsvDatasetOptions csv => FileTables.CsvAsync(_paths, csv, async, cancellationToken),
            JsonDatasetOptions json => JsonAsync(json, async, cancellationToken),
            IpcDatasetOptions arrow => FileTables.IpcAsync(_paths, arrow, async, cancellationToken),
            AvroDatasetOptions avro => FileTables.AvroAsync(_paths, avro, async, cancellationToken),
            ExcelReadOptions excel => ExcelAsync(excel, async, cancellationToken),
            var orc => FileTables.OrcAsync(_paths, (OrcDatasetOptions)orc, async, cancellationToken),
        }).ConfigureAwait(false);
        // (The reader passes over a type of a column there is not.)
        if (_given.TryGetValue("types", out SqlOptionText? types))
        {
            string[] columns = [.. source.Schema.Fields.Select(static f => f.Name)];
            foreach (var (name, _) in types.Fields)
            {
                if (!columns.Contains(name.Text)) throw _files.Error(name.Span, $"The files have no column {name.Text}", $"They have {string.Join(", ", columns)}.");
            }
        }
        return source;
    }

    // Files whose format is not said are of an object on each line, or, where the first of them are not, one document each.
    private async ValueTask<IBatchSource> JsonAsync(JsonDatasetOptions options, bool async, CancellationToken cancellationToken)
    {
        try
        {
            return await FileTables.JsonAsync(_paths, options, async, cancellationToken).ConfigureAwait(false);
        }
        catch (JsonFormatException) when (!_given.ContainsKey("format"))
        {
            try
            {
                return await FileTables.JsonAsync(_paths, options with { Format = JsonFormat.Document }, async, cancellationToken).ConfigureAwait(false);
            }
            catch (JsonFormatException)
            {
                // (Neither: what is wrong with the lines is told.)
            }
            throw;
        }
    }

    // (What the workbook does not have, a sheet, a table or a column given a type, is told by its reader.)
    private async ValueTask<IBatchSource> ExcelAsync(ExcelReadOptions options, bool async, CancellationToken cancellationToken)
    {
        try
        {
            return await FileTables.ExcelAsync(_paths.All[0], options, async, cancellationToken).ConfigureAwait(false);
        }
        catch (ArgumentException e)
        {
            string message = e.ParamName is null ? e.Message : e.Message.Replace($" (Parameter '{e.ParamName}')", "", StringComparison.Ordinal);
            throw _files.Error(_files.Span, message.TrimEnd('.'), null!);
        }
    }

    // ---- the options of each format

    private T Common<T>(T options, string format, params string[] own) where T : DatasetOptions
    {
        foreach (var (name, option) in _given)
        {
            if (!own.Contains(name) && !s_common.Contains(name)) throw _files.Error(option.Span, $"{option.Name} is no option of reading {format}", $"Those are {string.Join(", ", [.. own, .. s_common])}.");
        }
        return options with
        {
            FilePathColumn = ColumnNamed("filename"),
            FileRowIndexColumn = ColumnNamed("file_row_number"),
            Partitioning = _given.TryGetValue("hive_partitioning", out SqlOptionText? hive) ? hive.Truth() ? HivePartitioning.On : HivePartitioning.Off : HivePartitioning.Auto,
            SchemaMode = _given.TryGetValue("union_by_name", out SqlOptionText? union) && union.Truth() ? DatasetSchemaMode.UnionByName : DatasetSchemaMode.FirstFile,
        };
    }

    // True: a column of the option's name; a text: one of that name.
    private string? ColumnNamed(string name) => !_given.TryGetValue(name, out SqlOptionText? option) ? null : option.One().ToLowerInvariant() switch
    {
        "true" => name,
        "false" => null,
        "" => throw option.Wrong("is true, or the name of a column"),
        _ => option.One(),
    };

    private static bool IsContent(string? function) => function is "glob" or "read_text" or "read_blob" or "read_json_objects" or "read_json_objects_auto" or "read_ndjson_objects";

    // Files that are read as they are: their paths, their contents, the JSON values in them.
    private FileContentOptions Content(string function)
    {
        bool isJson = function.Contains("json", StringComparison.Ordinal);
        foreach (var (name, option) in _given)
        {
            if (!isJson) throw _files.Error(option.Span, $"{function} has no options", null!);
            if (name is not ("format" or "ignore_errors" or "filename")) throw _files.Error(option.Span, $"{option.Name} is no option of {function}", "Those are format, ignore_errors, filename.");
        }
        if (!isJson) return new(function switch { "glob" => FileContent.Path, "read_text" => FileContent.Text, _ => FileContent.Bytes });
        JsonLayout layout = !_given.TryGetValue("format", out SqlOptionText? format) ? function == "read_ndjson_objects" ? JsonLayout.Lines : JsonLayout.Auto : format.One().ToLowerInvariant() switch
        {
            "auto" => JsonLayout.Auto,
            "newline_delimited" or "nd" or "lines" => JsonLayout.Lines,
            "array" or "document" => JsonLayout.Array,
            "unstructured" => JsonLayout.Values,
            var other => throw format.Wrong($"does not know '{other}'", "It is auto, newline_delimited (a value on each line), array (the items of one array) or unstructured (one value behind another)."),
        };
        bool ignores = _given.TryGetValue("ignore_errors", out SqlOptionText? errors) && errors.Truth();
        if (ignores && layout != JsonLayout.Lines) throw errors!.Wrong("is for format := 'newline_delimited' alone", "Only a line's end tells where the next value begins behind one that is wrong.");
        return new(FileContent.Json, layout, ignores, ColumnNamed("filename"), _files.TypeOf(new("JSON", false, _files.Span)));
    }

    private CsvDatasetOptions Csv(bool tabs)
    {
        CsvDatasetOptions options = Common(new CsvDatasetOptions(), "CSV", "header", "delim", "quote", "nullstr", "comment", "skip", "types", "all_varchar", "sample_size", "decimal_separator", "thousands", "encoding", "ignore_errors", "null_padding");
        if (tabs) options = options with { Separator = '\t' };
        if (_given.TryGetValue("header", out SqlOptionText? header)) options = options with { HasHeader = header.Truth() };
        if (_given.TryGetValue("delim", out SqlOptionText? separator)) options = options with { Separator = separator.Character() };
        if (_given.TryGetValue("quote", out SqlOptionText? quote)) options = options with { Quote = quote.One().Length == 0 ? null : quote.Character() };
        if (_given.TryGetValue("nullstr", out SqlOptionText? nulls)) options = options with { NullValues = [.. nulls.Values.Select(static v => v.Text)] };
        if (_given.TryGetValue("comment", out SqlOptionText? comment)) options = options with { CommentPrefix = comment.One() is { Length: > 0 } prefix ? prefix : null };
        if (_given.TryGetValue("skip", out SqlOptionText? skip)) options = options with { SkipLines = skip.Whole(0, int.MaxValue) };
        if (Types() is { } types) options = options with { SchemaOverrides = types };
        if (Sample() is var (rows, isGiven) && isGiven) options = options with { InferSchemaLength = rows };
        if (_given.TryGetValue("all_varchar", out SqlOptionText? texts) && texts.Truth()) options = options with { InferSchemaLength = 0 };
        if (_given.TryGetValue("decimal_separator", out SqlOptionText? point))
            options = options with { DecimalComma = point.One() switch { "," => true, "." => false, var other => throw point.Wrong($"is '.' or ',', not '{other}'") } };
        if (_given.TryGetValue("thousands", out SqlOptionText? thousands)) options = options with { ThousandsSeparator = thousands.One() };
        if (_given.TryGetValue("encoding", out SqlOptionText? encoding)) options = options with { Encoding = encoding.Encoding() };
        if (_given.TryGetValue("ignore_errors", out SqlOptionText? errors)) options = options with { IgnoreErrors = errors.Truth() };
        // (Records with fewer fields are read so in any case.)
        if (_given.TryGetValue("null_padding", out SqlOptionText? padding) && !padding.Truth()) throw padding.Wrong("is always true", "A record with fewer fields than there are columns has nulls in the others.");
        return options;
    }

    private JsonDatasetOptions Json()
    {
        JsonDatasetOptions options = Common(new JsonDatasetOptions(), "JSON", "format", "types", "sample_size", "ignore_errors");
        if (_given.TryGetValue("format", out SqlOptionText? format))
        {
            options = options with
            {
                Format = format.One().ToLowerInvariant() switch
                {
                    "newline_delimited" or "nd" or "lines" => JsonFormat.Lines,
                    "array" or "document" => JsonFormat.Document,
                    var other => throw format.Wrong($"does not know '{other}'", "It is newline_delimited, an object on each line, or array, one list of objects."),
                },
            };
        }
        if (Types() is { } types) options = options with { SchemaOverrides = types };
        if (Sample() is var (rows, isGiven) && isGiven) options = options with { InferSchemaLength = rows };
        if (_given.TryGetValue("ignore_errors", out SqlOptionText? errors)) options = options with { IgnoreErrors = errors.Truth() };
        return options;
    }

    private DeltaOptions Delta()
    {
        if (_files.Paths.Length > 1) throw _files.Error(_files.Paths[1].Span, "Delta tables are read one at a time", "SELECT * FROM delta_scan('a') UNION ALL BY NAME SELECT * FROM delta_scan('b')");
        foreach (var (name, option) in _given)
        {
            if (name is not ("version" or "as_of")) throw _files.Error(option.Span, $"{option.Name} is no option of reading a Delta table", "Those are version, as_of.");
        }
        DeltaOptions options = new();
        if (_given.TryGetValue("version", out SqlOptionText? version)) options = options with { Version = version.Whole(0, int.MaxValue) };
        if (!_given.TryGetValue("as_of", out SqlOptionText? time)) return options;
        if (version is not null) throw time.Wrong("does not go with version", "A version is named by its number or by a time.");
        return SparkDates.TryParseTimestamp(time.One(), out long micros)
            ? options with { AsOf = DateTimeOffset.UnixEpoch.AddTicks(micros * TimeSpan.TicksPerMicrosecond) }
            : throw time.Wrong("is a time", "as_of := '2026-12-31 18:00:00+09:00'. Without an offset it is one in UTC.");
    }

    private ExcelReadOptions Excel()
    {
        if (_files.Paths.Length > 1) throw _files.Error(_files.Paths[1].Span, "Excel is read one workbook at a time", "SELECT * FROM 'a.xlsx' UNION ALL BY NAME SELECT * FROM 'b.xlsx'");
        string[] own = ["sheet", "table", "header", "skip", "all_varchar", "types", "sample_size", "ignore_errors"];
        foreach (var (name, option) in _given)
        {
            if (!own.Contains(name)) throw _files.Error(option.Span, $"{option.Name} is no option of reading Excel", $"Those are {string.Join(", ", own)}.");
        }
        ExcelReadOptions options = new();
        if (_given.TryGetValue("sheet", out SqlOptionText? sheet)) options = options with { SheetName = sheet.One() };
        if (_given.TryGetValue("header", out SqlOptionText? header)) options = options with { HasHeader = header.Truth() };
        if (_given.TryGetValue("skip", out SqlOptionText? skip)) options = options with { SkipRows = skip.Whole(0, int.MaxValue) };
        if (_given.TryGetValue("ignore_errors", out SqlOptionText? errors)) options = options with { IgnoreErrors = errors.Truth() };
        if (_given.TryGetValue("table", out SqlOptionText? table))
        {
            // (The workbook says where a table is and whether it has a header.)
            if ((sheet ?? header ?? skip) is { } beside) throw beside.Wrong("does not go with table", "A table of the workbook is found by its name alone, and says itself where it is and whether it has a header.");
            options = options with { TableName = table.One() };
        }
        if (Types() is { } types) options = options with { SchemaOverrides = types };
        if (Sample() is var (rows, isGiven) && isGiven) options = options with { InferSchemaLength = rows };
        if (_given.TryGetValue("all_varchar", out SqlOptionText? texts) && texts.Truth()) options = options with { InferSchemaLength = 0 };
        return options;
    }

    private Dictionary<string, IArrowType>? Types()
    {
        if (!_given.TryGetValue("types", out SqlOptionText? option)) return null;
        if (option.Fields.Length == 0) throw option.Wrong("gives columns their types by name", "types := {'id': 'VARCHAR', 'price': 'DECIMAL(10, 2)'}");
        Dictionary<string, IArrowType> types = [];
        foreach (var (name, type) in option.Fields)
        {
            if (!types.TryAdd(name.Text, _files.TypeOf(type))) throw _files.Error(name.Span, $"The column {name.Text} is given two types", null!);
        }
        return types;
    }

    // (-1: every record.)
    private (int? Rows, bool IsGiven) Sample() => _given.TryGetValue("sample_size", out SqlOptionText? option)
        ? option.One() == "-1" ? (null, true) : (option.Whole(1, int.MaxValue), true)
        : (null, false);
}
