using System.Globalization;
using Kaminari.Samidare;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Excel;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Parquet;

namespace Kaminari.Sql;

/// <summary>
/// A <c>COPY ... TO</c> ready to run: what its options say as the options of the format's writer. The names are DuckDB's; an option that is none of the
/// format's, given twice or given what it does not take fails with the place in the text.
/// </summary>
internal sealed class CopyRun
{
    private const string Partitions = "PARTITION_BY", KeepsPartitions = "WRITE_PARTITION_COLUMNS", Appends = "APPEND", Overwrites = "OVERWRITE";

    private static readonly string[] s_datasets = [Partitions, KeepsPartitions, Appends, Overwrites];

    private readonly SqlCopyStatement _statement;
    private readonly Dictionary<string, SqlCopyOptionText> _given = [];
    private readonly FileFormat _format;
    private readonly DatasetWriteOptions? _dataset;

    public CopyRun(SqlCopyStatement statement)
    {
        _statement = statement;
        if (statement.Path.Length == 0) throw statement.Error(statement.PathSpan, "The path is empty", null!);
        if (statement.Path.Contains("://", StringComparison.Ordinal))
            throw statement.Error(statement.PathSpan, "COPY writes to paths of this machine", "Files are written to a store by a query's own method: catalog.Query(sql).WriteParquetDataset(path, dataset: new() { Store = store }).");
        foreach (SqlCopyOptionText option in statement.Options)
        {
            // Other names of the same.
            string name = option.Name switch { "DELIM" or "SEP" => "DELIMITER", "NULL" => "NULLSTR", var given => given };
            if (!_given.TryAdd(name, option)) throw Wrong(option, "is given twice");
        }
        string format = Format(out bool tabs);
        _format = format switch
        {
            "parquet" => Parquet(),
            "csv" => Csv(tabs),
            "json" => Json(),
            "arrow" => Arrow(),
            "avro" => Avro(),
            _ => Excel(),
        };
        _dataset = Dataset(format);
    }

    /// <summary>Runs the query and writes its rows; gives how many.</summary>
    public async ValueTask<long> RunAsync(bool async, CancellationToken cancellationToken)
    {
        PlannedRows rows = new Query(_statement.Rows).Planned();
        return (_format, _dataset) switch
        {
            (FileFormat<ParquetWrittenFile> parquet, { } dataset) => (await FileWrites.ToDatasetAsync(rows, parquet, _statement.Path, dataset, async, cancellationToken).ConfigureAwait(false)).Files.Sum(static f => f.Rows),
            (FileFormat<DatasetWrittenFile> other, { } dataset) => (await FileWrites.ToDatasetAsync(rows, other, _statement.Path, dataset, async, cancellationToken).ConfigureAwait(false)).Files.Sum(static f => f.Rows),
            _ => await FileWrites.ToPathAsync(rows, _format, _statement.Path, async, cancellationToken).ConfigureAwait(false),
        };
    }

    // The format by its name, else by the path's extension (behind that of a compression).
    private string Format(out bool tabs)
    {
        tabs = false;
        if (_given.TryGetValue("FORMAT", out SqlCopyOptionText? option))
        {
            return Text(option).ToLowerInvariant() switch
            {
                "parquet" => "parquet",
                "csv" => "csv",
                "json" or "ndjson" => "json",
                "arrow" or "ipc" or "feather" => "arrow",
                "avro" => "avro",
                "xlsx" or "excel" => "xlsx",
                var other => throw Wrong(option, $"does not know '{other}'", "The formats are PARQUET, CSV, JSON, ARROW, AVRO and XLSX."),
            };
        }
        string path = _statement.Path.ToLowerInvariant(), extension = Path.GetExtension(path);
        if (extension is ".gz" or ".zst") extension = Path.GetExtension(Path.GetFileNameWithoutExtension(path));
        tabs = extension == ".tsv";
        return extension switch
        {
            ".parquet" => "parquet",
            ".csv" or ".tsv" => "csv",
            ".json" or ".ndjson" or ".jsonl" => "json",
            ".arrow" or ".ipc" or ".feather" => "arrow",
            ".avro" => "avro",
            ".xlsx" => "xlsx",
            _ => throw _statement.Error(_statement.PathSpan, "The path does not say the format of the files", "Name it: COPY ... TO 'path' (FORMAT parquet). The formats are PARQUET, CSV, JSON, ARROW, AVRO and XLSX."),
        };
    }

    // ---- the options of each format

    private ParquetFiles Parquet()
    {
        Known("Parquet", ["COMPRESSION", "COMPRESSION_LEVEL", "ROW_GROUP_SIZE"]);
        ParquetWriteOptions options = new();
        if (Codec("snappy", "zstd", "gzip", "brotli", "lz4_raw") is var (codec, level) && codec is not null)
        {
            options = options with
            {
                Compression = codec switch
                {
                    "uncompressed" => Compression.None,
                    "snappy" => Compression.Snappy,
                    "zstd" => level is { } l ? Compression.Zstd(l) : Compression.Zstd(),
                    "gzip" => level is { } l ? Compression.Gzip(l) : Compression.Gzip(),
                    "brotli" => level is { } l ? Compression.Brotli(l) : Compression.Brotli(),
                    _ => Compression.Lz4Raw,
                },
            };
        }
        if (_given.TryGetValue("ROW_GROUP_SIZE", out SqlCopyOptionText? rows)) options = options with { RowGroupRows = Whole(rows, 1, int.MaxValue) };
        return new(options);
    }

    private CsvFiles Csv(bool tabs)
    {
        Known("CSV", ["HEADER", "DELIMITER", "QUOTE", "NULLSTR", "DATEFORMAT", "TIMESTAMPFORMAT", "ENCODING", "COMPRESSION", "COMPRESSION_LEVEL"]);
        CsvWriteOptions options = new() { Compression = TextCodec() };
        if (tabs) options = options with { Separator = '\t' };
        if (_given.TryGetValue("HEADER", out SqlCopyOptionText? header)) options = options with { IncludeHeader = Truth(header) };
        if (_given.TryGetValue("DELIMITER", out SqlCopyOptionText? separator)) options = options with { Separator = Character(separator) };
        if (_given.TryGetValue("QUOTE", out SqlCopyOptionText? quote)) options = options with { Quote = Character(quote) };
        if (_given.TryGetValue("NULLSTR", out SqlCopyOptionText? none)) options = options with { NullValue = Text(none) };
        if (_given.TryGetValue("DATEFORMAT", out SqlCopyOptionText? date)) options = options with { DateFormat = Text(date) };
        if (_given.TryGetValue("TIMESTAMPFORMAT", out SqlCopyOptionText? time)) options = options with { DatetimeFormat = Text(time) };
        if (_given.TryGetValue("ENCODING", out SqlCopyOptionText? encoding))
        {
            string name = Text(encoding);
            try
            {
                options = options with { Encoding = int.TryParse(name, NumberStyles.None, CultureInfo.InvariantCulture, out int page) ? page : name };
            }
            catch (ArgumentException e)
            {
                throw Wrong(encoding, $"does not know '{name}'", e.Message);
            }
        }
        return new(options);
    }

    private JsonFiles Json()
    {
        Known("JSON", ["ARRAY", "COMPRESSION", "COMPRESSION_LEVEL"]);
        return new(new() { Compression = TextCodec(), Format = _given.TryGetValue("ARRAY", out SqlCopyOptionText? array) && Truth(array) ? JsonFormat.Document : JsonFormat.Lines });
    }

    private IpcFiles Arrow()
    {
        Known("Arrow", ["COMPRESSION", "COMPRESSION_LEVEL"]);
        return new(Codec("zstd", "lz4") switch
        {
            ("zstd", var level) => new() { Compression = level is { } l ? Compression.Zstd(l) : Compression.Zstd() },
            ("lz4", _) => new() { Compression = Compression.Lz4Frame },
            _ => null,
        });
    }

    private AvroFiles Avro()
    {
        Known("Avro", ["COMPRESSION", "COMPRESSION_LEVEL"]);
        return new(Codec("snappy", "zstd", "deflate") switch
        {
            ("snappy", _) => new() { Compression = Compression.Snappy },
            ("zstd", var level) => new() { Compression = level is { } l ? Compression.Zstd(l) : Compression.Zstd() },
            ("deflate", var level) => new() { Compression = level is { } l ? Compression.Deflate(l) : Compression.Deflate() },
            _ => null,
        });
    }

    private ExcelFiles Excel()
    {
        Known("Excel", ["HEADER", "SHEET"]);
        ExcelWriteOptions options = new();
        if (_given.TryGetValue("HEADER", out SqlCopyOptionText? header)) options = options with { IncludeHeader = Truth(header) };
        if (_given.TryGetValue("SHEET", out SqlCopyOptionText? sheet)) options = options with { SheetName = Text(sheet) };
        return new(options);
    }

    // PARTITION_BY makes files under a directory; without it there is one file, which takes none of the options of a directory.
    private DatasetWriteOptions? Dataset(string format)
    {
        if (!_given.TryGetValue(Partitions, out SqlCopyOptionText? by))
        {
            foreach (string name in (string[])[KeepsPartitions, Appends, Overwrites])
                if (_given.TryGetValue(name, out SqlCopyOptionText? alone)) throw Wrong(alone, "is of files under a directory", "Say what tells them apart: PARTITION_BY (year, month).");
            return null;
        }
        if (format == "xlsx") throw Wrong(by, "is not for Excel: a workbook is one file");
        if (by.Values.Length == 0) throw Wrong(by, "names no column", "PARTITION_BY (year, month)");
        bool appends = _given.TryGetValue(Appends, out SqlCopyOptionText? append) && Truth(append), overwrites = _given.TryGetValue(Overwrites, out SqlCopyOptionText? overwrite) && Truth(overwrite);
        if (appends && overwrites) throw Wrong(overwrite!, "does not go with APPEND", "APPEND keeps the files there, OVERWRITE deletes them all once the new ones are written.");
        string[] columns = [.. _statement.Rows.Schema.Fields.Select(static f => f.Name)];
        return new()
        {
            PartitionBy = [.. by.Values.Select(Column)],
            IncludePartitionColumns = _given.TryGetValue(KeepsPartitions, out SqlCopyOptionText? keeps) ? Truth(keeps) : null,
            ExistingData = appends ? ExistingData.Append : overwrites ? ExistingData.ReplaceAll : ExistingData.Error,
        };

        // As a name of a query finds it: in any case and however its words are parted, one in double quotes as it is.
        string Column(SqlCopyValue written)
        {
            foreach (Func<string, bool> matches in (Func<string, bool>[])[c => c == written.Text, c => string.Equals(c, written.Text, StringComparison.OrdinalIgnoreCase), c => ArrowNames.AreAlike(c, written.Text)])
            {
                string[] found = [.. columns.Where(matches)];
                if (found.Length == 1) return found[0];
                if (found.Length > 1) throw _statement.Error(written.Span, $"The column name {written.Text} is ambiguous", "Quote it to match one exactly.");
                if (written.IsQuotedName) break;
            }
            throw _statement.Error(written.Span, $"The rows copied have no column {written.Text}", $"They have {string.Join(", ", columns)}.");
        }
    }

    // ---- what an option is given

    private void Known(string format, string[] options)
    {
        foreach (var (name, option) in _given)
        {
            if (name == "FORMAT" || options.Contains(name) || s_datasets.Contains(name)) continue;
            throw _statement.Error(option.Span, $"{option.Name} is no option of COPY to {format}", $"Those are {string.Join(", ", ["FORMAT", .. options, .. format == "Excel" ? [] : s_datasets])}.");
        }
    }

    private (string? Codec, int? Level) Codec(params string[] names)
    {
        string? codec = null;
        if (_given.TryGetValue("COMPRESSION", out SqlCopyOptionText? option))
        {
            codec = Text(option).ToLowerInvariant() switch { "none" => "uncompressed", "lz4" when names.Contains("lz4_raw") => "lz4_raw", var name => name };
            if (codec != "uncompressed" && !names.Contains(codec)) throw Wrong(option, $"does not know '{codec}' for this format", $"It takes {string.Join(", ", names)} and uncompressed.");
        }
        if (!_given.TryGetValue("COMPRESSION_LEVEL", out SqlCopyOptionText? level)) return (codec, null);
        return codec switch
        {
            "zstd" => (codec, Whole(level, 1, 22)),
            "gzip" or "deflate" => (codec, Whole(level, 0, 9)),
            "brotli" => (codec, Whole(level, 0, 11)),
            null => throw Wrong(level, "needs the compression it is of", "COMPRESSION zstd, COMPRESSION_LEVEL 9"),
            _ => throw Wrong(level, $"is not for {codec}, which has none"),
        };
    }

    // (None said: by the file's name.)
    private ITextCompression? TextCodec() => Codec("gzip", "zstd", "auto") switch
    {
        ("uncompressed", _) => Compression.None,
        ("gzip", var level) => level is { } l ? Compression.Gzip(l) : Compression.Gzip(),
        ("zstd", var level) => level is { } l ? Compression.Zstd(l) : Compression.Zstd(),
        _ => null,
    };

    private string Text(SqlCopyOptionText option) => option.Values is [var only] ? only.Text : throw Wrong(option, "takes one value");

    // (An option without a value is true.)
    private bool Truth(SqlCopyOptionText option) => option.Values.Length == 0 || Text(option).ToLowerInvariant() switch
    {
        "true" or "1" or "on" => true,
        "false" or "0" or "off" => false,
        var other => throw Wrong(option, $"is true or false, not '{other}'"),
    };

    private int Whole(SqlCopyOptionText option, int least, int most) =>
        int.TryParse(Text(option), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out int number) && number >= least && number <= most
            ? number
            : throw Wrong(option, $"is a whole number from {least} to {most}, not '{Text(option)}'");

    private char Character(SqlCopyOptionText option) => Text(option) switch
    {
        [var one and not ('\r' or '\n')] when char.IsAscii(one) => one,
        "\\t" => '\t',
        var other => throw Wrong(option, $"is one ASCII character, not '{other}'"),
    };

    private SqlException Wrong(SqlCopyOptionText option, string what, string? hint = null) => _statement.Error(option.Span, $"{option.Name} {what}", hint!);
}
