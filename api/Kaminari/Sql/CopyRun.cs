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
    private readonly Dictionary<string, SqlOptionText> _given = [];
    private readonly FileFormat _format;
    private readonly DatasetWriteOptions? _dataset;

    public CopyRun(SqlCopyStatement statement)
    {
        _statement = statement;
        if (statement.Path.Length == 0) throw statement.Error(statement.PathSpan, "The path is empty", null!);
        if (statement.Path.Contains("://", StringComparison.Ordinal))
            throw statement.Error(statement.PathSpan, "COPY writes to paths of this machine", "Files are written to a store by a query's own method: catalog.Query(sql).WriteParquetDataset(path, dataset: new() { Store = store }).");
        foreach (SqlOptionText option in statement.Options)
        {
            // Other names of the same.
            string name = option.Name switch { "DELIM" or "SEP" => "DELIMITER", "NULL" => "NULLSTR", var given => given };
            if (!_given.TryAdd(name, option)) throw option.Wrong("is given twice");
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
        PlannedRows rows = await new Query(_statement.Rows).PlannedAsync(async, cancellationToken).ConfigureAwait(false);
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
        if (_given.TryGetValue("FORMAT", out SqlOptionText? option))
        {
            return option.One().ToLowerInvariant() switch
            {
                "parquet" => "parquet",
                "csv" => "csv",
                "json" or "ndjson" => "json",
                "arrow" or "ipc" or "feather" => "arrow",
                "avro" => "avro",
                "xlsx" or "excel" => "xlsx",
                var other => throw option.Wrong($"does not know '{other}'", "The formats are PARQUET, CSV, JSON, ARROW, AVRO and XLSX."),
            };
        }
        return SqlOptions.FormatOf(_statement.Path, out tabs) switch
        {
            "orc" => throw _statement.Error(_statement.PathSpan, "ORC files are read, not written", "The formats are PARQUET, CSV, JSON, ARROW, AVRO and XLSX."),
            "workbook" => throw _statement.Error(_statement.PathSpan, "Workbooks are written as .xlsx alone", "The formats are PARQUET, CSV, JSON, ARROW, AVRO and XLSX."),
            { } format => format,
            null => throw _statement.Error(_statement.PathSpan, "The path does not say the format of the files", "Name it: COPY ... TO 'path' (FORMAT parquet). The formats are PARQUET, CSV, JSON, ARROW, AVRO and XLSX."),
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
        if (_given.TryGetValue("ROW_GROUP_SIZE", out SqlOptionText? rows)) options = options with { RowGroupRows = rows.Whole(1, int.MaxValue) };
        return new(options);
    }

    private CsvFiles Csv(bool tabs)
    {
        Known("CSV", ["HEADER", "DELIMITER", "QUOTE", "NULLSTR", "DATEFORMAT", "TIMESTAMPFORMAT", "ENCODING", "COMPRESSION", "COMPRESSION_LEVEL"]);
        CsvWriteOptions options = new() { Compression = TextCodec() };
        if (tabs) options = options with { Separator = '\t' };
        if (_given.TryGetValue("HEADER", out SqlOptionText? header)) options = options with { IncludeHeader = header.Truth() };
        if (_given.TryGetValue("DELIMITER", out SqlOptionText? separator)) options = options with { Separator = separator.Character() };
        if (_given.TryGetValue("QUOTE", out SqlOptionText? quote)) options = options with { Quote = quote.Character() };
        if (_given.TryGetValue("NULLSTR", out SqlOptionText? none)) options = options with { NullValue = none.One() };
        if (_given.TryGetValue("DATEFORMAT", out SqlOptionText? date)) options = options with { DateFormat = date.One() };
        if (_given.TryGetValue("TIMESTAMPFORMAT", out SqlOptionText? time)) options = options with { DatetimeFormat = time.One() };
        if (_given.TryGetValue("ENCODING", out SqlOptionText? encoding)) options = options with { Encoding = encoding.Encoding() };
        return new(options);
    }

    private JsonFiles Json()
    {
        Known("JSON", ["ARRAY", "COMPRESSION", "COMPRESSION_LEVEL"]);
        return new(new() { Compression = TextCodec(), Format = _given.TryGetValue("ARRAY", out SqlOptionText? array) && array.Truth() ? JsonFormat.Document : JsonFormat.Lines });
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
        if (_given.TryGetValue("HEADER", out SqlOptionText? header)) options = options with { IncludeHeader = header.Truth() };
        if (_given.TryGetValue("SHEET", out SqlOptionText? sheet)) options = options with { SheetName = sheet.One() };
        return new(options);
    }

    // PARTITION_BY makes files under a directory; without it there is one file, which takes none of the options of a directory.
    private DatasetWriteOptions? Dataset(string format)
    {
        if (!_given.TryGetValue(Partitions, out SqlOptionText? by))
        {
            foreach (string name in (string[])[KeepsPartitions, Appends, Overwrites])
                if (_given.TryGetValue(name, out SqlOptionText? alone)) throw alone.Wrong("is of files under a directory", "Say what tells them apart: PARTITION_BY (year, month).");
            return null;
        }
        if (format == "xlsx") throw by.Wrong("is not for Excel: a workbook is one file");
        if (by.Values.Length == 0) throw by.Wrong("names no column", "PARTITION_BY (year, month)");
        bool appends = _given.TryGetValue(Appends, out SqlOptionText? append) && append.Truth(), overwrites = _given.TryGetValue(Overwrites, out SqlOptionText? overwrite) && overwrite.Truth();
        if (appends && overwrites) throw overwrite!.Wrong("does not go with APPEND", "APPEND keeps the files there, OVERWRITE deletes them all once the new ones are written.");
        string[] columns = [.. _statement.Rows.Schema.Fields.Select(static f => f.Name)];
        return new()
        {
            PartitionBy = [.. by.Values.Select(Column)],
            IncludePartitionColumns = _given.TryGetValue(KeepsPartitions, out SqlOptionText? keeps) ? keeps.Truth() : null,
            ExistingData = appends ? ExistingData.Append : overwrites ? ExistingData.ReplaceAll : ExistingData.Error,
        };

        // As a name of a query finds it: in any case and however its words are parted, one in double quotes as it is.
        string Column(SqlOptionValue written)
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
        if (_given.TryGetValue("COMPRESSION", out SqlOptionText? option))
        {
            codec = option.One().ToLowerInvariant() switch { "none" => "uncompressed", "lz4" when names.Contains("lz4_raw") => "lz4_raw", var name => name };
            if (codec != "uncompressed" && !names.Contains(codec)) throw option.Wrong($"does not know '{codec}' for this format", $"It takes {string.Join(", ", names)} and uncompressed.");
        }
        if (!_given.TryGetValue("COMPRESSION_LEVEL", out SqlOptionText? level)) return (codec, null);
        return codec switch
        {
            "zstd" => (codec, level.Whole(1, 22)),
            "gzip" or "deflate" => (codec, level.Whole(0, 9)),
            "brotli" => (codec, level.Whole(0, 11)),
            null => throw level.Wrong("needs the compression it is of", "COMPRESSION zstd, COMPRESSION_LEVEL 9"),
            _ => throw level.Wrong($"is not for {codec}, which has none"),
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
}
