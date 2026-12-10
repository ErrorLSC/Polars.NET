using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Files;
using Apache.Arrow;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Helpers;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// The settings Iceberg tables write their files with, from their properties: the data and delete files' format
/// (Parquet, Avro or ORC), compression codec and level, row group, stripe and target file sizes, as Iceberg's Java
/// library reads them.
/// </summary>
internal static class IcebergWriteSettings
{
    /// <summary>The table's data file format, <c>write.format.default</c>: Parquet (the default), Avro or ORC.</summary>
    /// <exception cref="IcebergException">Another format.</exception>
    /// <param name="p">The table's properties.</param>
    /// <param name="table">The table, as the message names it ("The table at …", "A new table").</param>
    internal static TableFileFormat DataFormat(IReadOnlyDictionary<string, string> p, string table) =>
        Format(p.TryGetValue("write.format.default", out string? f) ? f : null, "write.format.default", table, "data")
        ?? TableFileFormat.Parquet;

    // A format property's value (null: not set): parquet, avro or orc, any case.
    private static TableFileFormat? Format(string? value, string property, string table, string files) => value?.Trim().ToLowerInvariant() switch
    {
        null => null,
        "parquet" => TableFileFormat.Parquet,
        "avro" => TableFileFormat.Avro,
        "orc" => TableFileFormat.Orc,
        _ => throw new IcebergException($"{table} writes its {files} files as {value} ({property}): this writer writes Parquet, Avro and ORC {files} "
                                        + $"files; set {property} to parquet, avro or orc."),
    };

    /// <summary>
    /// ORC data files as Iceberg's Java library writes them: the table's columns with their Iceberg attributes
    /// (<see cref="IcebergOrcSchema"/>, added to the columns written), in stripes and compressed as
    /// <see cref="OrcOptions"/> says.
    /// </summary>
    /// <exception cref="IcebergException">A column Iceberg does not write to ORC (variant, geometry, geography), or a setting this writer does not write.</exception>
    internal static OrcFileFormat OrcFormat(IcebergSchema schema, IReadOnlyDictionary<string, string> p)
    {
        IcebergOrcSchema.Check(schema);
        return new OrcFileFormat(OrcOptions(p), exported => IcebergOrcSchema.Annotate(IcebergWriteColumns.WriterSchema(exported, schema).Schema, schema));
    }

    private const long MaxStripeBytes = 1L << 30;

    /// <summary>
    /// The ORC files' settings: <c>write.orc.compression-codec</c> (zlib by default; snappy, zstd, lz4, none; LZO is
    /// refused: no compressor), <c>write.orc.compression-strategy</c> (speed by default: zlib at its fastest level;
    /// or compression: zlib's data streams at its default level) and <c>write.orc.stripe-size-bytes</c> (64 MiB; falling back to ORC's own
    /// <c>orc.stripe.size</c>); for delete files their
    /// <c>write.delete.orc.*</c> twins, each the data files' when not set. The block size (HDFS padding) and the batch
    /// size have no effect on the files. Bloom filters per row group for <c>write.orc.bloom.filter.columns</c> (ORC's
    /// column names: comma-separated, dotted paths into structs, <c>*</c> for all; names matching no column passed
    /// over) at <c>write.orc.bloom.filter.fpp</c> (0.05), each falling back to ORC's own <c>orc.bloom.filter.columns</c>
    /// and <c>orc.bloom.filter.fpp</c>; delete files take the data files' (Iceberg has no delete twins of them).
    /// </summary>
    /// <exception cref="IcebergException">A codec, strategy, stripe size (at most 1 GiB) or Bloom filter probability this writer does not write.</exception>
    internal static OrcWriteOptions OrcOptions(IReadOnlyDictionary<string, string> p, bool deletes = false)
    {
        string codecKey = Key("compression-codec"), strategyKey = Key("compression-strategy"), stripeKey = Key("stripe-size-bytes");
        string? c = p.GetValueOrDefault(codecKey);
        OrcCompression codec = c?.Trim().ToLowerInvariant() switch
        {
            null or "zlib" => OrcCompression.Zlib,
            "snappy" => OrcCompression.Snappy,
            "zstd" => OrcCompression.Zstd,
            "lz4" => OrcCompression.Lz4,
            "none" => OrcCompression.None,
            "lzo" => throw new IcebergException($"The table's {codecKey} is lzo, which this writer does not write (no LZO compressor is available): "
                                                + "use zlib, snappy, zstd, lz4 or none."),
            _ => throw new IcebergException($"The table's {codecKey} is '{c}', which is no ORC codec: use zlib, snappy, zstd, lz4 or none."),
        };
        string? st = p.GetValueOrDefault(strategyKey);
        bool compression = st?.Trim().ToLowerInvariant() switch
        {
            null or "speed" => false,
            "compression" => true,
            _ => throw new IcebergException($"The table's {strategyKey} is '{st}', which is no ORC compression strategy: use speed or compression."),
        };
        // As Iceberg: the stripe size falls back to ORC's own orc.stripe.size (the delete files' to the data files').
        if (!p.ContainsKey(stripeKey) && p.ContainsKey("orc.stripe.size")) stripeKey = "orc.stripe.size";
        long stripe = 64L << 20;
        if (p.TryGetValue(stripeKey, out string? s))
        {
            stripe = long.TryParse(s.Trim(), System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out long n) && n > 0
                ? n
                : throw new IcebergException($"The table's {stripeKey} is '{s}', which is not a positive number of bytes.");
            // A stream of a stripe is held in one buffer of at most 2 GiB, and a stripe passes its size by up to a segment
            // of rows before it is written out: 1 GiB leaves that room.
            if (stripe > MaxStripeBytes)
                throw new IcebergException($"The table's {stripeKey} is {stripe} bytes, more than this writer gathers in a stripe: give at most {MaxStripeBytes} (1 GiB; 64 MiB by default).");
        }
        string fppKey = p.ContainsKey("write.orc.bloom.filter.fpp") || !p.ContainsKey("orc.bloom.filter.fpp") ? "write.orc.bloom.filter.fpp" : "orc.bloom.filter.fpp";
        double fpp = 0.05;
        if (p.TryGetValue(fppKey, out string? f))
        {
            fpp = double.TryParse(f.Trim(), System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture, out double v) && v > 0 && v < 1
                ? v
                : throw new IcebergException($"The table's {fppKey} is '{f}', which is no Bloom filter false positive probability: give a number above 0 and below 1 (0.05 by default).");
        }
        return new OrcWriteOptions
        {
            Compression = codec,
            CompressionStrategy = compression ? OrcCompressionStrategy.Compression : OrcCompressionStrategy.Speed,
            StripeBytes = stripe,
            BloomFilterColumns = p.GetValueOrDefault("write.orc.bloom.filter.columns") ?? p.GetValueOrDefault("orc.bloom.filter.columns") ?? "",
            BloomFilterFpp = fpp,
        };

        string Key(string name) => deletes && p.ContainsKey($"write.delete.orc.{name}") ? $"write.delete.orc.{name}" : $"write.orc.{name}";
    }

    /// <summary>
    /// Avro data files as Iceberg's Java library writes them: its writer schema (<see cref="IcebergAvroSchema"/>), the
    /// table's schema in the header (<c>iceberg.schema</c>), compressed as <c>write.avro.compression-codec</c> says (gzip,
    /// that is deflate, by default; <c>-level</c>).
    /// </summary>
    internal static AvroFileFormat AvroFormat(IcebergSchema schema, IReadOnlyDictionary<string, string> p)
    {
        IAvroCompression compression = AvroCompression(p);
        using var json = new NativeBufferWriter(1024);
        using (var w = new System.Text.Json.Utf8JsonWriter(json)) MetadataJson.WriteSchema(w, schema);
        return new AvroFileFormat(new AvroWriteOptions
        {
            WriterSchema = IcebergAvroSchema.Of(schema),
            Compression = compression,
            Metadata = new Dictionary<string, byte[]>(StringComparer.Ordinal) { ["iceberg.schema"] = json.WrittenSpan.ToArray() },
        });
    }

    /// <summary>
    /// The Avro data files' compression: <c>write.avro.compression-codec</c> (gzip, that is deflate, by default) and
    /// <c>-level</c> (gzip 0–9, -1 its default; zstd 1–22, 0 its default; other codecs have none).
    /// </summary>
    /// <exception cref="IcebergException">A codec this writer does not write, or a level that is not one of the codec's.</exception>
    internal static IAvroCompression AvroCompression(IReadOnlyDictionary<string, string> p, bool deletes = false)
    {
        (string codecKey, string levelKey) = CodecKeys(p, "avro", deletes);
        string codec = p.TryGetValue(codecKey, out string? c) ? c.Trim().ToLowerInvariant() : "gzip";
        int? level = Level(p, levelKey, codec);
        return codec switch
        {
            "gzip" => level switch
            {
                null or -1 => new DeflateCompression(),
                >= 0 and <= 9 and int g => new DeflateCompression(g),
                _ => throw Refused("gzip", "0 to 9 (-1: the default)"),
            },
            "zstd" => level switch
            {
                null or 0 => new ZstandardCompression(),
                >= 1 and <= 22 and int z => new ZstandardCompression(z),
                _ => throw Refused("zstd", "1 to 22 (0: the default)"),
            },
            "snappy" => SnappyCompression.Instance,
            "uncompressed" or "none" => NoCompression.Instance,
            _ => throw new IcebergException($"The table's {codecKey} is '{c}', which this writer does not write: use gzip, zstd, snappy or uncompressed."),
        };

        IcebergException Refused(string name, string levels) => NotALevel(levelKey, level!.Value, name, levels);
    }

    /// <summary>
    /// The table's Parquet settings: its compression (<c>write.parquet.compression-codec</c>, <c>-level</c>: gzip 1–9,
    /// -1 its default; zstd 1–22, 0 its default; brotli 0–11; other codecs have none).
    /// </summary>
    /// <exception cref="IcebergException">A codec this writer does not write, or a level that is not one of the codec's.</exception>
    internal static KernelWriteOptions WriteOptions(IReadOnlyDictionary<string, string> p)
    {
        (PlParquetCompression compression, int level) = ParquetCodec(p, deletes: false);
        // Times of day in microseconds, Iceberg's unit (the engine's nanoseconds taken only when exact).
        return new KernelWriteOptions(Compression: compression, CompressionLevel: level, TimeOfDayUnit: Apache.Arrow.Types.TimeUnit.Microsecond);
    }

    /// <summary>
    /// A Parquet codec and level (-1: the codec's default) as the table's properties give them: the data files'
    /// (<c>write.parquet.compression-codec</c>, <c>-level</c>), or the delete files' (<c>write.delete.parquet.*</c>, each the
    /// data files' when not set; a level of the data files' is not taken for a codec of the delete files' own).
    /// </summary>
    /// <exception cref="IcebergException">A codec this writer does not write, or a level that is not one of the codec's.</exception>
    private static (PlParquetCompression Compression, int Level) ParquetCodec(IReadOnlyDictionary<string, string> p, bool deletes)
    {
        (string codecKey, string levelKey) = CodecKeys(p, "parquet", deletes);
        string codec = p.TryGetValue(codecKey, out string? c) ? c.Trim().ToLowerInvariant() : "gzip";
        PlParquetCompression compression = codec switch
        {
            "zstd" => PlParquetCompression.ZSTD,
            "gzip" => PlParquetCompression.Gzip,
            "snappy" => PlParquetCompression.Snappy,
            "lz4" => PlParquetCompression.Lz4Raw,
            "brotli" => PlParquetCompression.Brotli,
            "uncompressed" or "none" => PlParquetCompression.Uncompressed,
            _ => throw new IcebergException($"The table's {codecKey} is '{c}', which this writer does not write: use zstd, gzip, snappy, lz4, brotli or uncompressed."),
        };
        int? given = Level(p, levelKey, codec);
        // -1: the codec's default.
        int level = compression switch
        {
            PlParquetCompression.Gzip => given switch
            {
                null or -1 => -1,
                >= 1 and <= 9 and int g => g,
                _ => throw NotALevel(levelKey, given.Value, "gzip", "1 to 9 (-1: the default)"),
            },
            PlParquetCompression.ZSTD => given switch
            {
                null or 0 => -1,
                >= 1 and <= 22 and int z => z,
                _ => throw NotALevel(levelKey, given.Value, "zstd", "1 to 22 (0: the default)"),
            },
            PlParquetCompression.Brotli => given switch
            {
                null => -1,
                >= 0 and <= 11 and int b => b,
                _ => throw NotALevel(levelKey, given.Value, "brotli", "0 to 11"),
            },
            _ => -1,
        };
        return (compression, level);
    }

    /// <summary>
    /// The properties a format's codec and level are taken from: the data files' (<c>write.FORMAT.compression-*</c>);
    /// for delete files, <c>write.delete.FORMAT.compression-codec</c> when set (then its level too), else the data
    /// files' codec with <c>write.delete.FORMAT.compression-level</c> when set, else the data files' level.
    /// </summary>
    private static (string Codec, string Level) CodecKeys(IReadOnlyDictionary<string, string> p, string format, bool deletes)
    {
        string data = $"write.{format}.compression-", delete = $"write.delete.{format}.compression-";
        if (!deletes) return (data + "codec", data + "level");
        bool ownCodec = p.ContainsKey(delete + "codec");
        return (ownCodec ? delete + "codec" : data + "codec", ownCodec || p.ContainsKey(delete + "level") ? delete + "level" : data + "level");
    }

    /// <summary>
    /// The format of the table's position delete files: <c>write.delete.format.default</c>, else the data files'
    /// (<c>write.format.default</c>), compressed as <see cref="ParquetCodec"/>, <see cref="AvroCompression"/> and
    /// <see cref="OrcOptions"/> say for delete files, row groups of <c>write.delete.parquet.row-group-size-bytes</c>
    /// (else the data files', 128 MiB).
    /// </summary>
    /// <exception cref="IcebergException">A format or codec this writer does not write.</exception>
    internal static PositionDeleteFormat DeleteFormat(IReadOnlyDictionary<string, string> p, string table)
    {
        TableFileFormat format = Format(p.TryGetValue("write.delete.format.default", out string? f) ? f : null, "write.delete.format.default", table, "delete")
                                 ?? DataFormat(p, table);
        (PlParquetCompression codec, int level) = format == TableFileFormat.Parquet ? ParquetCodec(p, deletes: true) : (PlParquetCompression.Snappy, -1);
        long rowGroup = Bytes("write.delete.parquet.row-group-size-bytes") ?? Bytes("write.parquet.row-group-size-bytes") ?? 128L << 20;
        return new PositionDeleteFormat(format, ManagedSink.ParquetCompression(codec, level),
            format == TableFileFormat.Avro ? AvroCompression(p, deletes: true) : NoCompression.Instance, rowGroup,
            format == TableFileFormat.Orc ? OrcOptions(p, deletes: true) : null);

        long? Bytes(string key) =>
            p.TryGetValue(key, out string? v) && long.TryParse(v.Trim(), System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out long n) && n > 0
                ? n
                : null;
    }

    /// <summary>A compression level property: null when not set (or blank).</summary>
    /// <exception cref="IcebergException">The value is not a whole number.</exception>
    private static int? Level(IReadOnlyDictionary<string, string> p, string property, string codec)
    {
        if (!p.TryGetValue(property, out string? l) || string.IsNullOrWhiteSpace(l)) return null;
        return int.TryParse(l.Trim(), System.Globalization.NumberStyles.AllowLeadingSign, System.Globalization.CultureInfo.InvariantCulture, out int n)
            ? n
            : throw new IcebergException($"The table's {property} is '{l}', which is not a whole number: give the {codec} level as one.");
    }

    private static IcebergException NotALevel(string property, int level, string codec, string levels) =>
        new($"The table's {property} is {level}, which is not a {codec} level: this writer writes {codec} at levels {levels}.");

    /// <summary>The size a data file is cut at on disk: <c>write.target-file-size-bytes</c>, 512 MiB by default.</summary>
    internal static ulong TargetFileSize(IReadOnlyDictionary<string, string> p) =>
        p.TryGetValue("write.target-file-size-bytes", out string? v) && ulong.TryParse(v, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out ulong n) && n > 0
            ? n
            : 512UL * 1024 * 1024;
}
