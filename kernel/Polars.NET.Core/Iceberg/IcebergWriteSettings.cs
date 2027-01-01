using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Enums;

namespace Polars.NET.Core.Iceberg;

/// <summary>A table's Parquet settings (<see cref="WriteSettings"/>) as the sink of data files takes them.</summary>
internal static class IcebergWriteSettings
{
    /// <summary>The codec and level of the table's Parquet data files; times of day in microseconds, Iceberg's unit (the engine's nanoseconds taken only when exact).</summary>
    /// <exception cref="IcebergException">A codec this writer does not write, or a level that is not one of the codec's.</exception>
    internal static KernelWriteOptions WriteOptions(IReadOnlyDictionary<string, string> p)
    {
        // (-1: the codec has no level.)
        (PlParquetCompression compression, int level) = WriteSettings.ParquetCompression(p) switch
        {
            GzipCompression g => (PlParquetCompression.Gzip, g.Level),
            ZstandardCompression z => (PlParquetCompression.ZSTD, z.Level),
            BrotliCompression b => (PlParquetCompression.Brotli, b.Level),
            SnappyCompression => (PlParquetCompression.Snappy, -1),
            Lz4RawCompression => (PlParquetCompression.Lz4Raw, -1),
            _ => (PlParquetCompression.Uncompressed, -1),
        };
        return new KernelWriteOptions(Compression: compression, CompressionLevel: level, TimeOfDayUnit: Apache.Arrow.Types.TimeUnit.Microsecond);
    }
}
