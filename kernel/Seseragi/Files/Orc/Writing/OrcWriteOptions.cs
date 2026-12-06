namespace Kaminari.Seseragi.Files.Orc;

/// <summary>How an <see cref="OrcWriter"/> writes a file.</summary>
internal sealed record OrcWriteOptions
{
    /// <summary>The codec of the file's streams and metadata (ORC Java's and Iceberg's default: zlib). LZO is refused.</summary>
    public OrcCompression Compression { get; init; } = OrcCompression.Zlib;

    /// <summary>The codec's level (zlib 1–9, zstd 1–22); negative: its default for speed (zlib's fastest, zstd's default).</summary>
    public int CompressionLevel { get; init; } = -1;

    /// <summary>The uncompressed bytes of a compression chunk (ORC Java's default: 256 KiB).</summary>
    public int CompressionBlockSize { get; init; } = 256 * 1024;

    /// <summary>The bytes a stripe's streams take, about, before the stripe is written out (ORC Java's default: 64 MiB).</summary>
    public long StripeBytes { get; init; } = 64L * 1024 * 1024;

    /// <summary>
    /// The rows of a row group (ORC Java's default: 10000): each column's row index gives the groups' starts in its
    /// streams and their statistics. 0 writes no row index.
    /// </summary>
    public int RowIndexStride
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfNegative(value);
            field = value;
        }
    } = 10_000;

    /// <summary>The file's user metadata (the footer's key-value pairs).</summary>
    public IReadOnlyList<KeyValuePair<string, byte[]>> UserMetadata { get; init; } = [];

    /// <summary>Whether the stream stays open once the file is complete.</summary>
    public bool LeaveOpen { get; init; }
}

/// <summary>
/// A file an <see cref="OrcWriter"/> wrote: its rows, its stripes, each column's statistics over the file and the
/// bytes its streams take (by column id), its length; and for float and double columns what the file's statistics do
/// not keep (Iceberg's writers gather it): the NaN values and the range of the others, -0.0 below 0.0 (null for other
/// columns and for columns without such values); and the types written (by column id, with their attributes).
/// </summary>
internal sealed record OrcWriteResult(long Rows, OrcStripeInfo[] Stripes, OrcColumnStatistics[] Statistics, ulong[] ColumnBytes, long Length,
    ulong[] NanCounts, (double Min, double Max)?[] NumberRanges, IReadOnlyList<OrcWriteNode> Types);
