namespace Kaminari.Seseragi.Files.Orc;

/// <summary>How an <see cref="OrcWriter"/> writes a file.</summary>
internal sealed record OrcWriteOptions
{
    /// <summary>The codec of the file's streams and metadata (ORC Java's and Iceberg's default: zlib). LZO is refused.</summary>
    public OrcCompression Compression { get; init; } = OrcCompression.Zlib;

    /// <summary>
    /// How hard zlib compresses (ORC Java's and Iceberg's default: speed): with speed every stream at zlib's fastest
    /// level; with compression the data, dictionary and Bloom filter streams and the metadata at its default level, the
    /// streams of lengths, nulls, row indexes and secondary values still at its fastest. Other codecs do not change.
    /// </summary>
    public OrcCompressionStrategy CompressionStrategy { get; init; }

    /// <summary>The Zstandard level, 1 to 22 (ORC Java's default: 3).</summary>
    public int ZstdLevel
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(value, 22);
            field = value;
        }
    } = 3;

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

    /// <summary>
    /// The columns given a Bloom filter per row group (BLOOM_FILTER_UTF8 streams), named as ORC Java's
    /// <c>orc.bloom.filter.columns</c> names them (<see cref="OrcWriteSchema.ColumnsNamed"/>): comma-separated paths of
    /// field names, or <c>*</c> for every column. Names matching no column are passed over. None without a row index.
    /// </summary>
    public string BloomFilterColumns { get; init; } = "";

    /// <summary>The false positive probability the Bloom filters are sized for (ORC Java's default: 0.01), above 0 and below 1.</summary>
    public double BloomFilterFpp
    {
        get;
        init
        {
            if (!(value > 0 && value < 1)) throw new ArgumentOutOfRangeException(nameof(value), value, "A Bloom filter's false positive probability lies above 0 and below 1.");
            field = value;
        }
    } = 0.01;

    /// <summary>The file's user metadata (the footer's key-value pairs).</summary>
    public IReadOnlyList<KeyValuePair<string, byte[]>> UserMetadata { get; init; } = [];

    /// <summary>Whether the stream stays open once the file is complete.</summary>
    public bool LeaveOpen { get; init; }

    /// <summary>
    /// The threads a file's top-level columns are written on at once (1, the default: one after another on the caller's
    /// thread). The bytes written are the same either way.
    /// </summary>
    public int MaxDegreeOfParallelism
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value);
            field = value;
        }
    } = 1;

    /// <summary>When chunks are compressed, with columns written side by side (for tests: the bytes are the same either way).</summary>
    internal OrcChunkTiming ChunkTiming { get; init; }

    /// <summary>For tests: the uncompressed bytes of each chunk cut before a stream's end (0: the block size), as a writer leaving chunks short writes them.</summary>
    internal int ChunkBytes { get; init; }
}

/// <summary>How hard an ORC file's zlib streams are compressed (ORC Java's <c>orc.compression.strategy</c>).</summary>
internal enum OrcCompressionStrategy
{
    /// <summary>Every stream at zlib's fastest level.</summary>
    Speed,

    /// <summary>The data, dictionary and Bloom filter streams and the metadata at zlib's default level.</summary>
    Compression,
}

/// <summary>
/// A file an <see cref="OrcWriter"/> wrote: its rows, its stripes, each column's statistics over the file and the
/// bytes its streams take (by column id), its length; and for float and double columns what the file's statistics do
/// not keep (Iceberg's writers gather it): the NaN values and the range of the others, -0.0 below 0.0 (null for other
/// columns and for columns without such values); and the types written (by column id, with their attributes).
/// </summary>
internal sealed record OrcWriteResult(long Rows, OrcStripeInfo[] Stripes, OrcColumnStatistics[] Statistics, ulong[] ColumnBytes, long Length,
    ulong[] NanCounts, (double Min, double Max)?[] NumberRanges, IReadOnlyList<OrcWriteNode> Types);
