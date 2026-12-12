using System.Buffers.Binary;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files.Parquet.Metadata;

namespace Kaminari.Seseragi.Files.Parquet;

/// <summary>
/// A file's footer as its writer wrote it: the Thrift bytes in native memory until disposed, the metadata parsed from
/// them only when asked for. A sink holds its files' footers until their statistics are read from the bytes, so no
/// object graph of them lives that long. A footer read elsewhere is held as its metadata alone.
/// </summary>
internal sealed class ParquetFooter : IDisposable
{
    private NativeBufferWriter? _bytes; // the Thrift bytes, then how the file ends (from _tail on)
    private readonly int _length;
    private readonly int _tail;
    private static long s_held;

    private ParquetFooter(NativeBufferWriter bytes, int length, int tail = 0)
    {
        _bytes = bytes;
        _length = length;
        _tail = tail;
        Interlocked.Increment(ref s_held);
    }

    /// <summary>How many footers hold their bytes now, process-wide (each one is to be disposed).</summary>
    internal static long Held => Interlocked.Read(ref s_held);

    /// <summary>A footer read elsewhere: its metadata, no bytes.</summary>
    public ParquetFooter(ParquetMetadata metadata) => Metadata = metadata;

    /// <summary>The footer of these Thrift bytes, copied into native memory with their length and the magic after them.</summary>
    public static ParquetFooter Of(ReadOnlySpan<byte> thrift)
    {
        var bytes = new NativeBufferWriter(thrift.Length + 8);
        Span<byte> tail = bytes.GetSpan(thrift.Length + 8);
        thrift.CopyTo(tail);
        BinaryPrimitives.WriteInt32LittleEndian(tail[thrift.Length..], thrift.Length);
        ParquetMagic.Plain.CopyTo(tail[(thrift.Length + 4)..]);
        bytes.Advance(thrift.Length + 8);
        return new ParquetFooter(bytes, thrift.Length);
    }

    /// <summary>Writes how an encrypted file ends (<paramref name="stored"/>) from its plaintext footer.</summary>
    public delegate void StoredWriter(ReadOnlySpan<byte> thrift, Span<byte> stored);

    /// <summary>
    /// The footer of an encrypted file: its plaintext Thrift bytes (the metadata is parsed from them), and how the file
    /// ends: <paramref name="storedLength"/> bytes <paramref name="writeStored"/> writes (a signed footer, or the crypto
    /// metadata and the encrypted footer), their length and <paramref name="magic"/>.
    /// </summary>
    public static ParquetFooter Encrypted(ReadOnlySpan<byte> thrift, int storedLength, StoredWriter writeStored, ReadOnlySpan<byte> magic)
    {
        int size = thrift.Length + storedLength + 8;
        var bytes = new NativeBufferWriter(size);
        try
        {
            Span<byte> all = bytes.GetSpan(size);
            thrift.CopyTo(all);
            writeStored(all[..thrift.Length], all.Slice(thrift.Length, storedLength));
            BinaryPrimitives.WriteInt32LittleEndian(all[(thrift.Length + storedLength)..], storedLength);
            magic.CopyTo(all[(size - 4)..]);
            bytes.Advance(size);
        }
        catch
        {
            bytes.Dispose(); // the encryption failed (or a callback threw): nothing holds the bytes
            throw;
        }
        return new ParquetFooter(bytes, thrift.Length, thrift.Length);
    }

    /// <summary>
    /// The exact bounds of the file's FLOAT and DOUBLE leaves, by column (null for other leaves and leaves without a
    /// number; null without any), as the writer gathered them; a footer read elsewhere has none.
    /// </summary>
    public FloatingBounds?[]? Exact { get; internal set; }

    /// <summary>Whether the Thrift bytes are held (a footer as written, not disposed).</summary>
    public bool HasBytes => _bytes is not null;

    /// <summary>The Thrift bytes (none without them); valid until disposed.</summary>
    public ReadOnlySpan<byte> Thrift => _bytes is { } bytes ? bytes.WrittenSpan[.._length] : [];

    /// <summary>How the file ends: the Thrift bytes, their length and the magic.</summary>
    public ReadOnlyMemory<byte> FileTail => (_bytes ?? throw new ObjectDisposedException(nameof(ParquetFooter))).WrittenMemory[_tail..];

    /// <summary>The metadata, parsed from the bytes when first asked for.</summary>
    /// <exception cref="ObjectDisposedException">The bytes were freed before the metadata was asked for.</exception>
    public ParquetMetadata Metadata
    {
        get => field ??= _bytes is { } bytes
            ? ParquetMetadata.FromThrift(FileMetaData.Parse(bytes.WrittenSpan[.._length]))
            : throw new ObjectDisposedException(nameof(ParquetFooter));
        private set;
    }

    /// <summary>Frees the bytes (the metadata, if parsed, stays).</summary>
    public void Dispose()
    {
        if (_bytes is null) return;
        _bytes.Dispose();
        _bytes = null;
        Interlocked.Decrement(ref s_held);
    }
}

/// <summary>
/// The exact bounds of a FLOAT or DOUBLE column's values (floats widened to doubles, exactly): NaN left out, -0 below
/// +0, as Java's <c>Float.compare</c> orders them. The file's statistics may hold wider ones or none: a chunk holding a
/// NaN gets no bounds there (parquet-mr ignores nan_count and orders NaN above every number), and a zero bound is
/// written as -0 below and +0 above (the specification's rule). Iceberg's metrics are taken from these.
/// </summary>
internal readonly record struct FloatingBounds(double Min, double Max)
{
    /// <summary>The bounds of both.</summary>
    public FloatingBounds Union(FloatingBounds other) =>
        new(Compare(other.Min, Min) < 0 ? other.Min : Min, Compare(other.Max, Max) > 0 ? other.Max : Max);

    private static int Compare(double a, double b) => a < b ? -1 : a > b ? 1 : double.IsNegative(b).CompareTo(double.IsNegative(a));
}
