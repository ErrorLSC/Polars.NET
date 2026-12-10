using System.Text;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Encodings;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Avro;

/// <summary>The object container format's framing: the magic, the sync marker, block headers; their errors.</summary>
internal static class AvroContainer
{
    /// <summary>The bytes a file starts with.</summary>
    public static ReadOnlySpan<byte> Magic => "Obj\u0001"u8;

    /// <summary>The bytes of the sync marker that ends the header and each block.</summary>
    public const int SyncSize = 16;

    /// <summary>The longest block header: two varints (the block's records and bytes).</summary>
    public const int LongestBlockHeader = 2 * Varint.MaxLength;

    /// <summary>Checks a block header's record count and byte size (<paramref name="header"/>: the header's own bytes).</summary>
    /// <exception cref="AvroFormatException">A negative count, or a size out of range.</exception>
    public static void CheckBlock(long count, long size, int header)
    {
        if (count < 0) throw new AvroFormatException($"Negative Avro block record count {count}.");
        if (size < 0 || size > Array.MaxLength - SyncSize - header) throw new AvroFormatException($"Invalid Avro block size {size}.");
    }

    /// <summary>A block ends without the file's sync marker.</summary>
    public static AvroFormatException SyncMismatch() => new("Avro sync marker mismatch: the file is corrupt.");

    /// <summary>A block's records end before its bytes do.</summary>
    public static AvroFormatException BytesLeft(int left) => new($"An Avro block has {left} bytes left after its last record.");

    /// <summary>The writer schema of a header (<c>avro.schema</c>), parsed.</summary>
    /// <exception cref="AvroFormatException">It is not valid JSON, or not a valid Avro schema.</exception>
    public static AvroSchema ParseSchema(byte[] schema)
    {
        try
        {
            return AvroSchema.Parse(schema);
        }
        catch (System.Text.Json.JsonException e)
        {
            throw new AvroFormatException("The avro.schema in the file header is not valid JSON.", e);
        }
    }
}

/// <summary>An object container file's header: its metadata, codec and sync marker, and where its blocks start.</summary>
internal sealed class AvroFileHead
{
    private AvroFileHead(IReadOnlyDictionary<string, byte[]> metadata, byte[] schema, string? codec, byte[] sync, long dataStart)
    {
        Metadata = metadata;
        SchemaBytes = schema;
        Codec = codec;
        Sync = sync;
        DataStart = dataStart;
    }

    public IReadOnlyDictionary<string, byte[]> Metadata { get; }

    /// <summary>The writer schema's JSON (<c>avro.schema</c>).</summary>
    public byte[] SchemaBytes { get; }

    /// <summary>The codec's name (<c>avro.codec</c>; null: none).</summary>
    public string? Codec { get; }

    /// <summary>The 16-byte sync marker that ends each block.</summary>
    public byte[] Sync { get; }

    /// <summary>The offset of the first block.</summary>
    public long DataStart { get; }

    /// <summary>Reads the header of <paramref name="source"/> (its first 64 KiB, more when the metadata is larger).</summary>
    /// <exception cref="AvroFormatException">The data is not an Avro object container file, or its header is damaged.</exception>
    public static async ValueTask<AvroFileHead> ReadAsync(IRandomAccess source, bool useAsync, CancellationToken ct)
    {
        var buffer = new NativeByteBuffer(0, pooled: true);
        try
        {
            int want = (int)Math.Min(source.Length, 64 * 1024);
            while (true)
            {
                buffer.EnsureCapacity(want);
                int read = useAsync ? await source.ReadAtAsync(0, buffer.Memory[..want], ct).ConfigureAwait(false) : source.ReadAt(0, buffer.Span[..want]);
                if (Parse(buffer.Span[..read]) is { } head) return head;
                if (read < want) throw Truncated(read, source.Length); // a read comes short only at the end: reading more gives nothing
                if (read >= source.Length) throw EndsInHeader();
                want = (int)Math.Min(source.Length, Math.Min((long)want * 4, Array.MaxLength));
            }
        }
        finally
        {
            buffer.Release();
        }
    }

    /// <summary>The data ends at <paramref name="end"/>, before the source's <paramref name="length"/>.</summary>
    internal static AvroFormatException Truncated(long end, long length) =>
        new($"The Avro file ends at byte {end}, before its length of {length} bytes: it was cut short (or changed while read), or its size is given larger than it is.");

    /// <summary>
    /// The header of a file starting with <paramref name="data"/> (<see cref="DataStart"/> counted from its start); null
    /// when the header goes on past it.
    /// </summary>
    /// <exception cref="AvroFormatException">The data is not an Avro object container file, or its header is damaged.</exception>
    internal static AvroFileHead? Parse(ReadOnlySpan<byte> data)
    {
        if (data.Length < 4) return data.SequenceEqual(AvroContainer.Magic[..data.Length]) ? null : throw NotAvro();
        if (!data[..4].SequenceEqual(AvroContainer.Magic)) throw NotAvro();
        var r = new AvroSpanReader(data[4..]);
        var metadata = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        try
        {
            while (true)
            {
                long count = r.ReadLong();
                if (count == 0) break;
                if (count < 0)
                {
                    count = -count;
                    r.ReadLong(); // the block's byte size
                }
                for (long i = 0; i < count; i++)
                {
                    string key = Encoding.UTF8.GetString(r.ReadBytes());
                    metadata[key] = r.ReadBytes().ToArray();
                }
            }
            if (r.Remaining < AvroContainer.SyncSize) return null;
        }
        catch (AvroFormatException e) when (e.Message == AvroSpanReader.TruncatedMessage)
        {
            return null; // the data ends within the header: the caller reads more (or reports the file truncated)
        }
        int at = 4 + r.Position;
        byte[] sync = data.Slice(at, AvroContainer.SyncSize).ToArray();
        if (!metadata.TryGetValue("avro.schema", out byte[]? schema)) throw new AvroFormatException("The Avro file header has no avro.schema.");
        string? codec = metadata.TryGetValue("avro.codec", out byte[]? name) ? Encoding.UTF8.GetString(name) : null;
        return new AvroFileHead(metadata, schema, codec, sync, at + AvroContainer.SyncSize);
    }

    /// <summary>The data does not start with the magic.</summary>
    internal static AvroFormatException NotAvro() => new("Not an Avro object container file (bad magic bytes).");

    /// <summary>The data ends within the header.</summary>
    internal static AvroFormatException EndsInHeader() => new("The Avro file ends within its header.");
}

/// <summary>A block of a unit: where its (still compressed) bytes are in the unit's memory, and its records.</summary>
internal readonly record struct AvroBlock(int Offset, int Length, long Records);

/// <summary>
/// A run of whole blocks of a file read together: their bytes (owned, in native memory), the blocks, and the number in
/// the file of the unit's first record.
/// </summary>
internal sealed class AvroUnit(NativeByteBuffer bytes, int length, AvroBlock[] blocks, long firstRow) : IDisposable
{
    public ReadOnlySpan<byte> Span => bytes.Span[..length];

    public int Length => length;

    public IReadOnlyList<AvroBlock> Blocks => blocks;

    public long FirstRow => firstRow;

    /// <summary>The records of the unit's blocks.</summary>
    public long Rows { get; } = blocks.Sum(b => b.Records);

    public void Dispose() => bytes.Release();
}

/// <summary>
/// A file's blocks found as it is read, front to back, in units of about <c>unitBytes</c> (whole blocks: a larger block
/// makes a unit of its own); each unit's first record numbered (the records of the units before it). Not thread-safe:
/// one reader at a time.
/// </summary>
internal sealed class AvroBlockUnits(IRandomAccess source, AvroFileHead head, int unitBytes)
{
    private const int SyncSize = AvroContainer.SyncSize;
    private const int LongestHeader = AvroContainer.LongestBlockHeader;
    private long _position = head.DataStart;
    private long _rows;

    /// <summary>Whether every unit was found.</summary>
    public bool Over => _position >= source.Length;

    /// <summary>The next unit; null at the end of the file.</summary>
    /// <exception cref="AvroFormatException">A block is damaged (its sync marker, a count or size out of range, the file ending within it).</exception>
    public async ValueTask<AvroUnit?> NextAsync(bool useAsync, CancellationToken ct)
    {
        if (Over) return null;
        long left = source.Length - _position;
        int want = (int)Math.Min(left, Math.Max(unitBytes, LongestHeader));
        var bytes = new NativeByteBuffer(want, pooled: true);
        try
        {
            int read = await ReadAsync(bytes, 0, want, useAsync, ct).ConfigureAwait(false);
            List<AvroBlock> blocks = [];
            int at = 0;
            long rows = 0;
            while (true)
            {
                if (at == read && _position + at == source.Length) break; // the file's end
                // A block's header: when it (or the block) goes past the bytes read, the first block is read whole; a
                // later one starts the next unit.
                if (!TryHeader(bytes.Span[at..read], out long count, out long size, out int header))
                {
                    if (blocks.Count > 0) break;
                    if (_position + read >= source.Length) throw new AvroFormatException("The Avro file ends within a block header.");
                    read = await GrowAsync(bytes, read, (int)Math.Min(left, read + LongestHeader), useAsync, ct).ConfigureAwait(false);
                    continue;
                }
                AvroContainer.CheckBlock(count, size, header);
                long end = at + header + size + SyncSize;
                if (end > read)
                {
                    if (blocks.Count > 0) break;
                    if (_position + end > source.Length) throw new AvroFormatException("The Avro file ends within a block.");
                    read = await GrowAsync(bytes, read, (int)end, useAsync, ct).ConfigureAwait(false);
                    continue;
                }
                if (!bytes.Span.Slice(at + header + (int)size, SyncSize).SequenceEqual(head.Sync))
                    throw AvroContainer.SyncMismatch();
                blocks.Add(new AvroBlock(at + header, (int)size, count));
                rows += count;
                at = (int)end;
                if (at >= want) break;
            }
            var unit = new AvroUnit(bytes, at, [.. blocks], _rows);
            _position += at;
            _rows += rows;
            return unit;
        }
        catch
        {
            bytes.Release();
            throw;
        }
    }

    /// <summary>Counts the file's remaining records without keeping their bytes.</summary>
    public async ValueTask<long> CountAsync(bool useAsync, CancellationToken ct)
    {
        while (await NextAsync(useAsync, ct).ConfigureAwait(false) is { } unit) unit.Dispose();
        return _rows;
    }

    /// <summary>A block header (two varints) at the start of <paramref name="data"/>; false when it is cut off.</summary>
    private static bool TryHeader(ReadOnlySpan<byte> data, out long count, out long size, out int length)
    {
        count = size = 0;
        length = 0;
        if (data.Length < LongestHeader)
        {
            // Near the end of the data: decode only when both varints are whole.
            int a = VarintLength(data);
            if (a < 0) return false;
            int b = VarintLength(data[a..]);
            if (b < 0) return false;
        }
        var r = new AvroSpanReader(data);
        count = r.ReadLong();
        size = r.ReadLong();
        length = r.Position;
        return true;
    }

    /// <summary>The bytes of the varint starting <paramref name="data"/>; -1 when it is cut off.</summary>
    private static int VarintLength(ReadOnlySpan<byte> data)
    {
        for (int i = 0; i < data.Length && i < 10; i++)
        {
            if ((data[i] & 0x80) == 0) return i + 1;
        }
        return data.Length >= 10 ? 10 : -1;
    }

    /// <summary>Reads the unit's bytes on past <paramref name="read"/> up to <paramref name="to"/>.</summary>
    private async ValueTask<int> GrowAsync(NativeByteBuffer bytes, int read, int to, bool useAsync, CancellationToken ct)
    {
        bytes.EnsureCapacity(to); // keeps the bytes read
        return read + await ReadAsync(bytes, read, to - read, useAsync, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Reads <paramref name="count"/> bytes (never past the source's length): fewer means the data ends before its length
    /// (a file cut short, or a size given larger than it is).
    /// </summary>
    private async ValueTask<int> ReadAsync(NativeByteBuffer bytes, int at, int count, bool useAsync, CancellationToken ct)
    {
        int read = useAsync
            ? await source.ReadAtAsync(_position + at, bytes.Memory.Slice(at, count), ct).ConfigureAwait(false)
            : source.ReadAt(_position + at, bytes.Span.Slice(at, count));
        return read == count ? read : throw AvroFileHead.Truncated(_position + at + read, source.Length);
    }
}
