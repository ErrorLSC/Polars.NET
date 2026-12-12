using Kaminari.Sazanami.Arrow.Ipc;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Ipc;

/// <summary>
/// Reading IPC messages and bodies at offsets, applying dictionary batches, and what the readers say alike (row counts,
/// custom metadata, the errors of a stream's messages); shared by <see cref="IpcFile"/>, <see cref="IpcReader"/>,
/// <see cref="IpcStreamScan"/> and <see cref="IpcStreamReader"/>.
/// </summary>
internal static class IpcIO
{
    /// <summary>Byte gaps up to this between the buffers a projection needs are read rather than skipped.</summary>
    public const long Gap = 1 << 20;

    private const int Chunk = 1 << 30;

    public static IpcFormatException Format(InvalidDataException e) => new(e.Message, e);

    /// <summary>Reads exactly <paramref name="length"/> bytes at <paramref name="offset"/> into native memory at <paramref name="destination"/>.</summary>
    public static async ValueTask ReadAsync(IRandomAccess source, long offset, nint destination, long length, bool useAsync, CancellationToken ct)
    {
        for (long done = 0; done < length;)
        {
            int n = (int)Math.Min(Chunk, length - done);
            int read = useAsync
                ? await source.ReadAtAsync(offset + done, Memory(destination + (nint)done, n), ct).ConfigureAwait(false)
                : Read(source, offset + done, destination + (nint)done, n);
            if (read != n) throw new IpcFormatException($"The Arrow IPC data ended early: {done + read} of {length} bytes at offset {offset}.");
            done += n;
        }

        static unsafe Memory<byte> Memory(nint p, int n) => new PointerMemory((byte*)p, n).Memory;
        static unsafe int Read(IRandomAccess source, long offset, nint p, int n) => source.ReadAt(offset, new Span<byte>((void*)p, n));
    }

    /// <summary>Scratch of at least <paramref name="bytes"/> bytes (at least one) from the pool, for the caller to dispose.</summary>
    public static NativeByteBuffer Scratch(int bytes) => new(Math.Max(bytes, 1), pooled: true);

    /// <summary>Where a buffer's memory starts (it moves when the buffer grows).</summary>
    public static unsafe nint At(NativeByteBuffer buffer) => (nint)buffer.Pointer;

    /// <summary>Reads exactly <paramref name="length"/> bytes at <paramref name="offset"/> into the start of <paramref name="buffer"/>.</summary>
    public static ValueTask ReadAsync(IRandomAccess source, long offset, NativeByteBuffer buffer, int length, bool useAsync, CancellationToken ct) =>
        ReadAsync(source, offset, At(buffer), length, useAsync, ct);

    /// <summary>
    /// The message a block points to: parsed in place in the file's mapping when <paramref name="map"/> is given (no
    /// read; the message keeps nothing of the bytes), else read as <see cref="MessageAsync(IRandomAccess, IpcBlock, bool, CancellationToken)"/> does.
    /// </summary>
    public static ValueTask<IpcMessage> MessageAsync(IRandomAccess source, MappedFile? map, long mapStart, IpcBlock block, bool useAsync, CancellationToken ct)
    {
        if (map is null || !map.TryAcquire()) return MessageAsync(source, block, useAsync, ct);
        try
        {
            return ValueTask.FromResult(Parse(Mapped(map, mapStart + block.Offset, block.MetadataLength, block), block));
        }
        finally
        {
            map.Release();
        }

        static unsafe ReadOnlySpan<byte> Mapped(MappedFile map, long offset, int length, IpcBlock block)
        {
            try
            {
                return new(map.At(offset, length), length);
            }
            catch (ArgumentOutOfRangeException)
            {
                throw new IpcFormatException($"The Arrow IPC message at {block.Offset} ({length} bytes) reaches past the file.");
            }
        }
    }

    /// <summary>Reads the message a footer block points to (its metadata; the body stays where it is).</summary>
    public static async ValueTask<IpcMessage> MessageAsync(IRandomAccess source, IpcBlock block, bool useAsync, CancellationToken ct)
    {
        using NativeByteBuffer scratch = Scratch(block.MetadataLength);
        await ReadAsync(source, block.Offset, scratch, block.MetadataLength, useAsync, ct).ConfigureAwait(false);
        return Parse(scratch.Span[..block.MetadataLength], block);
    }

    public static unsafe ReadOnlySpan<byte> Bytes(nint p, int length) => new((void*)p, length);

    private static IpcMessage Parse(ReadOnlySpan<byte> bytes, IpcBlock block)
    {
        try
        {
            if (bytes.Length < 8) throw new InvalidDataException($"Arrow IPC data is damaged: a message block of {bytes.Length} metadata bytes.");
            int length = IpcFraming.MetadataLength(bytes, bytes[4..], out int prefix);
            if (length == 0 || length > bytes.Length - prefix)
                throw new InvalidDataException($"Arrow IPC data is damaged: the message at {block.Offset} has {length} metadata bytes in a block of {bytes.Length}.");
            IpcMessage message = IpcMetadata.ParseMessage(bytes.Slice(prefix, length));
            if (message.BodyLength != block.BodyLength)
                throw new InvalidDataException($"Arrow IPC data is damaged: the message at {block.Offset} has a {message.BodyLength}-byte body; the footer says {block.BodyLength}.");
            return message;
        }
        catch (InvalidDataException e)
        {
            throw Format(e);
        }
    }

    /// <summary>
    /// The body of a message at <paramref name="bodyStart"/>: from the mapping when <paramref name="map"/> is given (and
    /// still mapped), else the ranges holding the <paramref name="needed"/> buffers read into native memory.
    /// </summary>
    public static async ValueTask<IpcBody> BodyAsync(IRandomAccess source, MappedFile? map, long mapStart, long bodyStart, IpcMessage message,
        bool[] needed, bool useAsync, CancellationToken ct)
    {
        IpcRecordBatch header = message.RecordBatch ?? message.DictionaryBatch!.Data;
        long length = message.BodyLength;
        if (map is not null && map.TryAcquire())
        {
            unsafe
            {
                byte* p;
                try
                {
                    p = map.At(mapStart + bodyStart, length);
                }
                catch (ArgumentOutOfRangeException)
                {
                    map.Release();
                    throw new IpcFormatException($"The Arrow IPC body at {bodyStart} ({length} bytes) reaches past the file.");
                }
                return new IpcBody(new IpcBodyMemory(map), length, [new IpcBodySegment(0, (nint)p, length)]);
            }
        }
        List<(long Start, long Length)> ranges = IpcFraming.Ranges(header.Buffers, needed, Gap);
        var memory = new IpcBodyMemory();
        try
        {
            var segments = new IpcBodySegment[ranges.Count];
            for (int i = 0; i < ranges.Count; i++)
            {
                (long start, long n) = ranges[i];
                nint p = Allocate(memory, n);
                await ReadAsync(source, bodyStart + start, p, n, useAsync, ct).ConfigureAwait(false);
                segments[i] = new IpcBodySegment(start, p, n);
            }
            return new IpcBody(memory, length, segments);
        }
        catch
        {
            memory.Sealed();
            throw;
        }

        static unsafe nint Allocate(IpcBodyMemory memory, long n) => (nint)memory.Allocate(n);
    }

    /// <summary>The message of a block that should hold a dictionary batch, or the error saying what it holds.</summary>
    public static IpcDictionaryBatch DictionaryBatch(IpcMessage message) =>
        message.DictionaryBatch ?? throw new IpcFormatException($"An Arrow IPC block of the dictionaries holds a {message.Kind} message.");

    /// <summary>The rows of record batch <paramref name="index"/>'s message, or the error saying what the block holds.</summary>
    public static long RecordBatchRows(IpcMessage message, int index) =>
        message.RecordBatch?.Length ?? throw new IpcFormatException($"Arrow IPC footer block {index} of the record batches holds a {message.Kind} message.");

    /// <summary>Which buffers of a dictionary batch its values need.</summary>
    public static bool[] DictionaryPlan(IpcSchema schema, IpcMessage message) => Plan([DictionaryField(schema, DictionaryBatch(message)).ValueField()], null, message, message.Version);

    /// <summary>
    /// Reads the dictionary batch at <paramref name="block"/> (its message read already) and applies it: a delta appends,
    /// else it replaces (files allow no replacement).
    /// </summary>
    public static async ValueTask ApplyDictionaryAsync(IRandomAccess source, MappedFile? map, long mapStart, IpcSchema schema, IpcBlock block,
        IpcMessage message, IpcDictionaries dictionaries, bool validateUtf8, bool replacements, bool useAsync, CancellationToken ct)
    {
        bool[] needed = DictionaryPlan(schema, message);
        IpcBody body = await BodyAsync(source, map, mapStart, block.Offset + block.MetadataLength, message, needed, useAsync, ct).ConfigureAwait(false);
        Dictionary(schema, message, body, dictionaries, validateUtf8, replacements);
    }

    /// <summary>Decodes a dictionary batch and applies it (a delta appends, else it replaces; files allow no replacement).</summary>
    public static void Dictionary(IpcSchema schema, IpcMessage message, IpcBody body, IpcDictionaries dictionaries, bool validateUtf8, bool replacements)
    {
        try
        {
            IpcDictionaryBatch batch = DictionaryBatch(message);
            IpcField values = DictionaryField(schema, batch).ValueField();
            IpcArray array = IpcBatchDecoder.Decode([values], null, batch.Data, message.Version, body, dictionaries, validateUtf8)[0]!;
            if (batch.IsDelta) dictionaries.Append(batch.Id, array, $"dictionary {batch.Id}");
            else
            {
                if (!replacements && dictionaries.Contains(batch.Id))
                    throw new InvalidDataException($"Arrow IPC data is invalid: dictionary {batch.Id} is replaced, which the file format does not allow.");
                dictionaries.Set(batch.Id, array);
            }
        }
        catch (InvalidDataException e)
        {
            throw Format(e);
        }
        finally
        {
            body.Memory.Sealed();
        }
    }

    private static IpcField DictionaryField(IpcSchema schema, IpcDictionaryBatch batch) =>
        schema.Dictionaries.TryGetValue(batch.Id, out IpcField? field) ? field
            : throw new IpcFormatException($"Arrow IPC data is damaged: dictionary {batch.Id} belongs to no field.");

    /// <summary>Which buffers of a message the selected fields need.</summary>
    public static bool[] Plan(IpcField[] fields, bool[]? selected, IpcMessage message, IpcMetadataVersion version)
    {
        try
        {
            return IpcBatchDecoder.Plan(fields, selected, message.RecordBatch ?? message.DictionaryBatch!.Data, version, message.BodyLength);
        }
        catch (InvalidDataException e)
        {
            throw Format(e);
        }
    }

    /// <summary>A message's or a footer's custom metadata as a dictionary (empty when it has none; the last of a repeated key wins).</summary>
    public static Dictionary<string, string> Metadata(IReadOnlyList<KeyValuePair<string, string>>? pairs)
    {
        Dictionary<string, string> map = [];
        foreach (var (key, value) in pairs ?? []) map[key] = value;
        return map;
    }

    // ---- what a stream's messages are refused for (the stream reader and the scan of stream-format data alike) ----

    public static IpcFormatException EmptyStream() => new("The Arrow IPC stream is empty: it has no schema.");

    public static IpcFormatException NotStartingWithSchema(IpcMessageKind kind) => new($"The Arrow IPC stream starts with a {kind} message, not its schema.");

    /// <summary>A message after the schema that is neither a record batch nor a dictionary batch.</summary>
    public static IpcFormatException Unexpected(IpcMessageKind kind) => kind == IpcMessageKind.Schema
        ? new("The Arrow IPC stream has a second schema message.")
        : new($"The Arrow IPC stream has a {kind} message, which is not supported.");
}
