using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Seseragi.Files.Avro;

/// <summary>
/// One context decoding a file's blocks: the native builders of the projected schema, the row decoder that fills them,
/// a skipper of whole records (rows passed over without decoding), a codec of the file's own and its decompression
/// buffer. Not thread-safe: one per thread. Its builders may hold a partial row after a failed decode: dispose it then.
/// </summary>
internal sealed class AvroBlockDecoder : IDisposable
{
    private readonly AvroSchema _writer;
    private readonly NativeStructBuilder? _root;   // null when no column is decoded: records are only counted
    private readonly AvroDecoder? _decoder;
    private AvroSkipper? _skipper;
    private long _counted;

    /// <param name="prepared">What the file's writer schema and the read options make of it.</param>
    /// <param name="codec">The file's codec, by name (<c>avro.codec</c>).</param>
    public AvroBlockDecoder(PreparedRead prepared, string codec)
    {
        _writer = prepared.WriterSchema;
        Schema = prepared.Schema;
        if (prepared.Schema.FieldsList.Count > 0) (_root, _decoder) = Create(prepared); // Arrow has no struct of no fields
        Codec = AvroCodec.ForName(codec);
    }

    /// <summary>The schema of the batches exported.</summary>
    public Schema Schema { get; }

    /// <summary>The rows decoded since the last export.</summary>
    public long Length => _root?.Length ?? _counted;

    /// <summary>Decodes <paramref name="count"/> records (with no column decoded: passes over them, counted).</summary>
    public void Decode(ref AvroSpanReader r, long count)
    {
        if (_decoder is { } decoder)
        {
            for (long i = 0; i < count; i++) decoder.Decode(ref r);
            return;
        }
        for (long i = 0; i < count; i++) Skip(ref r);
        _counted += count;
    }

    public AvroCodec Codec { get; }

    /// <summary>The buffer blocks are decompressed into.</summary>
    public NativeByteBuffer Decompressed { get; } = new();

    /// <summary>A block's records as bytes to decode: <paramref name="raw"/> itself, or decompressed into <see cref="Decompressed"/>.</summary>
    public ReadOnlySpan<byte> Decompress(ReadOnlySpan<byte> raw)
    {
        if (Codec is NullCodec) return raw;
        int length = Codec.Decompress(raw, Decompressed); // may grow the buffer: take the span after
        return Decompressed.Span[..length];
    }

    /// <summary>Passes over one record without decoding it.</summary>
    public void Skip(ref AvroSpanReader r) => (_skipper ??= AvroSkipper.Compile(_writer)).Skip(ref r);

    /// <summary>The rows decoded so far as a batch (the builders start over).</summary>
    public RecordBatch Export()
    {
        if (_root is not null) return _root.ExportBatch(Schema);
        var batch = new RecordBatch(Schema, [], checked((int)_counted));
        _counted = 0;
        return batch;
    }

    /// <summary>A builder tree for the projected schema and the row decoder that fills it.</summary>
    private static (NativeStructBuilder Root, AvroDecoder Decoder) Create(PreparedRead prepared)
    {
        var root = (NativeStructBuilder)NativeColumnBuilder.Create(new Apache.Arrow.Types.StructType(prepared.Schema.FieldsList));
        if (prepared.Plan is not null) return (root, prepared.Plan.Compile(root));
        var fields = prepared.Fields;
        var decoders = new AvroDecoder?[fields.Count];
        var skippers = new AvroSkipper?[fields.Count];
        int child = 0;
        for (int i = 0; i < fields.Count; i++)
        {
            if (prepared.Selected[i]) decoders[i] = AvroDecoder.Compile(fields[i].Schema, root.Children[child++]);
            else skippers[i] = AvroSkipper.Compile(fields[i].Schema);
        }
        return (root, new RowDecoder(root, decoders, skippers));
    }

    public void Dispose()
    {
        _root?.Dispose();
        Decompressed.Release();
    }
}
