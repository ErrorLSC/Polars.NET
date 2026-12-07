using Apache.Arrow;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Encodings;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// Writes an ORC file (version 0.12) from Arrow record batches, as ORC Java lays one out: the magic, stripes of about
/// <see cref="OrcWriteOptions.StripeBytes"/> (each its columns' streams, then its footer), the stripes' statistics,
/// the footer (types with their attributes, stripes, user metadata, the file's statistics, the calendar: Julian and
/// Gregorian, as Iceberg declares its proleptic days), the postscript and its length. Run-length encoding version 2;
/// strings dictionary-encoded where they repeat. A row index (<see cref="OrcWriteOptions.RowIndexStride"/> rows to a
/// group, ORC Java's 10000) gives each group's start in every stream and its statistics, so readers skip groups; the
/// stripes' statistics are their groups' merged, as ORC Java merges them. Columns named in
/// <see cref="OrcWriteOptions.BloomFilterColumns"/> get a Bloom filter per group (BLOOM_FILTER_UTF8, each after its
/// column's row index), which readers test equality predicates against.
/// The writer names itself with an id no other writer has (404) and version 6, its software "Kaminari.Seseragi".
/// Batches are written synchronously on the caller's thread.
/// </summary>
internal sealed class OrcWriter : IDisposable
{
    /// <summary>The writer id the footer carries (unregistered with Apache ORC; ids 0–5 are taken).</summary>
    public const uint WriterId = 404;

    /// <summary>The writer version the postscript carries (as non-Java writers write it).</summary>
    public const uint WriterVersion = 6;

    /// <summary>The calendar the footer declares: Julian before 1582-10-15, Gregorian after (dates written as proleptic days, as Iceberg's).</summary>
    public const int JulianGregorian = 1;

    /// <summary>The rows written at a time (at most: a row group ends between them): the stripe's size is checked between them.</summary>
    private const int SegmentRows = 8192;

    /// <summary>The software version the footer carries.</summary>
    public static readonly string SoftwareVersion = $"Kaminari.Seseragi {typeof(OrcWriter).Assembly.GetName().Version?.ToString(3) ?? "0.0.0"}";

    private readonly Stream _stream;
    private readonly OrcWriteOptions _options;
    private readonly OrcWriteSchema _schema;
    private readonly OrcCompressor _compressor;
    private readonly StructColumnWriter _root;
    private readonly List<OrcColumnWriter> _columns = [];
    private readonly List<OrcStripeInfo> _stripes = [];
    private readonly List<OrcStreamOut> _stripeStreams = [], _indexStreams = [];
    private readonly NativeBufferWriter _stripeStatistics = new(), _message = new();
    private readonly OrcOutStream _compressed;
    private long _written, _rows, _stripeRows;
    private int _groupRows;
    private bool _done, _groupOpen;

    private OrcWriter(Stream stream, Schema schema, OrcWriteOptions options)
    {
        _stream = stream;
        _options = options;
        _schema = OrcWriteSchema.Of(schema);
        _compressor = new OrcCompressor(options.Compression, options.CompressionBlockSize, options.CompressionStrategy, options.ZstdLevel);
        _compressed = new OrcOutStream(_compressor);
        _root = (StructColumnWriter)OrcColumnWriter.Create(_schema, 0, _compressor);
        if (options.RowIndexStride > 0) _root.IndexRows(options.RowIndexStride, _schema.ColumnsNamed(options.BloomFilterColumns), options.BloomFilterFpp);
        Flatten(_root);

        void Flatten(OrcColumnWriter writer)
        {
            _columns.Add(writer);
            foreach (OrcColumnWriter child in writer.Children) Flatten(child);
        }
    }

    /// <summary>A writer of a file of <paramref name="schema"/>'s rows into <paramref name="stream"/>.</summary>
    /// <exception cref="NotSupportedException">A column's type is not written to ORC files, or the codec is LZO.</exception>
    public static OrcWriter Create(Stream stream, Schema schema, OrcWriteOptions? options = null) => new(stream, schema, options ?? new OrcWriteOptions());

    /// <summary>The bytes written to the stream.</summary>
    public long BytesWritten => _written;

    /// <summary>The bytes the stripe being gathered will take, about (a bound: chunks being gathered counted as they are).</summary>
    public long PendingBytes => _root.PendingBytes;

    /// <summary>The native memory the writer holds.</summary>
    public long HeldBytes => _root.HeldBytes + _compressed.HeldBytes + 8L * IntegerRleV2Writer.WorkLength + _stripeStatistics.Capacity + _message.Capacity;

    /// <summary>The rows written.</summary>
    public long Rows => _rows;

    /// <summary>Writes the rows of <paramref name="batch"/>, whose columns are the schema's.</summary>
    public void Write(RecordBatch batch)
    {
        ObjectDisposedException.ThrowIf(_done, this);
        if (batch.ColumnCount != _root.Children.Count)
            throw new ArgumentException($"The batch has {batch.ColumnCount} columns; the ORC file's schema has {_root.Children.Count}.", nameof(batch));
        int stride = _options.RowIndexStride;
        for (int start = 0, count; start < batch.Length; start += count)
        {
            count = Math.Min(SegmentRows, batch.Length - start);
            if (stride > 0) count = Math.Min(count, stride - _groupRows);
            if (!_groupOpen)
            {
                _root.BeginGroup();
                _groupOpen = true;
            }
            _root.WriteRoot(batch, start, count);
            _rows += count;
            _stripeRows += count;
            if (stride > 0 && (_groupRows += count) == stride) EndGroup();
            if (_root.PendingBytes >= _options.StripeBytes) FlushStripe();
        }
    }

    /// <summary>Writes the stripe being gathered (when it has rows).</summary>
    public void FlushStripe()
    {
        ObjectDisposedException.ThrowIf(_done, this);
        if (_stripeRows == 0) return;
        if (_groupOpen) EndGroup();
        Header();
        List<OrcStreamOut> streams = _stripeStreams, indexes = _indexStreams;
        streams.Clear();
        indexes.Clear();
        _root.FinishStripe(streams, indexes);
        long offset = _written, index = 0, data = 0;
        foreach (OrcStreamOut s in indexes)
        {
            Put(s.Stream.Bytes);
            index += s.Stream.Length;
        }
        foreach (OrcStreamOut s in streams)
        {
            Put(s.Stream.Bytes);
            data += s.Stream.Length;
        }
        var proto = new ProtobufWriter(_message);
        _message.ResetWrittenCount();
        // The streams in the file's order: the row indexes first.
        foreach (OrcStreamOut s in indexes) Stream(proto, s);
        foreach (OrcStreamOut s in streams) Stream(proto, s);
        foreach (OrcColumnWriter column in _columns)
        {
            int encoding = proto.Begin(2);
            proto.Varint(1, (ulong)column.Encoding);
            if (column.Encoding is OrcEncodingKind.Dictionary or OrcEncodingKind.DictionaryV2) proto.Varint(2, (ulong)column.DictionarySize);
            if (column.HasBloomFilter) proto.Varint(3, 1); // bloomEncoding: UTF-8 filters, UTC timestamps
            proto.End(encoding);
        }
        if (_schema.HasWallClockTimestamps) proto.String(3, "UTC");
        long footer = PutCompressed(_message.WrittenSpan);
        _stripes.Add(new OrcStripeInfo((ulong)offset, (ulong)index, (ulong)data, (ulong)footer, (ulong)_stripeRows));
        var statistics = new ProtobufWriter(_stripeStatistics);
        int stripe = statistics.Begin(1);
        foreach (OrcColumnWriter column in _columns) column.Stripe.Write(statistics, 1);
        statistics.End(stripe);
        _root.ResetStripe();
        _stripeRows = 0;

        static void Stream(ProtobufWriter proto, OrcStreamOut s)
        {
            int stream = proto.Begin(1);
            proto.Varint(1, (ulong)s.Kind);
            proto.Varint(2, (ulong)s.Column);
            proto.Varint(3, (ulong)s.Stream.Length);
            proto.End(stream);
        }
    }

    /// <summary>Writes the last stripe, the metadata, footer and postscript: the file is complete.</summary>
    public OrcWriteResult Complete()
    {
        ObjectDisposedException.ThrowIf(_done, this);
        FlushStripe();
        Header();
        long content = _written;
        long metadata = PutCompressed(_stripeStatistics.WrittenSpan);
        _message.ResetWrittenCount();
        var proto = new ProtobufWriter(_message);
        proto.Varint(1, 3);
        proto.Varint(2, (ulong)content);
        foreach (OrcStripeInfo s in _stripes)
        {
            int stripe = proto.Begin(3);
            proto.Varint(1, s.Offset);
            proto.Varint(2, s.IndexLength);
            proto.Varint(3, s.DataLength);
            proto.Varint(4, s.FooterLength);
            proto.Varint(5, s.Rows);
            proto.End(stripe);
        }
        foreach (OrcWriteNode node in _schema.Nodes) Type(proto, node);
        foreach (KeyValuePair<string, byte[]> item in _options.UserMetadata)
        {
            int entry = proto.Begin(5);
            proto.String(1, item.Key);
            proto.Bytes(2, item.Value);
            proto.End(entry);
        }
        proto.Varint(6, (ulong)_rows);
        foreach (OrcColumnWriter column in _columns) column.File.Write(proto, 7);
        proto.Varint(8, (ulong)_options.RowIndexStride);
        proto.Varint(9, WriterId);
        proto.Varint(11, JulianGregorian);
        proto.String(12, SoftwareVersion);
        long footer = PutCompressed(_message.WrittenSpan);
        _message.ResetWrittenCount();
        proto.Varint(1, (ulong)footer);
        proto.Varint(2, (ulong)_options.Compression);
        if (_options.Compression != OrcCompression.None) proto.Varint(3, (ulong)_options.CompressionBlockSize);
        proto.Packed(4, [0, 12]);
        proto.Varint(5, (ulong)metadata);
        proto.Varint(6, WriterVersion);
        proto.String(8000, "ORC");
        int postscript = _message.WrittenCount;
        if (postscript > 255) throw new InvalidOperationException($"The postscript takes {postscript} bytes, more than 255.");
        Put(_message.WrittenSpan);
        Put([(byte)postscript]);
        _stream.Flush();
        var result = new OrcWriteResult(_rows, [.. _stripes], [.. _columns.Select(static c => c.File.ToStatistics())],
            [.. _columns.Select(static c => c.File.BytesOnDisk)], _written,
            [.. _columns.Select(static c => c.File.NanCount)], [.. _columns.Select(static c => c.File.NumberRange)], _schema.Nodes);
        Release();
        if (!_options.LeaveOpen) _stream.Dispose();
        return result;
    }

    /// <summary>Gives the file up: nothing more is written, the writer's memory is let go (the stream left as it is).</summary>
    public void Abort() => Release();

    public void Dispose() => Release();

    private static void Type(ProtobufWriter proto, OrcWriteNode node)
    {
        int type = proto.Begin(4);
        proto.Varint(1, (ulong)node.Kind);
        if (node.Subtypes.Length > 0)
        {
            Span<ulong> subtypes = stackalloc ulong[node.Subtypes.Length];
            for (int i = 0; i < subtypes.Length; i++) subtypes[i] = (ulong)node.Subtypes[i];
            proto.Packed(2, subtypes);
        }
        foreach (string name in node.FieldNames) proto.String(3, name);
        if (node.Precision is int precision) proto.Varint(5, (ulong)precision);
        if (node.Scale is int scale) proto.Varint(6, (ulong)scale);
        foreach (KeyValuePair<string, string> attribute in node.Attributes)
        {
            int pair = proto.Begin(7);
            proto.String(1, attribute.Key);
            proto.String(2, attribute.Value);
            proto.End(pair);
        }
        proto.End(type);
    }

    // The row group ends: its statistics into the row index, merged into the stripe's.
    private void EndGroup()
    {
        _root.EndGroup();
        _groupOpen = false;
        _groupRows = 0;
    }

    private void Header()
    {
        if (_written == 0) Put("ORC"u8);
    }

    private void Put(ReadOnlySpan<byte> bytes)
    {
        _stream.Write(bytes);
        _written += bytes.Length;
    }

    // A metadata message through the codec; returns the bytes it took.
    private long PutCompressed(ReadOnlySpan<byte> message)
    {
        _compressed.Reset();
        _compressed.Write(message);
        _compressed.Finish();
        Put(_compressed.Bytes);
        return _compressed.Length;
    }

    private void Release()
    {
        if (_done) return;
        _done = true;
        _root.Dispose();
        _compressed.Dispose();
        _compressor.Dispose();
        _stripeStatistics.Dispose();
        _message.Dispose();
    }
}
