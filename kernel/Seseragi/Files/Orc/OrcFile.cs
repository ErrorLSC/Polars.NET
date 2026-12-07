using Apache.Arrow;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Network;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// An open ORC file: its tail (postscript, footer) is read and checked on open; stripes are read at offsets, so a file
/// can be shared by several readers. File format versions 0.11 and 0.12 (Hive 0.11 and later, ORC Java and C++,
/// pyarrow), every codec (ZLIB, Snappy, LZO, LZ4, Zstandard), every encoding (run-length versions 1 and 2, direct and
/// dictionary). The columns are typed as <see cref="Schema"/> says (see <see cref="OrcReader"/>).
/// </summary>
public sealed class OrcFile : IDisposable, IAsyncDisposable
{
    /// <summary>The bytes read from the end of a file when it opens (as ORC's Java reader): the footer most often comes with them.</summary>
    internal const int TailGuess = 16 * 1024;

    /// <summary>A compression block larger than this is taken for damage.</summary>
    private const ulong MaxBlockSize = 1 << 30;

    private readonly IDisposable? _owned;

    private readonly long _metadataStart;
    private OrcColumnStatistics[][]? _stripeStatistics;

    private OrcFile(IRandomAccess source, IDisposable? owned, OrcPostScript postScript, OrcFooter footer, OrcSchema schema, long metadataStart)
    {
        _metadataStart = metadataStart;
        Source = source;
        _owned = owned;
        PostScript = postScript;
        Footer = footer;
        OrcSchema = schema;
    }

    internal IRandomAccess Source { get; }

    internal OrcPostScript PostScript { get; }

    internal OrcFooter Footer { get; }

    internal OrcSchema OrcSchema { get; }

    /// <summary>The columns as Arrow fields (see <see cref="OrcReader"/> for the mapping).</summary>
    public Schema Schema => OrcSchema.Schema;

    /// <summary>The rows of the file.</summary>
    public long RowCount => (long)(Footer.Rows ?? (ulong)Footer.Stripes.Sum(s => (long)s.Rows));

    /// <summary>The number of stripes.</summary>
    public int StripeCount => Footer.Stripes.Length;

    /// <summary>The rows of stripe <paramref name="index"/>.</summary>
    public long StripeRows(int index) => (long)Footer.Stripes[index].Rows;

    /// <summary>The file format version, as <c>0.12</c> (files without one are version 0.11).</summary>
    public string FileVersion => PostScript.Version.Length >= 2 ? $"{PostScript.Version[0]}.{PostScript.Version[1]}" : "0.11";

    /// <summary>The codec the file is compressed with.</summary>
    public OrcCompression Compression => PostScript.Compression;

    /// <summary>The size of the file's compression blocks (the most a chunk decompresses to).</summary>
    public int CompressionBlockSize => (int)PostScript.CompressionBlockSize;

    /// <summary>The writer, by name: <c>ORC Java</c>, <c>ORC C++</c>, <c>Presto</c>, <c>Trino</c>, <c>Kaminari.Seseragi</c> (this library), … (files without one are ORC Java's).</summary>
    public string Writer => Footer.Writer switch
    {
        null or 0 => "ORC Java",
        1 => "ORC C++",
        2 => "Presto",
        3 => "Scritchley Go",
        4 => "Trino",
        5 => "CUDF",
        OrcWriter.WriterId => "Kaminari.Seseragi",
        uint id => $"writer {id}",
    };

    /// <summary>The writer's software version, when it wrote one.</summary>
    public string? SoftwareVersion => Footer.SoftwareVersion;

    /// <summary>The rows between entries of the row index (0: the file has none).</summary>
    public long RowIndexStride => (long)(Footer.RowIndexStride ?? 0);

    /// <summary>The user metadata of the file (a repeated name keeps its last value).</summary>
    public IReadOnlyDictionary<string, ReadOnlyMemory<byte>> UserMetadata
    {
        get
        {
            Dictionary<string, ReadOnlyMemory<byte>> map = [];
            foreach (var (name, value) in Footer.UserMetadata) map[name] = value;
            return map;
        }
    }

    /// <summary>Opens a reader of the rows (see <see cref="OrcReader"/>).</summary>
    /// <exception cref="ArgumentException">A column named in the options is not in the file.</exception>
    /// <exception cref="OrcFormatException">A column to read is encrypted.</exception>
    public OrcReader OpenReader(OrcReadOptions? options = null) => new(this, options ?? new OrcReadOptions());

    /// <summary>Opens a file.</summary>
    /// <exception cref="OrcFormatException">The file is not an ORC file this reader reads, or its tail is damaged.</exception>
    public static OrcFile Open(string path) => DualMode.Sync(OpenCoreAsync(path, useAsync: false, default));

    /// <summary>
    /// Opens a stream from its current position, read at offsets (a stream that cannot seek is first copied into native
    /// memory, up to 2 GB). Unless <paramref name="leaveOpen"/>, the stream is disposed with the file, or when opening fails.
    /// </summary>
    /// <exception cref="OrcFormatException">The data is not an ORC file this reader reads, or its tail is damaged.</exception>
    public static OrcFile Open(Stream stream, bool leaveOpen = false) => DualMode.Sync(OpenCoreAsync(stream, leaveOpen, useAsync: false, default));

    /// <summary>Opens a file held in memory (batches are copied out of it: they never point into it).</summary>
    /// <exception cref="OrcFormatException">The data is not an ORC file this reader reads, or its tail is damaged.</exception>
    public static OrcFile Open(ReadOnlyMemory<byte> bytes) => DualMode.Sync(OpenCoreAsync(new MemoryRandomAccess(bytes), null, useAsync: false, default));

    /// <summary>Opens data read at offsets (say, an object in a store); the caller keeps ownership of the source.</summary>
    /// <exception cref="OrcFormatException">The data is not an ORC file this reader reads, or its tail is damaged.</exception>
    public static OrcFile Open(IRandomAccess source) => DualMode.Sync(OpenCoreAsync(source, null, useAsync: false, default));

    /// <inheritdoc cref="Open(string)"/>
    public static ValueTask<OrcFile> OpenAsync(string path, CancellationToken cancellationToken = default) => OpenCoreAsync(path, useAsync: true, cancellationToken);

    /// <inheritdoc cref="Open(Stream, bool)"/>
    public static ValueTask<OrcFile> OpenAsync(Stream stream, bool leaveOpen = false, CancellationToken cancellationToken = default) =>
        OpenCoreAsync(stream, leaveOpen, useAsync: true, cancellationToken);

    /// <inheritdoc cref="Open(IRandomAccess)"/>
    public static ValueTask<OrcFile> OpenAsync(IRandomAccess source, CancellationToken cancellationToken = default) =>
        OpenCoreAsync(source, null, useAsync: true, cancellationToken);

    /// <summary>Opens data read at offsets, blocking or not (a dataset's files); the caller keeps ownership of the source.</summary>
    internal static ValueTask<OrcFile> OpenAsync(IRandomAccess source, bool useAsync, CancellationToken ct) => OpenCoreAsync(source, null, useAsync, ct);

    /// <summary>The bytes stripe <paramref name="index"/> takes in the file (its index, data and footer).</summary>
    internal long StripeBytes(int index)
    {
        OrcStripeInfo info = Footer.Stripes[index];
        return (long)(info.IndexLength + info.DataLength + info.FooterLength);
    }

    /// <summary>The statistics of the file's columns, by column id (the footer's; empty when its writer wrote none).</summary>
    internal OrcColumnStatistics[] FileStatistics => Footer.Statistics;

    /// <summary>
    /// The statistics of each stripe's columns (the metadata section), per stripe, by column id; empty when the writer
    /// wrote none, or when they do not parse (as ORC Java takes them: the data may still read; nothing is known of the
    /// stripes). Read when first asked for, then kept. A writer may have written them for fewer stripes or columns than
    /// the file holds: a reader that uses them checks.
    /// </summary>
    internal async ValueTask<OrcColumnStatistics[][]> ReadStripeStatisticsAsync(bool useAsync, CancellationToken ct)
    {
        if (Volatile.Read(ref _stripeStatistics) is { } known) return known;
        OrcColumnStatistics[][] read = [];
        if (PostScript.MetadataLength > 0)
        {
            int length = (int)PostScript.MetadataLength;
            using var bytes = new NativeByteBuffer(0, pooled: true);
            await ReadAsync(Source, _metadataStart, bytes, length, useAsync, ct).ConfigureAwait(false);
            using var decompressed = new NativeByteBuffer(0, pooled: true);
            ReadOnlySpan<byte> metadata = OrcCodec.Decompress(PostScript.Compression, CompressionBlockSize, bytes.Span[..length], decompressed, "metadata");
            try
            {
                read = OrcProto.StripeStatistics(metadata);
            }
            catch (OrcFormatException)
            {
                // Messages that do not parse: no statistics (ORC Java's reading), not a file that cannot be read.
            }
        }
        return Interlocked.CompareExchange(ref _stripeStatistics, read, null) ?? read;
    }

    /// <inheritdoc/>
    public void Dispose() => _owned?.Dispose();

    /// <inheritdoc/>
    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Reads stripe <paramref name="index"/>: its footer, then the bytes of the streams of the columns
    /// <paramref name="needed"/> says are read (one range from the first to the last).
    /// </summary>
    internal async ValueTask<OrcStripe> ReadStripeAsync(int index, Func<int, bool> needed, bool useAsync, CancellationToken ct)
    {
        OrcStripeFooter footer = await ReadStripeFooterAsync(index, useAsync, ct).ConfigureAwait(false);
        return await ReadStreamsAsync(index, footer, OrcStripe.Range(index, Footer.Stripes[index], footer, OrcSchema.Types.Length, needed), null, useAsync, ct)
            .ConfigureAwait(false);
    }

    /// <summary>Reads the footer of stripe <paramref name="index"/> (the request holding a place of <paramref name="gate"/>, by <paramref name="order"/>).</summary>
    internal async ValueTask<OrcStripeFooter> ReadStripeFooterAsync(int index, bool useAsync, CancellationToken ct, RequestGate? gate = null, long order = 0)
    {
        OrcStripeInfo info = Footer.Stripes[index];
        long footerStart = (long)(info.Offset + info.IndexLength + info.DataLength);
        using var bytes = new NativeByteBuffer(0, pooled: true);
        using (RequestGate.Lease lease = gate is null ? default : await gate.EnterAsync(order, useAsync, ct).ConfigureAwait(false))
            await ReadAsync(Source, footerStart, bytes, (int)info.FooterLength, useAsync, ct).ConfigureAwait(false);
        using var decompressed = new NativeByteBuffer(0, pooled: true);
        return OrcProto.StripeFooter(OrcCodec.Decompress(PostScript.Compression, CompressionBlockSize, bytes.Span[..(int)info.FooterLength],
            decompressed, $"stripe {index}'s footer"));
    }

    /// <summary>
    /// Reads the bytes <paramref name="range"/> of stripe <paramref name="index"/> (of <paramref name="footer"/>; none:
    /// nothing read) as <see cref="CoalescedReads.ReadRangesAsync"/> reads, its requests holding places of
    /// <paramref name="gate"/> by <paramref name="order"/>; the stripe delivers the row groups <paramref name="groups"/>
    /// holds (null: every row).
    /// </summary>
    internal async ValueTask<OrcStripe> ReadStreamsAsync(int index, OrcStripeFooter footer, (long Start, long End)? range, RowRanges? groups, bool useAsync,
        CancellationToken ct, RequestGate? gate = null, long order = 0)
    {
        OrcStripeInfo info = Footer.Stripes[index];
        var scratch = new NativeByteBuffer(0, pooled: true);
        try
        {
            if (range is var (start, end))
            {
                if (end - start > int.MaxValue) throw new OrcFormatException($"ORC stripe {index}'s streams to read take more than 2 GB.");
                scratch.EnsureCapacity((int)(end - start));
                await CoalescedReads.ReadRangesAsync(Source, [(start, scratch.Memory[..(int)(end - start)])], EndedEarly, gate, order, useAsync, ct).ConfigureAwait(false);
                return new OrcStripe(index, info, footer, scratch, start, OrcSchema.Types, PostScript.Compression, CompressionBlockSize, groups);
            }
            return new OrcStripe(index, info, footer, scratch, (long)info.Offset, OrcSchema.Types, PostScript.Compression, CompressionBlockSize, groups);
        }
        catch
        {
            scratch.Release();
            throw;
        }
    }

    /// <summary>
    /// Reads <paramref name="pieces"/> of the streams of stripe <paramref name="index"/> (bytes from and to within a
    /// stream; those at most <paramref name="gap"/> apart in one read, null: as the source suits; the reads made as
    /// <see cref="CoalescedReads.ReadAsync"/> makes them, holding places of <paramref name="gate"/> by
    /// <paramref name="order"/>), the stripe delivering the row groups <paramref name="groups"/> holds (null: every row) and decoding them as <paramref name="runs"/> from the
    /// positions <paramref name="seek"/> gives (which it then owns; let go when the read fails).
    /// </summary>
    internal async ValueTask<OrcStripe> ReadPiecesAsync(int index, OrcStripeFooter footer, (int Column, OrcStreamKind Kind, long From, long To)[] pieces, RowRanges? groups,
        OrcSeekIndex? seek, OrcRun[]? runs, bool useAsync, CancellationToken ct, long? gap = null, RequestGate? gate = null, long order = 0)
    {
        OrcStripeInfo info = Footer.Stripes[index];
        CoalescedReads? reads = null;
        try
        {
            Dictionary<(int, OrcStreamKind), long> starts = [];
            foreach (var (stream, start) in OrcStripe.Streams(index, info, footer, OrcSchema.Types.Length)) starts.TryAdd((stream.Column, stream.Kind), start);
            var ranges = new (long Start, long Length)[pieces.Length];
            for (int i = 0; i < pieces.Length; i++)
            {
                var (column, kind, from, to) = pieces[i];
                ranges[i] = (starts[(column, kind)] + from, to - from);
            }
            reads = new CoalescedReads(ranges, gap ?? CoalescedReads.GapFor(Source));
            await reads.ReadAsync(Source, EndedEarly, gate, order, useAsync, ct).ConfigureAwait(false);
            return new OrcStripe(index, info, footer, reads, pieces, OrcSchema.Types, PostScript.Compression, CompressionBlockSize, groups, seek, runs);
        }
        catch
        {
            reads?.Dispose();
            seek?.Dispose();
            throw;
        }
    }

    private static ValueTask<OrcFile> OpenCoreAsync(string path, bool useAsync, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(path);
        var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read, 1,
            useAsync ? FileOptions.RandomAccess | FileOptions.Asynchronous : FileOptions.RandomAccess);
        return OpenCoreAsync(stream, leaveOpen: false, useAsync, ct);
    }

    private static async ValueTask<OrcFile> OpenCoreAsync(Stream stream, bool leaveOpen, bool useAsync, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(stream);
        RandomAccessSource source;
        try
        {
            if (stream.CanSeek) source = new RandomAccessSource(stream, leaveOpen, null);
            else
            {
                var (memory, copy) = await NativeCopy.CopyAsync(stream, leaveOpen, useAsync, ct).ConfigureAwait(false);
                source = new RandomAccessSource(memory, false, copy);
            }
        }
        catch when (!leaveOpen)
        {
            await stream.DisposeAsync().ConfigureAwait(false);
            throw;
        }
        try
        {
            return await OpenCoreAsync(source, source, useAsync, ct).ConfigureAwait(false);
        }
        catch
        {
            source.Dispose();
            throw;
        }
    }

    private static async ValueTask<OrcFile> OpenCoreAsync(IRandomAccess source, IDisposable? owned, bool useAsync, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(source);
        long length = source.Length;
        if (length == 0) throw new OrcFormatException("The data is empty (0 bytes): it is not an ORC file.");
        if (length < 4) throw new OrcFormatException($"The data ({length} bytes) is too short to be an ORC file.");
        using var tail = new NativeByteBuffer(0, pooled: true);
        int guess = (int)Math.Min(length, TailGuess);
        await ReadAsync(source, length - guess, tail, guess, useAsync, ct).ConfigureAwait(false);
        int postScriptLength = tail.Span[guess - 1];
        if (postScriptLength == 0 || postScriptLength + 1 > length)
            throw new OrcFormatException($"The data ({length} bytes) is not an ORC file: its last byte gives a {postScriptLength}-byte postscript.");
        OrcPostScript postScript = OrcProto.PostScript(tail.Span.Slice(guess - 1 - postScriptLength, postScriptLength));
        await CheckMagicAsync(source, postScript, useAsync, ct).ConfigureAwait(false);
        CheckVersion(postScript);
        if (postScript.CompressionBlockSize == 0 || postScript.CompressionBlockSize > MaxBlockSize)
            throw new OrcFormatException($"The ORC postscript gives a compression block size of {postScript.CompressionBlockSize} bytes.");
        if (!Enum.IsDefined(postScript.Compression))
            throw new OrcFormatException($"The ORC file is compressed with codec {(int)postScript.Compression}, which this reader does not know.");
        ulong tailLength = 1 + (ulong)postScriptLength + postScript.FooterLength + postScript.MetadataLength;
        if (postScript.FooterLength == 0 || tailLength > (ulong)length)
            throw new OrcFormatException($"The ORC postscript's footer ({postScript.FooterLength} bytes) and metadata ({postScript.MetadataLength} bytes) do not fit the {length}-byte file.");
        long footerStart = length - 1 - postScriptLength - (long)postScript.FooterLength;
        int footerLength = (int)postScript.FooterLength;
        ReadOnlySpan<byte> footerBytes;
        if (footerStart >= length - guess) footerBytes = tail.Span.Slice((int)(footerStart - (length - guess)), footerLength);
        else
        {
            await ReadAsync(source, footerStart, tail, footerLength, useAsync, ct).ConfigureAwait(false);
            footerBytes = tail.Span[..footerLength];
        }
        using var decompressed = new NativeByteBuffer(0, pooled: true);
        OrcFooter footer = OrcProto.Footer(OrcCodec.Decompress(postScript.Compression, (int)postScript.CompressionBlockSize, footerBytes, decompressed, "footer"));
        OrcSchema schema = OrcSchema.Of(footer.Types);
        CheckStripes(footer, (ulong)length - tailLength);
        if (postScript.MetadataLength > int.MaxValue) throw new OrcFormatException($"The ORC metadata takes {postScript.MetadataLength} bytes: more than 2 GB.");
        return new OrcFile(source, owned, postScript, footer, schema, footerStart - (long)postScript.MetadataLength);
    }

    /// <summary>The postscript ends with <c>ORC</c>; files of Hive 0.11 without it begin with it.</summary>
    private static async ValueTask CheckMagicAsync(IRandomAccess source, OrcPostScript postScript, bool useAsync, CancellationToken ct)
    {
        if (postScript.Magic == "ORC") return;
        if (postScript.Magic is not null) throw new OrcFormatException($"The data is not an ORC file: its postscript's magic is '{postScript.Magic}'.");
        using var head = new NativeByteBuffer(0, pooled: true);
        await ReadAsync(source, 0, head, 3, useAsync, ct).ConfigureAwait(false);
        if (!head.Span[..3].SequenceEqual("ORC"u8)) throw new OrcFormatException("The data is not an ORC file: neither its postscript nor its start says ORC.");
    }

    private static void CheckVersion(OrcPostScript postScript)
    {
        uint[] v = postScript.Version;
        if (v.Length == 0 || v is [0, 11] or [0, 12] || v.Length > 2 && v[0] == 0 && v[1] is 11 or 12) return;
        string shown = string.Join('.', v);
        string what = v is [1, 9999] ? " (UNSTABLE-PRE-2.0, an experimental format)" : "";
        throw new OrcFormatException($"The ORC file format version is {shown}{what}, which this reader does not read: it reads versions 0.11 and 0.12, "
            + "as every released ORC writer writes them. Write the file again with a released writer.");
    }

    private static void CheckStripes(OrcFooter footer, ulong stripesEnd)
    {
        ulong rows = 0;
        for (int i = 0; i < footer.Stripes.Length; i++)
        {
            OrcStripeInfo s = footer.Stripes[i];
            ulong end = s.Offset + s.IndexLength + s.DataLength + s.FooterLength;
            if (s.Offset < 3 || end < s.Offset || end > stripesEnd || s.FooterLength == 0 || s.FooterLength > int.MaxValue)
                throw new OrcFormatException($"ORC stripe {i} ({s.Offset}, index {s.IndexLength}, data {s.DataLength}, footer {s.FooterLength} bytes) lies outside the file's stripes.");
            if (s.Rows > int.MaxValue) throw new OrcFormatException($"ORC stripe {i} holds {s.Rows} rows: more than 2^31 in one stripe.");
            rows += s.Rows;
        }
        if (footer.Rows is { } total && total != rows)
            throw new OrcFormatException($"The ORC footer gives {total} rows but its stripes hold {rows}.");
    }

    /// <summary>Reads exactly <paramref name="length"/> bytes at <paramref name="offset"/> into the start of <paramref name="into"/>.</summary>
    internal static async ValueTask ReadAsync(IRandomAccess source, long offset, NativeByteBuffer into, int length, bool useAsync, CancellationToken ct)
    {
        into.EnsureCapacity(length);
        int read = useAsync ? await source.ReadAtAsync(offset, into.Memory[..length], ct).ConfigureAwait(false) : source.ReadAt(offset, into.Span[..length]);
        if (read != length) throw EndedEarly(offset, read, length);
    }

    /// <summary>The failure of a read at <paramref name="offset"/> that gave <paramref name="read"/> bytes of <paramref name="length"/>.</summary>
    internal static OrcFormatException EndedEarly(long offset, int read, int length) =>
        new($"The ORC data ended early: {read} of {length} bytes at offset {offset}.");
}
