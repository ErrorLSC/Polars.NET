using System.Buffers;
using System.IO.Hashing;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files.Parquet.Codecs;
using Kaminari.Seseragi.Files.Parquet.Encryption;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Thrift;

namespace Kaminari.Seseragi.Files.Parquet.Writing;

/// <summary>When a writer's data pages are compressed, with more than one thread (tests force the two ends of what helpers may do).</summary>
internal enum ParquetPageTiming
{
    /// <summary>By helpers of the thread pool as they come, or by a thread waiting in the writer's page group.</summary>
    Pooled,

    /// <summary>At once, as a page is laid out (on the thread writing its column).</summary>
    AtOnce,

    /// <summary>Only when a thread needs them done (its column writer, or one waiting for another page): never by a helper.</summary>
    AtDrain,
}

/// <summary>
/// A data page on its way: its levels (<see cref="Raw"/>; format 2 keeps them, the first <see cref="LevelsLength"/>
/// bytes, uncompressed), its values (<see cref="Values"/>: prepared, then encoded after the levels as the page is
/// compressed, unless encoded as it was laid out) and its header's fields. Compressing it (the job's run as an item of
/// the writer's page group, or its column writer's: <see cref="Work.RunOrWait"/>) depends on nothing else once laid
/// out, so any thread may: the column writer claims a page it needs and has not seen taken, or waits for the thread
/// that took it. Bytes come out the same whichever thread ran it. A page of an encrypted column is sealed as it is
/// compressed (Parquet modular encryption): its body becomes a module in place, its header a module of its own.
/// </summary>
/// <remarks>
/// A job is reused (<see cref="PageJobPool"/>): its objects and buffers stay, their memory goes back to the pool once
/// the page is in the file (<see cref="Release"/>); nothing is allocated for a page. The header is written into its
/// body's room ahead of the compressed bytes: the page is one piece (<see cref="Stored"/>).
/// </remarks>
internal sealed class PageJob : Work
{
    private PageSettings _settings = null!;
    private bool _released;

    /// <summary>The room ahead of the body that the header is written into (the end of it): a header (format 2, a
    /// checksum, five-byte numbers) takes under 80 bytes, its module 32 more.</summary>
    private const int HeaderRoom = 128;

    public NativeBufferWriter Raw { get; } = new(1 << 16);
    public int LevelsLength { get; set; }
    /// <summary>The page's header fields (set once its values' encoding is known).</summary>
    public DataPageFields Header { get; set; }
    /// <summary>The page as the page index describes it (its place in the chunk set once committed).</summary>
    public PageRecord Record { get; set; }

    /// <summary>An encrypted column's page: the encryptor that seals it (the job disposes it); null for a plain page.</summary>
    public ColumnEncryptor? Seal { get; set; }

    /// <summary>The data page's ordinal in its chunk (named in the AAD of its modules).</summary>
    public int Ordinal { get; set; }

    /// <summary>The upper bound of the compressed page in the file (header included), before it is compressed.</summary>
    public long Bound { get; set; }

    /// <summary>
    /// The page's values, encoded after its levels as it is compressed (as the chunk dictionary's indices of
    /// <see cref="BitWidth"/> bits, or plainly when that is -1), then given back to the column writer
    /// (<see cref="Return"/>); null once encoded, or when they were encoded as the page was laid out.
    /// </summary>
    public PageValues? Values { get; set; }

    /// <summary>The values taken for the page, encoded or not: handed back to the column writer once the page is done (<see cref="TakeSpent"/>).</summary>
    private PageValues? _taken;

    public int BitWidth { get; set; } = -1;

    /// <summary>Lets the page's values go once they are encoded (any thread): their memory back to the pool.</summary>
    public Action<PageValues>? Return { get; set; }

    /// <summary>The values' work before the writer lays the page out (mapping them to a dictionary of their own, bounds): the job's own, reused.</summary>
    public PagePreparation Preparation { get; } = new();

    /// <summary>Whether the values are the column writer's open page, encoded as the page is laid out (never handed on).</summary>
    public bool Inline { get; set; }

    /// <summary>Whether this page judges the chunk's dictionary (the first holding values).</summary>
    public bool Judges { get; set; }

    /// <summary>Whether a page judged the chunk's dictionary before this one.</summary>
    public bool AfterJudging { get; set; }

    /// <summary>Whether the page was forked into the writer's page group (else its column writer compresses it).</summary>
    public bool Forked { get; set; }

    /// <summary>The bytes the page may add to the chunk's dictionary until it is laid out (its values plainly: at most).</summary>
    public long DictionaryBound { get; set; }

    /// <summary>The page's levels and rows, for its header.</summary>
    public (int Levels, int Nulls, int Rows, int DefinitionBytes, int RepetitionBytes) Shape { get; set; }

    /// <summary>The compressed page (levels first in format 2) after its header's room, in native memory until <see cref="Release"/>.</summary>
    public NativeBufferWriter Body { get; } = new(1 << 16);

    private int _headerAt;

    /// <summary>The page as it goes into the file: its header, then its body (once compressed).</summary>
    public ReadOnlyMemory<byte> Stored => Body.WrittenMemory[_headerAt..];

    /// <summary>The bytes of <see cref="Stored"/>.</summary>
    public int StoredLength => Body.WrittenCount - _headerAt;

    /// <summary>The header's bytes (its module's, sealed).</summary>
    public int HeaderLength { get; private set; }

    public int Uncompressed { get; private set; }

    /// <summary>Readies a job (new, or back from the pool) for a page of a column writer with <paramref name="settings"/>.</summary>
    public void Begin(PageSettings settings, PageValues values)
    {
        _settings = settings;
        _released = false;
        Values = _taken = values;
    }

    /// <summary>Compresses (and seals) the page and checksums it; its raw buffer goes back to the pool.</summary>
    protected override void Execute()
    {
        try
        {
            Compress();
        }
        finally
        {
            Seal?.Dispose();
        }
    }

    private void Compress()
    {
        if (Values is { } pageValues)
        {
            if (BitWidth >= 0) pageValues.EncodeIndices(BitWidth, Raw);
            else pageValues.EncodePlain(Raw);
            Values = null;
            Return?.Invoke(pageValues);
        }
        ReadOnlySpan<byte> raw = Raw.WrittenSpan;
        bool v1 = !Header.V2;
        int levels = v1 ? 0 : LevelsLength;
        // Format 1 compresses levels and values together (an uncompressed codec copies them); format 2 only the
        // values, and only with a codec.
        bool compressed = v1 || _settings.Codec != CompressionCodec.Uncompressed;
        ReadOnlySpan<byte> values = raw[levels..];
        // A sealed page is compressed after room for its module's length and nonce, and before room for its tag; the
        // header's room comes first.
        int prefix = Seal is null ? 0 : ModuleSeal.Prefix, suffix = Seal is null ? 0 : ModuleSeal.Suffix;
        Span<byte> room = Body.GetSpan(HeaderRoom + prefix + levels + (compressed ? PageCodecs.MaxCompressedLength(_settings.Codec, values.Length) : values.Length) + suffix);
        Span<byte> stored = room[HeaderRoom..];
        Span<byte> body = stored[prefix..];
        raw[..levels].CopyTo(body);
        int length = levels + (compressed ? PageCodecs.Compress(_settings.Codec, values, body[levels..], _settings.Level) : Copy(values, body[levels..]));
        int storedLength = length;
        if (Seal is { } seal)
        {
            storedLength = seal.ModuleLength(ParquetModule.DataPage, length);
            seal.Encrypt(ParquetModule.DataPage, Ordinal, body[..length], stored[..storedLength]); // in place
        }
        // An encrypted page's checksum covers its module, as parquet-mr and Arrow write it.
        int? crc = _settings.Checksums ? (int)Crc32.HashToUInt32(stored[..storedLength]) : null;
        ThriftCompactWriter thrift = ThriftCompactWriter.ThreadScratch();
        PageHeader.WriteDataPage(thrift, Header, raw.Length, storedLength, crc);
        ReadOnlySpan<byte> header = thrift.WrittenSpan;
        int headerLength = Seal is null ? header.Length : Seal.ModuleLength(ParquetModule.DataPageHeader, header.Length);
        if (headerLength > HeaderRoom) throw new InvalidOperationException($"A data page header of {headerLength} bytes does not fit its room of {HeaderRoom}.");
        Span<byte> into = room.Slice(HeaderRoom - headerLength, headerLength);
        if (Seal is null) header.CopyTo(into);
        else Seal.Encrypt(ParquetModule.DataPageHeader, Ordinal, header, into);
        Body.Advance(HeaderRoom + storedLength);
        _headerAt = HeaderRoom - headerLength;
        HeaderLength = headerLength;
        Uncompressed = raw.Length;
        Raw.Trim();

        static int Copy(ReadOnlySpan<byte> source, Span<byte> destination)
        {
            source.CopyTo(destination);
            return source.Length;
        }
    }

    /// <summary>
    /// The values the page took, once it is done (the column writer's thread, after it waited for the page): the
    /// writer reuses their objects for a page to come (their memory went back to the pool as they were encoded).
    /// Null for the open page encoded in place, or when none were taken.
    /// </summary>
    public PageValues? TakeSpent()
    {
        PageValues? taken = Inline || Values is not null ? null : _taken;
        _taken = null;
        return taken;
    }

    /// <summary>
    /// Lets the page go once it is in the file (or never will be): waited for when a thread runs it, never run when
    /// none took it; its memory back to the pool. Once only: a job released returns to its pool.
    /// </summary>
    public void Release()
    {
        if (_released) return;
        _released = true;
        // Waited for when a helper runs them (they use the values and buffers), never run when none took them.
        Preparation.Drop();
        WorkGroup.Drop(this);
        // Values not encoded yet (the page never ran), or encoded but never handed back (its column writer never
        // committed the page: a failure): their objects and what memory they keep go (not the open page, its writer's).
        (Values ?? (Inline ? null : _taken))?.Dispose();
        Values = _taken = null;
        Body.Trim();
        Raw.Trim();
        Seal?.Dispose();
        Seal = null;
        PageJobPool jobs = _settings.Jobs;
        Recycle(); // nothing of the file kept while the job is spare
        jobs.Return(this);
    }

    /// <summary>Forgets a released job's page and file (back to the pool), ready for another page.</summary>
    private void Recycle()
    {
        Reset();
        Preparation.Forget();
        _settings = null!;
        (Header, Record, Ordinal, Bound, BitWidth, Return, Inline, Judges, AfterJudging, Forked, DictionaryBound, Shape, LevelsLength) =
            (default, default, 0, 0, -1, null, false, false, false, false, 0, default, 0);
        (_headerAt, HeaderLength, Uncompressed) = (0, 0, 0);
    }
}

/// <summary>
/// Spare page jobs: released ones (their memory given back, their objects kept), handed out again for the next pages,
/// of any writer (<see cref="Shared"/>: a writer's first row groups take the jobs of the files before it). Pages are
/// released on whichever thread wrote them to the file: one lock. Holds no more jobs than were out at once, and
/// <see cref="MaxSpare"/> at most (a job's objects, without memory, take about half a kilobyte).
/// </summary>
/// <param name="maxSpare">The spare jobs kept at most (tests: 0, a pool that never reuses one).</param>
internal sealed class PageJobPool(int maxSpare = PageJobPool.MaxSpare)
{
    /// <summary>The process's pool, every writer's unless a test gives one its own.</summary>
    public static readonly PageJobPool Shared = new();

    /// <summary>The spare jobs kept at most: those of a few row groups of a wide table (more are let go).</summary>
    public const int MaxSpare = 4096;

    private readonly object _lock = new();
    private readonly Stack<PageJob> _spare = new();

    /// <summary>A job for a page of a column writer with <paramref name="settings"/> taking <paramref name="values"/>.</summary>
    public PageJob Rent(PageSettings settings, PageValues values)
    {
        PageJob? job;
        lock (_lock) _spare.TryPop(out job);
        job ??= new PageJob();
        job.Begin(settings, values);
        return job;
    }

    /// <summary>Takes back a released job.</summary>
    public void Return(PageJob job)
    {
        lock (_lock)
        {
            if (_spare.Count < maxSpare) _spare.Push(job);
        }
    }

    /// <summary>The jobs spare (for tests).</summary>
    internal int Spare
    {
        get
        {
            lock (_lock) return _spare.Count;
        }
    }
}
