using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.InteropServices;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Encodings;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Kernels;
using Kaminari.Seseragi.Files.Parquet.Encodings;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Schema;

namespace Kaminari.Seseragi.Files.Parquet.Reading;

/// <summary>
/// Reads one column chunk into an Arrow builder, a batch of records at a time. The base class walks the pages,
/// decodes repetition and definition levels, counts records (a record starts at repetition level 0), keeps the
/// batch's levels for the assembler of nested columns, and works out which entries are slots of the leaf's array
/// and which of those are null; the kinds below decode the values. A page's levels are
/// decoded whole when the page is entered, so records can be read or skipped from anywhere in it; its dictionary
/// indices as they are read.
/// </summary>
internal abstract class LeafReader : IDisposable
{
    private readonly PageReader _pages;
    private readonly int _maxDefinition, _maxRepetition;
    private readonly int _definitionBits, _repetitionBits;
    private long _valuesLeft;           // in the chunk, from its metadata
    private bool _valuesUnknown;        // nested pages were skipped by the offset index: their values were never counted
    private readonly long _chunkValues;

    // How entries become slots of this leaf's array (see ReadNode); a flat leaf: every entry.
    private int _slotDef;
    private bool _rejectNulls;
    private int _fixedSlotDef = -1, _fixedElementDef, _fixedSize; // a fixed-size list parent: placeholders for null lists
    private bool _keepLevels;
    private bool _bitLevels; // a flat optional leaf: the page's definition levels are kept as validity bits (_defBits)

    private NativeScratch<byte> _def, _rep; // the page's levels
    private NativeScratch<byte> _defBits;           // the page's definition levels as an LSB-first bitmap (with slack for word reads)
    private int _defBitsSet;               // how many of them are 1
    private NativeScratch<byte> _maskBytes;         // a bit mask unpacked for the kinds that take bytes
    private int _pageValues, _pageAt;
    private ReadOnlyMemory<byte> _values;
    private int _valuePosition;
    private bool _fromDictionary, _other, _hasDictionary;
    private DictionaryEntries? _entries; // the chunk's dictionary, once loaded: this reader's own, or its slices' (shared)
    private bool _ownsEntries;
    private SharedDictionary? _sharedDictionary; // a slice's dictionary, not taken yet
    private bool _dictionaryFirst;               // taken before the first data page (else at the first one encoded by it)
    // The page's dictionary indices: those decoded and not read yet, how many are not decoded, and where they start.
    private NativeScratch<int> _indices;
    private int _indexAt, _indexEnd;
    private int _indicesLeft;
    private RleBitPackedDecoder.Place _indexPlace;

    private NativeByteBuffer? _transcoded;    // the current page's values decoded into PLAIN layout (other encodings)
    private NativeScratch<ulong> _deltaScratch;
    private NativeScratch<int> _lengths, _prefixes; // a page's byte array lengths and prefix lengths (delta encodings)
    private NativeScratch<int> _starts;                     // where its byte arrays start in _arrayData (kinds that take them so)
    private ReadOnlyMemory<byte> _arrayData;
    private bool _fromArrays;
    private int _arrayAt;

    private NativeScratch<byte> _batchDef, _batchRep;
    private int _batchCount;
    private NativeScratch<byte> _mask;

    // Rows kept (Keep): a bit per row of the batch being read, and the bit of the next row read; scratch for them.
    private ulong[]? _keep;
    private int _keepAt;
    private NativeScratch<ulong> _keepBits, _validBits, _keptValidity;
    private NativeScratch<int> _keptStarts, _keptLengths, _plainStarts, _plainLengths;
    private NativeScratch<byte> _keptValues;

    protected LeafReader(PageReader pages, SchemaNode leaf, LeafType type, long valueCount)
    {
        _pages = pages;
        Leaf = leaf;
        Type = type;
        _maxDefinition = leaf.MaxDefinition;
        _maxRepetition = leaf.MaxRepetition;
        _definitionBits = 32 - BitOperations.LeadingZeroCount((uint)_maxDefinition);
        _repetitionBits = 32 - BitOperations.LeadingZeroCount((uint)_maxRepetition);
        _valuesLeft = valueCount;
        _chunkValues = valueCount;
    }

    /// <summary>Whether a flat optional leaf may keep its definition levels as validity bits (else as bytes).</summary>
    public bool LevelsAsBits { get; set; } = true;

    /// <summary>The column chunk's uncompressed size (its metadata), for estimating value bytes per slot.</summary>
    public long UncompressedBytes { get; set; }

    /// <summary>
    /// Lets the builder grow once for the batch about to be read: <paramref name="records"/> records out of the row
    /// group's <paramref name="rowGroupRows"/> (for a repeated leaf, its share of the chunk's values).
    /// </summary>
    public void Reserve(int records, long rowGroupRows)
    {
        // Hints from the footer, which nothing bounds: capped, since a hint too small only means growing later.
        long slots = _maxRepetition == 0
            ? records
            : (long)Math.Min(Math.Ceiling((double)_chunkValues * records / Math.Max(1, rowGroupRows)), records * 16.0);
        Builder.Reserve(slots, DataBytes(slots));
    }

    /// <summary>About how many value bytes <paramref name="slots"/> slots take (variable-length values only; at most 1 GiB).</summary>
    protected virtual long DataBytes(long slots) => 0;

    /// <summary>The chunk's uncompressed bytes per value: an estimate of the bytes of PLAIN variable-length values.</summary>
    protected long ChunkBytesPerValue(long slots) =>
        _chunkValues <= 0 || UncompressedBytes <= 0 ? 0 : (long)Math.Min(Math.Ceiling((double)UncompressedBytes * slots / _chunkValues), 1L << 30);

    public SchemaNode Leaf { get; }
    public LeafType Type { get; }
    public abstract NativeColumnBuilder Builder { get; }
    protected string Name => string.Join('.', Leaf.Path);

    /// <summary>
    /// Sets how entries become slots (from the leaf's read node), whether the batch's levels are kept for the
    /// assembler, and the fixed-size list the leaf is the item of, if any.
    /// </summary>
    public void Configure(ReadNode node, bool keepLevels, ReadNode? fixedSizeList)
    {
        _slotDef = node.SlotDef;
        _rejectNulls = node.RejectNulls;
        _keepLevels = keepLevels;
        // Levels 0 and 1 of a flat optional leaf are its validity: kept as bits, a bit-packed run of them is used as is.
        _bitLevels = LevelsAsBits && _maxDefinition == 1 && _maxRepetition == 0 && !keepLevels && node.SlotDef == 0 && fixedSizeList is null && !node.RejectNulls;
        if (fixedSizeList is not null)
        {
            _fixedSlotDef = fixedSizeList.SlotDef;
            _fixedElementDef = fixedSizeList.ElementDef;
            _fixedSize = fixedSizeList.ListSize;
        }
        // A flat leaf (a slot per entry, a value per valid slot) of values as bytes can append only the rows kept.
        CanKeep = _maxRepetition == 0 && _maxDefinition <= 1 && !keepLevels && node.SlotDef == 0 && fixedSizeList is null && !node.RejectNulls
            && KeepsRows && Leaf.Element.Type switch
            {
                ParquetType.Boolean => false,
                ParquetType.FixedLenByteArray => Leaf.Element.TypeLength > 0,
                _ => true,
            };
    }

    /// <summary>Whether the reader can append only the rows a mask keeps (<see cref="Keep"/>); known once configured.</summary>
    public bool CanKeep { get; private set; }

    /// <summary>Whether the kind's values are bytes the base can pick from (not the case for a kind whose values are none).</summary>
    protected virtual bool KeepsRows => true;

    /// <summary>
    /// From the next read on, appends only the rows whose bits are set in <paramref name="keep"/>, the next row read
    /// being bit <paramref name="at"/> (rows of the batch, as the filter's mask numbers them); null appends every row.
    /// Only when <see cref="CanKeep"/>.
    /// </summary>
    public void Keep(ulong[]? keep, int at)
    {
        if (keep is not null && !CanKeep) throw new InvalidOperationException($"Column '{Name}' cannot keep rows.");
        _keep = keep;
        _keepAt = at;
    }

    /// <summary>
    /// Has the rows of each batch laid down last to first (<see cref="NativeColumnBuilder.FromEnd"/>), written so once: turned
    /// afterwards they would go through memory again, being written past the caches. False (nothing changed) for a kind or a column that
    /// cannot. Once configured, before the first read; every batch reserved whole.
    /// </summary>
    public bool TryFromEnd()
    {
        if (!LaysFromEnd || _maxRepetition != 0 || _maxDefinition > 1 || _keepLevels || _slotDef != 0 || _fixedSlotDef >= 0 || _rejectNulls) return false;
        Builder.FromEnd = FromEnd = true;
        return true;
    }

    /// <summary>Whether each run of rows appended is written last to first.</summary>
    protected bool FromEnd { get; private set; }

    /// <summary>Whether the kind writes its runs of rows last to first when asked (<see cref="FromEnd"/>).</summary>
    protected virtual bool LaysFromEnd => false;

    /// <summary>
    /// The rows of a flat column's page taken at a time: what lies between the page and the column (levels, indices, starts and
    /// lengths) stays in the caches, however long the page. Measured at 16 threads against whole pages: files of two other writers,
    /// their pages long, 0.71-0.83 of the time; ours and pyarrow's of numbers and dictionaries the same; at one thread all within 0.02. Anything from 2048 to
    /// 16384 does as well, but for dictionaries at one thread (2048: 1.06).
    /// </summary>
    private const int RowsOfRun = 8192;

    /// <summary>The same for byte arrays not of a dictionary, and for rows laid down from the end: what is not written past the caches is turned at its place, in the first-level cache still.</summary>
    private const int RowsOfShortRun = 2048;

    /// <summary>The definition levels of the entries read into the current batch.</summary>
    public ReadOnlySpan<byte> BatchDefinitions => _batchDef.AsSpan(0, _batchCount);

    /// <summary>The repetition levels of the entries read into the current batch.</summary>
    public ReadOnlySpan<byte> BatchRepetitions => _batchRep.AsSpan(0, _batchCount);

    /// <summary>The number of entries of the dictionary page, once read.</summary>
    protected virtual int DictionaryCount => _entries?.Count ?? 0;

    /// <summary>
    /// Loads a dictionary page (<paramref name="count"/> PLAIN values) into entries of the kind's own (null: the kind
    /// keeps none); its native memory is freed if loading fails. The entries may be shared by readers of the chunk's
    /// slices: only <see cref="UseDictionary"/> keeps state of this reader's.
    /// </summary>
    protected abstract DictionaryEntries? LoadDictionary(ReadOnlySpan<byte> plain, int count);

    /// <summary>Takes the chunk's dictionary entries (loaded by this reader, or by another slice's) for the pages that use them.</summary>
    protected virtual void UseDictionary(DictionaryEntries? entries) { }

    /// <summary>Appends <paramref name="rows"/> slots (null where <paramref name="mask"/> says so; all valid when it is empty) from PLAIN values.</summary>
    protected abstract void AppendPlain(int rows, SlotMask mask, int valid, ReadOnlySpan<byte> values, ref int position);

    /// <summary>Skips <paramref name="valid"/> PLAIN values: BYTE_ARRAY values (a length, then the bytes) unless a kind of other values says how.</summary>
    protected virtual void SkipPlain(int valid, ReadOnlySpan<byte> values, ref int position)
    {
        for (int i = 0; i < valid; i++) LeafReaders.NextByteArray(values, ref position);
    }

    /// <summary>
    /// The bytes of <paramref name="valid"/> PLAIN values of <paramref name="width"/> bytes, at most the
    /// <paramref name="left"/> bytes left in the page.
    /// </summary>
    /// <exception cref="ParquetFormatException">The page holds fewer.</exception>
    protected static int PlainBytes(int valid, int width, int left)
    {
        long bytes = (long)valid * width;
        return bytes <= left ? (int)bytes : throw new ParquetFormatException($"the page holds fewer values than its {valid} present ones.");
    }

    /// <summary>Appends slots from dictionary entries (the indices of the valid ones, checked against the dictionary).</summary>
    protected abstract void AppendFromDictionary(int rows, SlotMask mask, ReadOnlySpan<int> indices);

    /// <summary>
    /// Whether the kind takes byte arrays as data with starts and lengths (<see cref="AppendByteArrays"/>): then
    /// DELTA_LENGTH_BYTE_ARRAY and DELTA_BYTE_ARRAY pages are not turned into PLAIN first.
    /// </summary>
    protected virtual bool TakesByteArrays => false;

    /// <summary>Appends <paramref name="rows"/> slots whose valid ones are the byte arrays <paramref name="starts"/> and <paramref name="lengths"/> give in <paramref name="data"/>.</summary>
    protected virtual void AppendByteArrays(int rows, SlotMask mask, ReadOnlySpan<byte> data, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths) =>
        throw new InvalidOperationException();

    /// <summary>Lets a kind take a page whose encoding the base does not decode (RLE booleans); false refuses it.</summary>
    protected virtual bool BeginOtherEncoding(ParquetEncoding encoding, ReadOnlySpan<byte> values, int valid) => false;

    /// <summary>Appends values of a page taken by <see cref="BeginOtherEncoding"/>.</summary>
    protected virtual void AppendOther(int rows, SlotMask mask, int valid) => throw new InvalidOperationException();

    /// <summary>The mask as one byte per slot, for the kinds that take bytes (a bit mask is unpacked into scratch).</summary>
    protected ReadOnlySpan<byte> MaskBytes(SlotMask mask)
    {
        if (!mask.IsBits) return mask.Bytes;
        Ensure(ref _maskBytes, mask.Length);
        return mask.ToBytes(_maskBytes.Span);
    }

    protected virtual void SkipOther(int valid) => throw new InvalidOperationException();

    /// <summary>Called after the builder was exported (a batch ended).</summary>
    public void BatchExported()
    {
        _batchCount = 0;
        OnBatchExported();
    }

    protected virtual void OnBatchExported() { }

    /// <summary>Appends <paramref name="records"/> records to <see cref="Builder"/>.</summary>
    public void Read(int records) => Advance(records, read: true);

    /// <summary>Skips <paramref name="records"/> records (for row ranges).</summary>
    public void Skip(int records) => Advance(records, read: false);

    private void Advance(int records, bool read)
    {
        try
        {
            int starts = 0;
            bool first = true;
            while (records > 0)
            {
                if (!read && _pageAt == _pageValues)
                {
                    starts += SkipWholePages(records - starts);
                    // The last record skipped may go on in the next page (unless pages start records): skipped there too.
                    if (starts == records && (_maxRepetition == 0 || _pages.Indexed)) break;
                }
                if (_pageAt == _pageValues && !TryNextDataPage())
                {
                    if (starts == records) break;
                    throw new ParquetFormatException($"the column chunk ends before its row group does ({records - starts} records missing).");
                }
                int a = _pageAt, b = a;
                if (_maxRepetition == 0)
                {
                    b = a + Math.Min(records - starts, _pageValues - a);
                    starts += b - a;
                }
                else
                {
                    ReadOnlySpan<byte> rep = _rep.AsSpan(0, _pageValues);
                    if (first && rep[a] != 0) throw new ParquetFormatException($"a record starts with repetition level {rep[a]}, not 0.");
                    // Up to the start of the record after the last one wanted (a level 0), or the page's end.
                    int end = VectorKernels.IndexOfNthZero(rep[a..], records - starts, out int started);
                    b = end < 0 ? _pageValues : a + end;
                    starts += started;
                }
                first = false;
                if (read) Consume(a, b);
                else SkipEntries(a, b);
                _pageAt = b;
                // A nested record may go on in the next page, unless pages start records (as an offset index promises;
                // the next page read is checked to start with one): then the next page, perhaps skipped, is not read.
                if (b < _pageValues || starts == records && (_maxRepetition == 0 || _pages.Indexed)) break;
            }
        }
        catch (ParquetFormatException e)
        {
            throw new ParquetFormatException($"Column '{Name}': {e.Message}", e);
        }
        catch (Exception e) when (e is InvalidOperationException and not ObjectDisposedException or OverflowException)
        {
            throw new ParquetFormatException($"Column '{Name}': {e.Message}", e);
        }
    }

    /// <summary>
    /// Reads a slice of the chunk (see <see cref="PageReader.UseSlice"/>) holding <paramref name="values"/> values
    /// (null: not known, a nested column's), not the whole chunk's, with the chunk's <paramref name="dictionary"/>
    /// (when it has one): taken before the first data page when <paramref name="dictionaryFirst"/> (the first slice: a
    /// damaged dictionary page fails the read as it fails a whole chunk's), else at the first page encoded by it (a
    /// writer whose dictionary filled up wrote the later pages PLAIN: their slices need none).
    /// </summary>
    public void ReadsSlice(long? values, SharedDictionary? dictionary, bool dictionaryFirst)
    {
        if (values is long known) _valuesLeft = known;
        else _valuesUnknown = true;
        _sharedDictionary = dictionary;
        _dictionaryFirst = dictionaryFirst && dictionary is not null;
    }

    /// <summary>
    /// Passes over the entries a slice's first page starts with (the end of the record before the slice: the page goes
    /// on with it, see <see cref="ChunkPages.Continued"/>), up to the first record starting in it.
    /// </summary>
    public void SkipContinued()
    {
        try
        {
            if (_maxRepetition == 0 || _pageAt != _pageValues) throw new InvalidOperationException("Only a nested slice's first page goes on with a record.");
            if (!TryNextDataPage()) throw new ParquetFormatException("the column chunk ends before its row group does.");
            int at = _rep.AsSpan(0, _pageValues).IndexOf((byte)0);
            if (at <= 0) throw new ParquetFormatException(at == 0 ? "a data page starts a record where it was found to go on with one." : "a data page holds no record's start where it was found to.");
            SkipEntries(0, at);
            _pageAt = at;
        }
        catch (ParquetFormatException e)
        {
            throw new ParquetFormatException($"Column '{Name}': {e.Message}", e);
        }
    }

    /// <summary>The dictionaries this reader loaded (for tests and measurements): 0 or 1, none when it took another slice's.</summary>
    public int DictionariesLoaded { get; private set; }

    /// <summary>Whether this slice's reader took the chunk's shared dictionary (for tests and measurements).</summary>
    public bool TookSharedDictionary { get; private set; }

    /// <summary>
    /// Loads a chunk's dictionary page into this kind's entries, its header checked (see <see cref="SharedDictionary"/>:
    /// the entries are the slices').
    /// </summary>
    internal DictionaryEntries? LoadEntries(Page page)
    {
        DictionaryPageHeader d = page.Header.DictionaryPageHeader ?? throw new ParquetFormatException("a DICTIONARY_PAGE has no dictionary_page_header.");
        if (d.Encoding is not (ParquetEncoding.Plain or ParquetEncoding.PlainDictionary))
            throw new ParquetFormatException($"a dictionary page is encoded with {d.Encoding}, not PLAIN.");
        if (d.NumValues < 0) throw new ParquetFormatException($"a dictionary page has {d.NumValues} values.");
        DictionaryEntries? entries = LoadDictionary(page.Body.Span, d.NumValues);
        DictionariesLoaded++;
        return entries;
    }

    private void UseEntries(DictionaryEntries? entries, bool owned)
    {
        _entries = entries;
        _ownsEntries = owned;
        _hasDictionary = true;
        UseDictionary(entries);
    }

    /// <summary>Takes the slice's shared dictionary, if it has one not taken yet (loaded by the first slice that comes to it).</summary>
    private void TakeSharedDictionary()
    {
        if (_sharedDictionary is not { } shared) return;
        _sharedDictionary = null;
        if (!shared.TryLoad(this, out DictionaryEntries? entries)) return;
        UseEntries(entries, owned: false);
        TookSharedDictionary = true;
    }

    /// <summary>The pages passed over by their headers alone (for tests and measurements).</summary>
    public int SkippedPages => _pages.SkippedPages;

    /// <summary>The data pages read and decompressed (for tests and measurements).</summary>
    public int DataPagesRead => _pages.DataPagesRead;

    /// <summary>Whether long values may stay in the pages they are read from, decompressed, which the batches then hold: where most rows of them are read.</summary>
    public bool SharesPages
    {
        get => _pages.SharesPages;
        set => _pages.SharesPages = value && KeepsValuesInPages;
    }

    /// <summary>Whether the kind has values that can stay in their page.</summary>
    protected virtual bool KeepsValuesInPages => false;

    /// <summary>The block of the page at hand, where it has one of its own.</summary>
    protected Sazanami.Arrow.Interop.SharedBlock? PageBlock => _pages.PageBlock;

    /// <summary>Pages read ahead (see <see cref="PageReader.UseReadAhead"/>).</summary>
    public int PagesReadAhead => _pages.PagesReadAhead;

    /// <summary>
    /// Passes over data pages that lie wholly within a skip of <paramref name="records"/> records by their headers alone,
    /// their bodies neither read nor decompressed: pages whose rows the header gives (a flat column holds one value per
    /// row; a nested column's v2 page counts its rows). Dictionary pages and pages a skip ends inside are left to the
    /// ordinary path. Returns the records passed over.
    /// </summary>
    private int SkipWholePages(int records)
    {
        int skipped = 0;
        // A slice starts at the page holding its first row: what it skips lies in that page.
        if (_pages.Sliced) return 0;
        if (_pages.Indexed)
        {
            // By the offset index: nothing of the page is read. A flat page holds a value per row; a nested page's
            // values are unknown from then on.
            while (skipped < records && _pages.TrySkipByIndex(records - skipped, out long rows))
            {
                skipped += (int)rows;
                if (_maxRepetition > 0) _valuesUnknown = true;
                else if ((_valuesLeft -= rows) < 0)
                    throw new ParquetFormatException("the offset index gives the column chunk more rows than it holds values.");
            }
            return skipped;
        }
        while (skipped < records && _valuesLeft > 0 && _pages.TryPeek(out PageHeader header))
        {
            var (values, rows) = header.Type switch
            {
                PageType.DataPage when header.DataPageHeader is { } v1 && _maxRepetition == 0 => (v1.NumValues, v1.NumValues),
                PageType.DataPageV2 when header.DataPageHeaderV2 is { } v2 => (v2.NumValues, _maxRepetition == 0 ? v2.NumValues : v2.NumRows),
                _ => (-1, -1),
            };
            if (values < 0 || rows < 0 || rows > records - skipped || rows == 0 && values > 0) break;
            if (values > _valuesLeft)
                throw new ParquetFormatException($"a data page holds {values} values, more than the {_valuesLeft} left in the column chunk.");
            _valuesLeft -= values;
            skipped += rows;
            _pages.SkipPeeked();
        }
        return skipped;
    }

    /// <summary>Reads the entries [<paramref name="a"/>, <paramref name="b"/>) of the page: levels kept, slots and values appended.</summary>
    private void Consume(int a, int b)
    {
        int n = b - a;
        if (n == 0) return;
        if (n > RowsOfShortRun && _maxRepetition == 0 && !_keepLevels)
        {
            int run = FromEnd || TakesByteArrays && !_fromDictionary ? RowsOfShortRun : RowsOfRun;
            if (n > run)
            {
                for (; a < b; a += run) Consume(a, Math.Min(a + run, b));
                return;
            }
        }
        if (_keep is not null && ConsumeKept(a, n)) return;
        if (_bitLevels)
        {
            int present = (int)Bits.Count(_defBits.Span, a, n);
            Append(n, present == n ? default : SlotMask.FromBits(_defBits.Span, a, n), present);
            return;
        }
        ReadOnlySpan<byte> def = _maxDefinition == 0 ? default : _def.AsSpan(a, n);
        if (_keepLevels)
        {
            Ensure(ref _batchDef, _batchCount + n);
            Ensure(ref _batchRep, _batchCount + n);
            if (def.IsEmpty) _batchDef.AsSpan(_batchCount, n).Clear();
            else def.CopyTo(_batchDef.AsSpan(_batchCount));
            if (_maxRepetition == 0) _batchRep.AsSpan(_batchCount, n).Clear();
            else _rep.AsSpan(a, n).CopyTo(_batchRep.AsSpan(_batchCount));
            _batchCount += n;
        }

        int slots, valid;
        ReadOnlySpan<byte> mask;
        if (def.IsEmpty)
        {
            slots = valid = n;
            mask = default;
        }
        else if (_slotDef == 0 && _fixedSlotDef < 0)
        {
            // Every entry is a slot (a flat column, or the top of a nested one): count with vector compares, and
            // at a maximum of 1 the levels are the mask themselves.
            byte max = (byte)_maxDefinition;
            slots = n;
            valid = def.Count(max);
            if (valid == n) mask = default;
            else if (max == 1) mask = def;
            else
            {
                Ensure(ref _mask, n);
                for (int i = 0; i < n; i++) _mask[i] = def[i] == max ? (byte)1 : (byte)0;
                mask = _mask.AsSpan(0, n);
            }
            if (_rejectNulls && valid != slots) throw new ParquetFormatException("a map key is null.");
        }
        else if (_fixedSlotDef < 0)
        {
            // Entries at the slot level or deeper are slots, those at the maximum valid: branch-free (a list's items
            // and its empty or null lists come mixed). The mask byte of an entry that is no slot is overwritten.
            Ensure(ref _mask, n);
            Span<byte> bytes = _mask.AsSpan(0, n);
            (slots, valid) = Slots(def, bytes, _maxDefinition, _slotDef);
            mask = valid == slots ? default : bytes[..slots];
            if (_rejectNulls && valid != slots) throw new ParquetFormatException("a map key is null.");
        }
        else
        {
            byte max = (byte)_maxDefinition;
            Ensure(ref _mask, n);
            slots = 0;
            valid = 0;
            for (int i = 0; i < n; i++)
            {
                int d = def[i];
                if (d >= _slotDef)
                {
                    byte present = d == max ? (byte)1 : (byte)0;
                    _mask[slots++] = present;
                    valid += present;
                }
                else if (_fixedSlotDef >= 0 && d >= _fixedSlotDef && d < _fixedElementDef)
                {
                    // A null or empty fixed-size list still holds its items: null placeholders.
                    Ensure(ref _mask, checked(slots + _fixedSize + (n - i)));
                    _mask.AsSpan(slots, _fixedSize).Clear();
                    slots += _fixedSize;
                }
            }
            mask = valid == slots ? default : _mask.AsSpan(0, slots);
            if (_rejectNulls && valid != slots) throw new ParquetFormatException("a map key is null.");
        }
        Append(slots, mask, valid);

        // The slots among entries (levels at slotDef or deeper) and the valid ones (at max): their mask bytes, branch-free
        // (a list's items and its empty or null lists come mixed); the byte of an entry that is no slot is overwritten.
        static (int Slots, int Valid) Slots(ReadOnlySpan<byte> def, Span<byte> mask, int max, int slotDef)
        {
            int slots = 0, valid = 0;
            for (int i = 0; i < def.Length; i++)
            {
                int d = def[i], present = d == max ? 1 : 0;
                mask[slots] = (byte)present;
                valid += present;
                slots += d >= slotDef ? 1 : 0;
            }
            return (slots, valid);
        }
    }

    /// <summary>
    /// Reads the entries [<paramref name="a"/>, +<paramref name="n"/>) of a flat leaf, appending the rows kept only:
    /// none, skipped as a skip would; some, their values picked from the page's (dictionary indices, byte arrays,
    /// fixed-width PLAIN values, or PLAIN byte arrays copied to scratch) and appended as the encoding's own. Returns
    /// false when every row is kept (read as usual). Values not kept are not looked at (UTF-8 is checked on the kept).
    /// </summary>
    private bool ConsumeKept(int a, int n)
    {
        int words = Masks.Words(n);
        _keepBits.Reserve(words);
        Masks.Load(MemoryMarshal.AsBytes(_keep.AsSpan()), _keepAt, n, _keepBits.Span);
        _keepAt += n;
        ReadOnlySpan<ulong> keep = _keepBits.AsSpan(0, words);
        int kept = Masks.Count(keep);
        if (kept == n) return false;
        if (kept == 0)
        {
            SkipEntries(a, a + n);
            return true;
        }

        // The slots' validity (empty: all valid), and that of the slots kept.
        ReadOnlySpan<ulong> valid = default;
        int present = n;
        if (_maxDefinition > 0)
        {
            _validBits.Reserve(words);
            Span<ulong> bits = _validBits.AsSpan(0, words);
            if (_bitLevels) Masks.Load(_defBits.Span, a, n, bits);
            else
            {
                // A flat leaf's levels are 0 or 1: the bytes are the mask.
                SlotMask levels = _def.AsSpan(a, n);
                for (int w = 0; w < words; w++) bits[w] = w < words - 1 || (n & 63) == 0 ? levels.Word(w << 6) : levels.PartialWord(w << 6, n & 63);
            }
            present = Masks.Count(bits);
            if (present != n) valid = bits;
        }
        int keptValid = kept;
        SlotMask keptMask = default;
        if (!valid.IsEmpty)
        {
            _keptValidity.Reserve(Masks.Words(kept));
            keptValid = MaskCompact.Bits(valid, keep, n, _keptValidity.Span);
            if (keptValid != kept) keptMask = SlotMask.FromBits(MemoryMarshal.AsBytes(_keptValidity.Span), 0, kept);
        }

        if (_fromDictionary)
        {
            _keptStarts.Reserve(keptValid);
            MaskCompact.Values(ReadIndices(present), keep, valid, n, _keptStarts.Span);
            AppendFromDictionary(kept, keptMask, _keptStarts.AsSpan(0, keptValid));
        }
        else if (_fromArrays)
        {
            AppendKeptByteArrays(kept, keptMask, keptValid, _arrayData.Span, _starts.AsSpan(_arrayAt, present), _lengths.AsSpan(_arrayAt, present), keep, valid, n);
            _arrayAt += present;
        }
        else if (_other) throw new InvalidOperationException($"Column '{Name}' cannot keep rows of its page's encoding.");
        else if (Leaf.Element.Type == ParquetType.ByteArray)
        {
            ReadOnlySpan<byte> values = _values.Span;
            _plainStarts.Reserve(present);
            _plainLengths.Reserve(present);
            LeafReaders.ParsePlain(values, ref _valuePosition, _plainStarts.AsSpan(0, present), _plainLengths.AsSpan(0, present), int.MaxValue);
            AppendKeptByteArrays(kept, keptMask, keptValid, values, _plainStarts.AsSpan(0, present), _plainLengths.AsSpan(0, present), keep, valid, n);
        }
        else
        {
            int width = Leaf.Element.Type switch
            {
                ParquetType.Int32 or ParquetType.Float => 4,
                ParquetType.Int64 or ParquetType.Double => 8,
                ParquetType.Int96 => 12,
                _ => Leaf.Element.TypeLength!.Value,
            };
            ReadOnlySpan<byte> values = _values.Span;
            if ((long)present * width > values.Length - _valuePosition) throw new ParquetFormatException($"the page holds fewer values than its {present} present ones.");
            Ensure(ref _keptValues, keptValid * width);
            MaskCompact.Values(values.Slice(_valuePosition, present * width), width, keep, valid, n, _keptValues.Span);
            _valuePosition += present * width;
            int position = 0;
            AppendPlain(kept, keptMask, keptValid, _keptValues.AsSpan(0, keptValid * width), ref position);
        }
        return true;
    }

    /// <summary>
    /// Appends the kept ones of byte arrays (a start and length per valid slot): as byte arrays where the kind takes
    /// them, else rewritten as PLAIN values (a length, then the bytes) in scratch.
    /// </summary>
    private void AppendKeptByteArrays(int kept, SlotMask keptMask, int keptValid, ReadOnlySpan<byte> data, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths,
        ReadOnlySpan<ulong> keep, ReadOnlySpan<ulong> valid, int n)
    {
        _keptStarts.Reserve(keptValid);
        _keptLengths.Reserve(keptValid);
        Span<int> keptStarts = _keptStarts.AsSpan(0, keptValid), keptLengths = _keptLengths.AsSpan(0, keptValid);
        MaskCompact.Values(starts, keep, valid, n, keptStarts);
        MaskCompact.Values(lengths, keep, valid, n, keptLengths);
        if (TakesByteArrays)
        {
            AppendByteArrays(kept, keptMask, data, keptStarts, keptLengths);
            return;
        }
        long bytes = 4L * keptValid;
        foreach (int length in keptLengths) bytes += length;
        Ensure(ref _keptValues, checked((int)bytes));
        Span<byte> plain = _keptValues.AsSpan(0, (int)bytes);
        int at = 0;
        for (int i = 0; i < keptValid; i++)
        {
            BinaryPrimitives.WriteInt32LittleEndian(plain[at..], keptLengths[i]);
            data.Slice(keptStarts[i], keptLengths[i]).CopyTo(plain[(at + 4)..]);
            at += 4 + keptLengths[i];
        }
        int position = 0;
        AppendPlain(kept, keptMask, keptValid, plain, ref position);
    }

    /// <summary>Appends <paramref name="slots"/> slots, <paramref name="valid"/> of them with values, from the page's encoding.</summary>
    private void Append(int slots, SlotMask mask, int valid)
    {
        if (slots == 0) return;
        if (_other) AppendOther(slots, mask, valid);
        else if (_fromArrays)
        {
            AppendByteArrays(slots, mask, _arrayData.Span, _starts.AsSpan(_arrayAt, valid), _lengths.AsSpan(_arrayAt, valid));
            _arrayAt += valid;
        }
        else if (_fromDictionary)
        {
            AppendFromDictionary(slots, mask, ReadIndices(valid));
        }
        else AppendPlain(slots, mask, valid, _values.Span, ref _valuePosition);
    }

    private void SkipEntries(int a, int b)
    {
        int n = b - a;
        int valid = _maxDefinition == 0 ? n : _bitLevels ? (int)Bits.Count(_defBits.Span, a, n) : _def.AsSpan(a, n).Count((byte)_maxDefinition);
        if (valid == 0) return;
        if (_other) SkipOther(valid);
        else if (_fromArrays) _arrayAt += valid;
        else if (_fromDictionary) SkipIndices(valid);
        else SkipPlain(valid, _values.Span, ref _valuePosition);
    }

    /// <summary>
    /// Checks, at the end of a row group, that the chunk's values (by its metadata) were all read. Bytes after them
    /// are not parsed: a padded chunk range (PARQUET-816) reaches into the next chunk.
    /// </summary>
    public void Finish()
    {
        if (_pageAt != _pageValues || !_valuesUnknown && _valuesLeft != 0 || _valuesUnknown && _pages.HasMore)
            throw new ParquetFormatException($"Column '{Name}' holds more values than its row group has rows.");
    }

    private bool TryNextDataPage()
    {
        while (true)
        {
            if (_dictionaryFirst)
            {
                _dictionaryFirst = false;
                TakeSharedDictionary();
            }
            if (_valuesLeft == 0 && !_valuesUnknown || !_pages.TryNext(out Page page)) return false;
            PageHeader header = page.Header;
            switch (header.Type)
            {
                case PageType.DictionaryPage:
                {
                    if (_hasDictionary) throw new ParquetFormatException("the column chunk has a second dictionary page.");
                    UseEntries(LoadEntries(page), owned: true);
                    continue;
                }
                case PageType.DataPage:
                {
                    DataPageHeader h = header.DataPageHeader ?? throw new ParquetFormatException("a DATA_PAGE has no data_page_header.");
                    if (h.NumValues == 0) continue;
                    BeginPage(h.NumValues, page.Body, h.Encoding, h.RepetitionLevelEncoding, h.DefinitionLevelEncoding, v2: null);
                    return true;
                }
                case PageType.DataPageV2:
                {
                    DataPageHeaderV2 h = header.DataPageHeaderV2!;
                    if (h.NumValues == 0) continue;
                    BeginPage(h.NumValues, page.Body, h.Encoding, ParquetEncoding.Rle, ParquetEncoding.Rle, h);
                    return true;
                }
                default:
                    continue; // index pages, unknown page types
            }
        }
    }

    private void BeginPage(int count, ReadOnlyMemory<byte> body, ParquetEncoding encoding, ParquetEncoding repetitionEncoding,
        ParquetEncoding definitionEncoding, DataPageHeaderV2? v2)
    {
        if (count < 0 || !_valuesUnknown && count > _valuesLeft)
            throw new ParquetFormatException($"a data page holds {count} values, more than the {_valuesLeft} left in the column chunk.");
        _valuesLeft -= count;
        ReadOnlySpan<byte> span = body.Span;
        int position = 0;
        if (v2 is not null)
        {
            if (_maxRepetition > 0) DecodeLevels(span[..v2.RepetitionLevelsByteLength], ref _rep, count, _repetitionBits, _maxRepetition, "repetition");
            if (_bitLevels) DecodeLevelBits(span.Slice(v2.RepetitionLevelsByteLength, v2.DefinitionLevelsByteLength), count);
            else if (_maxDefinition > 0) DecodeLevels(span.Slice(v2.RepetitionLevelsByteLength, v2.DefinitionLevelsByteLength), ref _def, count, _definitionBits, _maxDefinition, "definition");
            position = v2.RepetitionLevelsByteLength + v2.DefinitionLevelsByteLength;
        }
        else
        {
            // Data page v1: repetition levels, then definition levels, each RLE (after a 4-byte length) or BIT_PACKED.
            if (_maxRepetition > 0) position = LevelsV1(span, position, repetitionEncoding, ref _rep, count, _repetitionBits, _maxRepetition, "repetition");
            if (_bitLevels) position = LevelBitsV1(span, position, definitionEncoding, count);
            else if (_maxDefinition > 0) position = LevelsV1(span, position, definitionEncoding, ref _def, count, _definitionBits, _maxDefinition, "definition");
        }
        int valid = _maxDefinition == 0 ? count : _bitLevels ? _defBitsSet : _def.AsSpan(0, count).Count((byte)_maxDefinition);
        // A page read by the offset index must hold the rows it says: skipped pages were counted by it.
        if (_pages.IndexedRows is long expected)
        {
            long rows = _maxRepetition == 0 ? count : _rep.AsSpan(0, count).Count((byte)0);
            if (rows != expected) throw new ParquetFormatException($"a data page holds {rows} rows; the offset index says {expected}.");
            // A slice's page found by its levels may go on with a record (a page that starts none always does).
            if (_maxRepetition > 0 && _pages.SliceContinued is bool continued && (_rep[0] != 0) != continued)
                throw new ParquetFormatException(continued ? "a data page starts a record where it was found to go on with one." : "a data page goes on with a record where it was found to start one.");
        }

        _values = body[position..];
        _valuePosition = 0;
        _pageValues = count;
        _pageAt = 0;
        _other = false;
        _fromDictionary = false;
        _fromArrays = false;
        switch (encoding)
        {
            case ParquetEncoding.Plain:
                break;
            case ParquetEncoding.PlainDictionary or ParquetEncoding.RleDictionary:
                if (!_hasDictionary) TakeSharedDictionary();
                if (!_hasDictionary) throw new ParquetFormatException("a dictionary-encoded page comes without a dictionary page.");
                BeginIndices(valid);
                _fromDictionary = true;
                break;
            case ParquetEncoding.DeltaLengthByteArray or ParquetEncoding.DeltaByteArray when TakesByteArrays && Leaf.Element.Type == ParquetType.ByteArray:
                BeginByteArrays(_values, encoding == ParquetEncoding.DeltaByteArray, valid);
                _fromArrays = true;
                break;
            case ParquetEncoding.DeltaBinaryPacked or ParquetEncoding.DeltaLengthByteArray or ParquetEncoding.DeltaByteArray or ParquetEncoding.ByteStreamSplit:
                _values = Transcode(encoding, _values.Span, valid);
                break;
            default:
                if (!BeginOtherEncoding(encoding, _values.Span, valid))
                    throw new ParquetFormatException($"pages encoded with {encoding} are not supported.");
                _other = true;
                break;
        }
    }

    private static int LevelsV1(ReadOnlySpan<byte> span, int position, ParquetEncoding encoding, ref NativeScratch<byte> levels, int count, int bits, int max, string what)
    {
        ReadOnlySpan<byte> rest = span[position..];
        if (encoding == ParquetEncoding.Rle)
        {
            if (rest.Length < 4) throw new ParquetFormatException($"a page is too short for its {what} levels.");
            int length = BinaryPrimitives.ReadInt32LittleEndian(rest);
            if (length < 0 || length > rest.Length - 4) throw new ParquetFormatException($"{what} levels of {length} bytes run past the page.");
            DecodeLevels(rest.Slice(4, length), ref levels, count, bits, max, what);
            return position + 4 + length;
        }
        if (encoding == ParquetEncoding.BitPacked)
        {
            long length = BitUnpacking.Bytes(count, bits);
            if (length > rest.Length) throw new ParquetFormatException($"BIT_PACKED {what} levels run past the page.");
            Ensure(ref levels, count);
            BitUnpackingMsb.Unpack(rest, 0, bits, levels.AsSpan(0, count));
            CheckLevels(levels.AsSpan(0, count), max, what);
            return position + (int)length;
        }
        throw new ParquetFormatException($"{what} levels are encoded with {encoding}.");
    }

    /// <summary>Definition levels (0 or 1, at bit width 1) into <see cref="_defBits"/>.</summary>
    private void DecodeLevelBits(ReadOnlySpan<byte> encoded, int count)
    {
        // Slack after the bits: words are read 8 bytes at a time.
        EnsureBits(count);
        if (RleBitPackedDecoder.ReadAllBits(encoded, _defBits.Span, count, out long set) != count)
            throw new ParquetFormatException($"the page has fewer definition levels than its {count} values.");
        _defBitsSet = (int)set;
    }

    private void EnsureBits(int count) => _defBits.Reserve((count + 7) / 8 + 16);

    /// <summary>Data page v1 definition levels of a flat optional leaf, as bits: RLE (after a 4-byte length) or the deprecated BIT_PACKED.</summary>
    private int LevelBitsV1(ReadOnlySpan<byte> span, int position, ParquetEncoding encoding, int count)
    {
        if (encoding == ParquetEncoding.Rle)
        {
            ReadOnlySpan<byte> rest = span[position..];
            if (rest.Length < 4) throw new ParquetFormatException("a page is too short for its definition levels.");
            int length = BinaryPrimitives.ReadInt32LittleEndian(rest);
            if (length < 0 || length > rest.Length - 4) throw new ParquetFormatException($"definition levels of {length} bytes run past the page.");
            DecodeLevelBits(rest.Slice(4, length), count);
            return position + 4 + length;
        }
        // BIT_PACKED (most significant bit first, rare): as bytes, then into bits.
        int end = LevelsV1(span, position, encoding, ref _def, count, 1, 1, "definition");
        EnsureBits(count);
        _defBits.AsSpan(0, (count + 7) / 8).Clear();
        for (int i = 0; i < count; i++) _defBits[i >> 3] |= (byte)(_def[i] << (i & 7));
        _defBitsSet = (int)Bits.Count(_defBits.Span, 0, count);
        return end;
    }

    private static void DecodeLevels(ReadOnlySpan<byte> encoded, ref NativeScratch<byte> levels, int count, int bits, int max, string what)
    {
        Ensure(ref levels, count);
        var decoder = new RleBitPackedDecoder(encoded, bits);
        if (decoder.Read(levels.AsSpan(0, count)) != count) throw new ParquetFormatException($"the page has fewer {what} levels than its {count} values.");
        CheckLevels(levels.AsSpan(0, count), max, what);
    }

    private static void CheckLevels(ReadOnlySpan<byte> levels, int max, string what)
    {
        if (max >= byte.MaxValue) return;
        int at = levels.IndexOfAnyInRange((byte)(max + 1), byte.MaxValue);
        if (at >= 0) throw new ParquetFormatException($"a {what} level {levels[at]} exceeds the maximum {max}.");
    }

    // Room for length bytes, those it holds kept.
    private static void Ensure(ref NativeScratch<byte> buffer, int length) => buffer.Grow(length, buffer.Capacity);

    /// <summary>
    /// The values of a page in one of the encodings decoded here, whole and into PLAIN layout (a buffer the next
    /// page reuses), so that every kind reads them as PLAIN: nulls, conversions, views, skips alike.
    /// </summary>
    private ReadOnlyMemory<byte> Transcode(ParquetEncoding encoding, ReadOnlySpan<byte> encoded, int valid)
    {
        ParquetType? physical = Leaf.Element.Type;
        switch (encoding, physical)
        {
            case (ParquetEncoding.DeltaBinaryPacked, ParquetType.Int32):
            {
                Span<byte> plain = TranscodeBuffer(valid, 4);
                DeltaBinaryPacked.Decode(encoded, MemoryMarshal.Cast<byte, int>(plain), DeltaScratch, toEnd: false);
                return _transcoded!.Memory[..plain.Length];
            }
            case (ParquetEncoding.DeltaBinaryPacked, ParquetType.Int64):
            {
                Span<byte> plain = TranscodeBuffer(valid, 8);
                DeltaBinaryPacked.Decode(encoded, MemoryMarshal.Cast<byte, long>(plain), DeltaScratch, toEnd: false);
                return _transcoded!.Memory[..plain.Length];
            }
            case (ParquetEncoding.DeltaLengthByteArray, ParquetType.ByteArray):
                return ByteArrays(encoded, valid, prefixed: false, fixedLength: 0);
            case (ParquetEncoding.DeltaByteArray, ParquetType.ByteArray):
                return ByteArrays(encoded, valid, prefixed: true, fixedLength: 0);
            case (ParquetEncoding.DeltaByteArray, ParquetType.FixedLenByteArray):
                return ByteArrays(encoded, valid, prefixed: true, fixedLength: Leaf.Element.TypeLength ?? 0);
            case (ParquetEncoding.ByteStreamSplit, ParquetType.Float or ParquetType.Int32):
                return Split(encoded, valid, 4);
            case (ParquetEncoding.ByteStreamSplit, ParquetType.Double or ParquetType.Int64):
                return Split(encoded, valid, 8);
            case (ParquetEncoding.ByteStreamSplit, ParquetType.FixedLenByteArray):
                return Split(encoded, valid, Leaf.Element.TypeLength ?? 0);
            default:
                throw new ParquetFormatException($"{physical} values cannot be encoded with {encoding}.");
        }
    }

    /// <summary>
    /// BYTE_STREAM_SPLIT values of <paramref name="width"/> bytes as PLAIN: the page's bytes are <paramref name="width"/>
    /// streams of equal length (no padding), as many values as that length, at least the present ones.
    /// </summary>
    private ReadOnlyMemory<byte> Split(ReadOnlySpan<byte> encoded, int valid, int width)
    {
        if (width <= 0 || encoded.Length % width != 0)
            throw new ParquetFormatException($"a BYTE_STREAM_SPLIT page of {encoded.Length} bytes does not split into streams of {width}-byte values.");
        if (encoded.Length / width < valid)
            throw new ParquetFormatException($"a BYTE_STREAM_SPLIT page holds {encoded.Length / width} values, fewer than the {valid} present.");
        Span<byte> plain = TranscodeBuffer(valid, width);
        ByteStreamSplit.Decode(encoded, width, valid, plain);
        return _transcoded!.Memory[..plain.Length];
    }

    /// <summary>
    /// DELTA_LENGTH_BYTE_ARRAY or DELTA_BYTE_ARRAY values as data, starts and lengths, for kinds that take them: the
    /// page's own bytes for DELTA_LENGTH_BYTE_ARRAY (no copy), the values put together for DELTA_BYTE_ARRAY.
    /// </summary>
    private void BeginByteArrays(ReadOnlyMemory<byte> encoded, bool prefixed, int valid)
    {
        _lengths.Reserve(valid);
        _starts.Reserve(valid);
        if (prefixed) _prefixes.Reserve(valid);
        Span<int> lengths = _lengths.AsSpan(0, valid), starts = _starts.AsSpan(0, valid), prefixes = prefixed ? _prefixes.AsSpan(0, valid) : default;
        DeltaByteArrays.Sections sections = DeltaByteArrays.Read(encoded.Span, prefixed, prefixes, lengths, DeltaScratch);
        ReadOnlyMemory<byte> data = encoded.Slice(sections.DataStart, (int)sections.DataBytes);
        if (!prefixed)
        {
            DeltaByteArrays.Starts(lengths, starts);
            _arrayData = data;
        }
        else
        {
            long bytes = DeltaByteArrays.ValuesLength(prefixes, lengths);
            Span<byte> values = TranscodeBuffer(bytes + DeltaByteArrays.Slack, 1);
            DeltaByteArrays.WriteValues(data.Span, prefixes, lengths, values, starts);
            _arrayData = _transcoded!.Memory[..(int)bytes];
        }
        _arrayAt = 0;
    }

    /// <summary>DELTA_LENGTH_BYTE_ARRAY or DELTA_BYTE_ARRAY values as PLAIN BYTE_ARRAY (or FIXED_LEN_BYTE_ARRAY when <paramref name="fixedLength"/> is set).</summary>
    private ReadOnlyMemory<byte> ByteArrays(ReadOnlySpan<byte> encoded, int valid, bool prefixed, int fixedLength)
    {
        _lengths.Reserve(valid);
        if (prefixed) _prefixes.Reserve(valid);
        Span<int> lengths = _lengths.AsSpan(0, valid), prefixes = prefixed ? _prefixes.AsSpan(0, valid) : default;
        DeltaByteArrays.Sections sections = DeltaByteArrays.Read(encoded, prefixed, prefixes, lengths, DeltaScratch);
        Span<byte> plain = TranscodeBuffer(DeltaByteArrays.PlainLength(prefixes, lengths, fixedLength), 1);
        DeltaByteArrays.WritePlain(encoded.Slice(sections.DataStart, (int)sections.DataBytes), prefixes, lengths, plain, fixedLength);
        return _transcoded!.Memory[..plain.Length];
    }

    /// <summary>The transcoding buffer, room for <paramref name="count"/> values of <paramref name="width"/> bytes.</summary>
    private Span<byte> TranscodeBuffer(long count, int width)
    {
        long bytes = count * width;
        if (bytes > Array.MaxLength) throw new ParquetFormatException($"a page of {count} values is too large to decode.");
        _transcoded ??= new NativeByteBuffer(0, pooled: true);
        _transcoded.EnsureCapacity(bytes);
        return _transcoded.Span[..(int)bytes];
    }

    private Span<ulong> DeltaScratch
    {
        get
        {
            _deltaScratch.Reserve(DeltaBinaryPacked.Chunk);
            return _deltaScratch.AsSpan(0, DeltaBinaryPacked.Chunk);
        }
    }

    /// <summary>
    /// The indices decoded at once at least (fewer at a page's end): rows selected in short runs do not start the
    /// decoder for each of them. Rows selected in runs close to each other want more of them, runs far apart fewer
    /// (measured on one thread against a whole page at once: runs of 1 to 10 rows 200 apart 1.08 times as long with
    /// 1024, 1.04 with 2048, 1.01 with 4096; 5000 apart 0.52, 0.60, 0.71).
    /// </summary>
    internal const int IndicesAtOnce = 2048;

    /// <summary>
    /// A page of <paramref name="valid"/> dictionary indices starts. They are decoded as they are read, not all at once:
    /// a chunk may be one page, whose indices as integers no cache near the thread would hold (written out, and read
    /// back from memory).
    /// </summary>
    private void BeginIndices(int valid)
    {
        (_indexAt, _indexEnd, _indicesLeft, _indexPlace) = (0, 0, valid, default);
        if (valid == 0) return;
        if (_values.IsEmpty) throw new ParquetFormatException("a dictionary-encoded page has no bit width.");
        _ = new RleBitPackedDecoder(_values.Span[1..], _values.Span[0]); // refuses a damaged bit width
    }

    /// <summary>The page's next <paramref name="count"/> dictionary indices, checked against the dictionary; valid until the next call.</summary>
    private ReadOnlySpan<int> ReadIndices(int count)
    {
        if (count > _indexEnd - _indexAt) DecodeIndices(count);
        _indexAt += count;
        return _indices.AsSpan(_indexAt - count, count);
    }

    /// <summary>
    /// Passes over the page's next <paramref name="count"/> dictionary indices: they must be there, but those not decoded
    /// yet are not checked against the dictionary (as those of a page skipped whole are not).
    /// </summary>
    private void SkipIndices(int count)
    {
        if (count <= _indexEnd - _indexAt)
        {
            _indexAt += count;
            return;
        }
        count -= _indexEnd - _indexAt;
        _indexAt = _indexEnd;
        RleBitPackedDecoder decoder = Indices();
        if (count > _indicesLeft || decoder.Skip(count) != count) throw FewerIndices();
        _indicesLeft -= count;
        _indexPlace = decoder.At;
    }

    // Makes the next count indices the first of the scratch, after those left of it.
    private void DecodeIndices(int count)
    {
        int kept = _indexEnd - _indexAt, more = Math.Min(Math.Max(count, IndicesAtOnce) - kept, _indicesLeft);
        if (kept + more < count) throw FewerIndices();
        if (_indexAt > 0 && kept > 0) _indices.AsSpan(_indexAt, kept).CopyTo(_indices.Span);
        _indices.Grow(kept + more, kept);
        (_indexAt, _indexEnd) = (0, kept);
        Span<int> indices = _indices.AsSpan(kept, more);
        RleBitPackedDecoder decoder = Indices();
        if (decoder.Read(indices) != more) throw FewerIndices();
        uint entries = (uint)DictionaryCount;
        if (VectorKernels.MaxUnsigned(indices) >= entries)
        {
            foreach (int index in indices)
            {
                if ((uint)index >= entries) throw new ParquetFormatException($"a dictionary index {index} is beyond the {entries} entries.");
            }
        }
        _indexEnd += more;
        _indicesLeft -= more;
        _indexPlace = decoder.At;
    }

    private RleBitPackedDecoder Indices() => new(_values.Span[1..], _values.Span[0], _indexPlace);

    private static ParquetFormatException FewerIndices() => new("the page has fewer dictionary indices than values.");

    /// <summary>
    /// Gives the page reader's buffers back once the chunk is read, rather than when the row group is done: buffers
    /// held by finished columns of every row group in flight outgrow the last-level cache, and the units still
    /// decoding then get cold ones (measured: flat 16 threads −9 %).
    /// </summary>
    public void ReleasePages()
    {
        _pages.Dispose();
        _transcoded?.Release();
        _transcoded = null;
        _lengths.Dispose();
        _prefixes.Dispose();
        _starts.Dispose();
        _arrayData = default;
    }

    public virtual void Dispose()
    {
        if (_ownsEntries) _entries?.Dispose();
        _entries = null;
        ReleasePages();
        _mask.Dispose();
        _def.Dispose();
        _rep.Dispose();
        _batchDef.Dispose();
        _batchRep.Dispose();
        _defBits.Dispose();
        _maskBytes.Dispose();
        _keptValues.Dispose();
        _indices.Dispose();
        _keptStarts.Dispose();
        _keptLengths.Dispose();
        _plainStarts.Dispose();
        _plainLengths.Dispose();
        _keepBits.Dispose();
        _validBits.Dispose();
        _keptValidity.Dispose();
        _deltaScratch.Dispose();
        _keep = null;
        Builder.Dispose();
    }
}
