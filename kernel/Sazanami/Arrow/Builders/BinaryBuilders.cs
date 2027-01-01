using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using System.Text;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Blocks;

namespace Kaminari.Sazanami.Arrow.Builders;

/// <summary>A builder of strings or binaries that takes values as bytes, whatever its layout.</summary>
internal interface IBytesBuilder
{
    void Append(ReadOnlySpan<byte> value);

    /// <summary>
    /// Room for a value of at most <paramref name="maxBytes"/> bytes, written in place by the caller (a decoder) and
    /// appended by <see cref="EndValue"/> with its length; nothing else is appended in between.
    /// </summary>
    Span<byte> BeginValue(int maxBytes);

    /// <summary>Appends the value written into <see cref="BeginValue"/>'s room, of <paramref name="length"/> bytes.</summary>
    void EndValue(int length);

    /// <summary>Gives <see cref="BeginValue"/>'s room back without appending (the caller appends something else).</summary>
    void CancelValue();
}

/// <summary>Utf8 / Binary with 32-bit offsets.</summary>
internal sealed unsafe class NativeBinaryBuilder : NativeColumnBuilder, IBytesBuilder
{
    private NativeGrowBuffer _offsets;
    private NativeGrowBuffer _data;

    public NativeBinaryBuilder(IArrowType type) : base(type) => _offsets.Append(0);

    /// <summary>Bytes of value data appended to the current batch.</summary>
    public long DataLength => _data.Length;

    protected override void ReserveValues(long slots, long dataBytes)
    {
        _offsets.EnsureAdditional(slots * sizeof(int));
        _data.EnsureAdditional(dataBytes);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Append(ReadOnlySpan<byte> value)
    {
        _data.Append(value);
        AppendOffset();
        MarkValid();
    }

    /// <summary>Appends text, encoded as UTF-8 straight into the value buffer (lone surrogates become U+FFFD).</summary>
    public void AppendUtf8(ReadOnlySpan<char> text)
    {
        long start = _data.Length;
        int most = System.Text.Encoding.UTF8.GetMaxByteCount(text.Length);
        byte* at = _data.Reserve(most);
        int written = System.Text.Encoding.UTF8.GetBytes(text, new Span<byte>(at, most));
        _data.SetLength(start + written);
        AppendOffset();
        MarkValid();
    }

    private long _begun;

    public Span<byte> BeginValue(int maxBytes)
    {
        _begun = _data.Length;
        return new Span<byte>(_data.Reserve(maxBytes), maxBytes);
    }

    public void CancelValue() => _data.SetLength(_begun);

    public void EndValue(int length)
    {
        _data.SetLength(_begun + length);
        AppendOffset();
        MarkValid();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void AppendOffset()
    {
        long end = _data.Length;
        if (end > int.MaxValue) ThrowTooLarge();
        _offsets.Append((int)end);
    }

    private static void ThrowTooLarge() =>
        throw new InvalidOperationException("A string or binary column exceeds 2 GB in one batch; use a smaller batch size.");

    public override void AppendNull()
    {
        AppendOffset();
        MarkNull();
    }

    /// <summary>Appends <paramref name="count"/> null slots.</summary>
    public void AppendNulls(int count)
    {
        for (int i = 0; i < count; i++) AppendOffset();
        MarkNulls(count);
    }

    /// <summary>
    /// Appends one slot per row: the values are <paramref name="source"/>[<paramref name="starts"/>[j] ..
    /// +<paramref name="lengths"/>[j]] in order, one per byte of <paramref name="mask"/> that is not zero (nulls where it
    /// is zero; every row a value when <paramref name="mask"/> is empty); <paramref name="totalBytes"/> is their sum.
    /// </summary>
    public void AppendValues(ReadOnlySpan<byte> source, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths, ReadOnlySpan<byte> mask, long totalBytes)
    {
        int rows = mask.IsEmpty ? starts.Length : mask.Length;
        if (_data.Length + totalBytes > int.MaxValue) ThrowTooLarge();
        _data.EnsureAdditional(totalBytes);
        var offsets = (int*)_offsets.Reserve((long)rows * sizeof(int));
        fixed (byte* from = source)
        {
            for (int i = 0, j = 0; i < rows; i++)
            {
                if (mask.IsEmpty || mask[i] != 0)
                {
                    int length = lengths[j];
                    Buffer.MemoryCopy(from + starts[j], _data.Reserve(length), length, length);
                    j++;
                }
                offsets[i] = (int)_data.Length;
            }
        }
        if (mask.IsEmpty) MarkValid(rows);
        else MarkMask(mask);
    }

    public override void AppendDefault()
    {
        AppendOffset();
        MarkValid();
    }

    public override NativeCArray* Export(NativeBatchExport export)
    {
        long nulls = NullCount;
        nint validity = Validity.Detach(export);
        var a = export.NewArray(Length, nulls, [validity, export.Ptr(ref _offsets), export.Ptr(ref _data)], []);
        Length = 0;
        _offsets.Append(0);
        return a;
    }

    protected override void FreeBuffers()
    {
        _offsets.Free();
        _data.Free();
    }
}

/// <summary>LargeUtf8 / LargeBinary: 64-bit offsets.</summary>
internal sealed unsafe class NativeLargeBinaryBuilder : NativeColumnBuilder, IBytesBuilder
{
    private NativeGrowBuffer _offsets;
    private NativeGrowBuffer _data;

    public NativeLargeBinaryBuilder(IArrowType type) : base(type) => _offsets.Append(0L);

    protected override void ReserveValues(long slots, long dataBytes)
    {
        _offsets.EnsureAdditional(slots * sizeof(long));
        _data.EnsureAdditional(dataBytes);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Append(ReadOnlySpan<byte> value)
    {
        _data.Append(value);
        _offsets.Append(_data.Length);
        MarkValid();
    }

    /// <summary>Appends text, encoded as UTF-8 straight into the value buffer (lone surrogates become U+FFFD).</summary>
    public void AppendUtf8(ReadOnlySpan<char> text)
    {
        long start = _data.Length;
        int most = System.Text.Encoding.UTF8.GetMaxByteCount(text.Length);
        byte* at = _data.Reserve(most);
        int written = System.Text.Encoding.UTF8.GetBytes(text, new Span<byte>(at, most));
        _data.SetLength(start + written);
        _offsets.Append(_data.Length);
        MarkValid();
    }

    private long _begun;

    public Span<byte> BeginValue(int maxBytes)
    {
        _begun = _data.Length;
        return new Span<byte>(_data.Reserve(maxBytes), maxBytes);
    }

    public void CancelValue() => _data.SetLength(_begun);

    public void EndValue(int length)
    {
        _data.SetLength(_begun + length);
        _offsets.Append(_data.Length);
        MarkValid();
    }

    public override void AppendNull()
    {
        _offsets.Append(_data.Length);
        MarkNull();
    }

    public override void AppendDefault()
    {
        _offsets.Append(_data.Length);
        MarkValid();
    }

    public override NativeCArray* Export(NativeBatchExport export)
    {
        long nulls = NullCount;
        nint validity = Validity.Detach(export);
        var a = export.NewArray(Length, nulls, [validity, export.Ptr(ref _offsets), export.Ptr(ref _data)], []);
        Length = 0;
        _offsets.Append(0L);
        return a;
    }

    protected override void FreeBuffers()
    {
        _offsets.Free();
        _data.Free();
    }
}

/// <summary>
/// Utf8View / BinaryView: a 16-byte view per slot (the length; up to 12 bytes inline, else a 4-byte prefix, the
/// data buffer's index and the offset in it) over data buffers. Long values appended go to a data buffer of the
/// batch (a new one before an offset would pass 2 GB); callers may also add buffers of their own (a dictionary's bytes,
/// copied by <see cref="AddBuffer"/> or shared by <see cref="AddShared(SharedBlock, long)"/>) and write views into them directly.
/// </summary>
internal sealed unsafe class NativeBinaryViewBuilder(IArrowType type) : NativeColumnBuilder(type), IBytesBuilder
{
    public const int MaxInline = 12;

    private NativeGrowBuffer _views;
    private NativeGrowBuffer _data;
    private int _dataIndex = -1;                       // the buffer index of _data in this batch; -1 until used
    // Data buffers by index (_data's slot filled on export); a shared one is its owner's, referenced until exported.
    private readonly List<(nint Pointer, long Length, NativeMemoryOwner? Shared)> _buffers = [];
    private Dictionary<nint, int>? _sharedAt; // the index of each shared buffer, by address

    /// <summary>Copies <paramref name="bytes"/> into a data buffer of this batch; returns its index for views to point into.</summary>
    public int AddBuffer(ReadOnlySpan<byte> bytes)
    {
        byte* p = Buffers.NativeMemoryPool.Alloc(Math.Max(bytes.Length, 8));
        bytes.CopyTo(new Span<byte>(p, bytes.Length));
        _buffers.Add(((nint)p, bytes.Length, null));
        return _buffers.Count - 1;
    }

    /// <summary>
    /// Makes the first <paramref name="length"/> bytes (at least one) of <paramref name="block"/> a data buffer of this
    /// batch without copying them (added again, the same buffer); returns its index for views to point into. The batch
    /// built keeps the block, as do other batches sharing it: its memory goes with the last of them and its maker.
    /// </summary>
    public int AddShared(SharedBlock block, long length)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(length, block.Capacity);
        return AddShared(block, block.Pointer, length);
    }

    /// <summary>
    /// Makes <paramref name="length"/> bytes (at least one) that <paramref name="owner"/> holds a data buffer of this
    /// batch, as <see cref="AddShared(SharedBlock, long)"/> does a block's. The owner is held from now on, whole: a
    /// batch's owner holds all its columns.
    /// </summary>
    public int AddShared(NativeMemoryOwner owner, byte* pointer, long length)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(length);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(length, int.MaxValue);
        if (_sharedAt is not null && _sharedAt.TryGetValue((nint)pointer, out int known))
        {
            // The same memory, held already, of which more was written since.
            if (_buffers[known].Length < length) _buffers[known] = _buffers[known] with { Length = length };
            return known;
        }
        _buffers.Add(((nint)pointer, length, owner));
        owner.AddBuffer();
        (_sharedAt ??= [])[(nint)pointer] = _buffers.Count - 1;
        return _buffers.Count - 1;
    }

    private int SharedAt(byte* pointer, long length) =>
        _sharedAt is not null && _sharedAt.TryGetValue((nint)pointer, out int at) && _buffers[at].Length >= length ? at : -1;

    /// <summary>The view of <paramref name="value"/> if it is stored in buffer <paramref name="buffer"/> at <paramref name="offset"/> (inline when short).</summary>
    public static Int128 View(ReadOnlySpan<byte> value, int buffer, int offset) => ViewOf(value, buffer, offset);

    // The same within a loop over values (a call a value costs as much as the view).
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static Int128 ViewOf(ReadOnlySpan<byte> value, int buffer, int offset)
    {
        // Put together in registers: a view written in parts and read back whole waits for the writes (3-4 ns a value).
        int length = value.Length;
        ref byte bytes = ref MemoryMarshal.GetReference(value);
        ulong first, rest;
        if (length > MaxInline)
        {
            first = Unsafe.ReadUnaligned<uint>(ref bytes);
            rest = (uint)buffer | (ulong)(uint)offset << 32;
        }
        else if (length >= 8)
        {
            // Bytes 4 to 11: the four after the first, and the last four at their place (what overlaps is the same).
            first = Unsafe.ReadUnaligned<uint>(ref bytes);
            rest = Unsafe.ReadUnaligned<uint>(ref Unsafe.Add(ref bytes, 4)) | (ulong)Unsafe.ReadUnaligned<uint>(ref Unsafe.Add(ref bytes, length - 4)) << (length - 8) * 8;
        }
        else if (length >= 4)
        {
            first = Unsafe.ReadUnaligned<uint>(ref bytes);
            rest = (ulong)Unsafe.ReadUnaligned<uint>(ref Unsafe.Add(ref bytes, length - 4)) >> (8 - length) * 8;
        }
        else
        {
            // Up to three bytes: the first, the middle and the last one cover them.
            first = length == 0 ? 0u : bytes | (uint)Unsafe.Add(ref bytes, length >> 1) << (length >> 1) * 8 | (uint)Unsafe.Add(ref bytes, length - 1) << (length - 1) * 8;
            rest = 0;
        }
        return new Int128(rest, (uint)length | first << 32);
    }

    /// <summary>
    /// The views of <paramref name="length"/> values that 32-bit offsets cut out of <paramref name="data"/>, which is their data
    /// buffer 0: the bytes stay where they are, those of up to 12 are copied inline. A row <paramref name="valid"/> (empty: every
    /// row) has no bit of gets the empty view, whatever its offsets say. Every view is written.
    /// </summary>
    /// <exception cref="InvalidDataException">A value's offsets lie outside the <paramref name="dataLength"/> bytes of the data.</exception>
    public static void Views(int* offsets, byte* data, long dataLength, ReadOnlySpan<ulong> valid, int length, Int128* views)
    {
        for (int i = 0; i < length; i++)
        {
            if (!valid.IsEmpty && (valid[i >> 6] >> (i & 63) & 1) == 0)
            {
                views[i] = default;
                continue;
            }
            int start = offsets[i], size = offsets[i + 1] - start;
            if ((ulong)(uint)start + (uint)size > (ulong)dataLength) Outside(start, size, dataLength);
            views[i] = ViewOf(new ReadOnlySpan<byte>(data + (uint)start, size), 0, start);
        }

        static void Outside(int offset, int length, long dataLength) =>
            throw new InvalidDataException($"A value of {(uint)length} bytes at {(uint)offset} is outside its data buffer of {dataLength} bytes.");
    }

    public void Append(ReadOnlySpan<byte> value)
    {
        *(Int128*)_views.Reserve(sizeof(Int128)) = Stored(value);
        MarkValid();
    }

    /// <summary>The view of a value, its bytes appended to the data where the view does not hold them.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private Int128 Stored(ReadOnlySpan<byte> value)
    {
        if (value.Length <= MaxInline) return View(value, 0, 0);
        if (_dataIndex < 0 || _data.Length + value.Length > int.MaxValue) NewDataBuffer();
        Int128 view = View(value, _dataIndex, (int)_data.Length);
        _data.Append(value);
        return view;
    }

    /// <summary>Appends text, encoded as UTF-8 straight into the view or the data buffer (lone surrogates become U+FFFD).</summary>
    public void AppendUtf8(ReadOnlySpan<char> text)
    {
        if (text.Length <= MaxInline)
        {
            // Short ASCII text (the common case) goes straight into its view.
            Int128 inline = default;
            byte* v = (byte*)&inline;
            if (System.Text.Ascii.FromUtf16(text, new Span<byte>(v + 4, MaxInline), out int length) == System.Buffers.OperationStatus.Done)
            {
                *(int*)v = length;
                *(Int128*)_views.Reserve(sizeof(Int128)) = inline;
                MarkValid();
                return;
            }
        }
        int most = Encoding.UTF8.GetMaxByteCount(text.Length);
        if (_dataIndex < 0 || _data.Length + most > int.MaxValue) NewDataBuffer();
        long start = _data.Length;
        byte* at = _data.Reserve(most);
        var target = new Span<byte>(at, most);
        int written = System.Text.Ascii.FromUtf16(text, target, out int ascii) == System.Buffers.OperationStatus.Done
            ? ascii
            : Encoding.UTF8.GetBytes(text, target);
        var value = new ReadOnlySpan<byte>(at, written);
        Int128* view = (Int128*)_views.Reserve(sizeof(Int128));
        if (written <= MaxInline)
        {
            *view = View(value, 0, 0);
            _data.SetLength(start);
        }
        else
        {
            *view = View(value, _dataIndex, (int)start);
            _data.SetLength(start + written);
        }
        MarkValid();
    }

    private long _begun;

    /// <summary><see cref="BeginValue"/>'s room as memory, for a read that is awaited: it stays where it is until the value is ended.</summary>
    public Memory<byte> BeginMemory(int maxBytes) => new Buffers.PointerMemory((byte*)Unsafe.AsPointer(ref MemoryMarshal.GetReference(BeginValue(maxBytes))), maxBytes).Memory;

    public Span<byte> BeginValue(int maxBytes)
    {
        if (_dataIndex < 0 || _data.Length + maxBytes > int.MaxValue) NewDataBuffer();
        _begun = _data.Length;
        return new Span<byte>(_data.Reserve(maxBytes), maxBytes);
    }

    public void CancelValue() => _data.SetLength(_begun);

    public void EndValue(int length)
    {
        var value = new ReadOnlySpan<byte>(_data.Pointer + _begun, length);
        Int128* view = (Int128*)_views.Reserve(sizeof(Int128));
        if (length <= MaxInline)
        {
            *view = View(value, 0, 0);
            _data.SetLength(_begun);
        }
        else
        {
            *view = View(value, _dataIndex, (int)_begun);
            _data.SetLength(_begun + length);
        }
        MarkValid();
    }

    private void NewDataBuffer()
    {
        if (_dataIndex >= 0) _buffers[_dataIndex] = ((nint)_data.Detach(out long length), length, null);
        _buffers.Add((0, 0, null));
        _dataIndex = _buffers.Count - 1;
    }

    /// <summary>
    /// Appends one slot per row: the values are <paramref name="source"/>[<paramref name="starts"/>[j] ..
    /// +<paramref name="lengths"/>[j]] in order, one per byte of <paramref name="mask"/> that is not zero (nulls where it
    /// is zero; every row a value when <paramref name="mask"/> is empty). <paramref name="longBytes"/> is the total
    /// length of the values longer than <see cref="MaxInline"/>. Where the column is filled from its end, the rows are laid down last to first.
    /// </summary>
    public void AppendValues(ReadOnlySpan<byte> source, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths, Kernels.SlotMask mask, long longBytes)
    {
        int rows = mask.IsEmpty ? starts.Length : mask.Length;
        var views = (Int128*)Slots(ref _views, rows, sizeof(Int128));
        if (longBytes > 0 && (_dataIndex < 0 || _data.Length + longBytes > int.MaxValue))
        {
            if (_dataIndex >= 0 || longBytes > int.MaxValue)
            {
                // The values would pass 2 GB in this buffer: one by one, each starting a new buffer when needed.
                for (int i = 0, j = 0; i < rows; i++)
                {
                    if (!mask.IsEmpty && !mask.IsValid(i)) views[i] = default;
                    else
                    {
                        views[i] = Stored(source.Slice(starts[j], lengths[j]));
                        j++;
                    }
                }
                if (FromEnd) new Span<Int128>(views, rows).Reverse();
                MarkRows(rows, mask);
                return;
            }
            NewDataBuffer();
        }
        _data.EnsureAdditional(longBytes);
        if (WritesPastCaches && Buffers.NonTemporal.IsSupported)
        {
            AppendValuesStaged(source, starts, lengths, mask, views, rows);
            MarkRows(rows, mask);
            return;
        }
        fixed (byte* from = source)
        {
            for (int i = 0, j = 0; i < rows; i++)
            {
                if (!mask.IsEmpty && !mask.IsValid(i))
                {
                    views[i] = default;
                    continue;
                }
                int start = starts[j], length = lengths[j];
                j++;
                byte* v = (byte*)(views + i);
                if (length <= MaxInline)
                {
                    views[i] = default;
                    *(int*)v = length;
                    Buffer.MemoryCopy(from + start, v + 4, MaxInline, length);
                }
                else
                {
                    int offset = (int)_data.Length;
                    Buffer.MemoryCopy(from + start, _data.Reserve(length), length, length);
                    *(int*)v = length;
                    *(int*)(v + 4) = *(int*)(from + start);
                    *(int*)(v + 8) = _dataIndex;
                    *(int*)(v + 12) = offset;
                }
            }
        }
        if (FromEnd) new Span<Int128>(views, rows).Reverse();
        MarkRows(rows, mask);
    }

    private void MarkRows(int rows, Kernels.SlotMask mask)
    {
        if (mask.IsEmpty) MarkValid(rows);
        else MarkMask(mask);
    }

    /// <summary>
    /// Whether <see cref="AppendValues"/> writes views and long values past the caches: built in small blocks that
    /// stay in the cache, each block then stored non-temporally, so the output costs no read before its write. The
    /// blocks copy every byte twice: it pays only when memory bandwidth is the limit (many threads decoding at once;
    /// measured: 8 row groups of long text at 16 threads 0.81) and costs where it is not (one string column on one
    /// thread 1.10, on 16 threads 1.23; one row group of 5 columns 1.31).
    /// </summary>
    public bool WritesPastCaches { get; set; }

    // The staging blocks are written before they are read: not zeroed per call (20 KB, which a reader appending a few
    // rows at a time paid per append: measured 46 % of a 16-thread read of rows selected one run in three).
    [System.Runtime.CompilerServices.SkipLocalsInit]
    private void AppendValuesStaged(ReadOnlySpan<byte> source, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths, Kernels.SlotMask mask, Int128* views, int rows)
    {
        const int ViewBlock = 256, DataBlock = 16 * 1024;
        Int128* stagedViews = stackalloc Int128[ViewBlock];
        byte* stagedData = stackalloc byte[DataBlock];
        long dataBase = _data.Length; // where the staged bytes go once flushed
        int staged = 0;
        fixed (byte* from = source)
        {
            int k = 0, first = 0;
            for (int i = 0, j = 0; i < rows; i++)
            {
                Int128 view = default;
                if (mask.IsEmpty || mask.IsValid(i))
                {
                    int start = starts[j], length = lengths[j];
                    j++;
                    byte* v = (byte*)&view;
                    *(int*)v = length;
                    if (length <= MaxInline) Buffer.MemoryCopy(from + start, v + 4, MaxInline, length);
                    else
                    {
                        if (staged + length > DataBlock) FlushData(stagedData, ref staged, ref dataBase);
                        long offset = dataBase + staged;
                        if (length > DataBlock)
                        {
                            Buffers.NonTemporal.Copy(new ReadOnlySpan<byte>(from + start, length), new Span<byte>(_data.Reserve(length), length));
                            dataBase += length;
                        }
                        else
                        {
                            Buffer.MemoryCopy(from + start, stagedData + staged, length, length);
                            staged += length;
                        }
                        *(int*)(v + 4) = *(int*)(from + start);
                        *(int*)(v + 8) = _dataIndex;
                        *(int*)(v + 12) = (int)offset;
                    }
                }
                stagedViews[k++] = view;
                if (k == ViewBlock)
                {
                    FlushViews(stagedViews, k, FromEnd ? views + (rows - first - k) : views + first);
                    first += k;
                    k = 0;
                }
            }
            if (k > 0) FlushViews(stagedViews, k, FromEnd ? views + (rows - first - k) : views + first);
            FlushData(stagedData, ref staged, ref dataBase);
        }
    }

    private void FlushViews(Int128* staged, int count, Int128* to)
    {
        var views = new Span<Int128>(staged, count);
        if (FromEnd) views.Reverse(); // in the cache still
        Buffers.NonTemporal.Copy(MemoryMarshal.AsBytes(views), new Span<byte>(to, count * sizeof(Int128)));
    }

    private void FlushData(byte* stagedData, ref int staged, ref long dataBase)
    {
        if (staged == 0) return;
        Buffers.NonTemporal.Copy(new ReadOnlySpan<byte>(stagedData, staged), new Span<byte>(_data.Reserve(staged), staged));
        dataBase += staged;
        staged = 0;
    }

    /// <summary>
    /// The buffers a column of few rows shares through <c>AppendViews</c> at most: each costs whoever takes the batch about
    /// 0.1 µs, and more of them come of batches of which little was kept. One of many rows shares one for every
    /// <see cref="RowsOfShared"/>, up to <see cref="MostShared"/>: their strings cost more to copy.
    /// </summary>
    private const int FewShared = 100;

    private const int MostShared = 1024, RowsOfShared = 8;

    // The bits of an inline view of each length, two words each: what lies past the string is not its own.
    private static ReadOnlySpan<ulong> InlineBits =>
    [
        0xFFFF_FFFF, 0, 0xFF_FFFF_FFFF, 0, 0xFFFF_FFFF_FFFF, 0, 0xFF_FFFF_FFFF_FFFF, 0, ulong.MaxValue, 0,
        ulong.MaxValue, 0xFF, ulong.MaxValue, 0xFFFF, ulong.MaxValue, 0xFF_FFFF, ulong.MaxValue, 0xFFFF_FFFF,
        ulong.MaxValue, 0xFF_FFFF_FFFF, ulong.MaxValue, 0xFFFF_FFFF_FFFF, ulong.MaxValue, 0xFF_FFFF_FFFF_FFFF, ulong.MaxValue, ulong.MaxValue,
    ];

    /// <summary>
    /// Appends the values of <paramref name="views"/> over <paramref name="buffers"/>, null where
    /// <paramref name="mask"/> says so (whatever the view there holds). Long values of a buffer that this column shares
    /// already are shared; so are, with <paramref name="share"/>, those of any other buffer whose owner is known
    /// (<see cref="BytesBuffer.Owner"/>, held from now on), up to a number of buffers; the rest is copied.
    /// </summary>
    /// <exception cref="InvalidDataException">A long view points outside its buffer.</exception>
    public void AppendViews(ReadOnlySpan<Int128> views, Kernels.SlotMask mask, ReadOnlySpan<BytesBuffer> buffers, bool share)
    {
        fixed (Int128* from = views) AppendViews(from, (Int128*)_views.Reserve((long)views.Length * sizeof(Int128)), views.Length, mask, buffers, share);
    }

    /// <summary>
    /// The same for the <paramref name="kept"/> of the views that <paramref name="keep"/> has the bits of;
    /// <paramref name="mask"/> is of these.
    /// </summary>
    /// <exception cref="InvalidDataException">A long view points outside its buffer.</exception>
    public void AppendViews(ReadOnlySpan<Int128> views, ReadOnlySpan<ulong> keep, int kept, Kernels.SlotMask mask, ReadOnlySpan<BytesBuffer> buffers, bool share)
    {
        var to = (Int128*)_views.Reserve((long)kept * sizeof(Int128));
        int copied = Kernels.MaskCompact.Values(views, keep, default, views.Length, new Span<Int128>(to, kept));
        if (copied != kept) throw new ArgumentException($"{copied} rows are kept, not {kept}.", nameof(kept));
        AppendViews(to, to, kept, mask, buffers, share);
    }

    // The `count` views at `from` made this column's at `to`: slots reserved, not yet marked. The two may be one.
    [SkipLocalsInit] // `targets` is filled
    private void AppendViews(Int128* from, Int128* to, int count, Kernels.SlotMask mask, ReadOnlySpan<BytesBuffer> buffers, bool share)
    {
        Span<int> targets = buffers.Length <= MostShared ? stackalloc int[MostShared] : new int[buffers.Length]; // 4 KB, not zeroed, for a block of rows
        targets = targets[..buffers.Length];
        targets.Fill(UnknownTarget);
        AppendViews(from, to, count, mask, buffers, share, targets);
    }

    private const int UnknownTarget = -2, CopiedTarget = -1;

    // The loop, in a method of its own: one with memory of the stack is compiled once and without a profile, and keeps what the loop counts in memory.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void AppendViews(Int128* from, Int128* to, int count, Kernels.SlotMask mask, ReadOnlySpan<BytesBuffer> buffers, bool share, Span<int> targets)
    {
        const int Unknown = UnknownTarget, Copied = CopiedTarget;
        // The shared buffer of the value before, its length and its number here: mostly the next value's too.
        (uint last, ulong reach, uint lastTarget) = (0, 0, 0);
        // The value copied last, and its view here: a join gives one many times in a row.
        (ulong copiedLow, ulong copiedHigh, Int128 copy) = (0, 0, default);
        bool allValid = mask.IsEmpty;
        fixed (ulong* inline = InlineBits)
        for (int i = 0; i < count; i++)
        {
            if (!allValid && !mask.IsValid(i))
            {
                to[i] = default;
                continue;
            }
            uint length = *(uint*)(from + i);
            if (length <= MaxInline)
            {
                (Vector128.Load((ulong*)(from + i)) & Vector128.Load(inline + 2 * length)).Store((ulong*)(to + i));
                continue;
            }
            ulong low = *(ulong*)(from + i), high = *((ulong*)(from + i) + 1);
            if (low == copiedLow && high == copiedHigh)
            {
                to[i] = copy;
                continue;
            }
            uint buffer = (uint)high;
            if (buffer != last || (high >> 32) + length > reach)
            {
                if (buffer >= (uint)buffers.Length) throw new InvalidDataException($"A view points into data buffer {buffer} of {buffers.Length}.");
                ReadOnlySpan<byte> value = buffers[(int)buffer].Slice((int)(high >> 32), (int)length);
                int target = targets[(int)buffer];
                if (target == Unknown) targets[(int)buffer] = target = Target(buffers[(int)buffer], share, count);
                if (target == Copied)
                {
                    if (_dataIndex < 0 || _data.Length + value.Length > int.MaxValue) NewDataBuffer();
                    to[i] = copy = View(value, _dataIndex, (int)_data.Length);
                    (copiedLow, copiedHigh) = (low, high);
                    _data.Append(value);
                    continue;
                }
                (last, reach, lastTarget) = (buffer, (ulong)buffers[(int)buffer].Length, (uint)target);
            }
            to[i] = new(high & 0xFFFF_FFFF_0000_0000 | lastTarget, low);
        }
        if (mask.IsEmpty) MarkValid(count);
        else MarkMask(mask);
    }

    // The number here of a buffer whose long values are shared (while `count` rows are appended), or CopiedTarget.
    private int Target(in BytesBuffer buffer, bool share, int count)
    {
        if (SharedAt(buffer.Pointer, buffer.Length) is >= 0 and var known) return known;
        if (_sharedAt is not null && _sharedAt.ContainsKey((nint)buffer.Pointer) && buffer.Length <= int.MaxValue && buffer.Owner is { } holder) return AddShared(holder, buffer.Pointer, buffer.Length);
        int room = (int)Math.Clamp((Length + count) / RowsOfShared, FewShared, MostShared);
        return share && (_sharedAt?.Count ?? 0) < room && buffer.Length <= int.MaxValue && buffer.Owner is { } owner ? AddShared(owner, buffer.Pointer, buffer.Length) : CopiedTarget;
    }

    /// <summary>Appends <paramref name="count"/> valid slots and returns their views for the caller to fill.</summary>
    public Span<Int128> AppendViewSlots(int count)
    {
        var slots = new Span<Int128>(Slots(ref _views, count, sizeof(Int128)), count);
        MarkValid(count);
        return slots;
    }

    /// <summary>
    /// Appends one slot per byte of <paramref name="mask"/>, null where it is zero; returns their views
    /// uninitialized: the caller writes every view, zero under the nulls.
    /// </summary>
    public Span<Int128> AppendUninitializedViewSlots(Kernels.SlotMask mask)
    {
        var slots = new Span<Int128>(Slots(ref _views, mask.Length, sizeof(Int128)), mask.Length);
        MarkMask(mask);
        return slots;
    }

    public override void AppendNull()
    {
        _views.Append(default(Int128));
        MarkNull();
    }

    public override void AppendDefault()
    {
        _views.Append(default(Int128));
        MarkValid();
    }

    protected override bool FillsFromEnd => true;

    protected override void ReserveValues(long slots, long dataBytes)
    {
        ReserveSlots(ref _views, slots, sizeof(Int128));
        if (dataBytes > 0) _data.EnsureAdditional(Math.Min(dataBytes, int.MaxValue));
    }

    public override NativeCArray* Export(NativeBatchExport export)
    {
        long nulls = NullCount;
        nint validity = DetachValidity(export, _views, sizeof(Int128));
        if (_dataIndex >= 0) _buffers[_dataIndex] = ((nint)_data.Detach(out long length), length, null);
        var buffers = new nint[2 + _buffers.Count];
        buffers[0] = validity;
        buffers[1] = export.Ptr(ref _views);
        for (int i = 0; i < _buffers.Count; i++)
        {
            var (pointer, length, shared) = _buffers[i];
            if (shared is null) buffers[2 + i] = (nint)export.Own((byte*)pointer, length);
            else
            {
                // The batch's buffer holds the owner from here on: this builder's reference let go.
                buffers[2 + i] = export.Share(shared, (byte*)pointer, length);
                shared.Release();
            }
        }
        _buffers.Clear();
        _sharedAt?.Clear();
        _dataIndex = -1;
        var a = export.NewArray(Length, nulls, buffers, []);
        Length = 0;
        return a;
    }

    protected override void FreeBuffers()
    {
        _views.Free();
        _data.Free();
        foreach (var (pointer, _, shared) in _buffers)
        {
            if (shared is null) Buffers.NativeMemoryPool.Free((void*)pointer);
            else shared.Release();
        }
        _buffers.Clear();
        _sharedAt?.Clear();
        _dataIndex = -1;
    }
}
