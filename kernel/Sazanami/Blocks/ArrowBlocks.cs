using System.Numerics;
using System.Numerics.Tensors;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

/// <summary>
/// The columns of an Arrow batch read as <see cref="ColumnBlock"/>s: <see cref="Open(ReadOnlySpan{IArrowArray}, bool, IReadOnlyList{int})"/>
/// finds and checks the buffers once, <see cref="Block"/> then gives any run of rows, copying nothing but the bits
/// (validity, booleans), dictionary indices of other widths than 32 bits and, where asked for, the views of strings.
/// The arrays must stay undisposed until the next <c>Open</c> or <see cref="Dispose"/>. One object serves many batches,
/// one after another; reading blocks (each worker into a scratch of its own) is safe from several threads.
/// </summary>
internal sealed unsafe class ArrowBlocks : IRowBlocks
{
    private readonly BlockScratch _batch = new(); // what lives as long as the batch: the columns, dictionaries, buffer tables
    private readonly Pins _pins = new();
    private readonly List<GCHandle> _owners = []; // of the data buffers, for as long as the batch is open
    private Column* _columns;
    private int _count;
    private bool _views;

    private struct Column
    {
        public StorageType Storage;
        public BlockEncoding Encoding;
        public StorageType Indices;
        public int Width;
        public int Length;
        public long Offset;
        public byte* Values;
        public byte* Validity; // null without nulls
        public int ValidityBytes, ValuesBytes;
        public BytesBuffer* Buffers;
        public int BufferCount;
        public ColumnBlock* Entries;
        public long EntriesId;
        public Column* Children; // a list's items, a struct's fields
        public int ChildCount;
        public bool Wide; // a list's offsets are of 64 bits
        public bool Even; // each list has Width items, and there are no offsets
    }

    private static long s_dictionaries;

    /// <summary>A number no other dictionary has (<see cref="ColumnBlock.EntriesId"/>).</summary>
    internal static long NextDictionary() => Interlocked.Increment(ref s_dictionaries);

    /// <summary>Reads the columns of <paramref name="arrays"/>, each of a type <see cref="StorageTypes.Carried"/> knows (or a dictionary of one <see cref="StorageTypes.TryOf"/> knows).</summary>
    /// <param name="arrays">The columns.</param>
    /// <param name="views">Whether strings and binaries of every layout are given as views (<see cref="StorageType.Views"/>); otherwise as they are.</param>
    /// <param name="reads">The columns that will be read, when not all are: the others may be of any type.</param>
    /// <exception cref="ArgumentException">An array is of another type, or its buffers hold fewer values than it says.</exception>
    public void Open(ReadOnlySpan<IArrowArray> arrays, bool views = false, IReadOnlyList<int>? reads = null)
    {
        Close();
        _views = views;
        _columns = _batch.RentPointer<Column>(arrays.Length);
        for (; _count < arrays.Length; _count++) _columns[_count] = reads is null || reads.Contains(_count) ? Read(arrays[_count].Data) : default;
    }

    /// <summary>The same of all columns of <paramref name="batch"/>.</summary>
    public void Open(RecordBatch batch, bool views = false)
    {
        Close();
        _views = views;
        _columns = _batch.RentPointer<Column>(batch.ColumnCount);
        for (; _count < batch.ColumnCount; _count++) _columns[_count] = Read(batch.Column(_count).Data);
    }

    /// <summary>What holds the open columns' buffers in place: until the next <see cref="Open(ReadOnlySpan{IArrowArray}, bool, IReadOnlyList{int})"/> or <see cref="Dispose"/>, as the columns.</summary>
    internal Pins Pins => _pins;

    /// <summary>The columns open.</summary>
    public int Count => _count;

    /// <summary>The rows of the columns open (of the first; without columns, none).</summary>
    public int Rows => _count == 0 ? 0 : _columns[0].Length;

    private Column Read(ArrayData data)
    {
        var column = new Column { Length = data.Length, Offset = data.Offset };
        if (data.DataType is NullType) return column; // no buffers at all
        if (ValueTypes.HasNulls(data))
        {
            column.Validity = _pins.Pin(data.Buffers[0]);
            column.ValidityBytes = data.Buffers[0].Length;
        }
        long end = (long)data.Offset + data.Length;
        column.Storage = StorageTypes.Carried(data.DataType) ?? StorageTypes.Of(data.DataType);
        if (data.DataType is DictionaryType type)
        {
            column.Encoding = BlockEncoding.Dictionary;
            column.Indices = type.IndexType is IntegerType
                ? StorageTypes.Of(type.IndexType)
                : throw new ArgumentException($"Dictionary indices of type {type.IndexType.Name} are not supported.");
            Fixed(StorageTypes.Size(column.Indices));
            ArrayData dictionary = data.Dictionary ?? throw new ArgumentException("A dictionary array without its dictionary.");
            Column entries = Read(dictionary);
            column.Entries = _batch.RentPointer<ColumnBlock>(1);
            *column.Entries = Cut(entries, 0, dictionary.Length, _batch, _views);
            column.EntriesId = NextDictionary();
            column.Storage = column.Entries->Storage;
            return column;
        }
        switch (column.Storage)
        {
            case StorageType.Bit:
                Values((end + 7) >> 3);
                break;
            case StorageType.Offsets:
                // An array without rows may come without offsets.
                if (data.Length > 0) Values((end + 1) * sizeof(int));
                Data(data.Buffers.Length > 2 ? 1 : 0);
                if (column.BufferCount == 0) throw new ArgumentException($"A {data.DataType.Name} array without its data buffer.");
                break;
            case StorageType.Views:
                Fixed(16);
                Data(data.Buffers.Length - 2);
                break;
            case StorageType.FixedBytes:
                column.Width = ((FixedSizeBinaryType)data.DataType).ByteWidth;
                Fixed(column.Width);
                break;
            case StorageType.List:
            {
                Children();
                if (data.DataType is FixedSizeListType even)
                {
                    (column.Even, column.Width) = (true, even.ListSize);
                    if (column.Children[0].Length < end * even.ListSize) throw new ArgumentException($"A {data.DataType.Name} array of {data.Length} rows from {data.Offset}, of {even.ListSize} items each, that has {column.Children[0].Length}.");
                    break;
                }
                // An array without rows may come without offsets. The offsets are checked once, here: every mover trusts them.
                if (data.Length == 0) break;
                column.Wide = data.DataType is LargeListType;
                Values((end + 1) * (column.Wide ? sizeof(long) : sizeof(int)));
                long before = column.Wide ? ((long*)column.Values)[data.Offset] : ((int*)column.Values)[data.Offset];
                bool ordered = before >= 0;
                for (long i = data.Offset; i <= end; i++)
                {
                    long offset = column.Wide ? ((long*)column.Values)[i] : ((int*)column.Values)[i];
                    ordered &= offset >= before;
                    before = offset;
                }
                // (Past the items covers a large list's offsets beyond 32 bits too: an array has fewer items.)
                if (!ordered || before > column.Children[0].Length) throw new ArgumentException($"A {data.DataType.Name} array whose offsets go down or past its {column.Children[0].Length} items.");
                break;
            }
            case StorageType.Struct:
                Children();
                for (int c = 0; c < column.ChildCount; c++)
                {
                    if (column.Children[c].Length < end) throw new ArgumentException($"A struct array of {data.Length} rows from {data.Offset} whose field {c} has {column.Children[c].Length}.");
                }
                break;
            default:
                Fixed(StorageTypes.Size(column.Storage));
                break;
        }
        return column;

        void Children()
        {
            column.ChildCount = data.Children.Length;
            column.Children = _batch.RentPointer<Column>(column.ChildCount);
            for (int c = 0; c < column.ChildCount; c++) column.Children[c] = Read(data.Children[c]);
        }

        void Fixed(int size) => Values(end * size);

        void Values(long bytes)
        {
            if (data.Buffers.Length < 2 || data.Buffers[1].Length < bytes)
                throw new ArgumentException($"A {data.DataType.Name} array of {data.Length} rows from {data.Offset} holds fewer values.");
            column.Values = _pins.Pin(data.Buffers[1]);
            column.ValuesBytes = data.Buffers[1].Length;
        }

        void Data(int count)
        {
            column.Buffers = _batch.RentPointer<BytesBuffer>(count);
            column.BufferCount = count;
            for (int b = 0; b < count; b++) column.Buffers[b] = new(_pins.Pin(data.Buffers[b + 2]), data.Buffers[b + 2].Length, _views ? OwnerOf(data.Buffers[b + 2]) : 0);
        }
    }

    // A handle of who holds the buffer's memory, so that a result may share it (BytesBuffer.Owner); 0 for managed memory.
    private nint OwnerOf(ArrowBuffer buffer)
    {
        if (!MemoryMarshal.TryGetMemoryManager(buffer.Memory, out NativeBufferMemory? memory)) return 0;
        // The buffers of a batch mostly have one owner.
        foreach (GCHandle known in _owners)
        {
            if (known.Target == memory.Owner) return GCHandle.ToIntPtr(known);
        }
        GCHandle handle = GCHandle.Alloc(memory.Owner);
        _owners.Add(handle);
        return GCHandle.ToIntPtr(handle);
    }

    /// <summary>
    /// The <paramref name="length"/> rows of column <paramref name="column"/> from <paramref name="start"/>: over the
    /// batch and memory of <paramref name="scratch"/>, valid until either is let go of.
    /// </summary>
    public ColumnBlock Block(int column, int start, int length, BlockScratch scratch)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual((uint)column, (uint)_count, nameof(column));
        return Cut(_columns[column], start, length, scratch, _views);
    }

    /// <summary>
    /// Opens <paramref name="arrays"/> as they are and gives all the rows (<paramref name="length"/>) of the columns
    /// <paramref name="reads"/> names (null: of every one), in memory of <paramref name="scratch"/>.
    /// </summary>
    public ReadOnlySpan<ColumnBlock> OpenAll(ReadOnlySpan<IArrowArray> arrays, int length, BlockScratch scratch, IReadOnlyList<int>? reads = null)
    {
        Open(arrays, reads: reads);
        Span<ColumnBlock> blocks = scratch.Rent<ColumnBlock>(arrays.Length);
        for (int c = 0; c < blocks.Length; c++) blocks[c] = reads is null || reads.Contains(c) ? Block(c, 0, length, scratch) : ColumnBlock.Nulls(length);
        return blocks;
    }

    public long Items(int column, int start, int length)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual((uint)column, (uint)_count, nameof(column));
        Column lists = _columns[column];
        if (lists.Storage != StorageType.List) return 0;
        if ((uint)start > (uint)lists.Length || (uint)length > (uint)(lists.Length - start)) throw new ArgumentOutOfRangeException(nameof(length), "Rows outside the batch.");
        return Held(lists, lists.Offset + start, length);

        // The items of the values from `first` on, and those that lists among them hold in turn.
        static long Held(in Column column, long first, long length)
        {
            long held = 0;
            if (column.Storage == StorageType.Struct)
            {
                for (int c = 0; c < column.ChildCount; c++) held += Held(column.Children[c], column.Children[c].Offset + first, length);
            }
            if (column.Storage != StorageType.List || column.Values == null && !column.Even) return held;
            var (from, to) = column.Even ? (first * column.Width, (first + length) * column.Width)
                : column.Wide ? (((long*)column.Values)[first], ((long*)column.Values)[first + length]) : (((int*)column.Values)[first], ((int*)column.Values)[first + length]);
            return to - from + Held(column.Children[0], column.Children[0].Offset + from, to - from);
        }
    }

    private static ColumnBlock Cut(in Column column, int start, int length, BlockScratch scratch, bool views)
    {
        if ((uint)start > (uint)column.Length || (uint)length > (uint)(column.Length - start)) throw new ArgumentOutOfRangeException(nameof(length), "Rows outside the batch.");
        long first = column.Offset + start;
        var block = new ColumnBlock
        {
            Storage = column.Storage,
            Encoding = column.Encoding,
            Width = column.Width,
            Length = length,
            Buffers = column.Buffers,
            BufferCount = column.BufferCount,
            Entries = column.Entries,
            EntriesId = column.EntriesId,
        };
        if (column.Validity != null)
        {
            ulong* valid = scratch.RentPointer<ulong>(Masks.Words(length));
            var words = new Span<ulong>(valid, Masks.Words(length));
            Masks.Load(new ReadOnlySpan<byte>(column.Validity, column.ValidityBytes), first, length, words);
            if (!Masks.IsFull(words, length)) block.Valid = valid;
        }
        if (column.Encoding == BlockEncoding.Dictionary)
        {
            block.Values = column.Indices switch
            {
                StorageType.Int32 or StorageType.UInt32 => (int*)column.Values + first,
                StorageType.Int8 => Indices<sbyte>(column.Values, first, length, scratch),
                StorageType.UInt8 => Indices<byte>(column.Values, first, length, scratch),
                StorageType.Int16 => Indices<short>(column.Values, first, length, scratch),
                StorageType.UInt16 => Indices<ushort>(column.Values, first, length, scratch),
                StorageType.Int64 => Indices<long>(column.Values, first, length, scratch),
                _ => Indices<ulong>(column.Values, first, length, scratch),
            };
            return block;
        }
        switch (column.Storage)
        {
            case StorageType.Null:
                break;
            case StorageType.Bit:
            {
                ulong* bits = scratch.RentPointer<ulong>(Masks.Words(length));
                Masks.Load(new ReadOnlySpan<byte>(column.Values, column.ValuesBytes), first, length, new Span<ulong>(bits, Masks.Words(length)));
                block.Values = bits;
                break;
            }
            case StorageType.Offsets when views:
                block.Values = ToViews((int*)column.Values + first, column.Buffers[0], block.ValidWords, length, scratch);
                block.Storage = StorageType.Views;
                break;
            case StorageType.Offsets:
                block.Values = (int*)column.Values + first;
                break;
            case StorageType.FixedBytes when views:
                block.Values = ToViews(column.Values + first * column.Width, column.Width, length, ref block, scratch);
                block.Storage = StorageType.Views;
                break;
            case StorageType.FixedBytes:
                block.Values = column.Values + first * column.Width;
                break;
            case StorageType.List:
            {
                // The items from the first row's first on: no more of them than the rows have (their validity is read for these alone).
                int* offsets;
                if (column.Even)
                {
                    block.Width = 0;
                    offsets = scratch.RentPointer<int>(length + 1);
                    int items = checked((int)(first * column.Width));
                    for (int i = 0; i <= length; i++) offsets[i] = items + i * column.Width;
                }
                else if (column.Values == null) *(offsets = scratch.RentPointer<int>(1)) = 0;
                else if (!column.Wide) offsets = (int*)column.Values + first;
                else
                {
                    offsets = scratch.RentPointer<int>(length + 1);
                    for (int i = 0; i <= length; i++) offsets[i] = (int)((long*)column.Values)[first + i];
                }
                block.Values = offsets;
                block.Entries = scratch.RentPointer<ColumnBlock>(1);
                *block.Entries = Cut(column.Children[0], offsets[0], offsets[length] - offsets[0], scratch, views);
                break;
            }
            case StorageType.Struct:
                block.Width = column.ChildCount;
                block.Entries = scratch.RentPointer<ColumnBlock>(column.ChildCount);
                for (int c = 0; c < column.ChildCount; c++) block.Entries[c] = Cut(column.Children[c], checked((int)first), length, scratch, views);
                break;
            default:
                block.Values = column.Values + first * StorageTypes.Size(column.Storage);
                break;
        }
        return block;
    }

    // Dictionary indices of another width as 32-bit ones; one that does not fit names no entry either way (a dictionary
    // holds fewer than int.MaxValue).
    private static int* Indices<T>(byte* values, long first, int length, BlockScratch scratch) where T : unmanaged, INumberBase<T>
    {
        int* indices = scratch.RentPointer<int>(length);
        TensorPrimitives.ConvertSaturating(new ReadOnlySpan<T>((T*)values + first, length), new Span<int>(indices, length));
        return indices;
    }

    // Views of offset values: the bytes stay in the data buffer (buffer 0), those of up to 12 are copied inline. Nulls
    // get the empty view.
    private static Int128* ToViews(int* offsets, BytesBuffer data, ReadOnlySpan<ulong> valid, int length, BlockScratch scratch)
    {
        Int128* views = scratch.RentPointer<Int128>(length);
        NativeBinaryViewBuilder.Views(offsets, data.Pointer, data.Length, valid, length, views);
        return views;
    }

    // Views of fixed-size values: long ones into one data buffer that starts at the first of them.
    private static Int128* ToViews(byte* values, int width, int length, ref ColumnBlock block, BlockScratch scratch)
    {
        Int128* views = scratch.RentPointer<Int128>(length);
        for (int i = 0; i < length; i++) views[i] = NativeBinaryViewBuilder.View(new ReadOnlySpan<byte>(values + (long)i * width, width), 0, checked(i * width));
        block.Buffers = scratch.RentPointer<BytesBuffer>(1);
        block.Buffers[0] = new(values, (long)length * width);
        block.BufferCount = 1;
        block.Width = 0;
        return views;
    }

    /// <summary>Lets go of the batch open, and keeps its own memory for the next one (<see cref="Open(ReadOnlySpan{IArrowArray}, bool, IReadOnlyList{int})"/>).</summary>
    public void Close()
    {
        _pins.Dispose(); // usable again: it holds nothing then
        foreach (GCHandle owner in _owners) owner.Free();
        _owners.Clear();
        _batch.Reset();
        _columns = null;
        _count = 0;
    }

    public void Dispose()
    {
        Close();
        _batch.Dispose();
    }
}
