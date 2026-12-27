using System.Numerics;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.Blocks;

/// <summary>
/// Rows given as <see cref="ColumnBlock"/>s gathered into Arrow batches of a schema, which <see cref="Take"/> gives. A
/// block's memory may go once an append returns: its values are copied, but for the bytes of long strings and binaries,
/// which a batch shares with the one they came from unless told not to (it then holds that one's memory, all columns,
/// until it is disposed). The items of a column of lists go into one buffer of at most 2 GB: where the rows to come would pass
/// that, the rows there are given as a batch of their own first to whoever asked for it (<c>full</c>), else the append
/// fails by name. Not thread-safe.
/// </summary>
internal sealed unsafe class BlockAppender : ISelectingBlockSink, IDisposable
{
    private readonly Schema _schema;
    private readonly NativeStructBuilder? _rows; // null without columns, which no struct type is made of
    private long _count;
    private readonly Column[] _columns;
    private ArrowBlocks? _read; // of the batches appended
    private BlockScratch? _scratch;
    private readonly Action<RecordBatch>? _full;
    private readonly bool _lists; // a column holds lists: their items are counted

    /// <summary>The bytes the items of a column of lists take at most in a batch: a buffer has at most 2^31 - 1 bytes, and is given in whole blocks of 64.</summary>
    public const long MostItemBytes = int.MaxValue - 63;

    /// <param name="schema">The columns.</param>
    /// <param name="full">Takes the rows there are as a batch of its own (its from then on) before rows whose items of lists would not go into the same one; none: such rows fail.</param>
    /// <param name="itemBytes">The bytes the items of a column of lists take at most in a batch (less than <see cref="MostItemBytes"/>: for tests).</param>
    /// <exception cref="ArgumentException">A column is of a type no block holds.</exception>
    public BlockAppender(Schema schema, Action<RecordBatch>? full = null, long itemBytes = MostItemBytes)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(itemBytes, MostItemBytes);
        _full = full;
        foreach (Field field in schema.FieldsList) _ = StorageTypes.Carried(field.DataType) ?? StorageTypes.Of(field.DataType);
        _schema = schema;
        if (schema.FieldsList.Count > 0) _rows = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
        _columns = [.. _rows?.Children.Select(b => Column.For(b, itemBytes)) ?? []];
        _lists = _columns.Any(static c => c.HoldsLists);
    }

    public Schema Schema => _schema;

    /// <summary>The rows appended since the last <see cref="Take"/>.</summary>
    public long Rows => _count;

    /// <summary>Appends the <paramref name="length"/> rows of <paramref name="columns"/>: a block per column of the schema, stored as its type is (strings and binaries as views) or null.</summary>
    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true)
    {
        Check(columns, length);
        MakeRoom(columns);
        for (int c = 0; c < columns.Length; c++) _columns[c].AppendAll(columns[c], scratch, share);
        End(length);
    }

    /// <summary>Appends of those rows the <paramref name="kept"/> that <paramref name="keep"/> has the bits of, copied once.</summary>
    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share = true)
    {
        Check(columns, length);
        MakeRoom(columns);
        for (int c = 0; c < columns.Length; c++) _columns[c].AppendAllKept(columns[c], keep, kept, scratch, share);
        End(kept);
    }

    /// <summary>
    /// Whether the rows of <paramref name="columns"/> go behind those there in one batch: not where the items of a column of
    /// lists would pass what a buffer holds (counted as if every row were kept).
    /// </summary>
    public bool HasRoom(ReadOnlySpan<ColumnBlock> columns)
    {
        if (!_lists) return true;
        for (int c = 0; c < columns.Length; c++)
        {
            if (!_columns[c].HasRoom(columns[c])) return false;
        }
        return true;
    }

    // The rows there are go first, where someone takes them, when those to come have no room behind them.
    private void MakeRoom(ReadOnlySpan<ColumnBlock> columns)
    {
        if (_full is not null && _count > 0 && !HasRoom(columns)) _full(Take());
    }

    private void End(int rows)
    {
        _rows?.EndStructs(rows);
        _count += rows;
    }

    private void Check(ReadOnlySpan<ColumnBlock> columns, int length)
    {
        if (columns.Length != _columns.Length) throw new ArgumentException($"{columns.Length} blocks for {_columns.Length} columns.", nameof(columns));
        foreach (ref readonly ColumnBlock block in columns)
        {
            if (block.Length != length) throw new ArgumentException($"A block of {block.Length} rows among blocks of {length}.", nameof(columns));
        }
    }

    /// <summary>Appends the rows of a batch whose columns are of the schema's types, which stays the caller's.</summary>
    public void Append(RecordBatch batch)
    {
        _read ??= new();
        _scratch ??= new();
        _read.Open(batch, views: true);
        try
        {
            Span<ColumnBlock> columns = _scratch.Rent<ColumnBlock>(batch.ColumnCount);
            for (int c = 0; c < columns.Length; c++) columns[c] = _read.Block(c, 0, batch.Length, _scratch);
            Append(columns, batch.Length, _scratch);
        }
        finally
        {
            _read.Open([]); // lets go of the batch
            _scratch.Reset();
        }
    }

    /// <summary>The rows appended as a batch of the schema (the appender starts empty again).</summary>
    public RecordBatch Take()
    {
        RecordBatch batch = _rows?.ExportBatch(_schema) ?? new(_schema, [], checked((int)_count));
        _count = 0;
        return batch;
    }

    public void Dispose()
    {
        _rows?.Dispose();
        _read?.Dispose();
        _scratch?.Dispose();
    }

    private abstract class Column(StorageType storage)
    {
        public StorageType Storage { get; } = storage;

        /// <summary>
        /// Appends the rows of a flat block of <see cref="Storage"/> (of lists or structs also a block of nulls);
        /// <paramref name="share"/>: they may hold the memory of those they come from.
        /// </summary>
        public abstract void Append(in ColumnBlock block, BlockScratch scratch, bool share);

        /// <summary>Appends the rows of a block of any encoding.</summary>
        public void AppendAll(in ColumnBlock block, BlockScratch scratch, bool share) => Append(BlockKernels.Flatten(block, Storage, scratch), scratch, share);

        /// <summary>Appends of the rows of a block of any encoding the <paramref name="kept"/> that <paramref name="keep"/> has the bits of, copied once where the column can.</summary>
        public void AppendAllKept(in ColumnBlock block, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share)
        {
            if (block.Encoding == BlockEncoding.Flat && block.Storage == Storage && AppendKept(block, keep, kept, scratch, share)) return;
            AppendAll(BlockKernels.Compact(block, keep, kept, scratch), scratch, share);
        }

        /// <summary>Appends some rows of such a block straight from it; false when the column takes them compacted only.</summary>
        public virtual bool AppendKept(in ColumnBlock block, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share) => false;

        /// <summary>The bytes a row takes in the widest buffer the column fills row by row (a view's 16, a list's offset); what lists and strings hold beside is counted where it is appended.</summary>
        public abstract int Width { get; }

        /// <summary>Whether lists are among its values, at any depth.</summary>
        public virtual bool HoldsLists => false;

        /// <summary>Whether the rows of a block (of any encoding) go behind those there: its lists' items, all of them, into the buffers the items there are in.</summary>
        public virtual bool HasRoom(in ColumnBlock block) => true;

        public static Column For(NativeColumnBuilder builder, long itemBytes) => builder switch
        {
            NativeNullBuilder nulls => new Nulls(nulls),
            NativeBooleanBuilder bits => new Bits(bits),
            NativeBinaryViewBuilder views => new Views(views),
            NativeBinaryBuilder binary => new Bytes<NativeBinaryBuilder>(binary, static (b, value) => b.Append(value)),
            NativeFixedSizeBinaryBuilder binary => new Bytes<NativeFixedSizeBinaryBuilder>(binary, static (b, value) => b.Append(value)),
            NativeListBuilder lists => new Lists(lists.Values, lists.AppendLists, lists.AppendNull, () => lists.ItemCount, itemBytes),
            NativeLargeListBuilder lists => new Lists(lists.Values, lists.AppendLists, lists.AppendNull, () => lists.ItemCount, itemBytes),
            NativeFixedSizeListBuilder lists => new EvenLists(lists, itemBytes),
            NativeStructBuilder structs => new Structs(structs, itemBytes),
            _ => ValueTypes.Visit<FixedFactory, Column>(builder.Type, new(builder)),
        };

        protected static SlotMask Mask(in ColumnBlock block) => SlotMask.FromBits(MemoryMarshal.AsBytes(block.ValidWords), 0, block.Length);

        /// <summary>The validity of the rows kept; empty when each is valid.</summary>
        protected static SlotMask Mask(in ColumnBlock block, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch)
        {
            ulong* valid = BlockKernels.CompactValid(block, keep, kept, scratch);
            return valid == null ? default : SlotMask.FromBits(new ReadOnlySpan<byte>(valid, Masks.Words(kept) * sizeof(ulong)), 0, kept);
        }
    }

    private sealed class Nulls(NativeNullBuilder builder) : Column(StorageType.Null)
    {
        public override int Width => 0;

        public override void Append(in ColumnBlock block, BlockScratch scratch, bool share)
        {
            for (int i = 0; i < block.Length; i++) builder.AppendNull();
        }
    }

    private sealed class Bits(NativeBooleanBuilder builder) : Column(StorageType.Bit)
    {
        public override int Width => 1;

        public override void Append(in ColumnBlock block, BlockScratch scratch, bool share)
        {
            ReadOnlySpan<byte> bits = MemoryMarshal.AsBytes(block.Bits);
            if (block.Valid == null) builder.AppendBits(bits, 0, block.Length);
            else builder.AppendBits(bits, 0, Mask(block));
        }
    }

    private sealed class Fixed<T>(NativeFixedWidthBuilder<T> builder) : Column(StorageTypes.Of<T>()) where T : unmanaged
    {
        public override int Width => sizeof(T);

        public override void Append(in ColumnBlock block, BlockScratch scratch, bool share) =>
            block.As<T>().CopyTo(block.Valid == null ? builder.AppendSlots(block.Length) : builder.AppendUninitializedSlots(Mask(block)));

        public override bool AppendKept(in ColumnBlock block, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share)
        {
            SlotMask mask = Mask(block, keep, kept, scratch);
            MaskCompact.Values(block.As<T>(), keep, default, block.Length, mask.IsEmpty ? builder.AppendSlots(kept) : builder.AppendUninitializedSlots(mask));
            return true;
        }
    }

    private readonly struct FixedFactory(NativeColumnBuilder builder) : INumericVisitor<Column>
    {
        public Column Visit<T>(bool floating) where T : unmanaged, INumber<T> => new Fixed<T>((NativeFixedWidthBuilder<T>)builder);
    }

    private sealed class Views(NativeBinaryViewBuilder builder) : Column(StorageType.Views)
    {
        public override int Width => 16;

        public override void Append(in ColumnBlock block, BlockScratch scratch, bool share) =>
            builder.AppendViews(block.As<Int128>(), block.Valid == null ? default : Mask(block), block.DataBuffers, share);

        public override bool AppendKept(in ColumnBlock block, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share)
        {
            builder.AppendViews(block.As<Int128>(), keep, kept, Mask(block, keep, kept, scratch), block.DataBuffers, share);
            return true;
        }
    }

    private delegate void AppendLists(ReadOnlySpan<int> lengths, SlotMask valid);

    /// <summary>Lists of either width of offsets: the items into <paramref name="values"/>, then their lengths.</summary>
    private sealed class Lists(NativeColumnBuilder values, AppendLists appendLists, Action appendNull, Func<long> itemCount, long itemBytes) : Column(StorageType.List)
    {
        private readonly Column _items = For(values, itemBytes);

        public override int Width => sizeof(long);

        public override bool HoldsLists => true;

        public override bool HasRoom(in ColumnBlock block)
        {
            if (block.Storage != StorageType.List) return true; // nulls: no items
            ColumnBlock items = block.Items;
            return (itemCount() + items.Length) * Math.Max(1, _items.Width) <= itemBytes && _items.HasRoom(items);
        }

        private void Count(long more) => CountItems(itemCount() + more, _items.Width, itemBytes);

        public override void Append(in ColumnBlock block, BlockScratch scratch, bool share)
        {
            if (block.Storage == StorageType.Null)
            {
                for (int i = 0; i < block.Length; i++) appendNull();
                return;
            }
            int* offsets = (int*)block.Values;
            Span<int> lengths = scratch.Rent<int>(block.Length);
            for (int i = 0; i < lengths.Length; i++) lengths[i] = offsets[i + 1] - offsets[i];
            ColumnBlock items = block.Items;
            Count(items.Length);
            _items.AppendAll(items, scratch, share);
            appendLists(lengths, block.Valid == null ? default : Mask(block));
        }

        // The items of the rows kept straight from where they lie: copied once.
        public override bool AppendKept(in ColumnBlock block, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share)
        {
            int* offsets = scratch.RentPointer<int>(kept + 1);
            int items = ((int*)block.Values)[block.Length] - ((int*)block.Values)[0];
            int taken = BlockKernels.KeptItems((int*)block.Values, block.Length, keep, offsets, out ulong* itemsKept, scratch);
            Span<int> lengths = scratch.Rent<int>(kept);
            for (int i = 0; i < lengths.Length; i++) lengths[i] = offsets[i + 1] - offsets[i];
            Count(taken);
            _items.AppendAllKept(block.Items, new ReadOnlySpan<ulong>(itemsKept, Masks.Words(items)), taken, scratch, share);
            appendLists(lengths, Mask(block, keep, kept, scratch));
            return true;
        }
    }

    // The items of a batch's lists are counted here against what a buffer holds.
    private static void CountItems(long items, int width, long itemBytes)
    {
        if (items * Math.Max(1, width) > itemBytes)
            throw new NotSupportedException($"A query that holds {items} items of lists at once, of {width} bytes each (in a sort, a join's build side, rows read more than once, or one batch of the result): a column of them would pass 2 GB.");
    }

    /// <summary>Lists of one number of items, which a null row has too (null ones, where the block has none there).</summary>
    private sealed class EvenLists(NativeFixedSizeListBuilder builder, long itemBytes) : Column(StorageType.List)
    {
        private readonly Column _items = For(builder.Values, itemBytes);

        public override int Width => (int)Math.Min(int.MaxValue, (long)builder.ListSize * Math.Max(1, _items.Width));

        public override bool HoldsLists => true;

        // (Rows of nulls have items here too.)
        public override bool HasRoom(in ColumnBlock block) =>
            (builder.Length + block.Length) * Width <= itemBytes && (block.Storage != StorageType.List || _items.HasRoom(block.Items));

        private void Count(int rows) => CountItems((builder.Length + rows) * builder.ListSize, _items.Width, itemBytes);

        public override void Append(in ColumnBlock block, BlockScratch scratch, bool share)
        {
            Count(block.Length);
            if (block.Storage == StorageType.Null)
            {
                for (int i = 0; i < block.Length; i++) builder.AppendNull();
                return;
            }
            _items.AppendAll(IsEven(block) ? block.Items : Filled(block, scratch), scratch, share);
            if (block.Valid == null) builder.AppendSlots(block.Length);
            else builder.AppendSlots(Mask(block));
        }

        public override bool AppendKept(in ColumnBlock block, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share)
        {
            if (!IsEven(block)) return false;
            Count(kept);
            int taken = BlockKernels.KeptItems((int*)block.Values, block.Length, keep, scratch.RentPointer<int>(kept + 1), out ulong* itemsKept, scratch);
            ColumnBlock items = block.Items;
            _items.AppendAllKept(items, new ReadOnlySpan<ulong>(itemsKept, Masks.Words(items.Length)), taken, scratch, share);
            SlotMask valid = Mask(block, keep, kept, scratch);
            if (valid.IsEmpty) builder.AppendSlots(kept);
            else builder.AppendSlots(valid);
            return true;
        }

        // Whether each row, null or not, has as many items as the lists here.
        private bool IsEven(in ColumnBlock block)
        {
            int* offsets = (int*)block.Values;
            int size = builder.ListSize, uneven = 0;
            for (int i = 0; i < block.Length; i++) uneven |= offsets[i + 1] - offsets[i] ^ size;
            return uneven == 0;
        }

        // The items with null ones for the null rows, whatever lies under those.
        private ColumnBlock Filled(in ColumnBlock block, BlockScratch scratch)
        {
            int* offsets = (int*)block.Values;
            int size = builder.ListSize, count = checked(block.Length * size);
            int* rows = scratch.RentPointer<int>(count);
            for (int i = 0, at = 0; i < block.Length; i++, at += size)
            {
                bool valid = NestedBlocks.IsValid(block, i);
                int first = offsets[i] - offsets[0], items = offsets[i + 1] - offsets[i];
                if (valid && items != size) throw new InvalidOperationException($"A list of {items} items in a column of lists of {size}.");
                for (int k = 0; k < size; k++) rows[at + k] = valid ? first + k : -1;
            }
            return BlockKernels.Take(block.Items, rows, count, nullRows: true, scratch);
        }
    }

    private sealed class Structs(NativeStructBuilder builder, long itemBytes) : Column(StorageType.Struct)
    {
        private readonly Column[] _fields = [.. builder.Children.Select(b => For(b, itemBytes))];

        public override int Width => _fields.Max(static f => f.Width);

        public override bool HoldsLists => _fields.Any(static f => f.HoldsLists);

        public override bool HasRoom(in ColumnBlock block)
        {
            if (block.Storage != StorageType.Struct) return true;
            for (int f = 0; f < _fields.Length; f++)
            {
                if (!_fields[f].HasRoom(block.Field(f))) return false;
            }
            return true;
        }

        public override void Append(in ColumnBlock block, BlockScratch scratch, bool share)
        {
            if (block.Storage == StorageType.Null)
            {
                for (int i = 0; i < block.Length; i++) builder.AppendNull();
                return;
            }
            for (int f = 0; f < _fields.Length; f++) _fields[f].AppendAll(block.Field(f), scratch, share);
            if (block.Valid == null) builder.EndStructs(block.Length);
            else builder.EndStructs(Mask(block));
        }

        public override bool AppendKept(in ColumnBlock block, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share)
        {
            for (int f = 0; f < _fields.Length; f++) _fields[f].AppendAllKept(block.Field(f), keep, kept, scratch, share);
            SlotMask valid = Mask(block, keep, kept, scratch);
            if (valid.IsEmpty) builder.EndStructs(kept);
            else builder.EndStructs(valid);
            return true;
        }
    }

    private delegate void AppendBytes<in TBuilder>(TBuilder builder, ReadOnlySpan<byte> value);

    private sealed class Bytes<TBuilder>(TBuilder builder, AppendBytes<TBuilder> append) : Column(StorageType.Views) where TBuilder : NativeColumnBuilder
    {
        public override int Width => builder is NativeFixedSizeBinaryBuilder ? ((FixedSizeBinaryType)builder.Type).ByteWidth : sizeof(int);

        public override void Append(in ColumnBlock block, BlockScratch scratch, bool share)
        {
            ReadOnlySpan<ulong> valid = block.ValidWords;
            for (int i = 0; i < block.Length; i++)
            {
                if (valid.IsEmpty || (valid[i >> 6] >> (i & 63) & 1) != 0) append(builder, block.Bytes(i));
                else builder.AppendNull();
            }
        }
    }
}
