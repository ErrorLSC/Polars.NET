using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

/// <summary>
/// Values taken out of blocks one by one and kept by number (a value, or a null, of each group), of any storage: they are
/// copied, and may be replaced any number of times. One thread's at a time; what it holds any number may read.
/// </summary>
internal abstract unsafe class ValueSlots : IDisposable
{
    /// <summary>Slots for values of <paramref name="type"/>, lists, maps and structs too (<see cref="ListSlots"/>, <see cref="StructSlots"/>).</summary>
    public static ValueSlots Create(IArrowType type) => type switch
    {
        MapType map => new ListSlots(map.KeyValueType),
        ListType or LargeListType or FixedSizeListType => new ListSlots(((NestedType)type).Fields[0].DataType),
        StructType fields => new StructSlots([.. fields.Fields.Select(static f => Create(f.DataType))]),
        _ => Create(StorageTypes.InBlocks(type)),
    };

    /// <summary>Slots for values stored as <paramref name="storage"/>, which are no lists or structs (strings and binaries: <see cref="TextSlots"/>).</summary>
    public static ValueSlots Create(StorageType storage) => storage switch
    {
        StorageType.Null => new NoSlots(),
        StorageType.Bit => new BitSlots(),
        StorageType.Views => new TextSlots(),
        _ => StorageTypes.Size(storage) switch
        {
            1 => new FixedSlots<byte>(storage),
            2 => new FixedSlots<ushort>(storage),
            4 => new FixedSlots<uint>(storage),
            8 => new FixedSlots<ulong>(storage),
            16 => new FixedSlots<Int128>(storage),
            _ => throw new ArgumentException($"{storage} values are not kept by number."),
        },
    };

    /// <summary>The bytes of long strings and of the items of lists it holds memory for, lost ones among them.</summary>
    public virtual long BytesUsed => 0;

    /// <summary>1 for a slot with a value, 0 for one that is null.</summary>
    protected NativeArray<byte> Valid { get; } = new();

    /// <summary>Makes the slots from <paramref name="from"/> to before <paramref name="to"/>, all null.</summary>
    public virtual void Grow(int from, int to)
    {
        Valid.Grow(to, from);
        Valid.AsSpan(from, to - from).Clear();
    }

    /// <summary>Puts row <c>rows[i]</c> of <paramref name="block"/> into slot <c>slots[i]</c>: the rows ascending; of a slot named twice the last one counts.</summary>
    public void Set(in ColumnBlock block, int* rows, int* slots, int count, BlockScratch scratch)
    {
        if (count == 0) return;
        ColumnBlock taken = count == block.Length ? block : BlockKernels.Take(block, rows, count, nullRows: false, scratch);
        taken = BlockKernels.Flatten(taken, taken.Storage, scratch);
        byte* valid = Valid.Pointer;
        if (taken.Storage == StorageType.Null) for (int i = 0; i < count; i++) valid[slots[i]] = 0;
        else if (taken.Valid == null) for (int i = 0; i < count; i++) valid[slots[i]] = 1;
        else for (int i = 0; i < count; i++) valid[slots[i]] = (byte)(taken.Valid[i >> 6] >> (i & 63) & 1);
        if (taken.Storage != StorageType.Null) Write(taken, slots, scratch);
    }

    /// <summary>The values of a flat block into the slots; what a null leaves there does not matter.</summary>
    protected abstract void Write(in ColumnBlock values, int* slots, BlockScratch scratch);

    /// <summary>Copies slot <c>from[i]</c> of <paramref name="other"/>, of the same storage, into slot <c>slots[i]</c>.</summary>
    public virtual void Set(ValueSlots other, int* from, int* slots, int count)
    {
        for (int i = 0; i < count; i++) Valid.At(slots[i]) = other.Valid.At(from[i]);
    }

    /// <summary>Room for <paramref name="count"/> slots, those of <paramref name="parts"/> parts, to be put there (<see cref="Put"/>).</summary>
    public virtual void Reserve(int count, int parts) => Valid.Reserve(count);

    /// <summary>
    /// The first <paramref name="count"/> slots of <paramref name="part"/>, the <paramref name="number"/>-th of the parts, as those from
    /// <paramref name="at"/> on; side by side with others. The part is over then. No slot is set after it.
    /// </summary>
    public virtual void Put(ValueSlots part, int number, int count, int at) => part.Valid.AsSpan(0, count).CopyTo(Valid.AsSpan(at));

    /// <summary>The slots <paramref name="order"/> names, each once, numbered anew in its order.</summary>
    public virtual void Reorder(ReadOnlySpan<int> order) => Valid.Reorder(order);

    /// <summary>No slots, the memory kept.</summary>
    public virtual void Clear()
    {
    }

    /// <summary><paramref name="length"/> slots from <paramref name="start"/> on, as a flat block over their own memory: until a slot is set.</summary>
    public ColumnBlock Read(int start, int length, BlockScratch scratch)
    {
        ColumnBlock block = Values(start, length, scratch);
        ReadOnlySpan<byte> valid = Valid.AsSpan(start, length);
        if (block.Storage == StorageType.Null || !valid.Contains((byte)0)) return block;
        block.Valid = Bits(valid, scratch);
        return block;
    }

    /// <summary>The <paramref name="count"/> slots <paramref name="slots"/> names, in any order, as a flat block: until a slot is set.</summary>
    public ColumnBlock Read(int* slots, int count, BlockScratch scratch)
    {
        ColumnBlock block = Values(slots, count, scratch);
        if (block.Storage == StorageType.Null) return block;
        // (Every byte is written.)
        byte* ones = scratch.RentPointer<byte>(count), valid = Valid.Pointer;
        for (int i = 0; i < count; i++) ones[i] = valid[slots[i]];
        ReadOnlySpan<byte> all = new(ones, count);
        if (all.Contains((byte)0)) block.Valid = Bits(all, scratch);
        return block;
    }

    /// <summary>Whether a slot holds a value.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Has(int slot) => Valid.Pointer[slot] != 0;

    /// <summary>
    /// The first <paramref name="count"/> slots as a flat block over their own memory, each at its number, until a slot is set: the
    /// values alone (which slots hold one is not said: <see cref="Has"/>; what a null's is does not matter), and only of the
    /// <paramref name="some"/> slots <paramref name="slots"/> names: what the block says of another slot is undefined.
    /// </summary>
    public virtual ColumnBlock Raw(int* slots, int some, int count, BlockScratch scratch) => Values(0, count, scratch);

    protected abstract ColumnBlock Values(int start, int length, BlockScratch scratch);

    /// <summary>The values alone of the slots named.</summary>
    protected abstract ColumnBlock Values(int* slots, int count, BlockScratch scratch);

    private static ulong* Bits(ReadOnlySpan<byte> ones, BlockScratch scratch)
    {
        ulong* bits = scratch.RentPointer<ulong>(Masks.Words(ones.Length));
        for (int start = 0; start < ones.Length; start += 64)
        {
            ReadOnlySpan<byte> some = ones.Slice(start, Math.Min(64, ones.Length - start));
            ulong word = 0;
            for (int i = 0; i < some.Length; i++) word |= (ulong)some[i] << i;
            bits[start >> 6] = word;
        }
        return bits;
    }

    public virtual void Dispose() => Valid.Dispose();

    /// <summary>Of a column that holds no value.</summary>
    private sealed class NoSlots : ValueSlots
    {
        protected override void Write(in ColumnBlock values, int* slots, BlockScratch scratch) => throw new ArgumentException($"{values.Storage} values in a column of nulls.");

        protected override ColumnBlock Values(int start, int length, BlockScratch scratch) => ColumnBlock.Nulls(length);

        protected override ColumnBlock Values(int* slots, int count, BlockScratch scratch) => ColumnBlock.Nulls(count);
    }

    private sealed class BitSlots : ValueSlots
    {
        private readonly NativeArray<byte> _ones = new();

        public override void Grow(int from, int to)
        {
            base.Grow(from, to);
            _ones.Grow(to, from);
            _ones.AsSpan(from, to - from).Clear();
        }

        protected override void Write(in ColumnBlock values, int* slots, BlockScratch scratch)
        {
            ulong* bits = (ulong*)values.Values;
            for (int i = 0; i < values.Length; i++) _ones.At(slots[i]) = (byte)(bits[i >> 6] >> (i & 63) & 1);
        }

        public override void Set(ValueSlots other, int* from, int* slots, int count)
        {
            base.Set(other, from, slots, count);
            NativeArray<byte> others = ((BitSlots)other)._ones;
            for (int i = 0; i < count; i++) _ones.At(slots[i]) = others.At(from[i]);
        }

        public override void Reserve(int count, int parts)
        {
            base.Reserve(count, parts);
            _ones.Reserve(count);
        }

        public override void Put(ValueSlots part, int number, int count, int at)
        {
            base.Put(part, number, count, at);
            ((BitSlots)part)._ones.AsSpan(0, count).CopyTo(_ones.AsSpan(at));
        }

        public override void Reorder(ReadOnlySpan<int> order)
        {
            base.Reorder(order);
            _ones.Reorder(order);
        }

        protected override ColumnBlock Values(int start, int length, BlockScratch scratch) => ColumnBlock.Flat(StorageType.Bit, Bits(_ones.AsSpan(start, length), scratch), null, length);

        protected override ColumnBlock Values(int* slots, int count, BlockScratch scratch)
        {
            byte* ones = scratch.RentPointer<byte>(count);
            for (int i = 0; i < count; i++) ones[i] = _ones.At(slots[i]);
            return ColumnBlock.Flat(StorageType.Bit, Bits(new(ones, count), scratch), null, count);
        }

        // The bits of the slots named alone are written (the memory is not zeroed): no other is read.
        public override ColumnBlock Raw(int* slots, int some, int count, BlockScratch scratch)
        {
            ulong* bits = scratch.RentPointer<ulong>(Masks.Words(count));
            byte* ones = _ones.Pointer;
            for (int i = 0; i < some; i++)
            {
                int slot = slots[i];
                bits[slot >> 6] = bits[slot >> 6] & ~(1UL << (slot & 63)) | (ulong)ones[slot] << (slot & 63);
            }
            return ColumnBlock.Flat(StorageType.Bit, bits, null, count);
        }

        public override void Dispose()
        {
            base.Dispose();
            _ones.Dispose();
        }
    }

    private sealed class FixedSlots<T>(StorageType storage) : ValueSlots where T : unmanaged
    {
        private readonly NativeArray<T> _values = new();

        public override void Grow(int from, int to)
        {
            base.Grow(from, to);
            _values.Grow(to, from);
            _values.AsSpan(from, to - from).Clear(); // a null's number may be computed with
        }

        protected override void Write(in ColumnBlock values, int* slots, BlockScratch scratch)
        {
            T* from = (T*)values.Values, to = _values.Pointer;
            for (int i = 0; i < values.Length; i++) to[slots[i]] = from[i];
        }

        public override void Set(ValueSlots other, int* from, int* slots, int count)
        {
            base.Set(other, from, slots, count);
            T* others = ((FixedSlots<T>)other)._values.Pointer, to = _values.Pointer;
            for (int i = 0; i < count; i++) to[slots[i]] = others[from[i]];
        }

        public override void Reserve(int count, int parts)
        {
            base.Reserve(count, parts);
            _values.Reserve(count);
        }

        public override void Put(ValueSlots part, int number, int count, int at)
        {
            base.Put(part, number, count, at);
            ((FixedSlots<T>)part)._values.AsSpan(0, count).CopyTo(_values.AsSpan(at));
        }

        public override void Reorder(ReadOnlySpan<int> order)
        {
            base.Reorder(order);
            _values.Reorder(order);
        }

        protected override ColumnBlock Values(int start, int length, BlockScratch scratch) => ColumnBlock.Flat(storage, _values.Pointer + start, null, length);

        protected override ColumnBlock Values(int* slots, int count, BlockScratch scratch)
        {
            T* from = _values.Pointer, to = scratch.RentPointer<T>(count);
            for (int i = 0; i < count; i++) to[i] = from[slots[i]];
            return ColumnBlock.Flat(storage, to, null, count);
        }

        public override void Dispose()
        {
            base.Dispose();
            _values.Dispose();
        }
    }
}

/// <summary>
/// Strings or binaries kept by number, as views; the bytes of long ones lie in memory of its own. One that replaces another
/// takes its place where it is no longer; what is lost so is won back once it is most of that memory.
/// </summary>
/// <param name="most">The most bytes of long strings.</param>
internal sealed unsafe class TextSlots(int most) : ValueSlots
{
    public TextSlots() : this(System.Array.MaxLength)
    {
    }

    private readonly NativeArray<Int128> _views = new(); // a null's is that of an empty string
    private NativeArray<byte> _bytes = new();
    private int _used;
    private long _lost; // of those used, the bytes no view has
    private int _count;
    private NativeArray<byte>?[] _parts = []; // once it is put together of parts: the bytes of each

    public override long BytesUsed => _used;

    public override void Grow(int from, int to)
    {
        base.Grow(from, to);
        _views.Grow(to, from);
        _views.AsSpan(from, to - from).Clear();
        _count = to;
    }

    protected override void Write(in ColumnBlock values, int* slots, BlockScratch scratch)
    {
        for (int i = 0; i < values.Length; i++) Write(slots[i], Valid.At(slots[i]) != 0 ? values.Bytes(i) : default);
    }

    public override void Set(ValueSlots other, int* from, int* slots, int count)
    {
        base.Set(other, from, slots, count);
        for (int i = 0; i < count; i++) Write(slots[i], ((TextSlots)other).Value(from[i]));
    }

    /// <summary>
    /// Puts the values of <paramref name="block"/> into the slots of their groups where they are less than what is there, or
    /// <paramref name="greatest"/>: greater, by their bytes. A null is no value; one there gives way to any.
    /// </summary>
    /// <param name="block">Strings or binaries as views, or nulls.</param>
    /// <param name="groups">The slot of each row; null: all are of <paramref name="only"/>.</param>
    /// <param name="only">That slot.</param>
    /// <param name="greatest">Whether the greatest are looked for.</param>
    /// <param name="scratch">Memory to work in.</param>
    public void Pick(in ColumnBlock block, int* groups, int only, bool greatest, BlockScratch scratch)
    {
        if (block.Storage == StorageType.Null || block.Length == 0) return;
        if (block.Encoding == BlockEncoding.Constant)
        {
            ColumnBlock one = block;
            one.Length = 1;
            if (groups == null)
            {
                Pick(BlockKernels.Flatten(one, StorageType.Views, scratch), &only, greatest);
                return;
            }
        }
        ColumnBlock values = BlockKernels.Flatten(block, StorageType.Views, scratch);
        if (groups != null)
        {
            Pick(values, groups, greatest);
            return;
        }
        // The one of the block first: only that is copied.
        int best = -1;
        for (int i = 0; i < values.Length; i++)
        {
            if (values.Valid != null && (values.Valid[i >> 6] >> (i & 63) & 1) == 0) continue;
            if (best < 0 || Precedes((byte*)values.Values + 16L * i, values.DataBuffers, (byte*)values.Values + 16L * best, values.DataBuffers, greatest)) best = i;
        }
        if (best >= 0) Pick(BlockKernels.Take(values, &best, 1, nullRows: false, scratch), &only, greatest);
    }

    private void Pick(in ColumnBlock values, int* groups, bool greatest)
    {
        byte* views = (byte*)values.Values;
        ReadOnlySpan<BytesBuffer> buffers = values.DataBuffers;
        for (int i = 0; i < values.Length; i++)
        {
            if (values.Valid == null || (values.Valid[i >> 6] >> (i & 63) & 1) != 0) Pick(groups[i], views + 16L * i, buffers, greatest);
        }
    }

    /// <summary>As of a block, of the slots of <paramref name="other"/> from <paramref name="first"/> on, whose slots here are <paramref name="groups"/>.</summary>
    public void Pick(TextSlots other, ReadOnlySpan<int> groups, int first, bool greatest)
    {
        BytesBuffer buffer = new(other._bytes.Pointer, other._used);
        for (int g = 0; g < groups.Length; g++)
        {
            if (other.Valid.At(first + g) != 0) Pick(groups[g], (byte*)(other._views.Pointer + first + g), new(in buffer), greatest);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void Pick(int slot, byte* view, ReadOnlySpan<BytesBuffer> buffers, bool greatest)
    {
        if (Valid.At(slot) != 0)
        {
            BytesBuffer own = new(_bytes.Pointer, _used);
            if (!Precedes(view, buffers, (byte*)(_views.Pointer + slot), new(in own), greatest)) return;
        }
        Valid.At(slot) = 1;
        Write(slot, Bytes(view, buffers));
    }

    // Whether a value is before another one (or behind it): most are told apart by the bytes a view has.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool Precedes(byte* a, ReadOnlySpan<BytesBuffer> buffersOfA, byte* b, ReadOnlySpan<BytesBuffer> buffersOfB, bool greatest)
    {
        uint x = Prefix(a), y = Prefix(b);
        if (x != y) return x < y != greatest;
        int order = Bytes(a, buffersOfA).SequenceCompareTo(Bytes(b, buffersOfB));
        return greatest ? order > 0 : order < 0;
    }

    // The first four bytes, zero past the end, as a number of their order. The bytes past the end of a short string may be any.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static uint Prefix(byte* view)
    {
        uint prefix = BinaryPrimitives.ReverseEndianness(*(uint*)(view + 4));
        int length = *(int*)view;
        return length >= 4 ? prefix : length == 0 ? 0 : prefix & uint.MaxValue << 8 * (4 - length);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ReadOnlySpan<byte> Bytes(byte* view, ReadOnlySpan<BytesBuffer> buffers)
    {
        int length = *(int*)view;
        return length <= BytesTests.MaxInline ? new(view + 4, length) : BinaryKernels.Long(new ReadOnlySpan<byte>(view, 16), buffers);
    }

    private ReadOnlySpan<byte> Value(int slot)
    {
        int* view = (int*)(_views.Pointer + slot);
        return new(view[0] <= BytesTests.MaxInline ? (byte*)(view + 1) : _bytes.Pointer + view[3], view[0]);
    }

    // The bytes come from elsewhere: this one's may move.
    private void Write(int slot, ReadOnlySpan<byte> value)
    {
        int* view = (int*)(_views.Pointer + slot);
        int before = view[0] > BytesTests.MaxInline ? view[0] : 0, at = view[3];
        _lost += before;
        if (value.Length <= BytesTests.MaxInline)
        {
            _views.At(slot) = NativeBinaryViewBuilder.View(value, 0, 0);
            return;
        }
        if (value.Length <= before) _lost -= value.Length;
        else
        {
            _views.At(slot) = 0;
            at = Room(value.Length);
        }
        value.CopyTo(_bytes.AsSpan(at, value.Length));
        _views.At(slot) = NativeBinaryViewBuilder.View(value, 0, at);
    }

    /// <exception cref="NotSupportedException">All of them have more than 2 GB.</exception>
    private int Room(int length)
    {
        long end = (long)_used + length;
        if (end > Math.Min(_bytes.Capacity, most))
        {
            // Each slot is looked at then, and what is left copied: not for less than that.
            if (_lost > _used - _lost + 16L * _count || end > most && _lost > 0) Compact(length);
            end = (long)_used + length;
            if (end > most) throw new NotSupportedException($"The strings kept of all groups (the first, the last, the least or the greatest one of each) take more than {most} bytes together.");
            _bytes.Grow((int)end, _used);
        }
        int at = _used;
        _used = (int)end;
        return at;
    }

    private void Compact(int length)
    {
        int left = (int)(_used - _lost), at = 0;
        using NativeArray<byte> kept = new(Math.Max(1, left));
        for (int slot = 0; slot < _count; slot++)
        {
            if (*(int*)(_views.Pointer + slot) <= BytesTests.MaxInline) continue;
            ReadOnlySpan<byte> value = Value(slot);
            value.CopyTo(kept.AsSpan(at, value.Length));
            _views.At(slot) = NativeBinaryViewBuilder.View(value, 0, at);
            at += value.Length;
        }
        // Back into the memory there is: this was no more often than it doubled.
        kept.AsSpan(0, at).CopyTo(_bytes.Span);
        (_used, _lost) = (at, 0);
    }

    public override void Reserve(int count, int parts)
    {
        base.Reserve(count, parts);
        _views.Reserve(count);
        _parts = new NativeArray<byte>?[parts];
    }

    // The bytes stay where the part has them: only its views are copied.
    public override void Put(ValueSlots part, int number, int count, int at)
    {
        base.Put(part, number, count, at);
        TextSlots text = (TextSlots)part;
        Int128* from = text._views.Pointer, to = _views.Pointer + at;
        for (int i = 0; i < count; i++)
        {
            to[i] = from[i];
            int* view = (int*)(to + i);
            if (view[0] > BytesTests.MaxInline) view[2] = number;
        }
        (_parts[number], text._bytes) = (text._bytes, new());
    }

    public override void Reorder(ReadOnlySpan<int> order)
    {
        base.Reorder(order);
        _views.Reorder(order);
    }

    public override void Clear() => (_used, _lost, _count) = (0, 0, 0);

    protected override ColumnBlock Values(int start, int length, BlockScratch scratch)
    {
        ColumnBlock block = ColumnBlock.Flat(StorageType.Views, _views.Pointer + start, null, length);
        block.BufferCount = Math.Max(1, _parts.Length);
        block.Buffers = scratch.RentPointer<BytesBuffer>(block.BufferCount);
        block.Buffers[0] = new(_bytes.Pointer, _used);
        for (int p = 0; p < _parts.Length; p++) block.Buffers[p] = _parts[p] is { } bytes ? new(bytes.Pointer, bytes.Capacity) : default;
        return block;
    }

    protected override ColumnBlock Values(int* slots, int count, BlockScratch scratch)
    {
        ColumnBlock block = Values(0, count, scratch);
        Int128* views = scratch.RentPointer<Int128>(count);
        for (int i = 0; i < count; i++) views[i] = _views.At(slots[i]);
        block.Values = views;
        return block;
    }

    public override void Dispose()
    {
        base.Dispose();
        _views.Dispose();
        _bytes.Dispose();
        foreach (NativeArray<byte>? part in _parts) part?.Dispose();
        _parts = [];
    }
}
