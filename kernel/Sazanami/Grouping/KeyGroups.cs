using System.Buffers;
using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Grouping;

/// <summary>
/// The distinct keys of a few key columns over a run of batches, each numbered in order of first appearance (a global
/// group id), and per batch its rows grouped: dense ids within the batch (for <see cref="Ordering.CountingSort"/>, whose
/// cost grows with the groups), mapped to the global ids. Keys are hashed and compared column by column, never
/// serialized per row; the keys seen are kept, column by column, in native memory of its own. Not thread-safe.
/// </summary>
/// <remarks>
/// Keys are equal as the IR's grouping takes them (kernel/Samidare/IR/SEMANTICS.md, Grouping keys): null equals null,
/// component by component; every floating NaN is one value and -0.0 equals 0.0; strings and binaries by their bytes,
/// whatever their layout (plain, large, view) from batch to batch; dictionary arrays by the values their entries stand
/// for; other values by what they store. <c>emptyIsNull</c> (per column) takes an empty string or binary as null, as
/// Hive partitions do: a caller's rule, off by default. A column keeps the kind and type of its first batch.
/// <see cref="Find"/> probes without adding keys (a hash join's probe, an anti-join's membership test), with the
/// caller's explicit <c>nullsEqual</c> (a backend never chooses it, SEMANTICS.md).
/// </remarks>
internal sealed partial class KeyGroups : IDisposable
{
    /// <summary>A row's hash before its first column (internal: tests build hash collisions).</summary>
    internal const ulong Seed = 0x243F_6A88_85A3_08D3UL;

    /// <summary>A null value's hash in a column.</summary>
    internal const ulong NullHash = 0x9E37_79B9_7F4A_7C15UL;

    private const ulong K = 0xFF51_AFD7_ED55_8CCDUL;

    private readonly bool[] _emptyIsNull;
    private readonly StoredKeys[] _stored;
    private readonly BatchKey[] _batch;
    private readonly NativeArray<BytesBuffer>[] _viewBuffers;
    private readonly List<MemoryHandle> _pins = [];

    private readonly NativeArray<ulong> _slots = new(); // in each the upper half of a key's hash above its group + 1; 0 when empty
    private int _slotCount;
    private readonly NativeArray<ulong> _groupHashes = new();
    private readonly NativeArray<int> _localOf = new(); // of keys given as arrays, per global group: its batch group + 1 in the batch being grouped, else 0
    private int _locals; // for so many groups
    private readonly NativeArray<ulong> _hashes = new();
    private readonly NativeArray<ulong> _leads = new(); // of each row, where some columns tell the partition (Lead): its bits
    private bool _led; // whether they are there
    // Per key column, of the batch being grouped: each row's value (-1: null) and image, read once by the hash pass.
    private readonly NativeArray<int>[] _at;
    private readonly NativeArray<UInt128>[] _images;

    /// <param name="keyCount">The key columns (at least one).</param>
    /// <param name="emptyIsNull">Per key column, whether an empty string or binary is null (none: no column).</param>
    public KeyGroups(int keyCount, ReadOnlySpan<bool> emptyIsNull = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(keyCount, 1);
        if (!emptyIsNull.IsEmpty && emptyIsNull.Length != keyCount)
            throw new ArgumentException($"{emptyIsNull.Length} emptyIsNull flags for {keyCount} key columns.", nameof(emptyIsNull));
        _emptyIsNull = emptyIsNull.IsEmpty ? new bool[keyCount] : emptyIsNull.ToArray();
        _stored = new StoredKeys[keyCount];
        _viewBuffers = new NativeArray<BytesBuffer>[keyCount];
        _at = new NativeArray<int>[keyCount];
        _images = new NativeArray<UInt128>[keyCount];
        for (int c = 0; c < keyCount; c++) (_stored[c], _viewBuffers[c], _at[c], _images[c]) = (new(), new(), new(), new());
        _batch = new BatchKey[keyCount];
        EmptyTable(1024);
    }

    /// <summary>The columns that tell a key's partition, of keys given as blocks; null: all.</summary>
    public KeyLead? Lead { get; init; }

    /// <summary>The key columns.</summary>
    public int KeyCount => _stored.Length;

    /// <summary>The distinct keys seen so far, over all batches (the next new key gets this id).</summary>
    public int Count { get; private set; }

    /// <summary>
    /// Groups the rows of one batch by its key columns. <paramref name="ids"/> receives each row's group within the
    /// batch (0.., in order of first appearance in it); <paramref name="groups"/> each batch group's global id (new keys
    /// added, numbered on); <paramref name="firstRows"/> the row where each batch group first appears. Returns the
    /// batch's group count. The spans hold at least the batch's rows.
    /// </summary>
    /// <exception cref="ArgumentException">Another column count, columns of unequal lengths, short spans, or a column whose
    /// kind or type differs from its first batch's.</exception>
    /// <exception cref="NotSupportedException">A key type not covered (lists, maps and structs are keys of blocks alone).</exception>
    public int Assign(IReadOnlyList<IArrowArray> keys, Span<int> ids, Span<int> groups, Span<int> firstRows)
    {
        ArgumentNullException.ThrowIfNull(keys);
        if (keys.Count != _stored.Length) throw new ArgumentException($"{keys.Count} key columns; the groups take {_stored.Length}.", nameof(keys));
        int rows = keys[0].Length;
        for (int c = 1; c < keys.Count; c++)
        {
            if (keys[c].Length != rows) throw new ArgumentException($"Key column {c} has {keys[c].Length} rows; column 0 has {rows}.", nameof(keys));
        }
        if (ids.Length < rows || groups.Length < rows || firstRows.Length < rows)
            throw new ArgumentException($"The ids, groups and first rows take {rows} entries each.");
        NotListed();

        int locals = 0;
        try
        {
            for (int c = 0; c < keys.Count; c++) Prepare(c, keys[c]);
            Span<ulong> hashes = HashRows(rows);
            // The table and the groups' batch groups held in locals: the loop runs per row, and these
            // only change when a key is added (then read again).
            Span<ulong> slots = _slots.AsSpan(0, _slotCount);
            Locals();
            Span<int> localOf = _localOf.Span;
            for (int row = 0; row < rows; row++)
            {
                ulong hash = Final(hashes[row]);
                int mask = slots.Length - 1, group;
                for (int slot = (int)hash & mask; ; slot = (slot + 1) & mask)
                {
                    ulong entry = slots[slot];
                    if (entry == 0)
                    {
                        group = Add(hash, row, slot);
                        slots = _slots.AsSpan(0, _slotCount);
                        Locals();
                        localOf = _localOf.Span;
                        break;
                    }
                    if (IsOf(entry, hash) && Matches(GroupIn(entry), row))
                    {
                        group = GroupIn(entry);
                        break;
                    }
                }
                ref int local = ref localOf[group];
                if (local == 0)
                {
                    groups[locals] = group;
                    firstRows[locals] = row;
                    local = ++locals;
                }
                ids[row] = local - 1;
            }
            return locals;
        }
        finally
        {
            for (int l = 0; l < locals; l++) _localOf.At(groups[l]) = 0;
            foreach (MemoryHandle pin in _pins) pin.Dispose();
            _pins.Clear();
            System.Array.Clear(_batch);
        }
    }

    // A place for each group there is by now.
    private void Locals()
    {
        if (Count <= _locals) return;
        _localOf.Grow(Count, _locals);
        _localOf.AsSpan(_locals, Count - _locals).Clear();
        _locals = Count;
    }

    /// <summary>
    /// The global group of each row of a batch's key columns, without adding keys: -1 for a row whose key was never
    /// assigned. With <paramref name="nullsEqual"/>, a null key value equals a null (as <c>Assign</c> groups
    /// them); without, a row with a null key value finds no group (a join's SQL equality). Returns the rows found. The
    /// columns must be of the kinds and types of the first batch assigned (a probe finds nothing before one is).
    /// </summary>
    /// <exception cref="ArgumentException">Another column count, columns of unequal lengths, a short span, or a column whose
    /// kind or type differs from its first batch's.</exception>
    public int Find(IReadOnlyList<IArrowArray> keys, bool nullsEqual, Span<int> groups)
    {
        ArgumentNullException.ThrowIfNull(keys);
        if (keys.Count != _stored.Length) throw new ArgumentException($"{keys.Count} key columns; the groups take {_stored.Length}.", nameof(keys));
        int rows = keys[0].Length;
        for (int c = 1; c < keys.Count; c++)
        {
            if (keys[c].Length != rows) throw new ArgumentException($"Key column {c} has {keys[c].Length} rows; column 0 has {rows}.", nameof(keys));
        }
        if (groups.Length < rows) throw new ArgumentException($"The groups take {rows} entries.", nameof(groups));
        NotListed();
        if (Count == 0)
        {
            groups[..rows].Fill(-1);
            return 0;
        }
        int found = 0;
        try
        {
            for (int c = 0; c < keys.Count; c++) Prepare(c, keys[c]);
            Span<ulong> hashes = HashRows(rows);
            Span<ulong> slots = _slots.AsSpan(0, _slotCount);
            for (int row = 0; row < rows; row++)
            {
                int group = -1;
                if (nullsEqual || !AnyNull(row))
                {
                    ulong hash = Final(hashes[row]);
                    int mask = slots.Length - 1;
                    for (int slot = (int)hash & mask; ; slot = (slot + 1) & mask)
                    {
                        ulong entry = slots[slot];
                        if (entry == 0) break;
                        if (IsOf(entry, hash) && Matches(GroupIn(entry), row))
                        {
                            group = GroupIn(entry);
                            found++;
                            break;
                        }
                    }
                }
                groups[row] = group;
            }
            return found;
        }
        finally
        {
            foreach (MemoryHandle pin in _pins) pin.Dispose();
            _pins.Clear();
            System.Array.Clear(_batch);
        }

        bool AnyNull(int row)
        {
            for (int c = 0; c < _at.Length; c++)
            {
                if (_at[c].At(row) < 0) return true;
            }
            return false;
        }
    }

    /// <summary>Forgets every key (and the columns' kinds); keeps the memory.</summary>
    public void Clear()
    {
        Count = 0;
        // Keys that were listed had no slots: the table is again one that finds or lists the keys to come.
        if (_listed) EmptyTable(_slotCount);
        else _slots.AsSpan(0, _slotCount).Clear();
        _listed = false;
        foreach (StoredKeys stored in _stored) stored.Reset();
        _packed = _layout is not null;
        _codes?.Clear();
        _places?.Clear();
        _apart = 0;
    }

    /// <summary>The native bytes it holds.</summary>
    public unsafe long ScratchBytes
    {
        get
        {
            long bytes = 8L * _slots.Capacity + 8L * _groupHashes.Capacity + 8L * _packedKeys.Capacity + 4L * _localOf.Capacity + 8L * _hashes.Capacity;
            foreach (StoredKeys stored in _stored) bytes += stored.ScratchBytes;
            for (int c = 0; c < _at.Length; c++) bytes += 4L * _at[c].Capacity + 16L * _images[c].Capacity;
            bytes += (_codes?.ScratchBytes ?? 0) + (_places?.ScratchBytes ?? 0);
            foreach (NativeArray<BytesBuffer> buffers in _viewBuffers) bytes += (long)sizeof(BytesBuffer) * buffers.Capacity;
            return bytes;
        }
    }

    public void Dispose()
    {
        if (_table is null) foreach (StoredKeys stored in _stored) stored.Dispose();
        _shared?.Dispose();
        foreach (NativeArray<BytesBuffer> buffers in _viewBuffers) buffers.Dispose();
        foreach (NativeArray<int> at in _at) at.Dispose();
        foreach (NativeArray<UInt128> images in _images) images.Dispose();
        _codes?.Dispose();
        _places?.Dispose();
        _slots.Dispose();
        _groupHashes.Dispose();
        _packedKeys.Dispose();
        _localOf.Dispose();
        _hashes.Dispose();
        _leads.Dispose();
    }

    /// <summary>Points the batch column at a key array, checking its kind against the column's first batch.</summary>
    private void Prepare(int c, IArrowArray array)
    {
        IArrowType type = array.Data.DataType is DictionaryType d ? d.ValueType : array.Data.DataType;
        KeyKind kind = KeyKinds.Of(type, out IArrowType family);
        if (kind == KeyKind.Nested) throw new NotSupportedException($"Grouping arrays by {type.Name} keys is not supported: lists, maps and structs are grouped as blocks.");
        StoredKeys stored = _stored[c];
        if (stored.Family is null) stored.Start(kind, family);
        else if (stored.Kind != kind || !ArrowTypes.SameType(stored.Family, family))
            throw new ArgumentException($"Key column {c} holds {ArrowTypes.Describe(type)}; its first batch held {ArrowTypes.Describe(stored.Family)}.");
        BatchKey.Prepare(ref _batch[c], array, kind, _emptyIsNull[c], _pins, _viewBuffers[c]);
    }

    /// <summary>The hash of each row of the batch's columns (before <see cref="Final"/>), its values and images kept.</summary>
    private Span<ulong> HashRows(int rows)
    {
        _hashes.Reserve(rows);
        Span<ulong> hashes = _hashes.AsSpan(0, rows);
        hashes.Fill(Seed);
        _led = _hashed = false;
        if (Lead?.Columns is { } lead)
        {
            // Those first: the hash so far has the bits of the partition.
            foreach (int c in lead) Column(c, hashes);
            _leads.Reserve(rows);
            for (int row = 0; row < rows; row++) _leads.At(row) = Final(hashes[row]) & PartitionMask;
            for (int c = 0; c < _batch.Length; c++)
            {
                if (!lead.Contains(c)) Column(c, hashes);
            }
            _led = true;
            return hashes;
        }
        for (int c = 0; c < _batch.Length; c++) Column(c, hashes);
        return hashes;

        void Column(int c, Span<ulong> hashes)
        {
            _at[c].Reserve(rows);
            _images[c].Reserve(rows);
            Hash(in _batch[c], hashes, _at[c].AsSpan(0, rows), _images[c].AsSpan(0, rows));
        }
    }

    /// <summary>
    /// Folds one column's value hashes into the rows' hashes, keeping each row's value and image: the kind and layout
    /// chosen once per column, the loop specialized by its reader.
    /// </summary>
    private static void Hash(in BatchKey key, Span<ulong> hashes, Span<int> at, Span<UInt128> images)
    {
        switch (key.Kind)
        {
            case KeyKind.Null:
                at.Fill(-1);
                images.Clear();
                for (int row = 0; row < hashes.Length; row++) hashes[row] = Fold(hashes[row], NullHash);
                break;
            case KeyKind.Fixed8: Hash<Fixed8Reader>(in key, hashes, at, images); break;
            case KeyKind.Fixed16: Hash<Fixed16Reader>(in key, hashes, at, images); break;
            case KeyKind.Fixed32: Hash<Fixed32Reader>(in key, hashes, at, images); break;
            case KeyKind.Fixed64: Hash<Fixed64Reader>(in key, hashes, at, images); break;
            case KeyKind.Fixed128: Hash<Fixed128Reader>(in key, hashes, at, images); break;
            case KeyKind.Bytes when key.Layout == BytesLayout.Views: Hash<ViewReader>(in key, hashes, at, images); break;
            case KeyKind.Bytes: Hash<BytesReader>(in key, hashes, at, images); break;
            case KeyKind.Nested: Hash<NestedReader>(in key, hashes, at, images); break;
            default: Hash<NormalizedReader>(in key, hashes, at, images); break; // booleans and floats
        }
    }

    private static void Hash<TReader>(in BatchKey key, Span<ulong> hashes, Span<int> at, Span<UInt128> images) where TReader : struct, IKeyReader
    {
        if (key.Plain)
        {
            for (int row = 0; row < hashes.Length; row++)
            {
                images[row] = TReader.Read(in key, row, out ulong value);
                at[row] = row;
                hashes[row] = Fold(hashes[row], value);
            }
            return;
        }
        for (int row = 0; row < hashes.Length; row++)
        {
            int resolved = key.Resolve(row);
            ulong value = NullHash;
            images[row] = resolved < 0 ? default : TReader.Read(in key, resolved, out value);
            at[row] = resolved;
            hashes[row] = Fold(hashes[row], value);
        }
    }

    /// <summary>A row's hash with one more column's value hash folded in (the hash before <see cref="Final"/>).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static ulong Fold(ulong hash, ulong value) => BitOperations.RotateLeft(hash * K, 31) ^ value;

    /// <summary>The 64-bit finalizer of MurmurHash3: every input bit reaches every output bit.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static ulong Final(ulong x)
    {
        x ^= x >> 33;
        x *= 0xFF51_AFD7_ED55_8CCDUL;
        x ^= x >> 33;
        x *= 0xC4CE_B9FE_1A85_EC53UL;
        x ^= x >> 33;
        return x;
    }

    /// <summary>Adds row <paramref name="row"/>'s key (hash <paramref name="hash"/>) as a new group, in empty slot <paramref name="slot"/>.</summary>
    private int Add(ulong hash, int row, int slot)
    {
        int group = Count;
        for (int c = 0; c < _stored.Length; c++) _stored[c].Append(group, in _batch[c], _at[c].At(row), _images[c].At(row));
        return Added(hash, slot);
    }

    // The next group, its key stored already, into the table.
    private int Added(ulong hash, int slot)
    {
        int group = Count;
        if (!_packed)
        {
            _groupHashes.Grow(group + 1, group);
            _groupHashes.At(group) = hash;
        }
        if (_places is { } places) _stored[0].Place(places, group);
        _slots.At(slot) = Slot(hash, group);
        Count++;
        if (Count * 2 > _slotCount) Rehash();
        return group;
    }

    /// <summary>Whether group <paramref name="group"/>'s key is row <paramref name="row"/>'s.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool Matches(int group, int row)
    {
        for (int c = 0; c < _stored.Length; c++)
        {
            if (!_stored[c].Matches(group, in _batch[c], _at[c].At(row), _images[c].At(row))) return false;
        }
        return true;
    }

    private static ulong Slot(ulong hash, int group) => hash & 0xFFFF_FFFF_0000_0000UL | (uint)(group + 1);

    /// <summary>Whether the key in a slot may be one with this hash: half of it is there, the other half chose the slot, roughly.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool IsOf(ulong entry, ulong hash) => (entry ^ hash) >> 32 == 0;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int GroupIn(ulong entry) => (int)(uint)entry - 1;

    private void EmptyTable(int slots)
    {
        _slots.Reserve(slots);
        _slotCount = slots;
        _slots.AsSpan(0, slots).Clear();
    }

    // The table of slots laid out anew, for the keys there are.
    private void FillSlots(int slots)
    {
        EmptyTable(slots);
        int mask = _slotCount - 1;
        for (int group = 0; group < Count; group++)
        {
            ulong hash = _packed ? KeyLayout.Hash(_packedKeys.At(group)) : _groupHashes.At(group);
            int slot = (int)hash & mask;
            while (_slots.At(slot) != 0) slot = (slot + 1) & mask;
            _slots.At(slot) = Slot(hash, group);
        }
    }

    private void Rehash()
    {
        FillSlots(_slotCount * 2);
        if (_stored is not [{ Kind: KeyKind.Fixed8 or KeyKind.Fixed16 or KeyKind.Fixed32 or KeyKind.Fixed64 } only]) return;
        only.Place(_places ??= new(), Count, 2 * _slotCount);
    }
}
