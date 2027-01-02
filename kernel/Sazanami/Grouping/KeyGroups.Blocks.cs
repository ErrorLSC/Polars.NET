using System.Runtime.CompilerServices;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Expressions;

namespace Kaminari.Sazanami.Grouping;

// The key columns as column blocks: each row's global group at once, and the keys read back.
internal sealed partial class KeyGroups
{
    private KeyCodes? _codes; // null until the first block; off for good where it does not pay
    private KeyPlaces? _places; // null until the table grows, and where keys are no single whole numbers

    /// <summary>
    /// The global group of each row (<paramref name="groups"/>, as many as rows) by key columns given as blocks of the
    /// types <paramref name="types"/> (strings and binaries as views; the same types each time). New keys are numbered on
    /// in order of first appearance. One table takes blocks alone, or arrays alone.
    /// </summary>
    /// <remarks>Keys of a few bytes are looked up by a 64-bit code first (<see cref="KeyCodes"/>).</remarks>
    public void Assign(ReadOnlySpan<ColumnBlock> keys, ReadOnlySpan<IArrowType> types, Span<int> groups, BlockScratch scratch)
    {
        if (keys.Length != _stored.Length || types.Length != keys.Length) throw new ArgumentException($"{keys.Length} key columns of {types.Length} types; the groups take {_stored.Length}.", nameof(keys));
        NotListed();
        int rows = groups.Length;
        Span<ColumnBlock> flat = scratch.Rent<ColumnBlock>(keys.Length);
        for (int c = 0; c < keys.Length; c++)
        {
            if (keys[c].Length != rows) throw new ArgumentException($"Key column {c} has {keys[c].Length} rows, not {rows}.", nameof(keys));
            flat[c] = BlockKernels.Flatten(keys[c], keys[c].Storage, scratch);
        }
        _codes ??= new();
        if (_codes.TryFind(flat, groups, scratch)) return;
        Adopt();
        if (_apart < MostApart)
        {
            Span<ulong> starts = scratch.RentMask(rows);
            int most = rows / LeastRun, runs = KeyRuns.Starts(flat, rows, starts, most);
            _apart = runs > most ? _apart + 1 : 0;
            if (runs <= most)
            {
                foreach (ref ColumnBlock key in flat) key = BlockKernels.Compact(key, starts, runs, scratch);
                Span<int> ofRuns = scratch.Rent<int>(runs);
                Look(flat, types, ofRuns, scratch);
                KeyRuns.Spread(starts, ofRuns, groups);
                _codes.Learn(groups);
                return;
            }
        }
        Look(flat, types, groups, scratch);
        _codes.Learn(groups);
    }

    /// <summary>The rows a run of equal keys has at least, on average, for one of each to be looked up alone.</summary>
    private const int LeastRun = 2;

    /// <summary>The blocks on end without such runs before none is looked for.</summary>
    private const int MostApart = 4;

    private int _apart; // blocks on end without them

    // The group of each row of flat key columns whose codes say none.
    private void Look(ReadOnlySpan<ColumnBlock> flat, ReadOnlySpan<IArrowType> types, Span<int> groups, BlockScratch scratch)
    {
        int rows = groups.Length;
        try
        {
            for (int c = 0; c < flat.Length; c++) Prepare(c, flat[c], types[c]);
            if (_table is { } shared ? PlacedShared(shared, groups) : _places is { } places && places.TryFind(in _batch[0], groups)) return;
            if (!_packed || !TryLookPacked(groups, scratch))
            {
                if (_packed) Unpack();
                HashRows(rows);
                if (_layout is not null) HashByCodes(rows);
                if (_table is { } table) LookShared(table, groups, scratch);
                else Look(groups, scratch);
            }
        }
        finally
        {
            System.Array.Clear(_batch);
        }
    }

    /// <summary>
    /// Adds the keys of the rows <paramref name="rows"/> of key columns given as blocks (as <see cref="Assign(ReadOnlySpan{ColumnBlock}, ReadOnlySpan{IArrowType}, Span{int}, BlockScratch)"/>
    /// takes them) as new groups, numbered on in the order of <paramref name="rows"/>, without looking whether a key is there
    /// already: for rows that come group after group, where whoever groups them knows the row each group starts at. Keys are
    /// stored as they are compared (a zero without its sign, a NaN without its payload). A table takes all its keys this way or
    /// none: they are found by nothing, only read back (<see cref="Keys"/>, <see cref="TextBytes"/>).
    /// </summary>
    /// <exception cref="InvalidOperationException">The table has keys that were assigned or merged.</exception>
    public void Append(ReadOnlySpan<ColumnBlock> keys, ReadOnlySpan<IArrowType> types, ReadOnlySpan<int> rows, BlockScratch scratch)
    {
        if (keys.Length != _stored.Length || types.Length != keys.Length) throw new ArgumentException($"{keys.Length} key columns of {types.Length} types; the groups take {_stored.Length}.", nameof(keys));
        if (!_listed)
        {
            if (Count > 0) throw new InvalidOperationException("Keys that are found by their hashes are not listed as well.");
            _listed = true;
            _packed = false;
            _slots.Dispose();
        }
        if (rows.IsEmpty) return;
        try
        {
            for (int c = 0; c < keys.Length; c++) Prepare(c, BlockKernels.Flatten(keys[c], keys[c].Storage, scratch), types[c]);
            for (int c = 0; c < keys.Length; c++)
            {
                ref readonly BatchKey key = ref _batch[c];
                StoredKeys stored = _stored[c];
                switch (key.Kind)
                {
                    case KeyKind.Fixed8: stored.Append<Fixed8Reader>(Count, in key, rows); break;
                    case KeyKind.Fixed16: stored.Append<Fixed16Reader>(Count, in key, rows); break;
                    case KeyKind.Fixed32: stored.Append<Fixed32Reader>(Count, in key, rows); break;
                    case KeyKind.Fixed64: stored.Append<Fixed64Reader>(Count, in key, rows); break;
                    case KeyKind.Fixed128: stored.Append<Fixed128Reader>(Count, in key, rows); break;
                    default: stored.Append<NormalizedReader>(Count, in key, rows); break; // booleans and floats; nulls and byte strings are read by none
                }
            }
        }
        finally
        {
            System.Array.Clear(_batch);
        }
        Count += rows.Length;
    }

    /// <summary>Makes room for the keys of <paramref name="groups"/> groups (not for the bytes of strings), of a table without keys yet: none is copied as they are added.</summary>
    public void Reserve(int groups)
    {
        if (Count > 0) throw new InvalidOperationException("Room is made before the first key.");
        if (_packed) _packedKeys.Reserve(Math.Max(1, groups));
        else foreach (StoredKeys stored in _stored) stored.Reserve(groups);
    }

    private bool _listed; // its keys are listed (Append), found by nothing: no slots, no hashes

    private void NotListed()
    {
        if (_listed) throw new InvalidOperationException("Keys that were listed as their groups came are found by nothing: they are only read.");
    }

    /// <summary>
    /// Takes in the keys of <paramref name="other"/>, which had the same columns: <paramref name="groups"/> receives, for
    /// each of its groups, the group its key has here (new keys numbered on, in the order it has them). Nothing is hashed again.
    /// </summary>
    /// <exception cref="ArgumentException">Columns of another count, kind or type.</exception>
    public void Merge(KeyGroups other, Span<int> groups)
    {
        if (groups.Length != other.Count) throw new ArgumentException($"{groups.Length} groups for {other.Count} keys.", nameof(groups));
        Merge(other, 0, groups);
    }

    /// <summary>As <see cref="Merge(KeyGroups, Span{int})"/>, of some of the groups of <paramref name="other"/>: as many as <paramref name="groups"/> has places, from <paramref name="first"/> on.</summary>
    public void Merge(KeyGroups other, int first, Span<int> groups)
    {
        if (other._stored.Length != _stored.Length) throw new ArgumentException($"Keys of {other._stored.Length} columns; the groups take {_stored.Length}.", nameof(other));
        if ((uint)first > (uint)other.Count || groups.Length > other.Count - first) throw new ArgumentException($"{groups.Length} groups for {other.Count} keys.", nameof(groups));
        if (groups.IsEmpty) return;
        NotListed();
        other.NotListed();
        for (int c = 0; c < _stored.Length; c++) Match(c, other._stored[c].Kind, other._stored[c].Family!, other._stored[c].Family!);
        Adopt();
        if (_packed || other._packed || !ReferenceEquals(_layout, other._layout))
        {
            MergePacked(other, first, groups);
            return;
        }
        for (int g = 0; g < groups.Length; g++)
        {
            int from = first + g;
            ulong hash = other._groupHashes.At(from);
            int mask = _slotCount - 1;
            for (int slot = (int)hash & mask; ; slot = (slot + 1) & mask)
            {
                ulong entry = _slots.At(slot);
                if (entry == 0)
                {
                    for (int c = 0; c < _stored.Length; c++) _stored[c].Append(Count, other._stored[c], from);
                    groups[g] = Added(hash, slot);
                    break;
                }
                if (IsOf(entry, hash) && Matches(GroupIn(entry), other, from))
                {
                    groups[g] = GroupIn(entry);
                    break;
                }
            }
        }
    }

    private bool Matches(int group, KeyGroups other, int from)
    {
        for (int c = 0; c < _stored.Length; c++)
        {
            if (!_stored[c].Matches(group, other._stored[c], from)) return false;
        }
        return true;
    }

    /// <summary>Column <paramref name="column"/> of the keys of <paramref name="count"/> groups from <paramref name="first"/> on (see <see cref="StoredKeys.Read"/>).</summary>
    public ColumnBlock Keys(int column, int first, int count, StorageType storage, BlockScratch scratch) =>
        _packed ? _layout!.Read(column, _packedKeys.AsSpan(first, count), storage, scratch) : _stored[column].Read(first, count, storage, scratch);

    /// <summary>The bytes of all keys that are strings or binaries.</summary>
    public long TextBytes => _stored.Sum(static s => (long)s.Bytes);

    /// <summary>The bits of a hash that tell its partition: others than those that choose a slot.</summary>
    public const int PartitionBits = 10;

    public const int Partitions = 1 << PartitionBits;

    private const ulong PartitionMask = ulong.MaxValue << (64 - PartitionBits);

    /// <summary>The hash of a row hashed (<see cref="HashRows"/>), the bits of its partition from the columns that tell it.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private ulong HashOf(int row)
    {
        if (_hashed) return _hashes.At(row);
        ulong hash = Final(_hashes.At(row));
        return _led ? hash & ~PartitionMask | _leads.At(row) : hash;
    }

    /// <summary>
    /// The groups by partition, the top bits of their keys' hashes, in <paramref name="order"/> (as many as groups), and where each
    /// partition starts there (<paramref name="starts"/>, one more than <see cref="Partitions"/>). A key is in the same one in every table.
    /// </summary>
    public void Partition(Span<int> order, Span<int> starts)
    {
        NotListed();
        Adopt(last: true);
        Partition(HashesOfAll(), order, starts);
    }

    /// <summary>As <see cref="Partition(Span{int}, Span{int})"/>, of rows by their keys (see <see cref="Assign(ReadOnlySpan{ColumnBlock}, ReadOnlySpan{IArrowType}, Span{int}, BlockScratch)"/>): none is grouped, those of a partition stay in order.</summary>
    public void Partition(ReadOnlySpan<ColumnBlock> keys, ReadOnlySpan<IArrowType> types, Span<int> order, Span<int> starts, BlockScratch scratch)
    {
        NotListed();
        int rows = order.Length;
        try
        {
            for (int c = 0; c < keys.Length; c++) Prepare(c, BlockKernels.Flatten(keys[c], keys[c].Storage, scratch), types[c]);
            Adopt(last: true);
            if (!_packed || !TryHashPacked(rows, scratch))
            {
                Span<ulong> hashes = HashRows(rows);
                if (_layout is not null) HashByCodes(rows);
                for (int row = 0; row < rows; row++) hashes[row] = HashOf(row);
            }
        }
        finally
        {
            System.Array.Clear(_batch);
        }
        Partition(_hashes.AsSpan(0, rows), order, starts);
    }

    private static void Partition(ReadOnlySpan<ulong> hashes, Span<int> order, Span<int> starts)
    {
        starts.Clear();
        foreach (ulong hash in hashes) starts[(int)(hash >> (64 - PartitionBits)) + 1]++;
        for (int p = 0; p < Partitions; p++) starts[p + 1] += starts[p];
        Span<int> next = stackalloc int[Partitions]; // 4 KB, once for a table: written whole here
        starts[..Partitions].CopyTo(next);
        for (int i = 0; i < hashes.Length; i++) order[next[(int)(hashes[i] >> (64 - PartitionBits))]++] = i;
    }

    /// <summary>
    /// Numbers the groups anew: <paramref name="order"/> names each once. The keys are read (<see cref="Keys"/>) or merged into
    /// another table from then on; no more are added, and what they were found by is let go.
    /// </summary>
    public void Seal(ReadOnlySpan<int> order)
    {
        if (order.Length != Count) throw new ArgumentException($"{order.Length} numbers for {Count} groups.", nameof(order));
        if (_packed) _packedKeys.Reorder(order);
        else foreach (StoredKeys stored in _stored) stored.Reorder(order);
        if (!_packed && _groupHashes.Capacity > 0) _groupHashes.Reorder(order);
        LetGo();
    }

    /// <summary>Lets go of what keys are found and merged by: from then on they are only read (<see cref="Keys"/>).</summary>
    public void Settle()
    {
        LetGo();
        _groupHashes.Dispose();
    }

    private void LetGo()
    {
        _codes?.Dispose();
        _places?.Dispose();
        _places = null;
        _slots.Dispose();
        _localOf.Dispose();
        _locals = 0;
        _hashes.Dispose();
        _leads.Dispose();
        foreach (NativeArray<int> at in _at) at.Dispose();
        foreach (NativeArray<UInt128> images in _images) images.Dispose();
    }

    /// <summary>The groups of <paramref name="parts"/>, which have no key in common, one part's behind another's, copied by several threads. Sealed (<see cref="Seal"/>), without hashes.</summary>
    public static KeyGroups Concatenate(IReadOnlyList<KeyGroups> parts, int threads)
    {
        int columns = parts[0]._stored.Length, count = 0;
        KeyGroups all = new(columns);
        try
        {
            bool packed = parts.All(p => p._packed && ReferenceEquals(p._layout, parts[0]._layout));
            if (!packed)
            {
                WorkGroup.For(0, parts.Count, threads, p =>
                {
                    if (parts[p]._packed) parts[p].Unpack();
                });
            }
            int[] groups = new int[parts.Count];
            int[,] bytes = new int[parts.Count, columns];
            for (int p = 0; p < parts.Count; p++)
            {
                groups[p] = count;
                count = checked(count + parts[p].Count);
            }
            if (packed)
            {
                (all._packed, all._layout) = (true, parts[0]._layout);
                all._packedKeys.Reserve(Math.Max(1, count));
                WorkGroup.For(0, parts.Count, threads, p => parts[p]._packedKeys.AsSpan(0, parts[p].Count).CopyTo(all._packedKeys.AsSpan(groups[p])));
                all.Count = count;
                all._slots.Dispose();
                return all;
            }
            for (int c = 0; c < columns; c++)
            {
                long at = 0;
                for (int p = 0; p < parts.Count; p++)
                {
                    bytes[p, c] = (int)Math.Min(at, int.MaxValue); // refused below when it is more
                    at += parts[p]._stored[c].Bytes;
                }
                all._stored[c].Reserve(parts[0]._stored[c], count, at);
            }
            WorkGroup.For(0, parts.Count, threads, p =>
            {
                for (int c = 0; c < columns; c++) all._stored[c].Put(parts[p]._stored[c], parts[p].Count, groups[p], bytes[p, c]);
            });
            all.Count = count;
            all._slots.Dispose();
            return all;
        }
        catch
        {
            all.Dispose();
            throw;
        }
    }

    private void Prepare(int c, in ColumnBlock block, IArrowType type)
    {
        KeyKind kind = KeyKinds.Of(type, out IArrowType family);
        // Blocks hold binaries of every width as views, where arrays have those of a number's width as numbers.
        if (ValueTypes.IsBytes(type)) kind = KeyKind.Bytes;
        Match(c, kind, family, type);
        // A source may give a column of any type as nulls.
        BatchKey.Prepare(ref _batch[c], block, block.Storage == StorageType.Null ? KeyKind.Null : kind);
    }

    // The column keeps the kind and type it was first given.
    private void Match(int c, KeyKind kind, IArrowType family, IArrowType type)
    {
        StoredKeys stored = _stored[c];
        if (stored.Family is null) stored.Start(kind, family);
        else if (stored.Kind != kind || !ArrowTypes.SameType(stored.Family, family))
            throw new ArgumentException($"Key column {c} holds {ArrowTypes.Describe(type)}; its first block held {ArrowTypes.Describe(stored.Family)}.");
    }

    /// <summary>
    /// The group of each row of the columns prepared and hashed. The first slot of every hash is read before any key is compared, and
    /// all keys before any row is looked at again: neither loop waits for a load or guesses at a branch. The rows whose key is
    /// not in its first slot, or new, are then looked up one by one, in order.
    /// </summary>
    private unsafe void Look(Span<int> groups, BlockScratch scratch)
    {
        ulong* hashes = scratch.RentPointer<ulong>(groups.Length);
        int* open = scratch.RentPointer<int>(groups.Length);
        fixed (int* found = groups)
        {
            int left = First(this, hashes, found, open, groups.Length, scratch);
            for (int i = 0; i < left; i++) found[open[i]] = GroupOf(this, hashes[open[i]], open[i]);
        }
    }

    // The rows whose key is in its first slot of the table, and in `open`, ascending, how many are not.
    private unsafe int First(KeyGroups table, ulong* hashes, int* groups, int* open, int rows, BlockScratch scratch)
    {
        byte* same = scratch.RentPointer<byte>(rows);
        for (int row = 0; row < rows; row++) hashes[row] = HashOf(row);
        ulong* slots = table._slots.Pointer;
        int mask = table._slotCount - 1;
        for (int row = 0; row < rows; row++)
        {
            ulong hash = hashes[row], entry = slots[(int)hash & mask];
            same[row] = Unsafe.BitCast<bool, byte>(IsOf(entry, hash) & (uint)entry != 0);
            groups[row] = GroupIn(entry) & -(int)same[row]; // of none: the first group, whose key says nothing then
        }
        if (table.Count > 0)
        {
            for (int c = 0; c < _batch.Length; c++) table._stored[c].Match(groups, in _batch[c], _at[c].Pointer, _images[c].Pointer, same, rows);
        }
        int left = 0;
        for (int row = 0; row < rows; row++)
        {
            open[left] = row;
            left += same[row] ^ 1;
        }
        return left;
    }

    // The group with the key of a row prepared in `rows`; -1: there is none, and it would be in `slot`.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int Search(KeyGroups rows, ulong hash, int row, out int slot)
    {
        int mask = _slotCount - 1;
        for (slot = (int)hash & mask; ; slot = (slot + 1) & mask)
        {
            ulong entry = _slots.At(slot);
            if (entry == 0) return -1;
            if (IsOf(entry, hash) && Matches(GroupIn(entry), rows, row, prepared: true)) return GroupIn(entry);
        }
    }

    // The same, added when it is new.
    private int GroupOf(KeyGroups rows, ulong hash, int row)
    {
        int group = Search(rows, hash, row, out int slot);
        if (group >= 0) return group;
        for (int c = 0; c < _stored.Length; c++) _stored[c].Append(Count, in rows._batch[c], rows._at[c].At(row), rows._images[c].At(row));
        return Added(hash, slot);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool Matches(int group, KeyGroups rows, int row, bool prepared)
    {
        for (int c = 0; c < _stored.Length; c++)
        {
            if (!_stored[c].Matches(group, in rows._batch[c], rows._at[c].At(row), rows._images[c].At(row))) return false;
        }
        return true;
    }
}
