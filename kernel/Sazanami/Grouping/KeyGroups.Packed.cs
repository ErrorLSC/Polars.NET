using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Grouping;

// The keys of a table held as one number each (KeyPacking): no hash is kept of them, as it is made of the number again.
//
// A key that has a code is hashed by it in every table that took the layout, also in one that holds its keys by columns since it met a key without one: so it is in the same partition in all.
internal sealed partial class KeyGroups
{
    private KeyLayout? _layout; // taken over from Packing
    private bool _packed; // whether the keys are in _packedKeys, not in _stored
    private bool _hashed; // whether _hashes has the rows' hashes as they are, not what Final makes them of
    private readonly NativeArray<ulong> _packedKeys = new();

    /// <summary>How whole numbers as keys are put into one, of keys given as blocks; null: they are not. Not beside <see cref="Lead"/>.</summary>
    public KeyPacking? Packing { get; init; }

    /// <summary>Whether its keys are held as one number each.</summary>
    internal bool IsPacked => _packed;

    // Takes the layout over once there is one, or makes it of the keys here where they are enough; `last`: it is decided now, as the keys are put in partitions.
    private void Adopt(bool last = false)
    {
        if (_layout is not null || Packing is not { } packing) return;
        if (!packing.IsDecided)
        {
            if (Count < packing.From && !last) return;
            packing.Decide(_stored, Count);
        }
        if (packing.Layout is not { } layout) return;
        // (Where there is no room for them the table stays as it is.)
        if (Count > 0) _packedKeys.Reserve(Count);
        _layout = layout;
        _packed = true;
        if (Count == 0) return;
        for (int g = 0; g < Count && _packed; g++) _packed = layout.TryPack(_stored, g, out _packedKeys.At(g));
        if (_packed) _groupHashes.Dispose();
        else
        {
            packing.CountUnpacked();
            _packedKeys.Dispose();
            for (int g = 0; g < Count; g++) _groupHashes.At(g) = HashOfStored(g);
        }
        FillSlots(_slotCount);
    }

    // The keys by columns, from now on until they are forgotten: one came that has no code. What they are found by stays.
    private void Unpack()
    {
        Packing!.CountUnpacked();
        _groupHashes.Reserve(Math.Max(1, Count));
        for (int g = 0; g < Count; g++)
        {
            ulong code = _packedKeys.At(g);
            _groupHashes.At(g) = KeyLayout.Hash(code);
            for (int c = 0; c < _stored.Length; c++) _stored[c].Append(g, !_layout!.TryValue(c, code, out ulong image), image);
        }
        _packedKeys.Dispose();
        _packed = false;
    }

    // The hash of a key held by columns, as this table hashes it: of whole numbers, or known already.
    private ulong HashOfStored(int group)
    {
        if (_layout is { } layout && layout.TryPack(_stored, group, out ulong code)) return KeyLayout.Hash(code);
        ulong hash = Seed;
        foreach (StoredKeys stored in _stored) hash = Fold(hash, stored.TryValue(group, out ulong image) ? image : NullHash);
        return Final(hash);
    }

    // The hashes of the rows prepared and hashed by columns, by their codes where they have one.
    private void HashByCodes(int rows)
    {
        for (int row = 0; row < rows; row++) _hashes.At(row) = _layout!.TryPack(_batch, row, out ulong code) ? KeyLayout.Hash(code) : Final(_hashes.At(row));
        _hashed = true;
    }

    // The hashes of the rows prepared, by their codes; false: one has none.
    private unsafe bool TryHashPacked(int rows, BlockScratch scratch)
    {
        ulong* codes = scratch.RentPointer<ulong>(rows);
        if (!_layout!.TryPack(_batch, codes, rows)) return false;
        _hashes.Reserve(rows);
        for (int row = 0; row < rows; row++) _hashes.At(row) = KeyLayout.Hash(codes[row]);
        return true;
    }

    // As Look, by the codes of the rows prepared; false: one has none.
    private unsafe bool TryLookPacked(Span<int> groups, BlockScratch scratch)
    {
        int rows = groups.Length;
        ulong* codes = scratch.RentPointer<ulong>(rows);
        if (!_layout!.TryPack(_batch, codes, rows)) return false;
        ulong* hashes = scratch.RentPointer<ulong>(rows);
        int* open = scratch.RentPointer<int>(rows);
        byte* same = scratch.RentPointer<byte>(rows);
        ulong* slots = _slots.Pointer;
        int mask = _slotCount - 1, left = 0;
        fixed (int* found = groups)
        {
            for (int row = 0; row < rows; row++)
            {
                ulong hash = hashes[row] = KeyLayout.Hash(codes[row]), entry = slots[(int)hash & mask];
                same[row] = Unsafe.BitCast<bool, byte>(IsOf(entry, hash) & (uint)entry != 0);
                found[row] = GroupIn(entry) & -(int)same[row]; // of none: the first group, whose key says nothing then
            }
            if (Count > 0)
            {
                ulong* keys = _packedKeys.Pointer;
                for (int row = 0; row < rows; row++) same[row] &= Unsafe.BitCast<bool, byte>(keys[found[row]] == codes[row]);
            }
            for (int row = 0; row < rows; row++)
            {
                open[left] = row;
                left += same[row] ^ 1;
            }
            for (int i = 0; i < left; i++) found[open[i]] = GroupOfPacked(hashes[open[i]], codes[open[i]]);
        }
        return true;
    }

    // The group of a key by its code, added when it is new.
    private int GroupOfPacked(ulong hash, ulong code)
    {
        int mask = _slotCount - 1;
        for (int slot = (int)hash & mask; ; slot = (slot + 1) & mask)
        {
            ulong entry = _slots.At(slot);
            if (entry == 0)
            {
                _packedKeys.Grow(Count + 1, Count);
                _packedKeys.At(Count) = code;
                return Added(hash, slot);
            }
            if (IsOf(entry, hash) && _packedKeys.At(GroupIn(entry)) == code) return GroupIn(entry);
        }
    }

    // Takes in keys that are held as numbers, here or there.
    private void MergePacked(KeyGroups other, int first, Span<int> groups)
    {
        int done = 0;
        if (_packed)
        {
            bool same = other._packed && ReferenceEquals(_layout, other._layout);
            for (; done < groups.Length; done++)
            {
                ulong code = 0;
                if (same) code = other._packedKeys.At(first + done);
                else if (other._packed || !_layout!.TryPack(other._stored, first + done, out code)) break;
                groups[done] = GroupOfPacked(KeyLayout.Hash(code), code);
            }
            if (done == groups.Length) return;
            Unpack();
        }
        for (; done < groups.Length; done++)
        {
            int from = first + done;
            // (Put last, where it is compared, and where it stays if it is new.)
            for (int c = 0; c < _stored.Length; c++)
            {
                bool there = other._packed ? other._layout!.TryValue(c, other._packedKeys.At(from), out ulong image) : other._stored[c].TryValue(from, out image);
                _stored[c].Append(Count, !there, image);
            }
            ulong hash = HashOfStored(Count);
            int mask = _slotCount - 1;
            for (int slot = (int)hash & mask; ; slot = (slot + 1) & mask)
            {
                ulong entry = _slots.At(slot);
                if (entry == 0)
                {
                    groups[done] = Added(hash, slot);
                    break;
                }
                if (IsOf(entry, hash) && Matches(GroupIn(entry), this, Count))
                {
                    groups[done] = GroupIn(entry);
                    break;
                }
            }
        }
    }

    // The hash of every key, for a table to be put in partitions.
    private ReadOnlySpan<ulong> HashesOfAll()
    {
        if (!_packed) return _groupHashes.AsSpan(0, Count);
        _hashes.Reserve(Math.Max(1, Count));
        for (int g = 0; g < Count; g++) _hashes.At(g) = KeyLayout.Hash(_packedKeys.At(g));
        return _hashes.AsSpan(0, Count);
    }
}
