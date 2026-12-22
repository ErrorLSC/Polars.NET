using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;

namespace Kaminari.Sazanami.Grouping;

// The key columns as column blocks: each row's global group at once, and the keys read back.
internal sealed partial class KeyGroups
{
    private KeyCodes? _codes; // null until the first block; off for good where it does not pay

    /// <summary>
    /// The global group of each row (<paramref name="groups"/>, as many as rows) by key columns given as blocks of the
    /// types <paramref name="types"/> (strings and binaries as views; the same types each time). New keys are numbered on
    /// in order of first appearance. One table takes blocks alone, or arrays alone.
    /// </summary>
    /// <remarks>Keys of a few bytes are looked up by a 64-bit code first (<see cref="KeyCodes"/>).</remarks>
    public void Assign(ReadOnlySpan<ColumnBlock> keys, ReadOnlySpan<IArrowType> types, Span<int> groups, BlockScratch scratch)
    {
        if (keys.Length != _stored.Length || types.Length != keys.Length) throw new ArgumentException($"{keys.Length} key columns of {types.Length} types; the groups take {_stored.Length}.", nameof(keys));
        int rows = groups.Length;
        Span<ColumnBlock> flat = scratch.Rent<ColumnBlock>(keys.Length);
        for (int c = 0; c < keys.Length; c++)
        {
            if (keys[c].Length != rows) throw new ArgumentException($"Key column {c} has {keys[c].Length} rows, not {rows}.", nameof(keys));
            flat[c] = BlockKernels.Flatten(keys[c], keys[c].Storage, scratch);
        }
        _codes ??= new();
        if (_codes.TryFind(flat, groups, scratch)) return;
        try
        {
            for (int c = 0; c < flat.Length; c++) Prepare(c, flat[c], types[c]);
            HashRows(rows);
            for (int row = 0; row < rows; row++) groups[row] = GroupOf(Final(_hashes.At(row)), row);
        }
        finally
        {
            System.Array.Clear(_batch);
        }
        _codes.Learn(groups);
    }

    /// <summary>Column <paramref name="column"/> of the keys of <paramref name="count"/> groups from <paramref name="first"/> on (see <see cref="StoredKeys.Read"/>).</summary>
    public ColumnBlock Keys(int column, int first, int count, StorageType storage, BlockScratch scratch) => _stored[column].Read(first, count, storage, scratch);

    private void Prepare(int c, in ColumnBlock block, IArrowType type)
    {
        KeyKind kind = KeyKinds.Of(type, out IArrowType family);
        // Blocks hold binaries of every width as views, where arrays have those of a number's width as numbers.
        if (ValueTypes.IsBytes(type)) kind = KeyKind.Bytes;
        StoredKeys stored = _stored[c];
        if (stored.Family is null) stored.Start(kind, family);
        else if (stored.Kind != kind || !ArrowTypes.SameType(stored.Family, family))
            throw new ArgumentException($"Key column {c} holds {ArrowTypes.Describe(type)}; its first block held {ArrowTypes.Describe(stored.Family)}.");
        // A source may give a column of any type as nulls.
        BatchKey.Prepare(ref _batch[c], block, block.Storage == StorageType.Null ? KeyKind.Null : kind);
    }

    /// <summary>The group of row <paramref name="row"/> of the columns prepared, added when it is new.</summary>
    private int GroupOf(ulong hash, int row)
    {
        int mask = _slotCount - 1;
        for (int slot = (int)hash & mask; ; slot = (slot + 1) & mask)
        {
            int entry = _slots.At(slot);
            if (entry == 0) return Add(hash, row, slot);
            if (_groupHashes.At(entry - 1) == hash && Matches(entry - 1, row)) return entry - 1;
        }
    }
}
