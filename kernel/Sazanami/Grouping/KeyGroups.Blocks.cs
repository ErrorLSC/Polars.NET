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

    /// <summary>
    /// Takes in the keys of <paramref name="other"/>, which had the same columns: <paramref name="groups"/> receives, for
    /// each of its groups, the group its key has here (new keys numbered on, in the order it has them). Nothing is hashed again.
    /// </summary>
    /// <exception cref="ArgumentException">Columns of another count, kind or type.</exception>
    public void Merge(KeyGroups other, Span<int> groups)
    {
        if (other._stored.Length != _stored.Length) throw new ArgumentException($"Keys of {other._stored.Length} columns; the groups take {_stored.Length}.", nameof(other));
        if (groups.Length != other.Count) throw new ArgumentException($"{groups.Length} groups for {other.Count} keys.", nameof(groups));
        if (other.Count == 0) return;
        for (int c = 0; c < _stored.Length; c++) Match(c, other._stored[c].Kind, other._stored[c].Family!, other._stored[c].Family!);
        for (int from = 0; from < groups.Length; from++)
        {
            ulong hash = other._groupHashes.At(from);
            int mask = _slotCount - 1;
            for (int slot = (int)hash & mask; ; slot = (slot + 1) & mask)
            {
                int entry = _slots.At(slot);
                if (entry == 0)
                {
                    for (int c = 0; c < _stored.Length; c++) _stored[c].Append(Count, other._stored[c], from);
                    groups[from] = Added(hash, slot);
                    break;
                }
                if (_groupHashes.At(entry - 1) == hash && Matches(entry - 1, other, from))
                {
                    groups[from] = entry - 1;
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
    public ColumnBlock Keys(int column, int first, int count, StorageType storage, BlockScratch scratch) => _stored[column].Read(first, count, storage, scratch);

    /// <summary>Numbers the groups anew: <paramref name="order"/> names each once. The keys may only be read from then on (<see cref="Keys"/>), until they are cleared.</summary>
    public void Reorder(ReadOnlySpan<int> order)
    {
        if (order.Length != Count) throw new ArgumentException($"{order.Length} numbers for {Count} groups.", nameof(order));
        foreach (StoredKeys stored in _stored) stored.Reorder(order);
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
