using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;

namespace Kaminari.Sazanami.Grouping;

// One table of keys that several threads number their rows by at once.
internal sealed partial class KeyGroups
{
    private readonly KeyGroups? _table; // whose keys these are; null: its own
    private readonly ReaderWriterLockSlim? _shared; // of a table others look keys up in: held to read it by who looks, to write it by who adds

    /// <summary>A table that several threads number rows by at once, each through one of its own over it (<see cref="Over"/>).</summary>
    /// <param name="types">The types of the key columns.</param>
    public static KeyGroups Shared(ReadOnlySpan<IArrowType> types)
    {
        KeyGroups table = new(types.Length, new ReaderWriterLockSlim());
        for (int c = 0; c < types.Length; c++)
        {
            KeyKind kind = KeyKinds.Of(types[c], out IArrowType family);
            table.Match(c, ValueTypes.IsBytes(types[c]) ? KeyKind.Bytes : kind, family, types[c]);
        }
        return table;
    }

    /// <summary>One thread's way to number rows by the keys of <paramref name="table"/> (<see cref="Shared"/>), beside others: blocks alone, by <c>Assign</c>. It holds no key itself; the table outlives it.</summary>
    public static KeyGroups Over(KeyGroups table) => new(table);

    /// <summary>Learns how many keys there are by now (<see cref="Count"/>), of a table over one that others add to as well.</summary>
    public void Refresh()
    {
        ReaderWriterLockSlim shared = _table!._shared!;
        shared.EnterReadLock();
        Count = _table.Count;
        shared.ExitReadLock();
    }

    private KeyGroups(int keyCount, ReaderWriterLockSlim shared) : this(keyCount) => _shared = shared;

    private KeyGroups(KeyGroups table) : this(table.KeyCount)
    {
        _table = table;
        _slots.Dispose();
        _stored = table._stored;
    }

    // The rows prepared, by the places of the table, when it has them and all keys are there.
    private bool PlacedShared(KeyGroups table, Span<int> groups)
    {
        if (_stored.Length != 1) return false;
        ReaderWriterLockSlim shared = table._shared!;
        shared.EnterReadLock();
        try
        {
            Count = table.Count;
            return table._places is { } places && places.TryFind(in _batch[0], groups);
        }
        finally
        {
            shared.ExitReadLock();
        }
    }

    // The rows prepared and hashed, by the keys of the table others read and add to at the same time.
    private unsafe void LookShared(KeyGroups table, Span<int> groups, BlockScratch scratch)
    {
        ReaderWriterLockSlim shared = table._shared!;
        ulong* hashes = scratch.RentPointer<ulong>(groups.Length);
        int* open = scratch.RentPointer<int>(groups.Length);
        int left, missing = 0;
        fixed (int* found = groups)
        {
            shared.EnterReadLock();
            try
            {
                left = First(table, hashes, found, open, groups.Length, scratch);
                for (int i = 0; i < left; i++)
                {
                    int row = open[i];
                    int group = table.Search(this, hashes[row], row, out _);
                    if (group < 0) open[missing++] = row;
                    else found[row] = group;
                }
                Count = table.Count;
            }
            finally
            {
                shared.ExitReadLock();
            }
            if (missing == 0) return;
            shared.EnterWriteLock();
            try
            {
                for (int i = 0; i < missing; i++) found[open[i]] = table.GroupOf(this, hashes[open[i]], open[i]);
                Count = table.Count;
            }
            finally
            {
                shared.ExitWriteLock();
            }
        }
    }
}
