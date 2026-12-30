using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

/// <summary>
/// What one function keeps from block to block (<see cref="MapKernel"/>): memory for the strings it makes, and what it made of the entries of the dictionary
/// met last (by <see cref="ColumnBlock.EntriesId"/>), which every block with that dictionary then looks up. Not thread-safe: one for each function and thread.
/// </summary>
internal sealed unsafe class MapMemo : IDisposable
{
    // (Apart from the strings of rows: those are written over once a block is done with, the entries' stay while their dictionary does.)
    private readonly TextRoom _entryStrings = new();
    private readonly BlockScratch _lasting = new();
    private long _met, _computed; // the dictionary met last, and the rows computed one by one of blocks with it
    private long _known, _id; // the dictionary whose entries are computed (0: none), and the number of the one they make
    private ColumnBlock* _entries;
    private ulong* _refused;

    /// <summary>Where the long strings of rows computed one by one go.</summary>
    public TextRoom Room { get; } = new();

    /// <summary>How many dictionaries had their entries computed.</summary>
    public int Dictionaries { get; private set; }

    /// <summary>How many blocks like the next one are sure to come with its dictionary, itself among them: 1 where no one knows of more.</summary>
    public double Ahead { get; set; } = 1;

    /// <summary>
    /// Whether <paramref name="block"/>, a dictionary's, of which <paramref name="rows"/> rows are asked for, is computed by its entries: once they are known, and
    /// where the rows of it computed one by one and those still sure to come (<see cref="Ahead"/>) are as many as it has entries. So nobody pays more than about twice what the
    /// better way costs, however many blocks come after those, and no more than it where none do.
    /// </summary>
    public bool TakesEntries(in ColumnBlock block, int rows)
    {
        if (_known != 0 && _known == block.EntriesId) return true;
        if (_met != block.EntriesId) (_met, _computed) = (block.EntriesId, 0);
        if (_computed + rows * Ahead >= block.Entries->Length) return true;
        _computed += rows;
        return false;
    }

    /// <summary>What <paramref name="map"/> makes of all entries of the dictionary of <paramref name="block"/>, and of which it refuses (null: of none); <paramref name="id"/>: the number of the dictionary of the results.</summary>
    public ColumnBlock* Entries<TMap>(in ColumnBlock block, StorageType storage, TMap map, out ulong* refused, out long id) where TMap : struct, IBlockMap
    {
        if (_known == 0 || _known != block.EntriesId)
        {
            _known = 0; // until they are there
            _lasting.Reset();
            _refused = null;
            _entries = _lasting.RentPointer<ColumnBlock>(1);
            ColumnBlock flat = BlockKernels.Flatten(*block.Entries, storage, _lasting);
            *_entries = map.Of(flat, flat.Valid, _lasting, _entryStrings, ref _refused);
            (_known, _id) = (block.EntriesId, ArrowBlocks.NextDictionary());
            Dictionaries++;
        }
        refused = _refused;
        id = _id;
        return _entries;
    }

    public void Dispose()
    {
        _entryStrings.Dispose();
        _lasting.Dispose();
        Room.Dispose();
    }
}
