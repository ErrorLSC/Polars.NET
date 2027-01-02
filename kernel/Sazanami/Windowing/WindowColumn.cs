using System.Runtime.InteropServices;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Windowing;

/// <summary>A value for each row of a table, worked out over other rows. Reading blocks (each thread into a scratch of its own) is safe from several threads.</summary>
internal abstract unsafe class WindowColumn : IDisposable
{
    /// <summary><paramref name="length"/> rows from <paramref name="start"/> on, valid until the scratch is reset.</summary>
    public abstract ColumnBlock Block(int start, int length, BlockScratch scratch);

    /// <summary>The items of the lists of those rows, where that is known without making them; else 0.</summary>
    public virtual long Items(int start, int length) => 0;

    /// <summary>The bytes of its own that it holds at least; 0 where no one counted them.</summary>
    public virtual long LeastBytes => 0;

    public abstract void Dispose();
}

/// <summary>Values written row by row, in any order and by several threads (hence a byte for whether each is there, not a bit).</summary>
/// <param name="rows">The rows.</param>
/// <param name="nullable">Whether some may be null: each row's byte of <see cref="Valid"/> is then to be written.</param>
/// <param name="mask">The rows that have a value at all, as bits (null: all); its memory outlives the column.</param>
internal sealed unsafe class ValuesColumn<T>(int rows, bool nullable, ulong* mask = null) : WindowColumn where T : unmanaged
{
    private readonly NativeArray<T> _values = new(Math.Max(1, rows));
    private readonly NativeArray<byte>? _valid = nullable ? new(Math.Max(1, rows)) : null;

    /// <summary>Whether the values are bytes that stand for booleans, 0 or 1.</summary>
    public bool AsBits { get; init; }

    public T* Values => _values.Pointer;

    public override long LeastBytes => (long)rows * (sizeof(T) + (_valid is null ? 0 : 1));

    /// <summary>1 where a row has a value, else 0; null: every one has.</summary>
    public byte* Valid => _valid is null ? null : _valid.Pointer;

    public override ColumnBlock Block(int start, int length, BlockScratch scratch)
    {
        ColumnBlock block = AsBits
            ? ColumnBlock.Flat(StorageType.Bit, Bits((byte*)Values + start, length, scratch), null, length)
            : ColumnBlock.Flat(StorageTypes.Of<T>(), Values + start, null, length);
        if (_valid is not null)
        {
            ulong* valid = Bits(Valid + start, length, scratch);
            if (!Masks.IsFull(new(valid, Masks.Words(length)), length)) block.Valid = valid;
        }
        if (mask != null)
        {
            Span<ulong> valid = scratch.RentMask(length);
            Masks.Load(MemoryMarshal.AsBytes(new ReadOnlySpan<ulong>(mask, Masks.Words(rows))), start, length, valid);
            if (block.Valid != null) Masks.And(valid, block.ValidWords);
            if (!Masks.IsFull(valid, length)) fixed (ulong* bits = valid) block.Valid = bits; // scratch: native memory, whose address holds
        }
        return block;
    }

    private static ulong* Bits(byte* bytes, int length, BlockScratch scratch)
    {
        ulong* bits = scratch.RentPointer<ulong>(Masks.Words(length));
        int row = 0;
        for (; row + 64 <= length; row += 64) bits[row >> 6] = Masks.Equal(new ReadOnlySpan<byte>(bytes + row, 64), 1);
        if (row == length) return bits;
        ulong last = 0;
        for (int i = row; i < length; i++) last |= (ulong)bytes[i] << (i - row);
        bits[row >> 6] = last;
        return bits;
    }

    public override void Dispose()
    {
        _values.Dispose();
        _valid?.Dispose();
    }
}

/// <summary>The value another row of a column has: only that row's number is written, the values stay where they are.</summary>
/// <param name="source">The whole column; its memory outlives this one.</param>
/// <param name="rows">The rows.</param>
internal sealed unsafe class RowsColumn(ColumnBlock source, int rows) : WindowColumn
{
    private readonly NativeArray<int> _rows = new(Math.Max(1, rows));

    /// <summary>For each row the one whose value it has; -1: none, a null.</summary>
    public int* Rows => _rows.Pointer;

    public override ColumnBlock Block(int start, int length, BlockScratch scratch) => BlockKernels.Take(source, Rows + start, length, nullRows: true, scratch);

    public override void Dispose() => _rows.Dispose();
}

/// <summary>A value of each group for all of its rows.</summary>
/// <param name="values">The groups' values, one alone where there is no <paramref name="groups"/>; its memory outlives this one.</param>
/// <param name="groups">The group of each row, whose memory is someone else's too; null: all rows are of the one.</param>
internal sealed unsafe class GroupsColumn(ColumnBlock values, int* groups) : WindowColumn
{
    public override ColumnBlock Block(int start, int length, BlockScratch scratch)
    {
        if (groups != null) return BlockKernels.Take(values, groups + start, length, nullRows: false, scratch);
        if (StorageTypes.IsNested(values.Storage))
        {
            // (No block of lists or structs is one value for every row.)
            int* first = scratch.RentPointer<int>(length);
            new Span<int>(first, length).Clear();
            return BlockKernels.Take(values, first, length, nullRows: false, scratch);
        }
        ColumnBlock one = values;
        (one.Encoding, one.Length) = (BlockEncoding.Constant, length);
        return one;
    }

    public override void Dispose()
    {
    }
}
