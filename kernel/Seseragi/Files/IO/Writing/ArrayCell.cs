using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Seseragi.Files.IO.Writing;

/// <summary>
/// One Arrow array's values written as text row by row over its pinned buffers (<see cref="Pins"/>): the base of the
/// text writers' cells (CSV fields, JSON values). A row is the array's own index; the array's offset is added inside.
/// </summary>
internal abstract unsafe class ArrayCell
{
    private readonly byte* _validity;
    private readonly bool _allNull;

    protected ArrayCell(ArrayData data, Pins pins, string name)
    {
        Name = name;
        Offset = data.Offset;
        _allNull = data.DataType.TypeId == ArrowTypeId.Null;
        if (!_allNull && data.NullCount != 0 && data.Buffers.Length > 0) _validity = pins.Pin(data.Buffers[0]);
    }

    /// <summary>The column's name (dotted through struct fields when nested), for errors.</summary>
    public string Name { get; }

    /// <summary>The array's offset (added to rows to reach its buffers).</summary>
    protected int Offset { get; }

    /// <summary>Whether a row is null (every row of the null type).</summary>
    public bool IsNull(long row)
    {
        if (_validity == null) return _allNull;
        long bit = row + Offset;
        return (_validity[bit >> 3] & (1 << (int)(bit & 7))) == 0;
    }

    /// <summary>Writes a row's value (not null).</summary>
    public abstract void Write(ref TextOut o, long row);

    /// <summary>The unscaled value at <paramref name="index"/> of a decimal of <paramref name="width"/> bytes (4, 8 or 16).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    protected static Int128 Decimal(byte* values, long index, int width) => width switch
    {
        4 => ((int*)values)[index],
        8 => ((long*)values)[index],
        _ => ((Int128*)values)[index],
    };
}
