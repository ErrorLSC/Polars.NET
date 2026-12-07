using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace Kaminari.Seseragi.Files.Parquet.Writing;

/// <summary>
/// What rows of a leaf column bring to its writer, at most: values (the leaf's slots), levels and plain bytes, as
/// <see cref="ColumnWriter.GrowthBound"/> takes them. The rows are walked as <see cref="Shredder"/> walks them (structs
/// by their parent's offset, lists by their offsets), but by ranges, without a level of output. Layouts whose leaf
/// slots are no range of rows (list views, dictionaries of nested values, run-end encoding), and byte arrays of
/// another Arrow layout than the six whose bytes are written as they are, are not measured.
/// </summary>
/// <param name="steps">The column's steps from its top-level array to its leaf (null: a flat column).</param>
/// <param name="plainWidth">The plain bytes of a value (<see cref="ColumnWriter.PlainWidth"/>).</param>
internal sealed class ColumnGrowth(ShredStep[]? steps, int plainWidth)
{
    private ArrayData? _dictionary; // the dictionary last measured (a leaf of dictionary-encoded byte arrays)
    private long _longest;          // its longest value's bytes

    /// <summary>
    /// Rows <paramref name="offset"/> .. +<paramref name="count"/> of <paramref name="top"/>, the column's top-level
    /// array: false when its layout is not measured.
    /// </summary>
    public bool Measure(IArrowArray top, int offset, int count, out long values, out long levels, out long plain)
    {
        ArrayData data = top.Data;
        long start = offset, length = count;
        levels = 0;
        if (steps is not null)
        {
            // A level ends every leaf slot and every list slot that holds no item (null or empty): at most the leaf's
            // slots and those of each list on the way.
            foreach (ShredStep step in steps)
            {
                switch (step)
                {
                    case StructStep st:
                        start += data.Offset; // a struct's child is taken raw: its parent's offset applies
                        data = data.Children[st.Child];
                        break;
                    case ListStep list when Items(data, start, length, list) is { } items:
                        levels += length;
                        (start, length) = items;
                        data = data.Children[0];
                        break;
                    case LeafStep:
                        break;
                    default:
                        values = plain = 0;
                        return false;
                }
            }
        }
        values = length;
        levels += length;
        return Plain(data, start, length, out plain);
    }

    /// <summary>The first item and the item count of list rows <paramref name="start"/> .. +<paramref name="length"/> (null: a list view).</summary>
    private static (long First, long Items)? Items(ArrayData data, long start, long length, ListStep list)
    {
        long row = data.Offset + start, end = row + length;
        switch (list.Layout)
        {
            case ListLayout.FixedSize:
                return (row * list.FixedSize, length * list.FixedSize);
            case ListLayout.List:
            {
                ReadOnlySpan<int> offsets = MemoryMarshal.Cast<byte, int>(data.Buffers[1].Span);
                return (offsets[(int)row], offsets[(int)end] - offsets[(int)row]);
            }
            case ListLayout.LargeList:
            {
                ReadOnlySpan<long> offsets = MemoryMarshal.Cast<byte, long>(data.Buffers[1].Span);
                return (offsets[(int)row], offsets[(int)end] - offsets[(int)row]);
            }
            default:
                return null;
        }
    }

    /// <summary>The plain bytes of leaf slots <paramref name="start"/> .. +<paramref name="length"/> (false: a byte array of another layout).</summary>
    private bool Plain(ArrayData data, long start, long length, out long plain)
    {
        plain = plainWidth switch
        {
            > 0 => length * plainWidth,
            0 => (length + 7) / 8 + 1, // bits: a byte more for a run that does not start on one
            _ => -1,
        };
        if (plain >= 0) return true;
        // A byte array: its length, then its bytes.
        long row = data.Offset + start;
        if (data.Dictionary is { } dictionary)
        {
            if (!ReferenceEquals(dictionary, _dictionary))
            {
                if (!Longest(dictionary, out long longest)) return false;
                (_dictionary, _longest) = (dictionary, longest);
            }
            plain = length * (4 + _longest);
            return true;
        }
        if (!Bytes(data, row, length, out long bytes)) return false;
        plain = 4 * length + bytes;
        return true;
    }

    /// <summary>The bytes of byte-array slots <paramref name="row"/> .. +<paramref name="length"/> (raw positions, the array's offset applied).</summary>
    private static bool Bytes(ArrayData data, long row, long length, out long bytes)
    {
        bytes = 0;
        switch (data.DataType.TypeId)
        {
            case ArrowTypeId.String or ArrowTypeId.Binary:
            {
                ReadOnlySpan<int> offsets = MemoryMarshal.Cast<byte, int>(data.Buffers[1].Span);
                bytes = offsets[(int)(row + length)] - offsets[(int)row];
                return true;
            }
            case ArrowTypeId.LargeString or ArrowTypeId.LargeBinary:
            {
                ReadOnlySpan<long> offsets = MemoryMarshal.Cast<byte, long>(data.Buffers[1].Span);
                bytes = offsets[(int)(row + length)] - offsets[(int)row];
                return true;
            }
            case ArrowTypeId.StringView or ArrowTypeId.BinaryView:
            {
                // A view of 16 bytes, its length first.
                ReadOnlySpan<int> views = MemoryMarshal.Cast<byte, int>(data.Buffers[1].Span);
                for (long i = row; i < row + length; i++) bytes += views[(int)(4 * i)];
                return true;
            }
            default:
                return false;
        }
    }

    /// <summary>The longest value of a dictionary of byte arrays (false: another layout).</summary>
    private static bool Longest(ArrayData dictionary, out long longest)
    {
        longest = 0;
        long row = dictionary.Offset;
        switch (dictionary.DataType.TypeId)
        {
            case ArrowTypeId.String or ArrowTypeId.Binary:
            {
                ReadOnlySpan<int> offsets = MemoryMarshal.Cast<byte, int>(dictionary.Buffers[1].Span);
                for (long i = row; i < row + dictionary.Length; i++) longest = Math.Max(longest, offsets[(int)i + 1] - offsets[(int)i]);
                return true;
            }
            case ArrowTypeId.LargeString or ArrowTypeId.LargeBinary:
            {
                ReadOnlySpan<long> offsets = MemoryMarshal.Cast<byte, long>(dictionary.Buffers[1].Span);
                for (long i = row; i < row + dictionary.Length; i++) longest = Math.Max(longest, offsets[(int)i + 1] - offsets[(int)i]);
                return true;
            }
            case ArrowTypeId.StringView or ArrowTypeId.BinaryView:
            {
                ReadOnlySpan<int> views = MemoryMarshal.Cast<byte, int>(dictionary.Buffers[1].Span);
                for (long i = row; i < row + dictionary.Length; i++) longest = Math.Max(longest, views[(int)(4 * i)]);
                return true;
            }
            default:
                return false;
        }
    }
}
