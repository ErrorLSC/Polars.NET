using Apache.Arrow;

namespace Kaminari.Sazanami.Data.Mapping;

/// <summary>
/// The binary values of one column of one batch that rows read as <see cref="Kaminari.Sazanami.Variants.Variant"/> or
/// <see cref="Kaminari.Sazanami.Geo.Wkb"/> values point into (by row): borrowed from the batch while it lives, then
/// either kept (<see cref="End"/> with keep: the column's bytes copied into one arena for the batch, so the rows
/// stay readable) or released (reading a value after that throws <see cref="ObjectDisposedException"/>).
/// </summary>
/// <remarks>One per column and batch: values hold it and their row, nothing per row is allocated.</remarks>
internal sealed class BorrowedValues
{
    private IArrowArray? _metadata; // a variant's metadata (null for geometries)
    private IArrowArray? _values;
    private byte[]? _arena;         // kept: the bytes, and per row the start and length of its metadata and value
    private int[]? _spans;

    public BorrowedValues(IArrowArray values, IArrowArray? metadata = null)
    {
        _values = values;
        _metadata = metadata;
    }

    /// <summary>The value of <paramref name="row"/>.</summary>
    /// <exception cref="ObjectDisposedException">The batch was freed and its values were not kept.</exception>
    public ReadOnlySpan<byte> Value(int row)
    {
        if (_values is { } values) return BinaryValues.Of(values, row);
        if (_arena is { } arena) return arena.AsSpan(_spans![4 * row + 2], _spans[4 * row + 3]);
        throw Released();
    }

    /// <summary>The metadata of <paramref name="row"/> (a variant's).</summary>
    /// <exception cref="ObjectDisposedException">The batch was freed and its values were not kept.</exception>
    public ReadOnlySpan<byte> Metadata(int row)
    {
        if (_values is not null) return BinaryValues.Of(_metadata!, row);
        if (_arena is { } arena) return arena.AsSpan(_spans![4 * row], _spans[4 * row + 1]);
        throw Released();
    }

    /// <summary>
    /// The batch is about to be freed: with <paramref name="keep"/> the values are copied (one arena for the column,
    /// a variant's metadata once per run of rows of the same), otherwise reading them afterwards throws.
    /// </summary>
    public void End(bool keep)
    {
        if (_values is not { } values) return;
        if (keep)
        {
            int rows = values.Length;
            long total = 0;
            for (int r = 0; r < rows; r++)
            {
                if (values.IsNull(r)) continue;
                total += BinaryValues.Of(values, r).Length;
                if (_metadata is { } m && (r == 0 || !BinaryValues.Of(m, r).SequenceEqual(BinaryValues.Of(m, r - 1)))) total += BinaryValues.Of(m, r).Length;
            }
            if (total > System.Array.MaxLength)
                throw new InvalidOperationException($"The values of one batch ({total} bytes) do not fit one array: read the rows one at a time (ReadRows) and copy those kept.");
            byte[] arena = GC.AllocateUninitializedArray<byte>((int)total);
            int[] spans = new int[4 * rows];
            int at = 0, metadataAt = 0, metadataLength = 0;
            for (int r = 0; r < rows; r++)
            {
                if (values.IsNull(r)) continue;
                if (_metadata is { } m)
                {
                    ReadOnlySpan<byte> meta = BinaryValues.Of(m, r);
                    if (r == 0 || !meta.SequenceEqual(BinaryValues.Of(m, r - 1)))
                    {
                        meta.CopyTo(arena.AsSpan(at));
                        (metadataAt, metadataLength) = (at, meta.Length);
                        at += meta.Length;
                    }
                    (spans[4 * r], spans[4 * r + 1]) = (metadataAt, metadataLength);
                }
                ReadOnlySpan<byte> value = BinaryValues.Of(values, r);
                value.CopyTo(arena.AsSpan(at));
                (spans[4 * r + 2], spans[4 * r + 3]) = (at, value.Length);
                at += value.Length;
            }
            (_arena, _spans) = (arena, spans);
        }
        (_values, _metadata) = (null, null); // released unless kept: reading then throws
    }

    private static ObjectDisposedException Released() => new("BorrowedValues",
        "The value was read from a batch the reader has freed since (the rows of ReadRows point into their batch until the reader moves on): Copy() a value to keep it, or read the rows with ReadList.");
}
