using System.Buffers.Binary;
using System.Globalization;

namespace Kaminari.Sazanami.Variants;

/// <summary>
/// The metadata of a value in the Parquet Variant binary encoding (Delta's <c>variantType</c>, Iceberg v3's variant):
/// its version, and the dictionary of field names objects refer to by id. The header and the offset table are checked
/// to lie within the bytes when made; each name's bounds when read (<see cref="VariantValue.Validate"/> checks the
/// rest: offsets in order, UTF-8, sorted names unique).
/// </summary>
public readonly ref struct VariantMetadata
{
    private readonly ReadOnlySpan<byte> _bytes;
    private readonly int _offsetSize, _offsets, _strings;

    /// <summary>Reads the metadata at the start of <paramref name="metadata"/> (bytes after it are not part of it: see <see cref="Length"/>).</summary>
    /// <exception cref="InvalidDataException">The version is not 1, or the dictionary does not fit the bytes.</exception>
    public VariantMetadata(ReadOnlySpan<byte> metadata)
    {
        if (metadata.IsEmpty) throw new InvalidDataException("The variant metadata is empty.");
        byte header = metadata[0];
        if ((header & 0x0F) != 1) throw new InvalidDataException($"Variant metadata version {header & 0x0F} is not supported.");
        _bytes = metadata;
        _offsetSize = ((header >> 6) & 0x3) + 1;
        if (metadata.Length < 1 + _offsetSize) throw Damaged("ends before its dictionary size");
        long count = VariantBytes.Unsigned(metadata[1..], _offsetSize);
        _offsets = 1 + _offsetSize;
        long strings = _offsets + (count + 1) * _offsetSize;
        if (strings > metadata.Length)
            throw Damaged(string.Create(CultureInfo.InvariantCulture, $"declares {count} names, more than its {metadata.Length} bytes hold"));
        Count = (int)count;
        _strings = (int)strings;
        long total = VariantBytes.Unsigned(metadata[(_offsets + Count * _offsetSize)..], _offsetSize);
        if (total > metadata.Length - _strings)
            throw Damaged(string.Create(CultureInfo.InvariantCulture, $"declares {total} bytes of names, {metadata.Length - _strings} are left"));
        Length = _strings + (int)total;
        IsSorted = (header & 0x10) != 0;
    }

    /// <summary>The number of names in the dictionary.</summary>
    public int Count { get; }

    /// <summary>Whether the writer declares the names sorted (by their UTF-8 bytes) and unique.</summary>
    public bool IsSorted { get; }

    /// <summary>The number of bytes the metadata takes.</summary>
    public int Length { get; }

    /// <summary>The bytes of the metadata.</summary>
    public ReadOnlySpan<byte> Bytes => _bytes[..Length];

    /// <summary>The UTF-8 bytes of name <paramref name="id"/>.</summary>
    /// <exception cref="InvalidDataException">There is no such name, or its bounds lie outside the dictionary.</exception>
    public ReadOnlySpan<byte> Name(int id)
    {
        if ((uint)id >= (uint)Count) throw new InvalidDataException($"The variant names field {id} of {Count}.");
        long start = VariantBytes.Unsigned(_bytes[(_offsets + id * _offsetSize)..], _offsetSize);
        long end = VariantBytes.Unsigned(_bytes[(_offsets + (id + 1) * _offsetSize)..], _offsetSize);
        if (start > end || end > Length - _strings) throw Damaged($"gives name {id} bytes {start} to {end}, outside its names");
        return _bytes.Slice(_strings + (int)start, (int)(end - start));
    }

    /// <summary>
    /// The id of the name equal to <paramref name="utf8"/>, or -1: by binary search when the names are sorted, else
    /// the first of that name.
    /// </summary>
    public int Find(ReadOnlySpan<byte> utf8)
    {
        if (IsSorted)
        {
            int lo = 0, hi = Count - 1;
            while (lo <= hi)
            {
                int mid = (lo + hi) >>> 1;
                int c = Name(mid).SequenceCompareTo(utf8);
                if (c == 0) return mid;
                if (c < 0) lo = mid + 1;
                else hi = mid - 1;
            }
            return -1;
        }
        for (int id = 0; id < Count; id++)
        {
            if (Name(id).SequenceEqual(utf8)) return id;
        }
        return -1;
    }

    /// <summary>Checks every name: offsets in order, names UTF-8, sorted names strictly increasing; and no bytes after the names.</summary>
    internal void Validate(bool exact)
    {
        if (exact && Length != _bytes.Length)
            throw Damaged(string.Create(CultureInfo.InvariantCulture, $"takes {Length} bytes and is followed by {_bytes.Length - Length} more"));
        ReadOnlySpan<byte> previous = default;
        for (int id = 0; id < Count; id++)
        {
            ReadOnlySpan<byte> name = Name(id);
            if (!System.Text.Unicode.Utf8.IsValid(name)) throw Damaged($"name {id} is not UTF-8");
            if (IsSorted && id > 0 && previous.SequenceCompareTo(name) >= 0) throw Damaged($"is declared sorted, but name {id} does not follow name {id - 1}");
            previous = name;
        }
    }

    private static InvalidDataException Damaged(string what) => new($"The variant metadata {what}.");
}

/// <summary>Little-endian unsigned integers of 1 to 4 bytes, the sizes the Variant encoding uses.</summary>
internal static class VariantBytes
{
    public static uint Unsigned(ReadOnlySpan<byte> bytes, int size) => size switch
    {
        1 => bytes[0],
        2 => BinaryPrimitives.ReadUInt16LittleEndian(bytes),
        3 => (uint)(bytes[0] | bytes[1] << 8 | bytes[2] << 16),
        _ => BinaryPrimitives.ReadUInt32LittleEndian(bytes),
    };
}
