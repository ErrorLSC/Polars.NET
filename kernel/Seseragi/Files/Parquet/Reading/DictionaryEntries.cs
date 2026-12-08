using System.Text.Unicode;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Seseragi.Files.Parquet.Reading;

/// <summary>
/// The entries of a column chunk's dictionary page as a leaf kind decodes them (values converted, byte arrays copied,
/// views made): loaded once per chunk, then only read, by the chunk's reader or by all its slices (see
/// <see cref="SharedDictionary"/>), in native memory freed by <see cref="Dispose"/>.
/// </summary>
internal abstract class DictionaryEntries(int count) : IDisposable
{
    /// <summary>The number of entries.</summary>
    public int Count { get; } = count;

    public abstract void Dispose();
}

/// <summary>Entries of one value each (<paramref name="length"/> values: a fixed-size binary's entries hold several bytes).</summary>
internal sealed class DictionaryValues<T>(int count, int length) : DictionaryEntries(count) where T : unmanaged
{
    private NativeScratch<T> _values = Reserved(length);

    /// <summary>The values, written while the entries load.</summary>
    public Span<T> Values => _values.AsSpan(0, length);

    private static NativeScratch<T> Reserved(int length)
    {
        NativeScratch<T> values = default;
        values.Reserve(length);
        return values;
    }

    public override void Dispose() => _values.Dispose();
}

/// <summary>BYTE_ARRAY entries copied back to back: entry i is <see cref="Data"/>[offsets[i]..offsets[i + 1]].</summary>
internal sealed class ByteArrayEntries : DictionaryEntries
{
    private NativeScratch<int> _offsets;
    private NativeScratch<byte> _data;
    private readonly int _length;

    /// <summary>The PLAIN BYTE_ARRAY values of a dictionary page (checked to be UTF-8 when <paramref name="utf8"/>).</summary>
    public ByteArrayEntries(ReadOnlySpan<byte> plain, int count, bool utf8) : base(count)
    {
        if (count > plain.Length / 4) throw new ParquetFormatException($"a dictionary page of {plain.Length} bytes cannot hold {count} BYTE_ARRAY values.");
        int room = Math.Max(0, plain.Length - 4 * count);
        _offsets.Reserve(count + 1);
        _data.Reserve(room);
        try
        {
            Span<int> ends = _offsets.AsSpan(0, count + 1);
            Span<byte> bytes = _data.AsSpan(0, room);
            ends[0] = 0;
            // One check for the page when all of it is ASCII (length prefixes of values under 128 bytes included).
            bool check = utf8 && !System.Text.Ascii.IsValid(plain);
            int position = 0, at = 0;
            for (int i = 0; i < count; i++)
            {
                ReadOnlySpan<byte> value = LeafReaders.NextByteArray(plain, ref position);
                if (check && !Utf8.IsValid(value)) throw LeafReaders.InvalidUtf8();
                // The room was sized by the declared count: values longer than that leaves mean fewer values than declared.
                if (value.Length > bytes.Length - at) throw LeafReaders.FewerEntries(plain.Length, count);
                value.CopyTo(bytes[at..]);
                at += value.Length;
                ends[i + 1] = at;
            }
            _length = at;
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    public ReadOnlySpan<int> Offsets => _offsets.AsSpan(0, Count + 1);

    public ReadOnlySpan<byte> Data => _data.AsSpan(0, _length);

    /// <summary>The bytes of all entries.</summary>
    public int Length => _length;

    /// <summary>Entry <paramref name="e"/>.</summary>
    public ReadOnlySpan<byte> this[int e] => Data[_offsets[e].._offsets[e + 1]];

    public override void Dispose()
    {
        _offsets.Dispose();
        _data.Dispose();
    }
}

/// <summary>
/// BYTE_ARRAY entries as views: short values inline, long ones pointing into buffer 0 at the copied bytes of the long
/// values only (<see cref="Data"/>, which a batch that uses the dictionary gets as a buffer).
/// </summary>
internal sealed class ViewEntries : DictionaryEntries
{
    private NativeScratch<Int128> _views;
    private NativeScratch<byte> _data;
    private readonly int _length;

    /// <summary>The entries' views, made in one pass over the page (values checked to be UTF-8 when <paramref name="utf8"/>).</summary>
    public ViewEntries(ReadOnlySpan<byte> plain, int count, bool utf8) : base(count)
    {
        if (count > plain.Length / 4) throw new ParquetFormatException($"a dictionary page of {plain.Length} bytes cannot hold {count} BYTE_ARRAY values.");
        int bytes = plain.Length - 4 * count;
        _views.Reserve(count);
        _data.Reserve(bytes);
        try
        {
            Span<Int128> views = _views.AsSpan(0, count);
            Span<byte> data = _data.AsSpan(0, bytes);
            // One check for the page when all of it is ASCII (length prefixes of values under 128 bytes included).
            bool check = utf8 && !System.Text.Ascii.IsValid(plain);
            int position = 0, at = 0;
            for (int i = 0; i < count; i++)
            {
                ReadOnlySpan<byte> value = LeafReaders.NextByteArray(plain, ref position);
                if (check && !Utf8.IsValid(value)) throw LeafReaders.InvalidUtf8();
                views[i] = NativeBinaryViewBuilder.View(value, 0, at);
                if (value.Length <= NativeBinaryViewBuilder.MaxInline) continue;
                if (value.Length > bytes - at) throw LeafReaders.FewerEntries(plain.Length, count);
                value.CopyTo(data[at..]);
                at += value.Length;
            }
            _length = at;
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    public ReadOnlySpan<Int128> Views => _views.AsSpan(0, Count);

    /// <summary>The bytes of the long entries.</summary>
    public ReadOnlySpan<byte> Data => _data.AsSpan(0, _length);

    public override void Dispose()
    {
        _views.Dispose();
        _data.Dispose();
    }
}
