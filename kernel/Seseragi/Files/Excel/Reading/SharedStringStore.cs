using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Text.Xml;

namespace Kaminari.Seseragi.Files.Excel.Reading;

/// <summary>
/// A workbook's shared string table as read: one native UTF-8 buffer with an offset per string (no managed string
/// per entry), up to 2 GiB of text. Loaders append a string's bytes, then <see cref="EndString"/>.
/// </summary>
internal sealed class SharedStringStore : ISharedStrings, IXmlTextTarget, IDisposable
{
    private readonly NativeArray<byte> _bytes = new();
    private readonly NativeArray<int> _offsets = new(64); // string i spans [i] .. [i + 1]

    public SharedStringStore() => _offsets[0] = 0;

    public int Count { get; private set; }

    public ReadOnlySpan<byte> Get(int index)
    {
        if ((uint)index >= (uint)Count)
            throw new ExcelFormatException($"A cell refers to shared string {index}, but the table holds {Count}.");
        int start = _offsets.At(index);
        return _bytes.AsSpan(start, _offsets.At(index + 1) - start);
    }

    /// <summary>Bytes appended so far (where the string being built started, when taken before it).</summary>
    public int Length { get; private set; }

    /// <summary>Room for <paramref name="bytes"/> more bytes, counted in; shrink back with <see cref="Truncate"/>.</summary>
    public Span<byte> Reserve(int bytes)
    {
        if ((long)Length + bytes > int.MaxValue)
            throw new NotSupportedException("The workbook's shared strings hold more than 2 GiB of text, which is not supported.");
        if (Length + bytes > _bytes.Capacity) _bytes.Grow(Length + bytes, Length);
        var room = _bytes.AsSpan(Length, bytes);
        Length += bytes;
        return room;
    }

    public void Truncate(int length) => Length = length;

    /// <summary>The bytes appended since <paramref name="start"/> (for decoding in place).</summary>
    public Span<byte> Since(int start) => _bytes.AsSpan(start, Length - start);

    /// <inheritdoc/>
    public int AppendXmlText(ReadOnlySpan<byte> raw, bool cdata)
    {
        if (raw.IsEmpty) return 0;
        int at = Length;
        int n = XmlText.Decode<Xml.ExcelXml>(raw, cdata, Reserve(raw.Length));
        Truncate(at + n);
        return n;
    }

    /// <summary>Ends the string being built.</summary>
    public void EndString()
    {
        if (Count + 2 > _offsets.Capacity) _offsets.Grow(Count + 2, Count + 1);
        _offsets[++Count] = Length;
    }

    public void Dispose()
    {
        _bytes.Dispose();
        _offsets.Dispose();
    }
}
