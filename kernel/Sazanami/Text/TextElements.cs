using System.Buffers;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Unicode;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Text;

/// <summary>
/// The characters a reader sees in UTF-8 text, one after another: grapheme clusters, as .NET's <see cref="StringInfo"/> has them (it needs no ICU), a letter with its accents, an
/// emoji of several code points. Of bytes that are no UTF-8 each is one with the continuation bytes behind it. Dispose it: a long text's units lie in native memory.
/// </summary>
/// <param name="text">The text.</param>
/// <param name="room">Memory for the UTF-16 units of a short text (<see cref="OnStack"/>), which need not be zeroed.</param>
internal unsafe ref struct TextElements(ReadOnlySpan<byte> text, Span<char> room)
{
    /// <summary>The units to take from the stack: a text is seldom longer, and its units are no more than its bytes.</summary>
    public const int OnStack = 256;

    private readonly ReadOnlySpan<byte> _text = text;
    private readonly Span<char> _room = room;
    private ReadOnlySpan<char> _units; // what is left of the text from `_at` on, once it was read
    private char* _memory;
    private bool _isRead, _isUtf8;
    private int _at;

    public bool Next(out int from, out int length)
    {
        from = _at;
        length = 0;
        if (_at == _text.Length) return false;
        // ASCII joins nothing but a line feed behind a carriage return.
        if (_text[_at] is < 0x80 and not (byte)'\r' && (_at + 1 == _text.Length || _text[_at + 1] < 0x80))
        {
            length = 1;
            if (_isUtf8) _units = _units[1..];
        }
        else
        {
            if (!_isRead) Read();
            if (_isUtf8)
            {
                int element = StringInfo.GetNextTextElementLength(_units);
                length = Encoding.UTF8.GetByteCount(_units[..element]);
                _units = _units[element..];
            }
            else
            {
                length = 1;
                while (_at + length < _text.Length && (_text[_at + length] & 0xC0) == 0x80) length++;
            }
        }
        _at += length;
        return true;
    }

    private void Read()
    {
        ReadOnlySpan<byte> left = _text[_at..];
        Span<char> units = left.Length <= _room.Length ? _room : new(_memory = (char*)NativeMemoryPool.Alloc(2L * left.Length), left.Length);
        _isRead = true;
        _isUtf8 = Utf8.ToUtf16(left, units, out _, out int count, replaceInvalidSequences: false) == OperationStatus.Done;
        if (_isUtf8) _units = units[..count];
    }

    public void Dispose()
    {
        if (_memory != null) NativeMemoryPool.Free(_memory);
        _memory = null;
    }

    /// <summary>How many there are in <paramref name="text"/>.</summary>
    [SkipLocalsInit] // the units are written before they are read
    public static long Count(ReadOnlySpan<byte> text)
    {
        if (IsOneEach(text)) return text.Length;
        using TextElements elements = new(text, stackalloc char[OnStack]);
        long count = 0;
        while (elements.Next(out _, out _)) count++;
        return count;
    }

    /// <summary>Where those of <paramref name="text"/> from <paramref name="start"/> (counted from 0) on lie, <paramref name="count"/> of them or as many as there are.</summary>
    [SkipLocalsInit] // the units are written before they are read
    public static (int From, int Length) Range(ReadOnlySpan<byte> text, long start, long count)
    {
        if (IsOneEach(text))
        {
            int first = (int)Math.Min(start, text.Length);
            return (first, (int)Math.Min(count, text.Length - first));
        }
        using TextElements elements = new(text, stackalloc char[OnStack]);
        int from = 0, length = 0;
        while (start > 0 && elements.Next(out int at, out int bytes))
        {
            from = at + bytes;
            start--;
        }
        while (count > 0 && elements.Next(out _, out int bytes))
        {
            length += bytes;
            count--;
        }
        return (from, length);
    }

    /// <summary>Whether each byte is an element.</summary>
    private static bool IsOneEach(ReadOnlySpan<byte> text) => Ascii.IsValid(text) && !text.Contains((byte)'\r');
}
