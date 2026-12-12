using System.Text;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Seseragi.Files.Csv.Reading;

/// <summary>
/// A field's text as values read it: doubled quotes undoubled into one native scratch buffer, then text of another
/// encoding (or lossy UTF-8) decoded into a second, so the decoded text never overwrites its source. Both buffers are
/// taken from the pool when first needed: plain fields need neither.
/// </summary>
/// <remarks>
/// A mutable struct over <see cref="NativeScratch{T}"/>: keep it in a field that is not <c>readonly</c> (or a local),
/// use it in place and dispose it once. Spans it returns are valid until its next call.
/// </remarks>
internal struct CsvFieldText
{
    private NativeScratch<byte> _undoubled, _decoded;

    /// <summary>
    /// The scratch that undoubled text is written to, at least <paramref name="bytes"/> long (other uses: a number
    /// rewritten in place, a chunk's parsed values). Its contents are kept when it is long enough already.
    /// </summary>
    public Span<byte> Scratch(int bytes)
    {
        _undoubled.Reserve(Math.Max(bytes, 4096));
        return _undoubled.Span;
    }

    /// <summary>A present field's bytes, quotes undoubled.</summary>
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
    public ReadOnlySpan<byte> Undoubled(ReadOnlySpan<byte> unit, CsvField field, CsvTokenizer tokenizer)
    {
        ReadOnlySpan<byte> text = unit.Slice(field.Start, field.Length);
        return (field.Bits & CsvField.Escaped) == 0 ? text : Undoubled(text, tokenizer);
    }

    /// <summary>Text holding doubled quotes, undoubled.</summary>
    public ReadOnlySpan<byte> Undoubled(ReadOnlySpan<byte> text, CsvTokenizer tokenizer)
    {
        Span<byte> scratch = Scratch(text.Length);
        return scratch[..tokenizer.Unescape(text, scratch)];
    }

    /// <summary>
    /// A present field's text: quotes undoubled, then decoded unless the unit is <paramref name="clean"/> or the text is
    /// ASCII. <paramref name="invalid"/>: text a strict read refuses (decoded lossily all the same).
    /// </summary>
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
    public ReadOnlySpan<byte> Content(ReadOnlySpan<byte> unit, CsvField field, CsvTokenizer tokenizer, CsvCharset charset, bool clean, out bool invalid)
    {
        ReadOnlySpan<byte> text = Undoubled(unit, field, tokenizer);
        invalid = false;
        return clean || Ascii.IsValid(text) ? text : Decoded(text, charset, out invalid);
    }

    /// <summary>Text decoded into a scratch buffer of its own (the text may be in the first).</summary>
    public ReadOnlySpan<byte> Decoded(ReadOnlySpan<byte> text, CsvCharset charset, out bool invalid)
    {
        _decoded.Reserve(Math.Max(CsvCharset.Room(text.Length), 4096));
        Span<byte> destination = _decoded.Span;
        return destination[..charset.Decode(text, destination, out invalid)];
    }

    /// <summary>Returns both buffers to the pool.</summary>
    public void Dispose()
    {
        _undoubled.Dispose();
        _decoded.Dispose();
    }
}
