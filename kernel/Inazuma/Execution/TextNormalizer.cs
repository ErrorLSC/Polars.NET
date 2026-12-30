using System.Buffers;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Unicode;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Text;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// UTF-8 text in a normalization form of Unicode's, by .NET's own normalization (that of ICU or the system). A thread has its own, for
/// the UTF-16 it goes through. ASCII is in every form, and text that is no UTF-8 stays as it is.
/// (Here and not in Sazanami, for .NET normalizes spans from .NET 10 on.)
/// </summary>
internal sealed class TextNormalizer(NormalizationForm form) : TextBlocks.ITextNormalizer
{
    /// <summary>A noncharacter .NET refuses to normalize: it changes in no form, and nothing combines with it.</summary>
    private const char Refused = '\uFFFE';

    private readonly NativeArray<char> _units = new(256), _made = new(256);

    /// <summary>Whether .NET normalizes here: under InvariantGlobalization it gives every text back as it is.</summary>
    public static bool IsAvailable { get; } = "e\u0301".Normalize(NormalizationForm.FormC) == "\u00E9" && "\uFF21".Normalize(NormalizationForm.FormKC) == "A";

    /// <inheritdoc/>
    public bool IsNormalized(ReadOnlySpan<byte> text) => Ascii.IsValid(text) || !TryRead(text, out Span<char> units) || IsNormalized(units);

    /// <inheritdoc/>
    public bool TryNormalize(ReadOnlySpan<byte> text, NativeBufferWriter made)
    {
        if (Ascii.IsValid(text) || !TryRead(text, out Span<char> units) || IsNormalized(units)) return false;
        while (true)
        {
            int end = units.IndexOf(Refused);
            Write(end < 0 ? units : units[..end], made);
            if (end < 0) return true;
            made.Write("\uFFFE"u8);
            units = units[(end + 1)..];
        }
    }

    private bool IsNormalized(ReadOnlySpan<char> units)
    {
        for (int end; (end = units.IndexOf(Refused)) >= 0; units = units[(end + 1)..])
            if (!units[..end].IsNormalized(form)) return false;
        return units.IsNormalized(form);
    }

    private void Write(ReadOnlySpan<char> units, NativeBufferWriter made)
    {
        if (units.IsEmpty) return;
        if (_made.Capacity < units.Length) _made.Reserve(units.Length);
        int written;
        while (!units.TryNormalize(_made.Span, out written, form)) _made.Reserve(checked(2 * _made.Capacity));
        ReadOnlySpan<char> normalized = _made.Span[..written];
        Span<byte> to = made.GetSpan(checked(3 * written)); // the most bytes a unit takes
        Utf16Utf8.Transcode(MemoryMarshal.Cast<char, ushort>(normalized), swapped: false, to, replace: true, final: true, out _, out int bytes);
        made.Advance(bytes);
    }

    // The text's units; false where it is no UTF-8.
    private bool TryRead(ReadOnlySpan<byte> text, out Span<char> units)
    {
        if (_units.Capacity < text.Length) _units.Reserve(text.Length);
        bool read = Utf8.ToUtf16(text, _units.Span, out _, out int count, replaceInvalidSequences: false) == OperationStatus.Done;
        units = _units.Span[..count];
        return read;
    }

    public void Dispose()
    {
        _units.Dispose();
        _made.Dispose();
    }
}
