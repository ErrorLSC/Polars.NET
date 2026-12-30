using System.Buffers.Text;

namespace Kaminari.Sazanami.Identifiers;

/// <summary>GUIDs from their text.</summary>
internal static class GuidText
{
    /// <summary>Reads a GUID in any of its usual forms: 32 digits, with hyphens or without, in braces or parentheses.</summary>
    public static bool TryParse(ReadOnlySpan<byte> text, out Guid value)
    {
        value = default;
        char format = text.Length switch { 36 => 'D', 32 => 'N', 38 => text[0] == '{' ? 'B' : 'P', _ => '\0' };
        return format != '\0' && Utf8Parser.TryParse(text, out value, out int used, format) && used == text.Length;
    }
}
