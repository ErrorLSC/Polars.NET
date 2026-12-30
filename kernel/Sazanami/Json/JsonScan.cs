using System.Runtime.CompilerServices;

namespace Kaminari.Sazanami.Json;

/// <summary>
/// Passes over the values of one JSON text held whole, checked as strictly as <see cref="JsonTokenReader"/> does, with a place of -1 for what is no JSON and no exception: for texts by the
/// million of which any may be none. The text is taken as valid UTF-8, and an escaped half of a surrogate pair is refused where it stands.
/// </summary>
internal static class JsonScan
{
    /// <summary>The first byte at or behind <paramref name="p"/> that is no white space; the length of <paramref name="text"/> where there is none.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int White(ReadOnlySpan<byte> text, int p)
    {
        while ((uint)p < (uint)text.Length && text[p] is (byte)' ' or (byte)'\n' or (byte)'\r' or (byte)'\t') p++;
        return p;
    }

    /// <summary>The byte at <paramref name="p"/>, 0 behind the end.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static byte At(ReadOnlySpan<byte> text, int p) => (uint)p < (uint)text.Length ? text[p] : (byte)0;

    /// <summary>The place behind the string whose opening quote is at <paramref name="p"/>; -1 where it is none.</summary>
    public static int String(ReadOnlySpan<byte> text, int p, out bool escaped)
    {
        escaped = false;
        int i = p + 1;
        while (true)
        {
            i = JsonStrings.StopNarrow(text, i);
            if (i >= text.Length) return -1;
            byte c = text[i];
            if (c == '"') return i + 1;
            if (c != '\\') return -1; // a control character
            escaped = true;
            switch (At(text, i + 1))
            {
                case (byte)'"' or (byte)'\\' or (byte)'/' or (byte)'b' or (byte)'f' or (byte)'n' or (byte)'r' or (byte)'t':
                    i += 2;
                    break;
                case (byte)'u':
                {
                    int code = Hex(text, i + 2);
                    if (code < 0 || code is >= 0xDC00 and <= 0xDFFF) return -1;
                    i += 6;
                    if (code is < 0xD800 or > 0xDBFF) break;
                    if (At(text, i) != '\\' || At(text, i + 1) != 'u' || Hex(text, i + 2) is not (>= 0xDC00 and <= 0xDFFF)) return -1;
                    i += 6;
                    break;
                }
                default:
                    return -1;
            }
        }
    }

    // The number that four hexadecimal digits say; -1 where they are none.
    private static int Hex(ReadOnlySpan<byte> text, int at)
    {
        if (at + 4 > text.Length) return -1;
        int value = 0;
        foreach (byte c in text.Slice(at, 4))
        {
            int digit = (uint)(c - '0') <= 9 ? c - '0' : (uint)((c | 0x20) - 'a') <= 5 ? (c | 0x20) - 'a' + 10 : -1;
            if (digit < 0) return -1;
            value = value << 4 | digit;
        }
        return value;
    }

    /// <summary>The place behind the number at <paramref name="p"/>; -1 where it is none.</summary>
    private static int Number(ReadOnlySpan<byte> text, int p)
    {
        if (text[p] == '-') p++;
        byte first = At(text, p);
        if (first == '0') p++;
        else if (!Digits(text, ref p)) return -1;
        if (At(text, p) == '.')
        {
            p++;
            if (!Digits(text, ref p)) return -1;
        }
        if ((At(text, p) | 0x20) == 'e')
        {
            p++;
            if (At(text, p) is (byte)'+' or (byte)'-') p++;
            if (!Digits(text, ref p)) return -1;
        }
        return p;

        static bool Digits(ReadOnlySpan<byte> text, ref int p)
        {
            int from = p;
            while ((uint)p < (uint)text.Length && (uint)(text[p] - '0') <= 9) p++;
            return p > from;
        }
    }

    // The place behind a value that holds no other.
    private static int Simple(ReadOnlySpan<byte> text, int p) => At(text, p) switch
    {
        (byte)'"' => String(text, p, out _),
        (byte)'-' or (>= (byte)'0' and <= (byte)'9') => Number(text, p),
        (byte)'t' => text[p..].StartsWith("true"u8) ? p + 4 : -1,
        (byte)'f' => text[p..].StartsWith("false"u8) ? p + 5 : -1,
        (byte)'n' => text[p..].StartsWith("null"u8) ? p + 4 : -1,
        _ => -1,
    };

    /// <summary>The place behind the value at <paramref name="p"/> (no white space there), which lies <paramref name="depth"/> levels deep; -1 where it is none.</summary>
    public static int Value(ReadOnlySpan<byte> text, int p, int depth) =>
        At(text, p) is (byte)'{' or (byte)'[' ? Nested(text, p, depth, out _) : Simple(text, p);

    /// <summary>The same of an object or an array, with the members or items it has.</summary>
    [SkipLocalsInit]
    public static int Nested(ReadOnlySpan<byte> text, int p, int depth, out int count)
    {
        // A bit for each level, 1 for an object: written as it is opened.
        Span<ulong> levels = stackalloc ulong[JsonTokenReader.MaxDepth / 64];
        int level = 0;
        count = 0;
        while (true)
        {
            // An object or an array opens.
            bool isObject = text[p] == '{';
            if (depth + level >= JsonTokenReader.MaxDepth) return -1;
            ulong bit = 1UL << (level & 63);
            ref ulong word = ref levels[level >> 6];
            word = isObject ? word | bit : word & ~bit;
            level++;
            p = White(text, p + 1);
            bool more = At(text, p) != (isObject ? '}' : ']');
            while (true)
            {
                if (more)
                {
                    if (level == 1) count++;
                    if (isObject && (p = Name(text, p, out _)) < 0) return -1;
                    if (At(text, p) is (byte)'{' or (byte)'[') break;
                    if ((p = Simple(text, p)) < 0) return -1;
                }
                else
                {
                    // It closes: what stands behind it belongs to the one around it.
                    p++;
                    if (--level == 0) return p;
                    isObject = (levels[(level - 1) >> 6] >> ((level - 1) & 63) & 1) != 0;
                }
                p = White(text, p);
                byte c = At(text, p);
                more = c == ',';
                if (more) p = White(text, p + 1);
                else if (c != (isObject ? '}' : ']')) return -1;
            }
        }
    }

    /// <summary>The place of the value behind the name whose quote is at <paramref name="p"/>; -1 where there is no name and colon.</summary>
    public static int Name(ReadOnlySpan<byte> text, int p, out bool escaped)
    {
        escaped = false;
        if (At(text, p) != '"' || (p = String(text, p, out escaped)) < 0) return -1;
        p = White(text, p);
        return At(text, p) == ':' ? White(text, p + 1) : -1;
    }

    /// <summary>Whether <paramref name="text"/> is one JSON value, and nothing but white space around it.</summary>
    public static bool IsValid(ReadOnlySpan<byte> text)
    {
        int end = Value(text, White(text, 0), 0);
        return end >= 0 && White(text, end) == text.Length;
    }

    /// <summary>What is wrong with a text that is no JSON, and where.</summary>
    public static string Failure(ReadOnlySpan<byte> text)
    {
        try
        {
            JsonTokenReader reader = JsonTokenReader.Value(text);
            while (reader.Read())
            {
                if (reader.TokenType is System.Text.Json.JsonTokenType.String or System.Text.Json.JsonTokenType.PropertyName && reader.ValueIsEscaped) reader.GetString();
            }
            return $"There is more behind the value (at byte {White(text, reader.BytesConsumed)}).";
        }
        catch (JsonSyntaxException e)
        {
            return $"{e.Message} (at byte {e.Position})";
        }
    }
}
