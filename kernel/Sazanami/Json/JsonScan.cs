using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;

namespace Kaminari.Sazanami.Json;

/// <summary>What a number in a JSON text is, by the way it is written and its size.</summary>
internal enum JsonNumber
{
    /// <summary>A whole one, 0 or above, that 64 bits hold.</summary>
    Unsigned,

    /// <summary>A whole one with a sign that they hold.</summary>
    Negative,

    /// <summary>Any other.</summary>
    Floating,
}

/// <summary>
/// Passes over the values of one JSON text held whole, checked as strictly as <see cref="JsonTokenReader"/> does, with a place of -1 for what is no JSON and no exception: for texts by the
/// million of which any may be none. The text is taken as valid UTF-8, and an escaped half of a surrogate pair is refused where it stands.
/// </summary>
internal static class JsonScan
{
    /// <summary>The first byte at or behind <paramref name="p"/> that is no white space; the length of <paramref name="text"/> where there is none.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int White(ReadOnlySpan<byte> text, int p) => (uint)p < (uint)text.Length && text[p] <= ' ' ? AnyWhite(text, p) : p;

    // (Most JSON has none.)
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static int AnyWhite(ReadOnlySpan<byte> text, int p)
    {
        while ((uint)p < (uint)text.Length && text[p] is (byte)' ' or (byte)'\n' or (byte)'\r' or (byte)'\t') p++;
        return p;
    }

    // The byte at or behind p that is no white space, p moved to it; 0 at the end.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static byte Next(ReadOnlySpan<byte> text, ref int p)
    {
        if ((uint)p >= (uint)text.Length) return 0;
        byte c = text[p];
        if (c > ' ') return c;
        p = AnyWhite(text, p);
        return At(text, p);
    }

    /// <summary>The byte at <paramref name="p"/>, 0 behind the end.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static byte At(ReadOnlySpan<byte> text, int p) => (uint)p < (uint)text.Length ? text[p] : (byte)0;

    /// <summary>The place behind the string whose opening quote is at <paramref name="p"/>; -1 where it is none.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int String(ReadOnlySpan<byte> text, int p, out bool escaped)
    {
        escaped = false;
        if (p + 1 + Vector128<byte>.Count <= text.Length)
        {
            // Up to 15 bytes without an escape, at once.
            var bytes = Vector128.LoadUnsafe(ref MemoryMarshal.GetReference(text), (nuint)(p + 1));
            var stops = Vector128.LessThan(bytes, Vector128.Create((byte)0x20)) | Vector128.Equals(bytes, Vector128.Create((byte)'"')) | Vector128.Equals(bytes, Vector128.Create((byte)'\\'));
            uint mask = stops.ExtractMostSignificantBits();
            int end = p + 1 + BitOperations.TrailingZeroCount(mask);
            if (mask != 0 && text[end] == '"') return end + 1;
        }
        return AnyString(text, p, out escaped);
    }

    private static int AnyString(ReadOnlySpan<byte> text, int p, out bool escaped)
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
            // Eight at a time: of those the first that is none (the sum's carry reaches only bytes behind it).
            while (BitConverter.IsLittleEndian && p + 8 <= text.Length)
            {
                ulong digits = Unsafe.ReadUnaligned<ulong>(ref Unsafe.Add(ref MemoryMarshal.GetReference(text), p)) ^ 0x3030_3030_3030_3030;
                ulong others = (digits + 0x7676_7676_7676_7676 | digits) & 0x8080_8080_8080_8080;
                p += others == 0 ? 8 : BitOperations.TrailingZeroCount(others) >> 3;
                if (others != 0) return p > from;
            }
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
        int level = 0, outer = 0;
        count = 0;
        while (true)
        {
            // An object or an array opens.
            bool isObject = text[p] == '{';
            byte close = isObject ? (byte)'}' : (byte)']';
            if (depth + level >= JsonTokenReader.MaxDepth) return -1;
            ulong bit = 1UL << (level & 63);
            ref ulong word = ref levels[level >> 6];
            word = isObject ? word | bit : word & ~bit;
            level++;
            p++;
            byte c = Next(text, ref p);
            bool closes = c == close;
            while (true)
            {
                if (closes)
                {
                    // What stands behind it belongs to the one around it.
                    p++;
                    if (--level == 0)
                    {
                        count = outer;
                        return p;
                    }
                    isObject = (levels[(level - 1) >> 6] >> ((level - 1) & 63) & 1) != 0;
                    close = isObject ? (byte)'}' : (byte)']';
                }
                else
                {
                    outer += level == 1 ? 1 : 0;
                    if (isObject)
                    {
                        if (c != '"' || (p = String(text, p, out _)) < 0 || Next(text, ref p) != ':') return -1;
                        p++;
                        c = Next(text, ref p);
                    }
                    if (c == '"') p = String(text, p, out _);
                    else if (c is (byte)'{' or (byte)'[') break;
                    else p = Simple(text, p);
                    if (p < 0) return -1;
                }
                c = Next(text, ref p);
                closes = c == close;
                if (closes) continue;
                if (c != ',') return -1;
                p++;
                c = Next(text, ref p);
            }
        }
    }

    /// <summary>The place of the value behind the name whose quote is at <paramref name="p"/>, and the <paramref name="name"/> as it is written; -1 where there is no name and colon.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int Name(ReadOnlySpan<byte> text, int p, out ReadOnlySpan<byte> name, out bool escaped)
    {
        name = default;
        escaped = false;
        int quote = p;
        if (At(text, p) != '"' || (p = String(text, p, out escaped)) < 0) return -1;
        name = text[(quote + 1)..(p - 1)];
        p = White(text, p);
        return At(text, p) == ':' ? White(text, p + 1) : -1;
    }

    /// <summary>What a value is that begins with <paramref name="first"/>.</summary>
    public static JsonKind KindOf(byte first) => first switch
    {
        (byte)'{' => JsonKind.Object,
        (byte)'[' => JsonKind.Array,
        (byte)'"' => JsonKind.String,
        (byte)'t' => JsonKind.True,
        (byte)'f' => JsonKind.False,
        (byte)'n' => JsonKind.Null,
        _ => JsonKind.Number,
    };

    /// <summary>What the number <paramref name="written"/> is.</summary>
    public static JsonNumber NumberOf(ReadOnlySpan<byte> written) =>
        written[0] != '-' ? written.IndexOfAnyExceptInRange((byte)'0', (byte)'9') < 0 && ulong.TryParse(written, out _) ? JsonNumber.Unsigned : JsonNumber.Floating
        : written[1..].IndexOfAnyExceptInRange((byte)'0', (byte)'9') < 0 && long.TryParse(written, out _) ? JsonNumber.Negative : JsonNumber.Floating;

    /// <summary>What a value is called that is <paramref name="kind"/> and <paramref name="written"/> so: OBJECT, ARRAY, VARCHAR, BOOLEAN, NULL, and of a number UBIGINT, BIGINT or DOUBLE.</summary>
    public static ReadOnlySpan<byte> TypeOf(JsonKind kind, ReadOnlySpan<byte> written) => kind switch
    {
        JsonKind.Null => "NULL"u8,
        JsonKind.True or JsonKind.False => "BOOLEAN"u8,
        JsonKind.String => "VARCHAR"u8,
        JsonKind.Object => "OBJECT"u8,
        JsonKind.Array => "ARRAY"u8,
        _ => NumberOf(written) switch { JsonNumber.Unsigned => "UBIGINT"u8, JsonNumber.Negative => "BIGINT"u8, _ => "DOUBLE"u8 },
    };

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
