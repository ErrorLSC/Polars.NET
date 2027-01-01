namespace Kaminari.Sazanami.Kernels;

/// <summary>
/// The least byte string above every one that starts with a prefix (bytes compared unsigned): its last byte below 0xFF
/// raised, the bytes after it dropped. The upper bound of a binary cut short, and the end of a prefix's range; text is
/// bounded by characters (<see cref="Text.Utf8Text.UpperBound"/>).
/// </summary>
internal static class PrefixBound
{
    /// <summary>The bound of <paramref name="prefix"/> as a new array; null when there is none (no byte is below 0xFF).</summary>
    public static byte[]? Above(ReadOnlySpan<byte> prefix)
    {
        byte[] bound = new byte[prefix.LastIndexOfAnyExcept((byte)0xFF) + 1];
        return Above(prefix, bound) < 0 ? null : bound;
    }

    /// <summary>Writes the bound of <paramref name="prefix"/> into <paramref name="into"/> (as long as the prefix); its length, or -1 when there is none.</summary>
    public static int Above(ReadOnlySpan<byte> prefix, Span<byte> into)
    {
        int length = prefix.LastIndexOfAnyExcept((byte)0xFF) + 1;
        if (length == 0) return -1;
        prefix[..length].CopyTo(into);
        into[length - 1]++;
        return length;
    }
}
