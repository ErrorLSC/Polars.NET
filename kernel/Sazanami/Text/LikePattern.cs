using System.Text;

namespace Kaminari.Sazanami.Text;

/// <summary>SQL's LIKE over the bytes of UTF-8 text: pieces of text, any one character (<c>_</c>) and any text (<c>%</c>), one behind another, that the whole text must be.</summary>
internal sealed class LikePattern
{
    // Between two texts of any length: a run of elements, each some bytes or (null) one character.
    private readonly byte[]?[][] _runs;
    private readonly int _least; // the bytes a text has at least

    /// <param name="runs">What stands between the <c>%</c>, one run where there is none: a text for its characters, null for any one character.</param>
    public LikePattern(IEnumerable<IEnumerable<string?>> runs)
    {
        _runs = [.. runs.Select(static run => (byte[]?[])[.. run.Select(static piece => piece is null ? null : Encoding.UTF8.GetBytes(piece))])];
        _least = _runs.Sum(static run => run.Sum(static piece => piece?.Length ?? 1));
    }

    public bool Matches(ReadOnlySpan<byte> text)
    {
        if (text.Length < _least) return false;
        int from = Behind(text, 0, _runs[0]);
        if (from < 0) return false;
        if (_runs.Length == 1) return from == text.Length;
        // Each run where it first comes: no other place leaves those behind it more. The last one must end the text.
        for (int r = 1; r < _runs.Length - 1; r++)
        {
            byte[]?[] run = _runs[r];
            if (run.Length == 0) continue;
            while (true)
            {
                if (run[0] is { } first)
                {
                    int at = text[from..].IndexOf(first);
                    if (at < 0) return false;
                    from += at;
                }
                int behind = Behind(text, from, run);
                if (behind >= 0)
                {
                    from = behind;
                    break;
                }
                from = NextCharacter(text, from);
                if (from > text.Length) return false;
            }
        }
        int start = Before(text, _runs[^1]);
        return start >= from;
    }

    // Where a run that begins at a place ends; -1: it is not there.
    private static int Behind(ReadOnlySpan<byte> text, int at, byte[]?[] run)
    {
        foreach (byte[]? piece in run)
        {
            if (piece is null)
            {
                if (at >= text.Length) return -1;
                at = NextCharacter(text, at);
                continue;
            }
            if (!text[at..].StartsWith(piece)) return -1;
            at += piece.Length;
        }
        return at;
    }

    // Where the run begins that ends the text; -1: it does not end with it.
    private static int Before(ReadOnlySpan<byte> text, byte[]?[] run)
    {
        int end = text.Length;
        for (int p = run.Length - 1; p >= 0; p--)
        {
            if (run[p] is not { } piece)
            {
                if (end == 0) return -1;
                do end--;
                while (end > 0 && IsWithin(text[end]));
                continue;
            }
            if (!text[..end].EndsWith(piece)) return -1;
            end -= piece.Length;
        }
        return end;
    }

    // Past the end where there is no character at the place.
    private static int NextCharacter(ReadOnlySpan<byte> text, int at)
    {
        do at++;
        while (at < text.Length && IsWithin(text[at]));
        return at;
    }

    private static bool IsWithin(byte b) => (b & 0xC0) == 0x80;
}
