namespace Kaminari.Sazanami.Text;

/// <summary>A part of a path.</summary>
internal enum PathPart : byte
{
    /// <summary>The first directory: the separator alone of a path that starts with one, nothing of a name alone.</summary>
    TopDirectory,

    /// <summary>All before the last separator.</summary>
    Directory,

    /// <summary>What is behind the last separator.</summary>
    FileName,

    /// <summary>The same without the last dot and what is behind it.</summary>
    FileStem,
}

/// <summary>Paths of files and URLs as text in UTF-8, taken apart and joined as DuckDB does it, alike on every system: nothing is looked up.</summary>
internal static class PathText
{
    /// <summary>Where <paramref name="part"/> lies in <paramref name="path"/>, whose names one of two bytes separates.</summary>
    public static (int From, int Length) PartOf(ReadOnlySpan<byte> path, PathPart part, byte separator, byte other)
    {
        switch (part)
        {
            case PathPart.TopDirectory:
                int first = path.IndexOfAny(separator, other);
                return (0, first == 0 ? 1 : Math.Max(first, 0));
            case PathPart.Directory:
                int last = path.LastIndexOfAny(separator, other);
                return (0, last == 0 && path.Length == 1 ? 1 : Math.Max(last, 0));
            default:
                int from = path.LastIndexOfAny(separator, other) + 1;
                int dot = part == PathPart.FileStem ? path[from..].LastIndexOf((byte)'.') : -1;
                return (from, dot < 0 ? path.Length - from : dot);
        }
    }

    /// <summary>The next name of a path from <paramref name="at"/> on, which moves behind it; one the path starts with is the separator itself. False where there is none left.</summary>
    public static bool NextName(ReadOnlySpan<byte> path, byte separator, byte other, ref int at, out int from, out int length)
    {
        (from, length) = (at, 0);
        if (at == 0 && !path.IsEmpty && (path[0] == separator || path[0] == other))
        {
            (at, length) = (1, 1);
            return true;
        }
        while (at < path.Length)
        {
            from = at;
            int end = path[at..].IndexOfAny(separator, other);
            length = end < 0 ? path.Length - at : end;
            at = end < 0 ? path.Length : at + end + 1;
            if (length > 0) return true;
        }
        return false;
    }

    private static bool IsSeparator(byte b) => b is (byte)'/' or (byte)'\\';

    /// <summary>The most bytes a path adds to those it is joined with (<see cref="Join"/>).</summary>
    public static int MostJoined(ReadOnlySpan<byte> path) => checked(path.Length + 2);

    /// <summary>
    /// Joins <paramref name="path"/> to the one written at the start of <paramref name="to"/>, or is the first there. Both slashes separate, and are written <c>/</c>; <c>.</c> is left out and
    /// <c>..</c> takes the name before it away (at a root nothing). A path that starts at a root, or with a scheme (<c>s3://bucket</c>), is joined to a start of it alone.
    /// </summary>
    /// <returns>False where the two do not go together, or a <c>file://</c> names another computer.</returns>
    public static bool Join(ref Joined joined, ReadOnlySpan<byte> path, Span<byte> to)
    {
        bool isFirst = !joined.IsBegun;
        if (!TryRoot(path, out int root, out bool addsSlash, out bool lowers)) return false;
        joined.EndsOpen = !path.IsEmpty && IsSeparator(path[^1]);
        joined.IsBegun = true;
        if (root == 0 && !isFirst)
        {
            Append(ref joined, path, to);
            return true;
        }
        // One with a root of its own is written behind what there is, and takes its place where it goes on from there.
        int start = joined.Length;
        Span<byte> own = to[start..];
        path[..root].CopyTo(own);
        if (addsSlash) own[root] = (byte)'/';
        Joined made = new() { Root = root + (addsSlash ? 1 : 0), EndsOpen = joined.EndsOpen, IsBegun = true };
        if (made.Root > 0) own[made.Root - 1] = (byte)'/';
        if (lowers) System.Text.Ascii.ToLowerInPlace(own[..path.IndexOf((byte)':')], out _);
        made.Length = made.Root;
        Append(ref made, path[root..], own);
        if (!isFirst)
        {
            ReadOnlySpan<byte> before = to[..joined.Length], after = own[..made.Length];
            bool goesOn = made.Root == joined.Root && after.StartsWith(before) && (after.Length == before.Length || before.Length == joined.Root || after[before.Length] == '/');
            if (!goesOn) return false;
            after.CopyTo(to);
        }
        joined = made;
        return true;
    }

    /// <summary>Ends what was joined at the start of <paramref name="to"/>: its bytes. Nothing at all is <c>.</c>, and a path whose last one ended in a slash does too.</summary>
    public static int End(in Joined joined, Span<byte> to)
    {
        int length = joined.Length;
        if (length == 0) to[length++] = (byte)'.';
        else if (joined.EndsOpen && length > joined.Root) to[length++] = (byte)'/';
        return length;
    }

    /// <summary>What is known of a path while others are joined to it.</summary>
    public struct Joined
    {
        /// <summary>The bytes of the scheme, the authority and the slash behind it, which no <c>..</c> takes away; 0: a path from wherever one is.</summary>
        public int Root;

        /// <summary>The bytes written.</summary>
        public int Length;

        /// <summary>Whether the last path ended in a slash.</summary>
        public bool EndsOpen;

        public bool IsBegun;
    }

    // The bytes of the root of a path, whether a slash is missing behind them, and whether they start with a scheme that is written in lower case.
    private static bool TryRoot(ReadOnlySpan<byte> path, out int root, out bool addsSlash, out bool lowers)
    {
        (root, addsSlash, lowers) = (0, false, false);
        if (path.StartsWith("file:///"u8) || path.StartsWith("file:/"u8) && !path.StartsWith("file://"u8))
        {
            root = path[6..].StartsWith("//"u8) ? 8 : 6;
            return true;
        }
        int scheme = path.IndexOf("://"u8);
        if (scheme > 1 && path.IndexOf((byte)'/') > scheme)
        {
            ReadOnlySpan<byte> authority = path[(scheme + 3)..];
            int end = authority.IndexOf((byte)'/');
            addsSlash = end < 0;
            if (end >= 0) authority = authority[..end];
            root = scheme + 3 + authority.Length + (addsSlash ? 0 : 1);
            lowers = true;
            return !path.StartsWith("file:/"u8) || System.Text.Ascii.EqualsIgnoreCase(authority, "localhost"u8);
        }
        if (!path.IsEmpty && IsSeparator(path[0])) root = 1;
        return true;
    }

    private static void Append(ref Joined joined, ReadOnlySpan<byte> path, Span<byte> to)
    {
        for (int at = 0; at <= path.Length;)
        {
            int next = path[at..].IndexOfAny((byte)'/', (byte)'\\');
            ReadOnlySpan<byte> name = next < 0 ? path[at..] : path.Slice(at, next);
            at += name.Length + 1;
            if (name.IsEmpty || name.SequenceEqual("."u8)) continue;
            ReadOnlySpan<byte> names = to[joined.Root..joined.Length];
            int last = names.LastIndexOf((byte)'/') + 1;
            bool isUp = name.SequenceEqual(".."u8);
            if (isUp && names.IsEmpty && joined.Root > 0) continue;
            if (isUp && !names.IsEmpty && !names[last..].SequenceEqual(".."u8))
            {
                joined.Length = joined.Root + Math.Max(last - 1, 0);
                continue;
            }
            if (!names.IsEmpty) to[joined.Length++] = (byte)'/';
            name.CopyTo(to[joined.Length..]);
            joined.Length += name.Length;
        }
    }
}
