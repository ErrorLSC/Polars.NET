using System.Buffers;
using System.Buffers.Binary;
using System.Text;
using System.Text.Unicode;
using Kaminari.Sazanami.Text;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="Utf16Utf8"/> against <see cref="Utf8.FromUtf16"/>, its oracle: the same status, units read, bytes written
/// and bytes, in both byte orders, strict and lossy, final or not, for every destination size — on random text of every
/// character class (ASCII runs long and short, two- and three-byte characters, the class boundaries, surrogate pairs,
/// lone surrogates) and on each special unit at every position of a vector.
/// </summary>
public class Utf16Utf8Tests
{
    // Units at the edges of the classes the kernel tells apart.
    private static readonly char[] Edges = ['\0', '\x7F', '\x80', '߿', 'ࠀ', '퟿', '', '￾', '￿'];

    private static void Same(char[] text, bool swapped, bool replace, bool final, int room)
    {
        ushort[] units = [.. text.Select(c => swapped ? BinaryPrimitives.ReverseEndianness((ushort)c) : (ushort)c)];
        // Guard bytes after the destination: the kernel may write past `written`, never past the destination.
        byte[] expected = new byte[room], ours = new byte[room + 32];
        ours.AsSpan(room).Fill(0xA5);
        OperationStatus e = Utf8.FromUtf16(text, expected, out int er, out int ew, replace, final);
        OperationStatus o = Utf16Utf8.Transcode(units, swapped, ours.AsSpan(0, room), replace, final, out int or, out int ow);
        string what = $"{text.Length} units, swapped {swapped}, replace {replace}, final {final}, room {room}";
        Assert.True(ours.AsSpan(room).IndexOfAnyExcept((byte)0xA5) < 0, $"{what}: written past the destination");
        Assert.True((e, er, ew) == (o, or, ow), $"{what}: expected {(e, er, ew)}, got {(o, or, ow)}");
        Assert.True(expected.AsSpan(0, ew).SequenceEqual(ours.AsSpan(0, ow)),
            $"{what}: bytes differ from {expected.AsSpan(0, ew).CommonPrefixLength(ours.AsSpan(0, ow))}");
    }

    private static void EveryWay(char[] text, int room)
    {
        foreach (bool swapped in (bool[])[false, true])
            foreach (bool replace in (bool[])[false, true])
                foreach (bool final in (bool[])[false, true])
                    Same(text, swapped, replace, final, room);
    }

    private static char[] RandomText(Random r)
    {
        List<char> text = [];
        int pieces = r.Next(1, 12);
        for (int p = 0; p < pieces; p++)
        {
            int n = r.Next(6) == 0 ? r.Next(200, 700) : r.Next(1, 24);
            switch (r.Next(9))
            {
                case 0 or 1: for (int i = 0; i < n; i++) text.Add((char)r.Next(0x20, 0x80)); break;
                case 2: for (int i = 0; i < n; i++) text.Add((char)r.Next(0x80, 0x800)); break;
                case 3 or 4: for (int i = 0; i < n; i++) text.Add((char)r.Next(0x800, 0xD800)); break;
                case 5: for (int i = 0; i < n; i++) text.Add(r.Next(3) switch { 0 => (char)r.Next(0x80), 1 => (char)r.Next(0x80, 0x800), _ => (char)r.Next(0xE000, 0x10000) }); break;
                case 6: text.Add(Edges[r.Next(Edges.Length)]); break;
                case 7: text.AddRange(char.ConvertFromUtf32(r.Next(0x10000, 0x110000))); break;
                default: text.Add((char)r.Next(0xD800, 0xE000)); break; // a lone surrogate, high or low (or a pair by chance)
            }
        }
        return [.. text];
    }

    [Fact]
    public void RandomText_AsTheLibrary()
    {
        var r = new Random(1607);
        for (int i = 0; i < 1500; i++)
        {
            char[] text = RandomText(r);
            int need = 3 * text.Length;
            EveryWay(text, need + r.Next(0, 40));
            // A destination cut anywhere (DestinationTooSmall where the library stops).
            EveryWay(text, r.Next(0, need + 1));
        }
    }

    [Fact]
    public void EveryDestinationSize()
    {
        char[] text = [.. "id\tnäme\t", .. "東京都渋谷区", .. new string('a', 300), .. "ü😀é", .. "大阪", '\uD800', .. "x\t1.5\r\n"];
        for (int room = 0; room <= 3 * text.Length + 30; room++) EveryWay(text, room);
    }

    /// <summary>Each surrogate case and class edge at every position of the first vectors, in Japanese and in ASCII.</summary>
    [Fact]
    public void SpecialUnits_AtEveryPosition()
    {
        // Runs of high surrogates cross the library's stretches (a stretch never ends in one unless the text does).
        string[] specials = ["😀", "\uD800", "\uDC00", "\uDBFF􏿿", new('\uD83D', 65), new string('\uD83D', 130) + "\uDE00",
            .. Edges.Select(c => c.ToString())];
        foreach (char filler in (char[])['語', 'a', 'é'])
            foreach (string special in specials)
                for (int at = 0; at <= 40; at++)
                {
                    char[] text = [.. new string(filler, at), .. special, .. new string(filler, 40 - at)];
                    EveryWay(text, 3 * text.Length + 8);
                    // The special last (a high surrogate last waits for more unless final).
                    EveryWay([.. new string(filler, at), .. special], 3 * (at + special.Length) + 8);
                }
    }

    /// <summary>
    /// Runs of high surrogates long enough to stretch the library's part past its 1024-unit chunks (the other byte
    /// order), the last one paired: a pair cut by a chunk's end is still a pair.
    /// </summary>
    [Fact]
    public void HighSurrogateRuns_PairedAcrossChunks()
    {
        for (int lead = 0; lead <= 8; lead++)
            for (int run = 1010; run <= 1040; run++)
            {
                // The pair last (the library's part reaches the end: final reaches its chunks), or text after it.
                char[] text = [.. new string('a', lead), .. new string('\uD83D', run), '\uDE00'];
                EveryWay(text, 3 * text.Length + 8);
                EveryWay([.. text, .. "語z"], 3 * text.Length + 16);
            }
    }

    // TryToUtf8 against Encoding.UTF8 (the bytes) and Utf8.FromUtf16 (where it stops at an unpaired surrogate).
    private static void ToUtf8(string text, int threads)
    {
        string what = $"{text.Length} units, {threads} threads";
        OperationStatus expected = Utf8.FromUtf16(text, new byte[3 * text.Length], out int stop, out _, replaceInvalidSequences: false);
        if (!Utf16Utf8.TryToUtf8(text, threads, out var utf8, out int length, out int invalid))
        {
            Assert.True(expected != OperationStatus.Done, $"{what}: refused at {invalid}");
            Assert.True(invalid == stop, $"{what}: expected the unpaired surrogate at {stop}, got {invalid}");
            return;
        }
        try
        {
            Assert.True(expected == OperationStatus.Done, $"{what}: expected the unpaired surrogate at {stop}, got none");
            byte[] bytes = Encoding.UTF8.GetBytes(text);
            Assert.True(bytes.AsSpan().SequenceEqual(utf8.Span[..length]),
                $"{what}: {length} bytes for {bytes.Length}, differ from {bytes.AsSpan().CommonPrefixLength(utf8.Span[..length])}");
        }
        finally
        {
            utf8.Release();
        }
    }

    private static string LongText(Random r, int length)
    {
        var text = new StringBuilder(length + 1024);
        while (text.Length < length) text.Append(RandomText(r).Where(c => !char.IsSurrogate(c)).ToArray()).Append("😀");
        return text.ToString();
    }

    /// <summary>
    /// Long text in pieces side by side: all surrogate pairs (cut points fall inside pairs), mixed text, one thread
    /// (one piece) and many (pieces of every count up to four a thread).
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(16)]
    public void ToUtf8_LongText(int threads)
    {
        var r = new Random(threads);
        foreach (int pairs in (int[])[600_000, 1_300_001, 2_100_003])
        {
            ToUtf8(string.Concat(Enumerable.Repeat("😀", pairs)), threads);
            ToUtf8("a" + string.Concat(Enumerable.Repeat("😀", pairs)), threads);
        }
        foreach (int length in (int[])[0, 1, 1_048_575, 2_097_152, 4_500_000, 9_000_000]) ToUtf8(LongText(r, length), threads);
    }

    /// <summary>
    /// Unpaired surrogates in long text: at its ends and around the cut points between its pieces (about four a thread,
    /// of at least 2^20 units), alone or before another one (the first is reported).
    /// </summary>
    [Theory]
    [InlineData(2_500_000, 1)]
    [InlineData(2_500_000, 2)]
    [InlineData(4_500_000, 3)]
    [InlineData(6_000_000, 16)]
    public void ToUtf8_UnpairedSurrogates(int length, int threads)
    {
        string text = LongText(new Random(length + threads), length);
        int pieces = threads > 1 ? Math.Min(4 * threads, text.Length >> 20) : 4;
        HashSet<int> at = [0, 1, text.Length - 1];
        for (int i = 1; i < pieces; i++)
            foreach (int d in (int[])[-2, -1, 0, 1, 2])
                at.Add((int)((long)text.Length * i / pieces) + d);
        foreach (int p in at)
            foreach (char lone in (char[])['\uD800', '\uDC00'])
            {
                char[] chars = text.ToCharArray();
                chars[p] = lone;
                ToUtf8(new string(chars), threads);
                if (p + 100_000 < chars.Length) chars[p + 100_000] = '\uDFFF';
                ToUtf8(new string(chars), threads);
            }
    }

    /// <summary>ASCII runs around the length that goes to the library's wide loop, ended by every class.</summary>
    [Fact]
    public void LongAsciiRuns()
    {
        foreach (int run in (int[])[247, 248, 255, 256, 257, 263, 264, 265, 1000, 1001])
            foreach (string after in (string[])["", "é", "語", "😀", "\uDC00", "a語"])
                foreach (int offset in (int[])[0, 1, 7])
                {
                    char[] text = [.. new string('語', offset), .. new string('q', run), .. after, .. "語語語語語語語語"];
                    EveryWay(text, 3 * text.Length);
                    EveryWay(text, offset * 3 + run + 5);
                }
    }
}
