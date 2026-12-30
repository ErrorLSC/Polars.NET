using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Text;

namespace Sazanami.Tests;

/// <summary>Digests, hexadecimal digits, title case, edit distances and hashes: .NET, or the rule written out, is the oracle.</summary>
public sealed unsafe class BytesBlocksTests
{
    [Fact]
    public void HexDigits_AreDotNets_AndReadBack()
    {
        Random random = new(3);
        for (int length = 0; length < 70; length++)
        {
            byte[] bytes = new byte[length];
            random.NextBytes(bytes);
            byte[] to = new byte[2 * length + 5], back = new byte[length];
            Assert.Equal(2 * length, HexText.Write(bytes, to, upper: true));
            Assert.Equal(Convert.ToHexString(bytes), Encoding.ASCII.GetString(to, 0, 2 * length));
            Assert.All(to[(2 * length)..], static b => Assert.Equal(0, b));
            Assert.True(HexText.TryRead(to.AsSpan(0, 2 * length), back));
            Assert.Equal(bytes, back);
            HexText.Write(bytes, to, upper: false);
            Assert.Equal(Convert.ToHexString(bytes).ToLowerInvariant(), Encoding.ASCII.GetString(to, 0, 2 * length));
            Assert.True(HexText.TryRead(to.AsSpan(0, 2 * length), back));
            Assert.Equal(bytes, back);
        }
        Assert.False(HexText.TryRead("abc"u8, new byte[2]));
        // Every byte that is no digit, at either place.
        for (int b = 0; b < 256; b++)
        {
            Assert.Equal(char.IsAsciiHexDigit((char)b), HexText.TryRead([(byte)b, (byte)'0'], new byte[1]));
            Assert.Equal(char.IsAsciiHexDigit((char)b), HexText.TryRead([(byte)'0', (byte)b], new byte[1]));
        }
    }

    [Fact]
    public void TitleCase_IsDotNets()
    {
        Random random = new(4);
        string[] ascii = ["a", "b", "I", "Z", "9", "'", " ", "-", "_", ".", "\t", "\0", "~", "`", "@", "[", "{", "HELLO", "o'neil"];
        string[] pieces = [.. ascii, "é", "É", "ß", "ǆ", "ǅ", "ı", "日", "\u0301", "👨", "’", "ⅷ", "\u00A0", "ŉ"];
        Assert.Equal("Hello, WORLD: 2Nd O'neil", Title("hello, WORLD: 2nd O'NEIL"));
        for (int round = 0; round < 20_000; round++)
        {
            string[] from = round % 2 == 0 ? ascii : pieces;
            string text = string.Concat(Enumerable.Range(0, random.Next(12)).Select(_ => from[random.Next(from.Length)]));
            Assert.Equal(CultureInfo.InvariantCulture.TextInfo.ToTitleCase(text), Title(text));
        }

        static string Title(string text)
        {
            byte[] bytes = Encoding.UTF8.GetBytes(text), to = new byte[TitleCase.Most(bytes)];
            return Encoding.UTF8.GetString(to, 0, TitleCase.Write(bytes, to));
        }
    }

    [Fact]
    public void EditDistances_AreThoseOfTheWholeTable()
    {
        Random random = new(5);
        for (int round = 0; round < 6000; round++)
        {
            // Around the 64 characters a word of bits holds, few and many letters, alike and not, at the borders of what lies on the stack.
            int most = (round % 6) switch { 0 => 4, 1 => 12, 2 => 70, 3 => 66, 4 => 140, _ => 300 };
            if (most == 300 && round % 60 != 5) most = 9;
            string[] letters = round % 2 == 0 ? ["a", "b", "c", "\0", "~"] : ["a", "é", "日", "👨", "b"];
            string x = Text(random.Next(most + 1)), y = random.Next(3) == 0 ? Changed(x) : Text(random.Next(most + 1));
            Assert.Equal(Table(x, y), EditDistance.Of(Encoding.UTF8.GetBytes(x), Encoding.UTF8.GetBytes(y)));

            string Text(int length) => string.Concat(Enumerable.Range(0, length).Select(_ => letters[random.Next(letters.Length)]));

            string Changed(string text)
            {
                List<Rune> runes = [.. text.EnumerateRunes()];
                for (int i = random.Next(4); i > 0; i--)
                {
                    if (runes.Count > 0 && random.Next(2) == 0) runes.RemoveAt(random.Next(runes.Count));
                    else runes.Insert(random.Next(runes.Count + 1), letters[random.Next(letters.Length)].EnumerateRunes().First());
                }
                return string.Concat(runes);
            }
        }

        static int Table(string x, string y)
        {
            Rune[] a = [.. x.EnumerateRunes()], b = [.. y.EnumerateRunes()];
            int[,] d = new int[a.Length + 1, b.Length + 1];
            for (int i = 0; i <= a.Length; i++)
            {
                for (int j = 0; j <= b.Length; j++)
                    d[i, j] = i == 0 ? j : j == 0 ? i : Math.Min(Math.Min(d[i - 1, j], d[i, j - 1]) + 1, d[i - 1, j - 1] + (a[i - 1] == b[j - 1] ? 0 : 1));
            }
            return d[a.Length, b.Length];
        }
    }

    /// <summary>Strings of all lengths and nulls, flat, as a dictionary's entries and as one for all rows: each row's result is that of its string, and a hash does not tell how it was stored.</summary>
    [Fact]
    public void EveryEncoding_GivesTheResultOfEachString()
    {
        string?[] strings = ["", "a", null, "twelve bytes", "thirteen byte", "日本語", new('x', 500), "zz", "6a6B", "YWJj"];
        using BlockScratch scratch = new();
        using MapMemo first = new(), second = new();
        Dictionary<string, ulong> hashed = [];
        ColumnBlock entries = ValueMapTests.Texts(strings, scratch);
        int[] at = [.. Enumerable.Range(0, 130).Select(i => i * 7 % strings.Length)];
        ColumnBlock dictionary = ColumnBlock.Flat(StorageType.Views, Indices(at, scratch), null, at.Length);
        (dictionary.Encoding, dictionary.EntriesId) = (BlockEncoding.Dictionary, ArrowBlocks.NextDictionary());
        dictionary.Entries = scratch.RentPointer<ColumnBlock>(1);
        *dictionary.Entries = entries;
        ColumnBlock constant = ValueMapTests.Texts(["日本語"], scratch);
        (constant.Encoding, constant.Length) = (BlockEncoding.Constant, 130);
        foreach (var (block, rows) in ((ColumnBlock, string?[])[])[(ValueMapTests.Texts([.. at.Select(a => strings[a])], scratch), [.. at.Select(a => strings[a])]), (dictionary, [.. at.Select(a => strings[a])]), (constant, [.. Enumerable.Repeat("日本語", 130)])])
        {
            using MapMemo memo = new();
            Check(TextBlocks.Digested(block, DigestKind.Md5, scratch, memo), rows, MD5.HashData);
            Check(TextBlocks.BytesShown(block, BytesText.Base64, scratch), rows, static b => Encoding.ASCII.GetBytes(Convert.ToBase64String(b)));
            Check(TextBlocks.BytesRead(block, isBase64: false, scratch), rows, static b => Encoding.UTF8.GetString(b) switch { "" => [], "6a6B" => [0x6a, 0x6b], _ => null });
            Check(TextBlocks.BytesRead(block, isBase64: true, scratch), rows, OfBase64);
            Check(TextBlocks.TextsOfBytes(block, scratch), rows, static b => b);
            ColumnBlock hashes = HashBlocks.Of([block, block], [StorageType.Views, StorageType.Views], 130, [first, second], scratch);
            Assert.True(hashes.Valid == null);
            for (int row = 0; row < 130; row++)
            {
                ulong hash = ((ulong*)hashes.Values)[row];
                Assert.Equal(hashed.TryAdd(rows[row] ?? "null", hash) ? hash : hashed[rows[row] ?? "null"], hash);
            }
        }
        Assert.Equal(strings.Length, hashed.Values.Distinct().Count());

        // (Some of the strings are Base64 by chance: .NET says which.)
        static byte[]? OfBase64(byte[] text)
        {
            byte[] bytes = new byte[text.Length];
            return Convert.TryFromBase64String(Encoding.UTF8.GetString(text), bytes, out int written) ? bytes[..written] : null;
        }

        void Check(ColumnBlock made, string?[] rows, Func<byte[], byte[]?> expected)
        {
            ColumnBlock flat = BlockKernels.Flatten(made, StorageType.Views, scratch);
            for (int row = 0; row < rows.Length; row++)
                Assert.Equal(rows[row] is { } text ? expected(Encoding.UTF8.GetBytes(text)) : null, MapKernel.IsSet(flat.Valid, row) ? flat.Bytes(row).ToArray() : null);
        }
    }

    private static int* Indices(int[] at, BlockScratch scratch)
    {
        int* indices = scratch.RentPointer<int>(at.Length);
        at.CopyTo(new Span<int>(indices, at.Length));
        return indices;
    }
}
