using System.Text;
using System.Text.Unicode;
using Kaminari.Sazanami.Text;

namespace Sazanami.Tests;

/// <summary><see cref="Utf8Check"/> beside .NET's own check: texts of characters of every length, whole and damaged, of every length and in front of any bytes.</summary>
public sealed unsafe class Utf8CheckTests
{
    private static void Same(ReadOnlySpan<byte> text, byte before, byte behind)
    {
        Span<byte> room = new byte[text.Length + 64];
        room[..32].Fill(before);
        room[(32 + text.Length)..].Fill(behind);
        text.CopyTo(room[32..]);
        fixed (byte* at = room)
        {
            if (Utf8.IsValid(text) != Utf8Check.IsValid(at + 32, text.Length)) Assert.Fail($"{Utf8.IsValid(text)} is .NET's word for {Convert.ToHexString(text)} behind {before:X2}");
        }
    }

    [Fact]
    public void Texts_WholeAndDamaged_AreToldApartAsByDotNet()
    {
        Random random = new(3);
        int valid = 0, invalid = 0;
        Rune[] runes = [new('a'), new(0x7F), new(0x80), new(0x7FF), new(0x800), new(0xFFF), new(0x1000), new(0xD7FF), new(0xE000), new(0xFFFF), new(0x10000), new(0x3FFFF), new(0x40000), new(0x10FFFF), new('ж'), new('中')];
        for (int round = 0; round < 60_000; round++)
        {
            StringBuilder made = new();
            int most = random.Next(1, runes.Length + 1), characters = random.Next(1, 60);
            for (int c = 0; c < characters; c++) made.Append(runes[random.Next(most)].ToString());
            byte[] text = Encoding.UTF8.GetBytes(made.ToString());
            byte before = (byte)random.Next(256), behind = (byte)random.Next(256);
            Same(text, before, behind);
            // Cut anywhere, a byte changed, one taken out.
            Same(text.AsSpan(0, random.Next(text.Length + 1)), before, behind);
            Same(text.AsSpan(random.Next(text.Length)), before, behind);
            byte[] damaged = [.. text];
            damaged[random.Next(damaged.Length)] = (byte)random.Next(random.Next(2) == 0 ? 0x80 : 0, 256);
            Same(damaged, before, behind);
            if (Utf8.IsValid(damaged)) valid++;
            else invalid++;
        }
        Assert.True(valid > 5000 && invalid > 5000, $"{valid} valid, {invalid} invalid");
    }

    /// <summary>Every two bytes, and every byte behind each lead of three and four, at every place of a vector.</summary>
    [Fact]
    public void EveryPairOfBytes_AtEveryPlace()
    {
        byte[] text = new byte[70];
        foreach (int at in (int[])[0, 1, 14, 15, 16, 30, 31, 32, 33, 47, 63, 66])
        {
            for (int first = 0x7F; first < 256; first++)
            {
                for (int second = 0x7F; second < 256; second++)
                {
                    foreach (int more in (int[])[0, 1, 2])
                    {
                        text.AsSpan().Fill((byte)'x');
                        (text[at], text[at + 1]) = ((byte)first, (byte)second);
                        for (int m = 0; m < more; m++) text[at + 2 + m] = 0x80;
                        Same(text, 0xF0, 0x80);
                        if (at < 14) Same(text.AsSpan(0, 18), 0xE0, 0x80);
                    }
                }
            }
        }
    }
}
