using Kaminari.Sazanami.Display;

namespace Sazanami.Tests;

/// <summary>Text measured and cut in the cells of a terminal.</summary>
public sealed class CellTextTests
{
    [Theory]
    [InlineData("abc", 3)]
    [InlineData("日本語", 6)]
    [InlineData("한글", 4)]
    [InlineData("ｶﾞ", 2)] // half-width kana, its mark a cell of its own
    [InlineData("e\u0301", 1)] // an accent set upon the letter
    [InlineData("👩‍👩‍👧", 2)] // three people joined to one sign
    [InlineData("🇯🇵", 2)]
    [InlineData("❤️", 2)]
    [InlineData("│…", 2)]
    public void Width_IsThatOfATerminal(string text, int cells) => Assert.Equal(cells, CellText.Width(text));

    [Fact]
    public void Cut_LeavesCharactersWhole()
    {
        Assert.Equal("日本語", CellText.Cut("日本語", 6));
        Assert.Equal("日本…", CellText.Cut("日本語", 5));
        Assert.Equal("日…", CellText.Cut("日本語", 4));
        Assert.Equal("👩‍👩‍👧…", CellText.Cut("👩‍👩‍👧👩‍👩‍👧", 3));
        Assert.Equal("…", CellText.Cut("日本", 1));
    }

    [Fact]
    public void OneLine_HasNothingATerminalActsOn() => Assert.Equal("a␊b␉␛[0m\uFFFD\uFFFD␡", CellText.OneLine("a\nb\t\e[0m\u009B\u202E\x7F"));
}
