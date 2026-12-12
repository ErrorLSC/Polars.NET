using System.Text;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Bounds cut as Java's library cuts them (<c>truncate(n)</c>): strings by characters (code points, not bytes or UTF-16
/// units), the upper bound's last character raised past the surrogates and those at U+10FFFF dropped; binaries by bytes.
/// </summary>
public sealed class DataFileMetricsTests
{
    private static string? Cut(string value, int length, bool upper) =>
        DataFileMetrics.Cut(Encoding.UTF8.GetBytes(value), PrimitiveKind.String, length, upper) is { } cut ? Encoding.UTF8.GetString(cut) : null;

    [Theory]
    [InlineData("abcdef", 3, "abc", "abd")]
    [InlineData("ééééé", 3, "ééé", "ééê")] // two bytes each: cut after 3 characters, 6 bytes
    [InlineData("中文字符串", 2, "中文", "中斈")]
    [InlineData("😀😀😀", 2, "😀😀", "😀😁")] // four bytes and a surrogate pair each: one character
    [InlineData("a퟿bc", 2, "a퟿", "a")] // past the surrogates
    [InlineData("abc", 3, "abc", "abc")] // within the length: whole
    public void Strings_are_cut_by_characters(string value, int length, string lower, string upper)
    {
        Assert.Equal(lower, Cut(value, length, upper: false));
        Assert.Equal(upper, Cut(value, length, upper: true));
    }

    [Fact]
    public void An_upper_bound_of_characters_at_the_last_code_point_drops_them()
    {
        string max = char.ConvertFromUtf32(0x10FFFF);
        Assert.Equal("b", Cut("a" + max + max + "z", 3, upper: true));
        Assert.Null(Cut(max + max + "z", 2, upper: true)); // no character can be raised: no upper bound
        Assert.Null(DataFileMetrics.Cut([0xFF, 0xFF, 0x01], PrimitiveKind.Binary, 2, upper: true));
        Assert.Equal([0x01, 0x03], DataFileMetrics.Cut([0x01, 0x02, 0xFF], PrimitiveKind.Binary, 2, upper: true));
    }
}
