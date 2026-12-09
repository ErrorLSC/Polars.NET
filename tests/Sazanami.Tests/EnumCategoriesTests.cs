using Kaminari.Sazanami.Marshalling;

namespace Sazanami.Tests;

/// <summary>
/// An Enum's categories in field metadata, each prefixed with its UTF-8 byte length and ';': decoded back to what the
/// encoder wrote (names of any script, empty, holding ';' or digits), and refused when a length is missing or too long.
/// </summary>
public class EnumCategoriesTests
{
    public enum Scripts { Plain = 0, Ünïcödé = 1, 語 = 2 }

    [Fact]
    public void TheCategoriesTheEncoderWrites_DecodeBack()
    {
        string encoded = EnumCategories.TryGetArrowFieldMetadata(typeof(Scripts))![EnumCategories.EnumMetadataKey];
        Assert.Equal(Enum.GetNames<Scripts>(), EnumCategories.DecodeCategories(encoded));
    }

    public static TheoryData<string, string[]> Encoded => new()
    {
        { "", [] },
        { "0;", [""] },
        { "3;a;b1;;", ["a;b", ";"] },
        { "2;123;456", ["12", "456"] },
        { "3;語2;é4;😀", ["語", "é", "😀"] },
    };

    [Theory]
    [MemberData(nameof(Encoded))]
    public void Categories_AreTheirLengthsInUtf8(string encoded, string[] categories) =>
        Assert.Equal(categories, EnumCategories.DecodeCategories(encoded));

    [Theory]
    [InlineData("abc")]
    [InlineData("3;ab")]
    [InlineData(";a")]
    [InlineData("-1;a")]
    [InlineData("2;語")]
    [InlineData("1;a2")]
    public void MalformedCategories_AreRefused(string encoded)
    {
        var e = Assert.Throws<ArgumentException>(() => EnumCategories.DecodeCategories(encoded));
        Assert.Contains("are not each prefixed with their UTF-8 byte length and ';'", e.Message);
    }
}
