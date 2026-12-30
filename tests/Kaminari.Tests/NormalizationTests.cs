using System.Text;
using Kaminari.Linq;
using Kaminari.Samidare.Sql;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>Unicode's normalization forms in LINQ and in SQL: what .NET makes of each text. (NFC beside DuckDB: <c>SqlCases</c>.)</summary>
public sealed class NormalizationTests
{
    public sealed record Name(int Id, string? Text);

    private static readonly string?[] Texts =
    [
        "ＡＢＣ１２３", "ABC123", "ｶﾞ", "ガ", "カ\u3099", "㈱髙橋商店", "①②", "ﾊﾝｶｸの長い文字列です、十二バイトを超える", "半角ではない長い文字列です", "café", "cafe\u0301",
        "한글", "\u1112\u1161\u11AB", "ﬁne", "Ⅷ", "", " ", null, "plain", "a plain text beyond a view", "\u3000", "😀e\u0301",
        // One character that becomes eighteen, and a text of many.
        "\uFDFA", new('\uFDFA', 500), string.Concat(Enumerable.Repeat("ｶﾞ", 3000)),
    ];

    private static readonly Name[] Names = [.. Enumerable.Range(0, 3 * Texts.Length).Select(static i => new Name(i, Texts[i % Texts.Length]))];

    private static readonly (NormalizationForm Form, string Word)[] Forms =
        [(NormalizationForm.FormC, "NFC"), (NormalizationForm.FormD, "NFD"), (NormalizationForm.FormKC, "NFKC"), (NormalizationForm.FormKD, "NFKD")];

    private static SqlCatalog Catalog()
    {
        SqlCatalog catalog = new();
        catalog.Add("names", Names.AsQuery());
        return catalog;
    }

    [Fact]
    public void Linq_GivesDotNetsForms()
    {
        foreach (var (form, _) in Forms)
        {
            Assert.Equal(Names.Select(n => n.Text?.Normalize(form)), Names.AsQuery().Select(n => n.Text!.Normalize(form)).ToList());
            Assert.Equal(Names.Where(n => n.Text is not null && !n.Text.IsNormalized(form)).Select(static n => n.Id),
                Names.AsQuery().Where(n => n.Text != null && !n.Text.IsNormalized(form)).Select(static n => n.Id).ToList());
        }
        Assert.Equal(Names.Select(static n => n.Text?.Normalize()), Names.AsQuery().Select(static n => n.Text!.Normalize()).ToList());
        Assert.Equal(Names.Count(static n => n.Text is not null && n.Text.IsNormalized()), Names.AsQuery().Count(static n => n.Text != null && n.Text.IsNormalized()));
    }

    [Fact]
    public void Sql_GivesDotNetsForms()
    {
        SqlCatalog catalog = Catalog();
        foreach (var (form, word) in Forms)
        {
            // (Texts of their own: what is written into one given to Query is a parameter.)
            string rows = $"SELECT NORMALIZE(text, {word}), text IS {word} NORMALIZED, text IS NOT {word} NORMALIZED FROM names ORDER BY id";
            string constants = $"SELECT NORMALIZE('ＡＢＣ', '{word}'), 'ＡＢＣ' IS {word.ToLowerInvariant()} NORMALIZED";
            Assert.Equal(Names.Select(n => (n.Text?.Normalize(form), n.Text?.IsNormalized(form), !n.Text?.IsNormalized(form))),
                catalog.Query(rows).ToList<(string?, bool?, bool?)>());
            Assert.Equal([("ＡＢＣ".Normalize(form), "ＡＢＣ".IsNormalized(form))], catalog.Query(constants).ToList<(string, bool)>());
        }
        Assert.Equal(Names.Select(static n => n.Text?.Normalize()), catalog.Query("SELECT NORMALIZE(text) FROM names ORDER BY id").ToList<string?>());
    }

    /// <summary>What the forms are for: full and half width are one key.</summary>
    [Fact]
    public void Keys_MeetInNFKC()
    {
        var expected = Names.Where(static n => n.Text is not null).GroupBy(static n => n.Text!.Normalize(NormalizationForm.FormKC)).Select(static g => (g.Key, g.Count())).OrderBy(static g => g.Key, StringComparer.Ordinal);
        Assert.Equal(expected.ToHashSet(), Catalog().Query("SELECT NORMALIZE(text, NFKC), count(*)::INTEGER FROM names WHERE text IS NOT NULL GROUP BY 1").ToList<(string, int)>().ToHashSet());
        Assert.Equal([1], Catalog().Query("SELECT b.id FROM names a JOIN names b ON NORMALIZE(a.text, NFKC) = b.text WHERE a.id = 0 AND b.id < 5").ToList<int>());
    }

    /// <summary>.NET normalizes no text with U+FFFE, which is none of the characters: it stays between what is normalized.</summary>
    [Fact]
    public void ANoncharacter_Stays()
    {
        Name[] rows = [new(1, "ｱ\uFFFEe\u0301\uFFFE"), new(2, "\uFFFE")];
        Assert.Equal(["ア\uFFFE\u00E9\uFFFE", "\uFFFE"], rows.AsQuery().Select(static r => r.Text!.Normalize(NormalizationForm.FormKC)).ToList());
        Assert.Equal([false, true], rows.AsQuery().Select(static r => r.Text!.IsNormalized(NormalizationForm.FormKC)).ToList());
    }

    /// <summary>The names of the forms are names elsewhere.</summary>
    [Fact]
    public void Words_AreNotReserved() =>
        Assert.Equal([("ABC", "x")], Catalog().Query("SELECT NORMALIZE(nfkc, NFKC), normalized FROM (SELECT 'ＡＢＣ' AS nfkc, 'x' AS normalized) q").ToList<(string, string)>());

    [Theory]
    [InlineData("SELECT NORMALIZE(text, 'NFX') FROM names", "NFC, NFD, NFKC and NFKD")]
    [InlineData("SELECT NORMALIZE(text, text) FROM names", "written as a literal")]
    [InlineData("SELECT NORMALIZE(id) FROM names", "is text")]
    [InlineData("SELECT text IS NFX NORMALIZED FROM names", "NORMALIZED")]
    [InlineData("SELECT text IS NFKC FROM names", "NORMALIZED")]
    public void Mistakes_AreNamed(string sql, string named) => Assert.Contains(named, Assert.Throws<SqlException>(() => Catalog().Query(sql).ToList<string>()).Message);
}
