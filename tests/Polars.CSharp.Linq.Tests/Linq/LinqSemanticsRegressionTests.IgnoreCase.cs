#nullable enable annotations
using Polars.CSharp.Linq;
using Kaminari.Samidare;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// OrdinalIgnoreCase as .NET 11 compares: each character's invariant upper case (ſ kept), characters beyond the Basic
/// Multilingual Plane too, by a kernel of ours. The engine's lower case (as before 2026-12-16) differs on ß and ẞ, ς and σ,
/// ſ and S, ᾀ and ᾈ, Deseret letters; String.Compare(OrdinalIgnoreCase) ran as a callback per row.
/// </summary>
public partial class LinqSemanticsRegressionTests
{
    public record CaseRow(int Id, string A, string? B);

    private static readonly CaseRow[] CaseRows =
    [
        new(0, "ß", "ẞ"), new(1, "ς", "Σ"), new(2, "σ", "ς"), new(3, "ſ", "S"), new(4, "ı", "I"), new(5, "İ", "i"),
        new(6, "K", "K"), new(7, "ᾀ", "ᾈ"), new(8, "\U00010428x", "\U00010400X"), new(9, "Ｅ", "\U00016E77"),
        new(10, "a", "ab"), new(11, "", "a"), new(12, "Straße", "STRASSE"), new(13, "abc", null), new(14, "Hello World", "WORLD"),
        new(15, "\U00010428\U00010429", "\U00010401"), new(16, "ǅ", "ǆ"), new(17, "µ", "Μ"),
    ];

    private static void AssertOverCaseRows<T>(System.Linq.Expressions.Expression<Func<CaseRow, T>> selector)
    {
        using var frame = DataFrame.From(CaseRows);
        var native = frame.AsQueryable<CaseRow>().Select(selector);
        var plan = ((IQueryExplainable)native).InspectPlan(true);
        Assert.False(plan.HasUdf, $"{selector}: {string.Join("; ", plan.UdfExpressions)}");
        Assert.False(plan.HasClientProjection || plan.IsFullFallback, $"{selector} runs in .NET");
        Assert.Equal(CaseRows.AsQueryable().Select(selector).ToList(), native.ToList());
    }

    [Fact]
    public void OrdinalIgnoreCase_compares_as_dotnet()
    {
        AssertOverCaseRows(x => string.Equals(x.A, x.B, StringComparison.OrdinalIgnoreCase));
        AssertOverCaseRows(x => x.A.Equals(x.B, StringComparison.OrdinalIgnoreCase));
        AssertOverCaseRows(x => string.Compare(x.A, x.B, StringComparison.OrdinalIgnoreCase));
        AssertOverCaseRows(x => string.Compare(x.B, x.A, StringComparison.OrdinalIgnoreCase));
        AssertOverCaseRows(x => x.B != null && x.A.StartsWith(x.B, StringComparison.OrdinalIgnoreCase));
        AssertOverCaseRows(x => x.B != null && x.A.EndsWith(x.B, StringComparison.OrdinalIgnoreCase));
        AssertOverCaseRows(x => x.B != null && x.A.Contains(x.B, StringComparison.OrdinalIgnoreCase));
        // Positions count characters, as every text position in the engine does (linq.md): row 15's match is behind a
        // character beyond the Basic Multilingual Plane, two UTF-16 units in .NET.
        AssertOverCaseRows(x => x.B != null && x.Id != 15 ? x.A.IndexOf(x.B, StringComparison.OrdinalIgnoreCase) : -2);
        AssertOverCaseRows(x => x.B != null && x.Id != 15 ? x.A.LastIndexOf(x.B, StringComparison.OrdinalIgnoreCase) : -2);
        AssertOverCaseRows(x => x.Id != 8 && x.Id != 9 && x.Id != 15 && x.A.Length > 2 ? x.A.IndexOf("WORLD", 2, StringComparison.OrdinalIgnoreCase) : -2);
    }
}
