using System.Linq.Expressions;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// The engine computes both sides of a condition: a position or length that is negative off the rows its guard lets through
/// must not fail the query, nor count from the end of the text.
/// </summary>
public class LinqGuardedTextTests
{
    private record Row(int Id, string Text, int N, int[] Items);

    private static readonly Row[] Rows =
    [
        new(1, "abc", 2, [1, 2, 3]), new(2, "Hello World", -3, [1, 2, 3]), new(3, "", 0, []), new(4, " a,b,,c ", 5, [4]), new(5, "key=value", -1, [5, 6]), new(6, "b", 1, [7, 8, 9, 10]),
    ];

    private static void Same<T>(Expression<Func<Row, T>> selector)
    {
        using var df = DataFrame.From<Row>(Rows);
        Assert.Equal(Rows.Select(selector.Compile()), df.AsQueryable<Row>().Select(selector).ToList());
    }

    [Fact]
    public void A_guarded_piece_of_text()
    {
        Same(r => r.Text.Contains(',') ? r.Text.Substring(0, r.Text.IndexOf(",")) : r.Text);
        Same(r => r.Text.IndexOf("=") >= 0 ? r.Text.Substring(r.Text.IndexOf("=") + 1) : "-");
        Same(r => r.Text.IndexOf("b") > 0 ? r.Text.Substring(r.Text.IndexOf("b") - 1, 1) : "-");
        Same(r => r.Text.Length == 0 ? "" : r.Text.Substring(0, r.Text.Length - 1));
        Same(r => r.Text.Contains("b") ? r.Text.Remove(r.Text.IndexOf("b")) : r.Text);
        Same(r => r.Text.Contains("b") ? r.Text.Remove(r.Text.IndexOf("b"), 1) : r.Text);
        Same(r => r.N >= 0 && r.N < r.Text.Length ? r.Text[r.N] : '?');
        Same(r => r.N >= 0 ? r.Text.PadLeft(r.N) : r.Text);
        Same(r => r.N >= 0 ? r.Text.PadRight(r.N, '.') : r.Text);
    }

    [Fact]
    public void A_guarded_piece_of_text_in_a_filter()
    {
        using var df = DataFrame.From<Row>(Rows);
        Assert.Equal([5], df.AsQueryable<Row>().Where(r => r.Text.Contains("=") && r.Text.Substring(0, r.Text.IndexOf("=")) == "key").Select(r => r.Id).ToList());
    }

    /// <summary>Where .NET throws there is null, as for other values no row can have.</summary>
    [Fact]
    public void A_negative_position_or_length_gives_null()
    {
        using var df = DataFrame.From<Row>(Rows);
        var rows = df.AsQueryable<Row>().Where(r => r.N == -3);

        Assert.Equal(
            new { Start = (string)null, Length = (string)null, Cut = (string)null, CutSome = (string)null, Count = (string)null, Left = (string)null, Right = (string)null, Char = (char?)null },
            rows.Select(r => new
            {
                Start = (string)r.Text.Substring(r.N),
                Length = (string)r.Text.Substring(0, r.N),
                Cut = (string)r.Text.Remove(r.N),
                CutSome = (string)r.Text.Remove(r.N, 1),
                Count = (string)r.Text.Remove(1, r.N),
                Left = (string)r.Text.PadLeft(r.N),
                Right = (string)r.Text.PadRight(r.N, '.'),
                Char = (char?)r.Text[r.N],
            }).Single());
    }

    /// <summary>Less than none is none, where the engine counted from the other end.</summary>
    [Fact]
    public void A_negative_count_takes_nothing()
    {
        Same(r => string.Concat(r.Text.Take(r.N)));
        Same(r => string.Concat(r.Text.TakeLast(r.N)));
        Same(r => r.Items.Take(r.N).Count());
        Same(r => r.Items.TakeLast(r.N).Sum());
        Same(r => r.Items.Skip(r.N).Count());
        Same(r => r.Items.Take(-1).Count());
        Same(r => r.Items.Skip(-1).Sum());
    }
}
