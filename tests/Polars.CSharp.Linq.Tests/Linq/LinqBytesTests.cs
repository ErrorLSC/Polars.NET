using System.Collections;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using Kaminari.Samidare;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// A byte[] is a binary column, one value of its row, and in a query it is .NET's array of bytes: its length, its
/// elements, its text in hexadecimal or Base64 and its equality with other bytes are the engine's; the operators over
/// its elements are those of a list of bytes. They failed in the engine, which was given a binary value for a list.
/// </summary>
public class LinqBytesTests
{
    private record Blob(int Id, int Kind, byte[] Bytes, byte[] Other);

    private static readonly Blob[] Rows =
    [
        new(1, 1, [1, 2, 3], [1, 2, 3]), new(2, 1, [4], [5]), new(3, 2, [], []), new(4, 2, null, [9]), new(5, 3, [255, 0, 7], null),
    ];

    private static string Text(object value) => value switch
    {
        null => "null",
        string s => s,
        IEnumerable e => $"[{string.Join(" ", e.Cast<object>().Select(Text))}]",
        _ => value.ToString(),
    };

    /// <summary>The same rows as LINQ to Objects, computed by the engine (no callback, no fallback).</summary>
    private static void Native<T>(Func<IQueryable<Blob>, IQueryable<T>> query, [CallerArgumentExpression(nameof(query))] string shape = "")
    {
        using var frame = DataFrame.From<Blob>(Rows);
        var actual = query(frame.AsQueryable<Blob>());
        var plan = ((IQueryExplainable)actual).InspectPlan(true);
        Assert.False(plan.HasUdf || plan.IsFullFallback, $"{shape}\n{plan.NativePlan}");
        string expected = Text(query(Rows.AsQueryable()).ToList()), got = Text(actual.ToList());
        Assert.True(expected == got, $"{shape}\nexpected {expected}\nactual   {got}");
    }

    private static IQueryable<Blob> Set(IQueryable<Blob> q) => q.Where(x => x.Bytes != null);

    [Fact]
    public void The_length_and_elements_of_bytes_are_the_engines()
    {
        Native(q => Set(q).OrderBy(x => x.Id).Select(x => x.Bytes.Length));
        Native(q => Set(q).OrderBy(x => x.Id).Select(x => x.Bytes.Count()));
        Native(q => Set(q).Where(x => x.Bytes.Length > 0).OrderBy(x => x.Id).Select(x => x.Bytes[0]));
        Native(q => Set(q).Where(x => x.Bytes.Length > 0).OrderBy(x => x.Id).Select(x => x.Bytes.Last()));
        Native(q => Set(q).Where(x => x.Bytes.Contains((byte)4)).Select(x => x.Id));
        Native(q => Set(q).OrderBy(x => x.Id).Select(x => x.Bytes.Count(b => b > 2)));
        Native(q => Set(q).OrderBy(x => x.Id).Select(x => x.Bytes.Any(b => b == 0)));
        Native(q => Set(q).Where(x => x.Bytes.Length > 0).OrderBy(x => x.Id).Select(x => new { Min = x.Bytes.Min(), Max = x.Bytes.Max() }));
        Native(q => Set(q).GroupBy(x => x.Bytes.Length).OrderBy(g => g.Key).Select(g => g.Count()));
        Native(q => q.Where(x => x.Bytes == null).Select(x => x.Id));
    }

    [Fact]
    public void The_elements_of_bytes_are_rows_of_a_SelectMany()
    {
        Native(q => Set(q).OrderBy(x => x.Id).SelectMany(x => x.Bytes));
        Native(q => Set(q).OrderBy(x => x.Id).SelectMany(x => x.Bytes, (x, b) => new { x.Id, b }));
        Native(q => Set(q).GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => x.Bytes).Count()));
        Native(q => Set(q).GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.SelectMany(x => x.Bytes).Select(b => (int)b).Sum()));
    }

    [Fact]
    public void The_text_of_bytes_is_dotnets()
    {
        Native(q => Set(q).OrderBy(x => x.Id).Select(x => Convert.ToBase64String(x.Bytes)));
        Native(q => Set(q).OrderBy(x => x.Id).Select(x => Convert.ToHexString(x.Bytes)));
        Native(q => Set(q).OrderBy(x => x.Id).Select(x => Convert.ToHexStringLower(x.Bytes)));
    }

    /// <summary>Digests and title case run in .NET's own code, a column at a time; Polars' to_titlecase made Hello of HELLO.</summary>
    [Fact]
    public void Digests_and_title_case_are_dotnets()
    {
        Native(q => Set(q).OrderBy(x => x.Id).Select(x => Convert.ToHexString(MD5.HashData(x.Bytes))));
        Native(q => Set(q).OrderBy(x => x.Id).Select(x => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes("é" + x.Id)))));
        Native(q => Set(q).OrderBy(x => x.Id).Select(x => Convert.ToBase64String(SHA1.HashData(x.Bytes))));
        Native(q => q.OrderBy(x => x.Id).Select(x => CultureInfo.InvariantCulture.TextInfo.ToTitleCase("hello HELLO o'NEIL 2nd élan " + x.Id)));
    }

    [Fact]
    public void Bytes_equal_other_bytes_by_their_elements()
    {
        // Bytes of the query's own, captured (an expression tree holds no collection expression).
        byte[] four = [4], none = [], high = [255, 0, 7];
        Native(q => Set(q).Where(x => x.Bytes.SequenceEqual(four)).Select(x => x.Id));
        Native(q => Set(q).Where(x => x.Bytes.SequenceEqual(high)).Select(x => x.Id));
        Native(q => Set(q).Where(x => x.Bytes.SequenceEqual(none)).Select(x => x.Id));
        Native(q => Set(q).Where(x => x.Other != null && x.Bytes.SequenceEqual(x.Other)).Select(x => x.Id));
        Native(q => Set(q).Where(x => x.Other != null && !x.Bytes.SequenceEqual(x.Other)).OrderBy(x => x.Id).Select(x => x.Id));
    }

    private static class Own
    {
        public static int Total(IEnumerable<Blob> rows) => rows.Sum(r => r.Bytes?.Sum(b => b) ?? -1000);
    }

    /// <summary>A null byte[] read into an object for a method of the user's own was an empty array.</summary>
    [Fact]
    public void A_null_byte_array_reaches_a_method_as_null()
    {
        using var frame = DataFrame.From<Blob>(Rows);
        var totals = frame.AsQueryable<Blob>().GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => Own.Total(g)).ToList();
        Assert.Equal(Rows.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => Own.Total(g)), totals);
    }
}
