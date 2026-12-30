using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Kaminari.Linq;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>What .NET makes of texts and bytes (digests, hexadecimal digits, Base64, title case) is what the engine does: LINQ to Objects is the oracle.</summary>
public sealed class BytesTests
{
    public sealed record Row(int Id, string Text, long Number, short Small, string Code);

    private static readonly Row[] Rows =
    [
        new(1, "", 0, 0, ""), new(2, "hello, WORLD: 2nd o'NEIL", -1, -1, "4a4B"), new(3, "日本語 élan ǆ", long.MinValue, short.MinValue, "00ff"), new(4, "ß straße", 255, 255, "DEADBEEF"),
        new(5, new string('x', 200) + " y", long.MaxValue, 4096, "0123456789abcdef0123456789ABCDEF"),
    ];

    private static void Same<T>(Func<IQueryable<Row>, IQueryable<T>> query) => Assert.Equal(query(Rows.AsQueryable()).ToList(), query(Rows.AsQuery()).ToList());

    [Fact]
    public void Digests_AreDotNets()
    {
        Same(static q => q.Select(static r => Convert.ToHexString(MD5.HashData(Encoding.UTF8.GetBytes(r.Text)))));
        Same(static q => q.Select(static r => Convert.ToHexStringLower(SHA1.HashData(Encoding.UTF8.GetBytes(r.Text)))));
        Same(static q => q.Select(static r => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(r.Text)))));
        Same(static q => q.Select(static r => Convert.ToBase64String(SHA256.HashData(SHA256.HashData(Encoding.UTF8.GetBytes(r.Text))))));
        Same(static q => q.Select(static r => MD5.HashData(Encoding.UTF8.GetBytes(r.Text))));
        Same(static q => q.Where(static r => Convert.ToHexString(MD5.HashData(Encoding.UTF8.GetBytes(r.Text))).CompareTo("8") < 0).Select(static r => r.Id));
    }

    [Fact]
    public void Bytes_AreWrittenAndReadAsDotNetDoes()
    {
        Same(static q => q.Select(static r => Convert.ToBase64String(Encoding.UTF8.GetBytes(r.Text))));
        Same(static q => q.Select(static r => Convert.FromHexString(r.Code)));
        Same(static q => q.Select(static r => Convert.FromBase64String(Convert.ToBase64String(Encoding.UTF8.GetBytes(r.Text)))));
        Same(static q => q.Select(static r => new { A = r.Number.ToString("X"), B = r.Number.ToString("x8"), C = r.Small.ToString("X"), D = r.Small.ToString("x2") }));
    }

    public sealed record Amount(int Id, double Value, float Small, decimal Money, int Count);

    /// <summary>The formats F and N of numbers, with the signs of a culture.</summary>
    [Fact]
    public void FixedPlaces_AreDotNets()
    {
        Amount[] amounts = [new(1, 0, 0, 0, 0), new(2, 1234567.891, 0.1f, 1234567.895m, 1234), new(3, -0.001, -2.75f, -0.001m, -5), new(4, -1e20, 1e10f, -9999.995m, int.MinValue), new(5, double.NaN, float.PositiveInfinity, 1, 1)];
        void Same<T>(Func<IQueryable<Amount>, IQueryable<T>> query) => Assert.Equal(query(amounts.AsQueryable()).ToList(), query(amounts.AsQuery()).ToList());
        CultureInfo german = CultureInfo.GetCultureInfo("de-DE"), indian = CultureInfo.GetCultureInfo("en-IN"), invariant = CultureInfo.InvariantCulture;
        Same(q => q.Select(r => new { A = r.Value.ToString("F2", invariant), B = r.Small.ToString("F1", invariant), C = r.Money.ToString("F2", invariant), D = r.Count.ToString("F3", invariant) }));
        Same(q => q.Select(r => new { A = r.Value.ToString("N", invariant), B = r.Small.ToString("N0", invariant), C = r.Money.ToString("N4", invariant), D = r.Count.ToString("N0", invariant) }));
        Same(q => q.Select(r => new { A = r.Value.ToString("N2", german), C = r.Money.ToString("N2", indian), D = r.Count.ToString("N0", indian) }));
    }

    [Fact]
    public void TitleCase_IsDotNets()
    {
        Same(static q => q.Select(static r => CultureInfo.InvariantCulture.TextInfo.ToTitleCase(r.Text)));
        // (A capital of Turkish is not the invariant one: refused, for the engine has no other.)
        Assert.ThrowsAny<Exception>(static () => Rows.AsQuery().Select(static r => new CultureInfo("tr-TR").TextInfo.ToTitleCase(r.Text)).ToList());
    }

    /// <summary>BLOBs come out of SQL as arrays of bytes, and columns of them go into it.</summary>
    [Fact]
    public void Sql_TakesAndGivesBytes()
    {
        SqlCatalog catalog = new();
        catalog.Add("t", Rows.AsQuery().Select(static r => new { r.Id, r.Text, Bytes = Encoding.UTF8.GetBytes(r.Text) }));
        Assert.Equal(Rows.Select(static r => SHA256.HashData(Encoding.UTF8.GetBytes(r.Text))), catalog.Query("SELECT unhex(sha256(Bytes)) FROM t ORDER BY Id").ToList<byte[]>());
        Assert.Equal(Rows.Select(static r => r.Text), catalog.Query("SELECT decode(Bytes) FROM t WHERE Bytes = encode(Text) ORDER BY Id").ToList<string>());
    }
}
