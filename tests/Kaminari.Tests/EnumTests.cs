using Kaminari.Inazuma;
using Kaminari.Linq;

namespace Kaminari.Tests;

/// <summary>Enums a query makes, orders by, and turns into numbers and texts and back: as LINQ to Objects over the same rows, of memory and of files.</summary>
public sealed class EnumTests : IDisposable
{
    // The names in another order than the values; one longer than a view holds in place.
    public enum Size { Small = 1, Medium = 5, Large = 3, LargerThanAllOthers = 40 }

    // Two names of one value.
    public enum Tone : byte { Dark, Light, Pale = Light }

    [Flags]
    public enum Marks { None = 0, A = 1, B = 2 }

    public sealed record Thing(int Id, Size Size, Size? Maybe, Tone Tone, Marks Marks, double Price, int Number);

    private static readonly Size[] Sizes = [Size.Small, Size.Medium, Size.Large, Size.LargerThanAllOthers];

    private static readonly Thing[] Things =
        [.. Enumerable.Range(0, 90).Select(static i => new Thing(i, Sizes[i * 7 % 4], i % 4 == 0 ? null : Sizes[i % 3], (Tone)(i % 2), (Marks)(i % 4), i * 0.5, (int)Sizes[i % 4]))];

    private static readonly (string Name, Func<IQueryable<Thing>, object?> Query)[] Queries =
    [
        ("constants chosen", static q => q.Select(static x => new { x.Id, S = x.Price > 30 ? Size.LargerThanAllOthers : x.Price > 10 ? Size.Medium : Size.Small })),
        ("a constant beside a column", static q => q.Select(static x => new { x.Id, S = x.Price > 20 ? x.Size : Size.Small })),
        ("a constant or null", static q => q.Select(static x => new { x.Id, S = x.Price > 20 ? (Size?)Size.Large : null })),
        ("one constant", static q => q.Select(static x => new { x.Id, S = Size.Large })),
        ("chosen, then ==", static q => q.Select(static x => new { x.Id, S = x.Price > 20 ? Size.Large : Size.Small }).Where(static x => x.S == Size.Large)),
        ("chosen, then <", static q => q.Select(static x => new { x.Id, S = x.Price > 20 ? Size.Medium : Size.Large }).Where(static x => x.S < Size.Medium)),
        ("chosen, then in order", static q => q.Select(static x => new { x.Id, S = x.Price > 20 ? Size.Large : x.Price > 10 ? Size.Medium : Size.Small }).OrderBy(static x => x.S).ThenBy(static x => x.Id)),
        ("chosen, then a key", static q => q.GroupBy(static x => x.Price > 20 ? Size.Large : Size.Small).Select(static g => new { g.Key, N = g.Count() }).OrderBy(static x => x.N)),
        ("chosen, then text", static q => q.Select(static x => (x.Price > 20 ? Size.Large : Size.Small).ToString())),
        ("chosen, then a number", static q => q.Select(static x => (int)(x.Price > 20 ? Size.Large : Size.Small))),
        ("chosen, behind a column", static q => q.Select(static x => x.Size).Concat(q.Select(static x => x.Price > 20 ? Size.Large : Size.Small))),
        ("chosen, joined with a column", static q => q.Join(q, static x => x.Size, static y => y.Price > 20 ? Size.Large : Size.Small, static (x, y) => new { A = x.Id, B = y.Id }).OrderBy(static x => x.A).ThenBy(static x => x.B)),
        ("in place of null", static q => q.Select(static x => x.Maybe ?? Size.Medium)),
        ("in order", static q => q.OrderBy(static x => x.Size).ThenBy(static x => x.Id)),
        ("in order, nulls too", static q => q.OrderByDescending(static x => x.Maybe).ThenBy(static x => x.Id)),
        ("the greatest", static q => q.Max(static x => x.Size)),
        ("the least of each", static q => q.GroupBy(static x => x.Id % 3).Select(static g => new { g.Key, M = g.Min(static x => x.Size) }).OrderBy(static x => x.Key)),
        ("as a number", static q => q.Select(static x => (int)x.Size)),
        ("as a number or null", static q => q.Select(static x => (int?)x.Maybe)),
        ("of a number", static q => q.Select(static x => (Size)x.Number)),
        ("of a number, on some rows", static q => q.Select(static x => x.Id % 2 == 0 ? (Size)x.Number : Size.Small)),
        ("of two names, as text", static q => q.Select(static x => x.Tone.ToString())),
        ("two columns", static q => q.Where(static x => x.Size == x.Maybe)),
        ("a cast of a sum", static q => q.Select(static x => (Marks)((int)x.Marks & 1))),
        ("Enum.GetName", static q => q.Select(static x => Enum.GetName((Size)(x.Id % 6)))),
        ("Enum.Parse", static q => q.Select(static x => Enum.Parse<Size>(x.Price > 20 ? "Large" : "5"))),
    ];

    public static TheoryData<string> Names => new([.. Queries.Select(static q => q.Name)]);

    private readonly string _directory = Directory.CreateTempSubdirectory("kaminari-enums").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    [Theory]
    [MemberData(nameof(Names))]
    public void AnEnum_IsWhatItIsInNet(string name)
    {
        Func<IQueryable<Thing>, object?> query = Queries.Single(q => q.Name == name).Query;
        List<string> expected = ShapeText.Of(query(Things.AsQueryable()), true);
        Assert.Equal(expected, ShapeText.Of(query(Things.AsQuery()), true));
        Assert.Equal(expected, ShapeText.Of(query(Things.AsQuery(new EngineOptions(Threads: 4), 7)), true));
        string path = Path.Combine(_directory, "things.parquet");
        ScannedRows.Write("parquet", path, Things);
        Assert.Equal(expected, ShapeText.Of(query(ScannedRows.Scan<Thing>("parquet", path)), true));
    }

    [Fact]
    public void ANumberThatNamesNoMember_FailsTheQuery_OnTheRowsThatReadIt()
    {
        string message = Assert.Throws<InvalidOperationException>(() => Things.AsQuery().Select(static x => (Size)(x.Id + 1)).ToList()).Message;
        Assert.Equal($"Value '2' is not a defined member of enum {typeof(Size).FullName}; an Enum column holds only defined members.", message);
        Assert.Equal(Things.Select(static x => x.Id == 0 ? (Size)(x.Id + 1) : Size.Large), Things.AsQuery().Select(static x => x.Id == 0 ? (Size)(x.Id + 1) : Size.Large).ToList());
    }

    public sealed record Named(int Id, string Size);

    [Fact]
    public void ATextThatNamesNoMember_FailsTheQueryThatReadsItsValue()
    {
        string path = Path.Combine(_directory, "named.parquet");
        ScannedRows.Write("parquet", path, (Named[])[new(1, "Small"), new(2, "Purple")]);
        Query<Sized> query = ScannedRows.Scan<Sized>("parquet", path);
        Assert.Contains("'Purple'", Assert.Throws<InvalidCastException>(() => query.Select(static x => (int)x.Size).ToList()).Message);
        Assert.Equal([1], query.Where(static x => x.Id == 1).Select(static x => (int)x.Size).ToList());
    }

    public sealed record Sized(int Id, Size Size);
}
