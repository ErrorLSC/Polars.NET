using Kaminari.Linq;

namespace Kaminari.Tests;

/// <summary>A null within a list or a map, read as a type that holds none: told of by column and row, never read as 0.</summary>
public sealed class NullItemTests
{
    private static readonly Held[] s_rows = [new(1, [1, 2], new() { ["a"] = 1 }, [[3]]), new(2, [4, null], new() { ["a"] = null }, [[5], [6, null]])];

    private static void IsTold<T>(Func<List<T>> read, string type, string column)
    {
        string told = Assert.Throws<InvalidOperationException>(() => read()).Message;
        Assert.Contains($"in column '{column}' is null, which {type} cannot hold, at row 1. Read them as {type}? to receive nulls", told);
    }

    [Fact]
    public void WithoutAPlace_IsTold()
    {
        IsTold(static () => s_rows.AsQuery().Select(static x => new Items(x.Id, x.Ns.Select(static n => n!.Value).ToArray())).ToList(), "Int32", "Ns");
        IsTold(static () => s_rows.AsQuery().Select(static x => x.Ns.Select(static n => (double)n!.Value).ToList()).ToList(), "Double", "value");
        using DataFrame<Held> rows = DataFrame.From(s_rows);
        using DataFrame frame = rows.AsUntyped();
        IsTold(() => frame.As<Items>().ToList(), "Int32", "Ns");
        IsTold(() => frame.As<Lists>().ToList(), "Int32", "Deep");
        IsTold(() => frame.As<Maps>().ToList(), "Int32", "Map");
    }

    /// <summary>A row without such a null is read, and so is one where a type holds it.</summary>
    [Fact]
    public void WithAPlace_IsNull()
    {
        using DataFrame<Held> rows = DataFrame.From(s_rows);
        using DataFrame frame = rows.AsUntyped();
        Assert.Equal([1, 2], frame.As<Items>().AsQuery().Where(static x => x.Id == 1).ToList()[0].Ns);
        Held held = frame.As<Held>().ToList()[1];
        Assert.Equal([4, null], held.Ns);
        Assert.Equal([6, null], held.Deep[1]);
        Assert.Null(held.Map["a"]);
    }

    internal sealed record Held(int Id, int?[] Ns, Dictionary<string, int?> Map, int?[][] Deep);

    internal sealed record Items(int Id, int[] Ns);

    internal sealed record Lists(int Id, List<int[]> Deep);

    internal sealed record Maps(int Id, Dictionary<string, int> Map);
}
