namespace Kaminari.Inazuma.Binding;

/// <summary>The columns of a plan node by name, in order: the register of each, or why it has none.</summary>
internal sealed record Scope(IReadOnlyList<(string Name, int Register, string? WhyNot)> Columns)
{
    // The columns looked through one by one before an index is worth it, and that index: every column an expression names is looked for.
    private const int FewColumns = 16;
    private readonly Lazy<Dictionary<string, int>> _registers = new(() =>
    {
        Dictionary<string, int> registers = new(Columns.Count, StringComparer.Ordinal);
        foreach (var column in Columns) registers.TryAdd(column.Name, column.Register); // the first of those of one name
        return registers;
    });

    /// <summary>The register of a column, or <see cref="ExpressionBinder.None"/>.</summary>
    public int Find(string name)
    {
        if (Columns.Count > FewColumns) return _registers.Value.GetValueOrDefault(name, ExpressionBinder.None);
        foreach (var column in Columns)
        {
            if (column.Name == name) return column.Register;
        }
        return ExpressionBinder.None;
    }

    /// <summary>The register of the one column of a name; <see cref="ExpressionBinder.None"/> also where two have it: which of them is meant is not said.</summary>
    public int FindOnly(string name) => Columns.Count(c => c.Name == name) == 1 ? Find(name) : ExpressionBinder.None;

    /// <summary>The columns with their registers as <paramref name="now"/> has them; one whose register is not there is without.</summary>
    public Scope With(Dictionary<int, int> now) => new([.. Columns.Select(c => c with { Register = now.GetValueOrDefault(c.Register, ExpressionBinder.None) })]);

    /// <summary>Why a column cannot be read, when that is not noted yet.</summary>
    public string? WhyNot(string name)
    {
        foreach (var column in Columns)
        {
            if (column.Name == name) return column.WhyNot;
        }
        return $"there is no column '{name}'";
    }
}
