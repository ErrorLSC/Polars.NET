namespace Kaminari.Inazuma.Binding;

/// <summary>The columns of a plan node by name, in order: the register of each, or why it has none.</summary>
internal sealed record Scope(IReadOnlyList<(string Name, int Register, string? WhyNot)> Columns)
{
    /// <summary>The register of a column, or <see cref="ExpressionBinder.None"/>.</summary>
    public int Find(string name)
    {
        foreach (var column in Columns)
        {
            if (column.Name == name) return column.Register;
        }
        return ExpressionBinder.None;
    }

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
