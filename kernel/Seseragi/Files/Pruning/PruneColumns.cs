namespace Kaminari.Seseragi.Files.Pruning;

/// <summary>
/// A column a filter names, as <see cref="PruneColumns"/> finds it: a struct (<see cref="Leaf"/> -1) or a leaf, by
/// its number. <see cref="Node"/> is the schema's own handle of it.
/// </summary>
internal readonly record struct PruneColumn(object Node, int Leaf)
{
    public bool IsLeaf => Leaf >= 0;
}

/// <summary>
/// The columns a filter may name, as <see cref="FilterCompiler"/> sees them: top-level columns, struct fields by
/// name, and leaves numbered over the whole schema (the numbers a unit's statistics are asked for by). Each format
/// gives its own: Parquet its schema tree, the others a <see cref="PruneTree"/>.
/// </summary>
internal abstract class PruneColumns
{
    /// <summary>The column <paramref name="name"/>: a top-level one when <paramref name="parent"/> is null, else a field of that struct; null when there is none.</summary>
    public abstract PruneColumn? Find(PruneColumn? parent, string name);

    /// <summary>What leaf <paramref name="leaf"/> holds; null when its statistics cannot be compared (repeated, a type not modelled).</summary>
    public abstract LeafColumn? Leaf(int leaf);
}

/// <summary>
/// Columns built one by one: structs and leaves added under a parent (null: the top level), the leaves numbered in the
/// order they are added. For schemas a format describes in its own types (ORC files, Delta and Iceberg tables).
/// </summary>
internal sealed class PruneTree : PruneColumns
{
    private readonly List<Node> _nodes = [];
    private readonly List<LeafColumn?> _leaves = [];

    /// <summary>The leaves added.</summary>
    public int LeafCount => _leaves.Count;

    /// <summary>Adds a struct <paramref name="name"/> under <paramref name="parent"/>; its fields go under the column returned.</summary>
    public PruneColumn AddStruct(PruneColumn? parent, string name) => Add(parent, name, -1);

    /// <summary>
    /// Adds leaf <paramref name="name"/> under <paramref name="parent"/>, holding <paramref name="column"/> (null: one
    /// that is numbered but cannot be compared); returns its number.
    /// </summary>
    public int AddLeaf(PruneColumn? parent, string name, LeafColumn? column)
    {
        _leaves.Add(column);
        return Add(parent, name, _leaves.Count - 1).Leaf;
    }

    public override PruneColumn? Find(PruneColumn? parent, string name)
    {
        object? under = parent?.Node;
        foreach (Node node in _nodes)
        {
            if (ReferenceEquals(node.Parent, under) && node.Name == name) return new PruneColumn(node, node.Leaf);
        }
        return null;
    }

    public override LeafColumn? Leaf(int leaf) => _leaves[leaf];

    private PruneColumn Add(PruneColumn? parent, string name, int leaf)
    {
        var node = new Node(parent?.Node, name, leaf);
        _nodes.Add(node);
        return new PruneColumn(node, leaf);
    }

    private sealed record Node(object? Parent, string Name, int Leaf);
}
