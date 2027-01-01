using System.Text.Json;
using Kaminari.Seseragi.Files.Parquet.Schema;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>
/// The leaves a write gives statistics for, prepared once for all its files: their physical paths, types, JSON
/// names, and which struct each level belongs to (whether the leaves of each struct follow one another).
/// </summary>
internal sealed class StatisticsLeaves
{
    /// <summary>Prepares <paramref name="leaves"/> (paths of fields from a table column down; struct, array and map leaves are left out).</summary>
    public StatisticsLeaves(IReadOnlyList<StructField[]> leaves)
    {
        StructField[][] kept = [.. leaves.Where(p => p[^1].Type is not (StructType or ArrayType or MapType))];
        Count = kept.Length;
        Paths = new string[Count][];
        Types = new DeltaType[Count];
        Names = new JsonEncodedText[Count][];
        Prefixes = new int[Count][];
        var ids = new Dictionary<(int Parent, string Name), int>();
        HashSet<int> started = [];
        Contiguous = true;
        for (int i = 0; i < Count; i++)
        {
            StructField[] leaf = kept[i];
            Paths[i] = [.. leaf.Select(f => f.PhysicalName)];
            Types[i] = leaf[^1].Type;
            Names[i] = [.. Paths[i].Select(n => JsonEncodedText.Encode(n, ActionWriter.JsonOptions.Encoder))];
            int[] prefixes = new int[leaf.Length];
            int parent = -1;
            for (int d = 0; d < leaf.Length; d++)
            {
                if (!ids.TryGetValue((parent, Paths[i][d]), out int id)) ids[(parent, Paths[i][d])] = id = ids.Count;
                prefixes[d] = parent = id;
            }
            // Each struct's leaves in one run: a struct (or leaf) that starts here was not seen before.
            int[]? before = i > 0 ? Prefixes[i - 1] : null;
            for (int d = 0; d < prefixes.Length; d++)
            {
                if (before is not null && d < before.Length && before[d] == prefixes[d]) continue;
                if (!started.Add(prefixes[d])) Contiguous = false;
            }
            Prefixes[i] = prefixes;
        }
    }

    /// <summary>The number of leaves.</summary>
    public int Count { get; }

    /// <summary>Each leaf's path of physical names.</summary>
    public string[][] Paths { get; }

    /// <summary>Each leaf's type.</summary>
    public DeltaType[] Types { get; }

    /// <summary>Each leaf's path of names as JSON property names.</summary>
    public JsonEncodedText[][] Names { get; }

    /// <summary>Each leaf's path as ids of its structs (and of itself, last): equal ids, the same struct.</summary>
    public int[][] Prefixes { get; }

    /// <summary>Whether the leaves of every struct follow one another (as in schema order).</summary>
    public bool Contiguous { get; }

    /// <summary>The footers' schemas of the write: read once for all its files of one schema.</summary>
    public FooterInterner Interner => _interner ??= new();

    private FooterInterner? _interner;

    /// <summary>Where the leaves are in the schema of the last file (a write's files share it); set by <see cref="LeafPlacement"/>.</summary>
    public LeafPlacement? Placed { get; set; }

    /// <summary>Where the top-level leaves are in the schema of the last file, as <see cref="Placed"/>.</summary>
    public LeafPlacement? PlacedTopLevel { get; set; }
}
