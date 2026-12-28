using Apache.Arrow;
using Kaminari.Sazanami.Ordering;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Schema;

namespace Kaminari.Seseragi.Files.Parquet.Reading;

/// <summary>
/// The keys of a row group's declared order a reader checks (<see cref="ParquetReadOptions.VerifySortingColumns"/>):
/// the declaration's keys up to the first one whose values cannot be checked.
/// </summary>
/// <param name="Keys">Each key's column among the columns read (the selected ones, then the hidden ones) and the struct fields below it.</param>
/// <param name="Order">Each key's direction and null placement.</param>
/// <param name="Names">Each key's path, joined by dots, for messages.</param>
internal sealed record RowGroupOrder((int Column, int[] Fields)[] Keys, SortKey[] Order, string[] Names);

/// <summary>Plans the checks of declared orders: which keys each row group's check reads, and the key columns read only for them.</summary>
internal static class SortingChecks
{
    /// <summary>
    /// The keys checked per row group of <paramref name="groups"/> (those declaring none, or none checkable, left out),
    /// and the key columns <paramref name="selected"/> lacks, to read after the selected ones: top-level columns of
    /// <paramref name="all"/> in file order, pruned to the key fields (a column selected without a key field below it
    /// is read a second time, so pruned). Of a declaration at most <paramref name="most"/> keys are checked
    /// (<see cref="ParquetReadOptions.SortingKeysVerified"/>).
    /// </summary>
    public static (Dictionary<int, RowGroupOrder> Orders, ColumnMapping[] Hidden) Plan(FileMetaData meta, ColumnMapping[] all, ColumnMapping[] selected,
        IReadOnlyList<int> groups, int most = int.MaxValue)
    {
        Dictionary<int, (SortingColumn Key, string Name)[]> declared = [];
        SortedDictionary<int, List<string[]>> needed = []; // per top-level column of all: the paths below it of keys the selection lacks
        foreach (int g in groups)
        {
            RowGroup group = meta.RowGroups[g];
            if (group.SortingColumns is not { Length: > 0 } sorting) continue;
            List<(SortingColumn, string)> keys = [];
            foreach (SortingColumn s in sorting)
            {
                if (keys.Count >= most) break;
                // A key named twice, or one that cannot be checked, ends the keys checked.
                if (keys.Exists(k => k.Item1.ColumnIndex == s.ColumnIndex) || Checkable(group, all, s) is not (int top, string[] path)) break;
                keys.Add((s, string.Join('.', [all[top].Field.Name, .. path])));
                if (Find(selected, s.ColumnIndex) is null)
                {
                    if (!needed.TryGetValue(top, out List<string[]>? paths)) needed[top] = paths = [];
                    paths.Add(path);
                }
            }
            if (keys.Count > 0) declared[g] = [.. keys];
        }

        ColumnMapping[] hidden = [.. needed.Select(n => Pruned(all[n.Key], n.Value))];
        ColumnMapping[] read = [.. selected, .. hidden];
        Dictionary<int, RowGroupOrder> orders = [];
        foreach (var (g, keys) in declared)
        {
            orders[g] = new RowGroupOrder([.. keys.Select(k => Find(read, k.Key.ColumnIndex)!.Value)],
                [.. keys.Select(k => new SortKey(k.Key.Descending, k.Key.NullsFirst))], [.. keys.Select(k => k.Name)]);
        }
        return (orders, hidden);

        static ColumnMapping Pruned(ColumnMapping column, List<string[]> paths)
        {
            if (paths.Exists(p => p.Length == 0)) return column;
            ReadNode pruned = ArrowMapping.Prune(column.Read, paths, column.Field.Name);
            return column with { Field = pruned.Field, Read = pruned };
        }
    }

    /// <summary>
    /// Where the key <paramref name="s"/> of <paramref name="group"/>'s declaration lies, when a check can read it: its
    /// top-level column of <paramref name="all"/> and the struct fields below. Null for one that is missing, without
    /// an order, or of a chunk not readable (encrypted with a key not given, stored elsewhere).
    /// </summary>
    private static (int Top, string[] Path)? Checkable(RowGroup group, ColumnMapping[] all, SortingColumn s) =>
        (uint)s.ColumnIndex < (uint)group.Columns.Length && group.Columns[s.ColumnIndex] is { MetaData: not null, FilePath: null }
        && Locate(all, s.ColumnIndex) is (int top, string[] path, ReadNode leaf) && Orderable(leaf) ? (top, path) : null;

    /// <summary>
    /// How many of the first <paramref name="keys"/> keys that every row group holding rows declares alike (as the
    /// file's proven order is of them: <see cref="Pruning.SortOrders.Proven"/>) a check reads in every row group
    /// (one without rows that declares nothing ends them: nothing is said then), from the first on, and are columns of <paramref name="all"/> themselves (no struct fields): the order a
    /// read with the check proves of the file's columns.
    /// </summary>
    public static int CheckedColumns(FileMetaData meta, ColumnMapping[] all, int keys)
    {
        foreach (RowGroup group in meta.RowGroups)
        {
            if (group.SortingColumns is not { } sorting) return 0;
            keys = Math.Min(keys, sorting.Length);
            for (int k = 0; k < keys; k++)
            {
                if (Checkable(group, all, sorting[k]) is not (_, { Length: 0 })) keys = k;
            }
        }
        return keys;
    }

    /// <summary>
    /// The top-level column of <paramref name="all"/> holding leaf <paramref name="leafIndex"/>, the struct fields from
    /// it down to the leaf, and the leaf; null when no column holds it, or a level above it is no struct (a list, a
    /// map, a variant: rows hold many values there, or values of no single type).
    /// </summary>
    private static (int Top, string[] Path, ReadNode Leaf)? Locate(ColumnMapping[] all, int leafIndex)
    {
        for (int c = 0; c < all.Length; c++)
        {
            if (!all[c].Read.Leaves().Any(l => l.Leaf?.LeafIndex == leafIndex)) continue;
            List<string> path = [];
            ReadNode node = all[c].Read;
            while (node.Kind == ReadKind.Struct)
            {
                node = node.Children.First(child => child.Leaves().Any(l => l.Leaf?.LeafIndex == leafIndex));
                path.Add(node.Field.Name);
            }
            return node.Kind == ReadKind.Leaf ? (c, [.. path], node) : null;
        }
        return null;
    }

    /// <summary>
    /// Where leaf <paramref name="leafIndex"/> lies in <paramref name="columns"/> through structs only: the column and
    /// the child index at each struct level; null when none holds it so.
    /// </summary>
    private static (int Column, int[] Fields)? Find(ColumnMapping[] columns, int leafIndex)
    {
        for (int c = 0; c < columns.Length; c++)
        {
            List<int> fields = [];
            ReadNode node = columns[c].Read;
            while (node.Kind == ReadKind.Struct)
            {
                int f = System.Array.FindIndex(node.Children, child => child.Leaves().Any(l => l.Leaf?.LeafIndex == leafIndex));
                if (f < 0) break;
                fields.Add(f);
                node = node.Children[f];
            }
            if (node.Kind == ReadKind.Leaf && node.Leaf?.LeafIndex == leafIndex) return (c, [.. fields]);
        }
        return null;
    }

    /// <summary>
    /// Whether the rows of a leaf read as <paramref name="leaf"/> have an order the check knows (as the writer's
    /// <see cref="Writing.SortingKeys"/>): INT96 values have none in Parquet, though read as timestamps; INTERVAL
    /// values read as Arrow intervals, which have none.
    /// </summary>
    private static bool Orderable(ReadNode leaf) =>
        leaf.Leaf is { MaxRepetition: 0 } node && node.Element.Type != ParquetType.Int96 && ArrowOrder.CanOrder(leaf.Field.DataType);
}

/// <summary>
/// Checks that the rows read of one row group follow its declared order (<see cref="ParquetReadOptions.VerifySortingColumns"/>),
/// batch after batch, each row against the one read before it; or from the end, the last batch first and each batch's rows last to first,
/// which follow the order turned round exactly where the file's follow its own.
/// </summary>
/// <param name="order">The keys checked.</param>
/// <param name="group">The row group's number in the file, for messages.</param>
/// <param name="fromEnd">Whether the rows come from the last to the first.</param>
/// <param name="advice">What the reader is told to do about a row out of order; null: to read without the check.</param>
internal sealed class RowGroupOrderCheck(RowGroupOrder order, int group, bool fromEnd, string? advice = null) : IDisposable
{
    private readonly OrderCheck _check = new(fromEnd ? [.. order.Order.Select(static k => new SortKey(!k.Descending, !k.NullsFirst))] : order.Order);
    private readonly OrderColumn[] _keys = new OrderColumn[order.Keys.Length];
    private long _firstRow; // from the end: the row group's number of the first row of the batch checked last

    /// <summary>
    /// Checks a batch's rows after those checked before. The batch's columns are those read from
    /// <paramref name="first"/> on (the selected ones, then the hidden ones); its rows are <paramref name="runs"/>'
    /// (numbered in the row group, in its order from the end too), or of those the ones <paramref name="mask"/> keeps.
    /// </summary>
    /// <exception cref="ParquetFormatException">A row sorts before the row read before it.</exception>
    public void Check(IReadOnlyList<IArrowArray> columns, int first, int length, (long Start, int Count)[] runs, ulong[]? mask)
    {
        for (int k = 0; k < _keys.Length; k++) _keys[k] = new OrderColumn(columns[first + order.Keys[k].Column], order.Keys[k].Fields);
        long before = _check.Rows;
        if (_check.Check(_keys, 0, length, out OrderBreak broken))
        {
            if (fromEnd && length > 0) _firstRow = RowOf(runs, mask, 0);
            return;
        }
        int at = (int)(broken.Row - before);
        var (previous, value) = (broken.Previous, broken.Value);
        long row;
        if (!fromEnd) row = RowOf(runs, mask, at);
        else
        {
            // The file's later row of the two is the one that came first here.
            row = at == 0 ? _firstRow : RowOf(runs, mask, length - at);
            (previous, value) = (value, previous);
        }
        SortKey key = order.Order[broken.Key];
        string name = order.Names[broken.Key];
        string direction = $"{(key.Descending ? "descending" : "ascending")}, nulls {(key.NullsFirst ? "first" : "last")}";
        string tied = broken.Key == 0 ? "" : $" (the keys before it tie: {string.Join(", ", order.Names[..broken.Key].Select(n => $"'{n}'"))})";
        throw new ParquetFormatException($"Row {row} of row group {group} sorts before the row read before it by '{name}'{tied}: {value} after "
                                         + $"{previous}, while the row group declares its rows sorted by '{name}' {direction} (sorting_columns). "
                                         + "The file's declared order is wrong: " + (advice ?? "read it without ParquetReadOptions.VerifySortingColumns to take "
                                         + "the rows as they are, and do not rely on the declaration."));
    }

    /// <summary>The number in the row group of row <paramref name="index"/> of a batch.</summary>
    private static long RowOf((long Start, int Count)[] runs, ulong[]? mask, int index)
    {
        int position = index;
        if (mask is not null)
        {
            // The index-th row the mask keeps.
            for (int w = 0, seen = 0; ; w++)
            {
                int bits = System.Numerics.BitOperations.PopCount(mask[w]);
                if (seen + bits > index)
                {
                    ulong word = mask[w];
                    for (int skip = index - seen; skip > 0; skip--) word &= word - 1;
                    position = w * 64 + System.Numerics.BitOperations.TrailingZeroCount(word);
                    break;
                }
                seen += bits;
            }
        }
        foreach (var (start, count) in runs)
        {
            if (position < count) return start + position;
            position -= count;
        }
        throw new InvalidOperationException("The row lies beyond the batch's rows.");
    }

    /// <inheritdoc/>
    public void Dispose() => _check.Dispose();
}
