using System.Globalization;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>The columns of a table that get statistics, by its properties.</summary>
internal static class StatisticsColumns
{
    /// <inheritdoc cref="FileStatistics.StatsColumnsKey"/>
    public const string StatsColumnsKey = "delta.dataSkippingStatsColumns";

    /// <inheritdoc cref="FileStatistics.NumIndexedColsKey"/>
    public const string NumIndexedColsKey = "delta.dataSkippingNumIndexedCols";

    /// <summary>
    /// <see cref="FileStatistics.IndexedLeaves"/>, with arrays and maps kept when <paramref name="includeContainers"/>:
    /// Spark counts their nulls (a checkpoint's <c>nullCount</c> lists them) though it keeps no bounds for them.
    /// </summary>
    public static List<StructField[]> IndexedLeaves(
        IReadOnlyList<StructField> dataFields, IReadOnlyDictionary<string, string>? configuration, bool includeContainers)
    {
        ArgumentNullException.ThrowIfNull(dataFields);
        List<StructField[]> leaves;
        if (configuration is not null && configuration.TryGetValue(StatsColumnsKey, out string? named))
        {
            // Set, even empty (Spark: an empty list collects no column statistics, only the row count). An entry names a
            // leaf, or a struct and so all its fields, by its parts (any case): `a.b` is the column a.b, a.b the field b of a.
            List<IReadOnlyList<string>> names = StatsColumns(named);
            leaves = Leaves(dataFields, path => names.Any(name => Names(name, path)));

            static bool Names(IReadOnlyList<string> name, List<StructField> path)
            {
                if (name.Count > path.Count) return false;
                for (int i = 0; i < name.Count; i++)
                    if (!string.Equals(name[i], path[i].Name, StringComparison.OrdinalIgnoreCase)) return false;
                return true;
            }
        }
        else
        {
            int count = 32;
            if (configuration is not null && configuration.TryGetValue(NumIndexedColsKey, out string? text)
                && int.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out int parsed))
                count = parsed;
            leaves = Leaves(dataFields, _ => true);
            if (count >= 0) leaves = [.. leaves.Take(count)];
        }
        return includeContainers ? leaves : [.. leaves.Where(p => p[^1].Type is not (ArrayType or MapType))];
    }

    /// <summary>The leaves under the columns (struct fields at any depth, arrays and maps as leaves), in schema order, where <paramref name="keep"/> holds.</summary>
    public static List<StructField[]> Leaves(IReadOnlyList<StructField> fields, Func<List<StructField>, bool> keep)
    {
        List<StructField[]> result = [];
        void Walk(StructField field, List<StructField> path)
        {
            path.Add(field);
            if (field.Type is StructType s)
            {
                foreach (StructField child in s.Fields) Walk(child, path);
            }
            else if (keep(path))
            {
                result.Add([.. path]);
            }
            path.RemoveAt(path.Count - 1);
        }
        foreach (StructField field in fields) Walk(field, []);
        return result;
    }

    /// <inheritdoc cref="FileStatistics.StatsColumns"/>
    public static List<IReadOnlyList<string>> StatsColumns(string property)
    {
        ArgumentNullException.ThrowIfNull(property);
        List<IReadOnlyList<string>> entries = [];
        foreach (string entry in property.Split(','))
        {
            if (entry.Trim().Length > 0) entries.Add(ColumnNames.Split(entry.Trim()));
        }
        return entries;
    }
}
