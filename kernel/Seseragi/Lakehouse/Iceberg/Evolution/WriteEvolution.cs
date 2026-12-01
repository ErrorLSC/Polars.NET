using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Evolution;

/// <summary>
/// The schema changes a write that may evolve the table's schema makes before it writes rows of another shape, as Spark's
/// writes with <c>merge-schema</c> make them (Spark 4.1 + Iceberg 1.12): a column the rows have and the table lacks is
/// added (optional; at the end of the table, or of its struct, through list elements and map values too), and a column
/// the rows hold wider values of (int as long, float as double, a decimal of more precision and the same scale) is
/// widened. Columns the table has and the rows lack stay (written null). Names match exactly; a column differing from
/// the table's only by case is refused, not added as another column.
/// </summary>
internal static class WriteEvolution
{
    /// <summary>The edits that make <paramref name="table"/> take rows shaped as <paramref name="data"/> (none when it takes them already).</summary>
    /// <param name="table">The table's current schema.</param>
    /// <param name="data">The rows' columns (field ids ignored).</param>
    /// <param name="name">The table, as messages name it.</param>
    /// <exception cref="IcebergException">A column of the rows differs from one of the table only by case, or holds a dot in its name.</exception>
    public static List<TableEdit> Edits(IcebergSchema table, IcebergStruct data, string name)
    {
        List<TableEdit> edits = [];
        Struct(table.Struct, data, "");
        return edits;

        void Struct(IcebergStruct t, IcebergStruct d, string prefix)
        {
            foreach (IcebergField field in d.Fields)
            {
                string path = prefix + field.Name;
                if (t.Fields.FirstOrDefault(f => f.Name == field.Name) is { } existing)
                {
                    Type(existing.Type, field.Type, path);
                    continue;
                }
                if (t.Fields.FirstOrDefault(f => string.Equals(f.Name, field.Name, StringComparison.OrdinalIgnoreCase)) is { } other)
                    throw new IcebergException($"The rows' column '{path}' differs from the column '{prefix}{other.Name}' of the table {name} only by case: "
                                               + $"rename it to '{other.Name}' to write into that column (names match exactly here; readers that ignore case "
                                               + "would take two such columns for one).");
                if (field.Name.Contains('.'))
                    throw new IcebergException($"The rows' column '{path}' holds a dot in its name; such a column is not added to the table {name}: rename it.");
                edits.Add(new TableEdit.AddColumn(path, field.Type));
            }
        }

        void Type(IcebergType t, IcebergType d, string path)
        {
            switch (t, d)
            {
                case (IcebergStruct ts, IcebergStruct ds):
                    Struct(ts, ds, path + ".");
                    break;
                case (IcebergList tl, IcebergList dl):
                    Type(tl.Element, dl.Element, path + ".element");
                    break;
                case (IcebergMap tm, IcebergMap dm):
                    Type(tm.Value, dm.Value, path + ".value");
                    break;
                case (IcebergPrimitive tp, IcebergPrimitive dp) when Widens(tp, dp):
                    edits.Add(new TableEdit.ChangeColumnType(path, dp));
                    break;
                default:
                    // The same type, a narrower one (cast when written), or one the write refuses as it is.
                    break;
            }
        }
    }

    /// <summary>Whether <paramref name="to"/> is a widening of <paramref name="from"/> Iceberg allows (int to long, float to double, decimal precision).</summary>
    internal static bool Widens(IcebergPrimitive from, IcebergPrimitive to) => (from.Kind, to.Kind) switch
    {
        (PrimitiveKind.Int, PrimitiveKind.Long) or (PrimitiveKind.Float, PrimitiveKind.Double) => true,
        (PrimitiveKind.Decimal, PrimitiveKind.Decimal) => to.Scale == from.Scale && to.Precision > from.Precision,
        _ => false,
    };
}
