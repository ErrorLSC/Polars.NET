using Apache.Arrow;
using Apache.Arrow.Types;

namespace Kaminari.Sazanami.Arrow.Compute;

/// <summary>Picking columns of schemas, and fields of struct arrays, by name.</summary>
public static class ArrowProjection
{
    /// <summary>The fields of <paramref name="schema"/> named by <paramref name="names"/>, in that order.</summary>
    /// <exception cref="ArgumentException">A name is not a field of the schema.</exception>
    public static Schema Select(Schema schema, ReadOnlySpan<string> names)
    {
        var fields = new Field[names.Length];
        for (int i = 0; i < names.Length; i++)
            fields[i] = schema.GetFieldByName(names[i]) ?? throw new ArgumentException($"The schema has no field \"{names[i]}\".", nameof(names));
        return new Schema(fields, schema.Metadata);
    }

    /// <summary>
    /// The field of <paramref name="column"/> down <paramref name="path"/>: each name a field of the struct above it (the
    /// column itself when the path is empty). The array is the struct's own child: its parents' nulls are not applied.
    /// </summary>
    /// <exception cref="ArgumentException">A name is not a field of the struct it names one of.</exception>
    /// <exception cref="InvalidCastException">A name is taken from an array that is not a struct.</exception>
    public static IArrowArray Below(IArrowArray column, ReadOnlySpan<string> path)
    {
        IArrowArray current = column;
        foreach (string name in path)
        {
            var parent = (StructArray)current;
            int index = ((StructType)parent.Data.DataType).GetFieldIndex(name);
            if (index < 0) throw new ArgumentException($"The struct has no field \"{name}\".", nameof(path));
            current = parent.Fields[index];
        }
        return current;
    }
}
