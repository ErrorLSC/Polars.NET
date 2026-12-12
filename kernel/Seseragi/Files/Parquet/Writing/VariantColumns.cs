using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Variants;

namespace Kaminari.Seseragi.Files.Parquet.Writing;

/// <summary>
/// Struct columns tagged <c>arrow.parquet.variant</c>, written as VARIANT groups: their layout checked as the Variant
/// shredding specification asks writers (a required <c>metadata</c>; a required <c>value</c> when nothing is
/// shredded; shredded fields and array elements required groups; only shredding types), and each batch's rows
/// checked by putting them together (a value beside a primitive or array typed value, a non-object value beside
/// shredded fields, a field name the metadata lacks are refused). The values' bytes are taken as they are.
/// </summary>
internal static class VariantColumns
{
    public const string ExtensionName = "arrow.parquet.variant";

    /// <exception cref="ArgumentException">The first problem, and where.</exception>
    public static void CheckLayout(StructType type, string where)
    {
        try
        {
            VariantShredding.CheckLayout(type);
        }
        catch (ArgumentException e)
        {
            throw new ArgumentException($"Column '{where}': {e.Message}", e);
        }
        if (type.Fields[type.GetFieldIndex("metadata")].IsNullable)
            throw new ArgumentException($"Column '{where}' is a variant whose metadata is nullable: a variant's metadata is required.");
        int value = type.GetFieldIndex("value"), typed = type.GetFieldIndex("typed_value");
        if (typed < 0 && value >= 0 && type.Fields[value].IsNullable)
            throw new ArgumentException($"Column '{where}' is a variant whose value is nullable without a typed_value: an unshredded value is required.");
        if (typed >= 0) Groups(type.Fields[typed].DataType, $"{where}.typed_value");

        static void Groups(IArrowType typed, string where)
        {
            switch (typed)
            {
                case StructType fields:
                    foreach (Field f in fields.Fields)
                    {
                        if (f.IsNullable) throw new ArgumentException($"Column '{where}.{f.Name}' is a shredded field group that is nullable: shredded fields are required groups.");
                        Pair((StructType)f.DataType, $"{where}.{f.Name}");
                    }
                    break;
                case ListType or LargeListType:
                    Field element = ((NestedType)typed).Fields[0];
                    if (element.IsNullable) throw new ArgumentException($"Column '{where}' is a shredded array whose element is nullable: elements are required groups.");
                    Pair((StructType)element.DataType, $"{where}.element");
                    break;
            }
        }

        static void Pair(StructType group, string where)
        {
            int t = group.GetFieldIndex("typed_value");
            if (t >= 0) Groups(group.Fields[t].DataType, $"{where}.typed_value");
        }
    }

    /// <summary>Whether a field (at any depth) is a variant column.</summary>
    public static bool Contains(Field field) =>
        field.Metadata?.GetValueOrDefault("ARROW:extension:name") == ExtensionName
        || field.DataType is NestedType nested && nested.Fields.Any(Contains);

    /// <summary>
    /// Checks the rows of every variant column of an array (at any depth: struct fields, list items, map values) by
    /// putting them together.
    /// </summary>
    /// <exception cref="ArgumentException">A row breaks the specification (the message names the column and the row).</exception>
    public static void CheckRows(IArrowArray array, Field field, string where)
    {
        if (field.Metadata?.GetValueOrDefault("ARROW:extension:name") == ExtensionName)
        {
            var variants = (StructArray)array;
            if (VariantShredding.IsUnshredded((StructType)variants.Data.DataType)) return; // nothing to put together
            try
            {
                VariantShredding.UnshredValues(variants).Dispose();
            }
            catch (InvalidDataException e)
            {
                throw new ArgumentException($"Column '{where}': {e.Message}", e);
            }
            return;
        }
        switch (array)
        {
            case StructArray s when field.DataType is StructType st:
                for (int c = 0; c < st.Fields.Count; c++)
                {
                    if (Contains(st.Fields[c])) CheckRows(s.Fields[c], st.Fields[c], $"{where}.{st.Fields[c].Name}");
                }
                break;
            case MapArray m when field.DataType is MapType mt:
                if (Contains(mt.ValueField)) CheckRows(m.Values, mt.ValueField, where + ".value");
                break;
            case ListArray l when field.DataType is ListType lt:
                CheckRows(l.Values, lt.ValueField, where + "[]");
                break;
            case LargeListArray l when field.DataType is LargeListType lt:
                CheckRows(l.Values, lt.ValueField, where + "[]");
                break;
        }
    }
}
