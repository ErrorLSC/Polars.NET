using Polars.NET.Core.Enums;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Core.Merging;

/// <summary>
/// Struct values a merge writes (a source column, an assignment, a target column read by an older schema) brought to
/// the table's struct type by field name, as Spark resolves them: the same fields in another order are reordered; a
/// field the value lacks is refused, unless the merge evolves the schema and takes whole rows, where (as Delta's
/// <c>MERGE WITH SCHEMA EVOLUTION</c>) an updated row keeps its value of the field and an inserted row gets its
/// default (or null); a field the table lacks is refused. Structs inside lists and maps are taken only as the table
/// has them.
/// </summary>
internal static class MergeStructs
{
    /// <summary>An engine type as a tree: its kind, a struct's fields, a list's element, a map's key and value.</summary>
    internal sealed record Shape(PlDataType Kind, IReadOnlyList<(string Name, Shape Type)> Fields, Shape? Element = null, Shape? Key = null, Shape? Value = null)
    {
        public int IndexOf(string name)
        {
            for (int i = 0; i < Fields.Count; i++)
            {
                if (Fields[i].Name == name) return i;
            }
            return -1;
        }
    }

    /// <summary>How a value's struct fields differ from the table's.</summary>
    internal enum Difference
    {
        /// <summary>The same fields, in the same order, at every depth.</summary>
        None,

        /// <summary>The same fields, some struct's in another order.</summary>
        Order,

        /// <summary>The value lacks a field the table has.</summary>
        Missing,

        /// <summary>The value has a field the table lacks.</summary>
        Extra,
    }

    /// <summary>A difference, at the field's dotted path (a list's element as <c>[]</c>), and whether it is inside a list or map.</summary>
    internal readonly record struct Found(Difference Kind, string Path, bool InCollection);

    /// <summary>The engine type as a <see cref="Shape"/> (not consumed).</summary>
    public static Shape Of(DataTypeHandle type)
    {
        PlDataType kind = PolarsWrapper.GetDataTypeKind(type);
        switch (kind)
        {
            case PlDataType.Struct:
            {
                ulong count = PolarsWrapper.GetStructLen(type);
                var fields = new (string, Shape)[count];
                for (ulong i = 0; i < count; i++)
                {
                    PolarsWrapper.GetStructField(type, i, out string name, out DataTypeHandle field);
                    using (field) fields[i] = (name, Of(field));
                }
                return new Shape(kind, fields);
            }
            case PlDataType.List or PlDataType.Array:
            {
                using DataTypeHandle inner = PolarsWrapper.GetInnerType(type);
                return new Shape(kind, [], Element: Of(inner));
            }
            case PlDataType.Map:
            {
                using DataTypeHandle key = PolarsWrapper.GetMapKeyType(type), value = PolarsWrapper.GetMapValueType(type);
                return new Shape(kind, [], Key: Of(key), Value: Of(value));
            }
            default:
                return new Shape(kind, []);
        }
    }

    /// <summary>Whether a type holds a struct at any depth (only such columns can differ by their fields).</summary>
    public static bool HoldsStruct(Shape type) => type.Kind == PlDataType.Struct
                                                  || type.Element is { } e && HoldsStruct(e)
                                                  || type.Key is { } k && HoldsStruct(k)
                                                  || type.Value is { } v && HoldsStruct(v);

    /// <summary>
    /// The first field <paramref name="given"/> lacks or has beyond <paramref name="target"/> (depth first, the table's
    /// order), else whether some struct's fields come in another order.
    /// </summary>
    public static Found Compare(Shape given, Shape target, string column) => Compare(given, target, column, inCollection: false);

    private static Found Compare(Shape given, Shape target, string path, bool inCollection)
    {
        if (given.Kind == PlDataType.Struct && target.Kind == PlDataType.Struct)
        {
            foreach ((string name, _) in target.Fields)
            {
                if (given.IndexOf(name) < 0) return new Found(Difference.Missing, $"{path}.{name}", inCollection);
            }
            foreach ((string name, _) in given.Fields)
            {
                if (target.IndexOf(name) < 0) return new Found(Difference.Extra, $"{path}.{name}", inCollection);
            }
            Found order = given.Fields.Select(static f => f.Name).SequenceEqual(target.Fields.Select(static f => f.Name), StringComparer.Ordinal)
                ? default
                : new Found(Difference.Order, path, inCollection);
            foreach ((string name, Shape type) in target.Fields)
            {
                Found below = Compare(given.Fields[given.IndexOf(name)].Type, type, $"{path}.{name}", inCollection);
                if (below.Kind is Difference.Missing or Difference.Extra) return below;
                if (order.Kind == Difference.None) order = below;
            }
            return order;
        }
        if (given.Element is { } element && target.Element is { } targetElement) return Compare(element, targetElement, path + "[]", inCollection: true);
        if (given.Key is { } key && target.Key is { } targetKey && given.Value is { } value && target.Value is { } targetValue)
        {
            Found byKey = Compare(key, targetKey, path + ".key", inCollection: true);
            if (byKey.Kind is Difference.Missing or Difference.Extra) return byKey;
            Found byValue = Compare(value, targetValue, path + ".value", inCollection: true);
            return byValue.Kind is Difference.Missing or Difference.Extra || byKey.Kind == Difference.None ? byValue : byKey;
        }
        return default;
    }

    /// <summary>
    /// A value a merge writes to a column holding structs, brought to the column's fields (consumed); refused (by
    /// <paramref name="error"/>) where the merge cannot take it.
    /// </summary>
    /// <param name="value">The value.</param>
    /// <param name="given">Its type.</param>
    /// <param name="target">The column's (engine) type.</param>
    /// <param name="column">The column, as messages name it.</param>
    /// <param name="what">What the value is, as messages name it ("source column", "assignment").</param>
    /// <param name="wholeRows">Whether the value is the source's column of a clause taking whole rows.</param>
    /// <param name="evolves">Whether the merge evolves the schema (a whole-row value may then lack fields).</param>
    /// <param name="missing">The value of a field the value lacks, by its path below the column (evolving whole rows only).</param>
    /// <param name="error">The exception of a refusal.</param>
    public static ExprHandle Fit(ExprHandle value, Shape given, Shape target, string column, string what, bool wholeRows, bool evolves,
        Func<IReadOnlyList<string>, ExprHandle> missing, Func<string, Exception> error)
    {
        Found found = Compare(given, target, column);
        if (found.Kind == Difference.None) return value;
        try
        {
            if (found.InCollection)
                throw error($"The merge's {what} for the column '{column}' holds structs inside a list or map whose fields differ from the table's "
                            + $"('{found.Path}'): a merge takes such structs only with the table's fields, in its order.");
            switch (found.Kind)
            {
                case Difference.Extra:
                    throw error($"The merge's {what} for the column '{column}' has the struct field '{found.Path}', which the table lacks: "
                                + (wholeRows && !evolves ? "merge with canEvolve to add it, or leave the field out." : "leave the field out."));
                case Difference.Missing when !(wholeRows && evolves):
                    throw error($"The merge's {what} for the column '{column}' lacks the struct field '{found.Path}' of the table: give the field (null "
                                + "where it has no value)" + (wholeRows
                                    ? ", or merge with canEvolve, which keeps an updated row's value of the field and writes an inserted row's default (or null)."
                                    : "."));
            }
        }
        catch
        {
            value.Dispose();
            throw;
        }
        return Align(value, given, target, [], missing);
    }

    /// <summary>A struct value as the target's fields by name (consumed); nested structs alike; a null struct stays null.</summary>
    private static ExprHandle Align(ExprHandle value, Shape given, Shape target, string[] path, Func<IReadOnlyList<string>, ExprHandle> missing)
    {
        if (given.Kind != PlDataType.Struct || target.Kind != PlDataType.Struct || Compare(given, target, "", inCollection: false).Kind == Difference.None)
            return value;
        var fields = new ExprHandle[target.Fields.Count];
        for (int i = 0; i < fields.Length; i++)
        {
            (string name, Shape type) = target.Fields[i];
            string[] here = [.. path, name];
            int at = given.IndexOf(name);
            ExprHandle field = at < 0
                ? missing(here)
                : Align(PolarsWrapper.StructFieldByName(PolarsWrapper.CloneExpr(value), [name]), given.Fields[at].Type, type, here, missing);
            fields[i] = PolarsWrapper.Alias(field, name);
        }
        return PolarsWrapper.IfElse(PolarsWrapper.IsNull(value), PolarsWrapper.LitNull(), PolarsWrapper.AsStruct(fields));
    }

    /// <summary>
    /// A table's value read by its schema as the struct fields of a schema the merge evolved (consumed): fields added
    /// null (structs inside lists and maps as they are).
    /// </summary>
    public static ExprHandle Conform(ExprHandle value, Shape given, Shape target)
    {
        Found found = Compare(given, target, "");
        return found.Kind == Difference.None || found.InCollection ? value : Align(value, given, target, [], static _ => PolarsWrapper.LitNull());
    }

    /// <summary>A field below a column (a struct's, by name at each step).</summary>
    public static ExprHandle FieldOf(string column, IReadOnlyList<string> path)
    {
        ExprHandle value = PolarsWrapper.Col(column);
        foreach (string name in path) value = PolarsWrapper.StructFieldByName(value, [name]);
        return value;
    }
}
