using Polars.NET.Core.Enums;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Core.Merging;

/// <summary>
/// Struct values a merge writes (a source column, an assignment, a target column read by an older schema) brought to
/// the table's struct type by field name, as Spark resolves them: the same fields in another order are reordered; a
/// field the value lacks is refused, unless the merge evolves the schema (as Delta's <c>MERGE WITH SCHEMA EVOLUTION</c>):
/// then a whole row's struct keeps an updated row's value of the field and gives an inserted row its default (or null),
/// and an assigned struct, or one inside a list or map (whose elements do not correspond to the table row's), gets its
/// default (or null) in either; a field the table lacks is refused (the evolved schema has those of the source's column
/// of the column's name).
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

    /// <summary>The steps of a path below a column (<see cref="Fit"/>'s <c>missing</c>) into a list's element, a map's key and value; others are struct fields' names.</summary>
    public const string ElementStep = "[]", KeyStep = "{key}", ValueStep = "{value}";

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

    /// <summary>The shape of a column's engine type when it holds a struct at any depth; null for others.</summary>
    public static Shape? StructShape(DataTypeHandle engine)
    {
        Shape shape = Of(engine);
        return HoldsStruct(shape) ? shape : null;
    }

    /// <summary>The types of a frame's columns, by name.</summary>
    public static Dictionary<string, Shape> Shapes(DataFrameHandle frame)
    {
        Dictionary<string, Shape> shapes = new(StringComparer.Ordinal);
        using SchemaHandle schema = PolarsWrapper.GetDataFrameSchema(frame);
        for (ulong i = 0; i < PolarsWrapper.GetSchemaLen(schema); i++)
        {
            PolarsWrapper.GetSchemaFieldAt(schema, i, out string? name, out DataTypeHandle type);
            using (type) shapes[name!] = Of(type);
        }
        return shapes;
    }

    /// <summary>The type of <paramref name="value"/> (consumed) over <paramref name="rows"/> (consumed).</summary>
    public static Shape TypeOf(LazyFrameHandle rows, ExprHandle value)
    {
        using LazyFrameHandle typed = PolarsWrapper.LazySelect(rows, [PolarsWrapper.Alias(value, "value")]);
        using SchemaHandle schema = PolarsWrapper.GetLazySchema(typed);
        PolarsWrapper.GetSchemaFieldAt(schema, 0, out _, out DataTypeHandle type);
        using (type) return Of(type);
    }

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
    /// <param name="evolves">Whether the merge evolves the schema (a value may then lack fields).</param>
    /// <param name="missing">
    /// The value of a field the value lacks (with evolution only), by its path below the column (the steps
    /// <see cref="ElementStep"/>, <see cref="KeyStep"/>, <see cref="ValueStep"/> through lists and maps) and whether it
    /// is inside a list or map (there, a value of the element's own: no column of the table row).
    /// </param>
    /// <param name="error">The exception of a refusal.</param>
    public static ExprHandle Fit(ExprHandle value, Shape given, Shape target, string column, string what, bool wholeRows, bool evolves,
        Func<IReadOnlyList<string>, bool, ExprHandle> missing, Func<string, Exception> error)
    {
        Found found = Compare(given, target, column);
        if (found.Kind == Difference.None) return value;
        try
        {
            switch (found.Kind)
            {
                case Difference.Extra:
                    throw error($"The merge's {what} for the column '{column}' has the struct field '{found.Path}', which the table lacks: "
                                + (!evolves
                                    ? "merge with canEvolve to add it, or leave the field out."
                                    : $"a merge adds struct fields from the source's column '{column}' only; leave the field out."));
                case Difference.Missing when !evolves:
                    throw error($"The merge's {what} for the column '{column}' lacks the struct field '{found.Path}' of the table: give the field (null "
                                + "where it has no value)" + (found.InCollection
                                    ? ", or merge with canEvolve, which writes the field's default (or null) inside lists and maps, in updated rows too."
                                    : wholeRows
                                        ? ", or merge with canEvolve, which keeps an updated row's value of the field and writes an inserted row's default (or null)."
                                        : ", or merge with canEvolve, which writes the field's default (or null)."));
            }
            return Align(value, given, target, [], inCollection: false, missing);
        }
        catch
        {
            value.Dispose();
            throw;
        }
    }

    /// <summary>A path below a column (<see cref="Fit"/>'s <c>missing</c>) as messages name it: <c>l[].q</c>, <c>m.value.q</c>.</summary>
    public static string PathText(string column, IReadOnlyList<string> path) =>
        column + string.Concat(path.Select(static step => step switch
        {
            ElementStep => "[]",
            KeyStep => ".key",
            ValueStep => ".value",
            _ => "." + step,
        }));

    /// <summary>
    /// A value as the target's struct fields by name (consumed), at any depth: struct fields, list elements (a fixed-size
    /// list's taken as a list), map keys and values; a null value (struct, list, map, element) stays null.
    /// </summary>
    private static ExprHandle Align(ExprHandle value, Shape given, Shape target, string[] path, bool inCollection,
        Func<IReadOnlyList<string>, bool, ExprHandle> missing)
    {
        if (Compare(given, target, "", inCollection: false).Kind == Difference.None) return value;
        switch (given, target)
        {
            case ({ Kind: PlDataType.Struct }, { Kind: PlDataType.Struct }):
            {
                var fields = new ExprHandle[target.Fields.Count];
                for (int i = 0; i < fields.Length; i++)
                {
                    (string name, Shape type) = target.Fields[i];
                    string[] here = [.. path, name];
                    int at = given.IndexOf(name);
                    ExprHandle field = at < 0
                        ? missing(here, inCollection)
                        : Align(PolarsWrapper.StructFieldByName(PolarsWrapper.CloneExpr(value), [name]), given.Fields[at].Type, type, here, inCollection, missing);
                    fields[i] = PolarsWrapper.Alias(field, name);
                }
                // Rebuilt field by field, so a null struct is put back explicitly.
                return PolarsWrapper.IfElse(PolarsWrapper.IsNull(value), PolarsWrapper.LitNull(), PolarsWrapper.AsStruct(fields));
            }
            case ({ Element: { } element }, { Element: { } targetElement }):
            {
                ExprHandle list = given.Kind == PlDataType.Array ? PolarsWrapper.ArrayToList(value) : value;
                return PolarsWrapper.ListEval(list, Align(PolarsWrapper.Col(""), element, targetElement, [.. path, ElementStep], inCollection: true, missing));
            }
            case ({ Key: { } key, Value: { } entry }, { Key: { } targetKey, Value: { } targetEntry }):
            {
                // Rebuilt through its entries (a list of key / value structs).
                ExprHandle k = PolarsWrapper.Alias(Align(PolarsWrapper.StructFieldByName(PolarsWrapper.Col(""), ["key"]), key, targetKey, [.. path, KeyStep],
                    inCollection: true, missing), "key");
                ExprHandle v = PolarsWrapper.Alias(Align(PolarsWrapper.StructFieldByName(PolarsWrapper.Col(""), ["value"]), entry, targetEntry, [.. path, ValueStep],
                    inCollection: true, missing), "value");
                return PolarsWrapper.ListToMap(PolarsWrapper.ListEval(PolarsWrapper.MapEntries(value), PolarsWrapper.AsStruct([k, v])));
            }
            default:
                return value;
        }
    }

    /// <summary>
    /// A table's value read by its schema as the struct fields of a schema the merge evolved (consumed): fields added
    /// null, at any depth (inside lists and maps too).
    /// </summary>
    public static ExprHandle Conform(ExprHandle value, Shape given, Shape target) =>
        Compare(given, target, "").Kind == Difference.None ? value : Align(value, given, target, [], inCollection: false, static (_, _) => PolarsWrapper.LitNull());

    /// <summary>A field below a column (a struct's, by name at each step).</summary>
    public static ExprHandle FieldOf(string column, IReadOnlyList<string> path)
    {
        ExprHandle value = PolarsWrapper.Col(column);
        foreach (string name in path) value = PolarsWrapper.StructFieldByName(value, [name]);
        return value;
    }
}
