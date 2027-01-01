namespace Kaminari.Seseragi.Lakehouse.Delta.Schema;

/// <summary>The schema of data that goes into a table, said as the table says it, before the two are compared (<see cref="SchemaEvolution"/>).</summary>
internal static class TableSpelling
{
    /// <summary>
    /// The data's schema with its column and field names spelled as the table spells them, at any depth (Spark's
    /// normalizeColumnNames: names match without regard to case); names the table lacks stay as they are.
    /// </summary>
    /// <param name="data">The data's schema.</param>
    /// <param name="table">The table's schema.</param>
    /// <param name="holder">What has the data, as the refusal names it.</param>
    /// <exception cref="DeltaException">Two columns or fields of one struct differ only in case.</exception>
    public static StructType WithTableNames(StructType data, StructType table, string holder = "The data")
    {
        return (StructType)Named(data, table, null);

        DeltaType Named(DeltaType data, DeltaType table, string? path)
        {
            switch (data, table)
            {
                case (StructType fields, StructType tableFields):
                    if (fields.Fields.GroupBy(f => f.Name, StringComparer.OrdinalIgnoreCase).FirstOrDefault(g => g.Count() > 1) is { } twins)
                        throw new DeltaException(
                            $"{holder} has the columns {string.Join(" and ", twins.Select(f => Shown(f.Name)))}, which differ only in case: Delta matches "
                            + "column names without regard to case; rename one of them.");
                    return new StructType([.. fields.Fields.Select(f => tableFields.FieldInAnyCase(f.Name) is { } t
                        ? new StructField { Name = t.Name, Type = Named(f.Type, t.Type, Path(t.Name)), Nullable = f.Nullable, Metadata = f.Metadata, JsonMetadataKeys = f.JsonMetadataKeys }
                        : f)]);
                case (ArrayType array, ArrayType tableArray):
                    return new ArrayType(Named(array.ElementType, tableArray.ElementType, path), array.ContainsNull);
                case (MapType map, MapType tableMap):
                    return new MapType(Named(map.KeyType, tableMap.KeyType, path), Named(map.ValueType, tableMap.ValueType, path), map.ValueContainsNull);
                default:
                    return data;
            }

            string Path(string name) => path is null ? name : $"{path}.{name}";
            string Shown(string name) => $"'{Path(name)}'";
        }
    }

    /// <summary>
    /// The data's schema with maps where the table has them: where the table has a map (at any depth) and the data a
    /// list of two-field structs (how data without a map type holds one), the data's is taken as a map of the fields'
    /// types (by position, whatever their names); the data's own maps are looked into. Other types are left as they
    /// are, for the schema check to judge.
    /// </summary>
    public static StructType WithTableMaps(StructType data, StructType table) => (StructType)Shaped(data, table);

    private static DeltaType Shaped(DeltaType data, DeltaType table) => (data, table) switch
    {
        (ArrayType { ElementType: StructType { Fields.Count: 2 } entry }, MapType map) =>
            new MapType(Shaped(entry.Fields[0].Type, map.KeyType), Shaped(entry.Fields[1].Type, map.ValueType), map.ValueContainsNull),
        (MapType dataMap, MapType map) =>
            new MapType(Shaped(dataMap.KeyType, map.KeyType), Shaped(dataMap.ValueType, map.ValueType), dataMap.ValueContainsNull),
        (ArrayType array, ArrayType tableArray) => new ArrayType(Shaped(array.ElementType, tableArray.ElementType), array.ContainsNull),
        (StructType fields, StructType tableFields) => new StructType([.. fields.Fields.Select(f => tableFields.Field(f.Name) is { } t
            ? new StructField { Name = f.Name, Type = Shaped(f.Type, t.Type), Nullable = f.Nullable, Metadata = f.Metadata, JsonMetadataKeys = f.JsonMetadataKeys }
            : f)]),
        _ => data,
    };
}
