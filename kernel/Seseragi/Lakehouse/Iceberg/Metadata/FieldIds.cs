namespace Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

/// <summary>New field ids for a type, in the order Iceberg's Java library gives them.</summary>
internal static class FieldIds
{
    /// <summary>
    /// <paramref name="type"/> with new ids, the next after <paramref name="last"/>, which is raised to the highest given:
    /// every field of a struct is numbered before the types of its fields are entered; a list's element, a map's key then
    /// value, before their types.
    /// </summary>
    /// <param name="type">The type; its ids are ignored.</param>
    /// <param name="last">The last id given.</param>
    /// <param name="optional">
    /// Whether every field, element and value inside is made optional and loses its defaults, as in a column added to a
    /// table that is there; else they stay as they are.
    /// </param>
    public static IcebergType Assign(IcebergType type, ref int last, bool optional)
    {
        switch (type)
        {
            case IcebergStruct s:
                return Assign(s, ref last, optional);
            case IcebergList l:
            {
                int element = ++last;
                return new IcebergList(element, l.ElementRequired && !optional, Assign(l.Element, ref last, optional));
            }
            case IcebergMap m:
            {
                int key = ++last, value = ++last;
                IcebergType keys = Assign(m.Key, ref last, optional);
                return new IcebergMap(key, keys, value, m.ValueRequired && !optional, Assign(m.Value, ref last, optional));
            }
            default:
                return type;
        }
    }

    /// <inheritdoc cref="Assign(IcebergType, ref int, bool)"/>
    public static IcebergStruct Assign(IcebergStruct type, ref int last, bool optional)
    {
        int first = last + 1;
        last += type.Fields.Count;
        var fields = new IcebergField[type.Fields.Count];
        for (int i = 0; i < fields.Length; i++)
        {
            IcebergField f = type.Fields[i] with { Id = first + i, Type = Assign(type.Fields[i].Type, ref last, optional) };
            fields[i] = optional ? f with { Required = false, InitialDefault = null, WriteDefault = null } : f;
        }
        return new IcebergStruct(fields);
    }
}
