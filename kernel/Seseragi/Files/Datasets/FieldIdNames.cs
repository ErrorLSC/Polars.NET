using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;

namespace Kaminari.Seseragi.Files;

/// <summary>
/// A file's Arrow schema renamed to a dataset's names by field id (<see cref="ArrowFieldIds.MetadataKey"/> on the
/// fields at every level), as Parquet datasets' <c>FieldIdProjection</c> renames a file's schema elements: top-level
/// columns and struct fields matched level by level, lists' elements and maps' keys and values gone through (their own
/// names kept), file fields whose id no dataset field has renamed out of reach. Everything after (selection,
/// conversions, missing columns, filters) then works by the dataset's names. A file without any field id takes its ids
/// from the name mapping. Immutable once made: safe on any thread.
/// </summary>
internal sealed class FieldIdNames
{
    /// <summary>A field of the dataset at some level: its name there and its type (whose struct fields are matched below it).</summary>
    private sealed record Target(string Name, IArrowType Type);

    private readonly Dictionary<int, Target> _top;
    private readonly Dictionary<StructType, Dictionary<int, Target>> _structs = new(ReferenceEqualityComparer.Instance);
    private readonly NameMapping? _mapping;

    /// <summary>The prefix of the names of file fields no dataset field matches (no query names them).</summary>
    internal const string Unmatched = "\u001funmatched ";

    /// <param name="schema">The dataset's schema, its fields with their ids.</param>
    /// <param name="mapping">The ids of files without any, by their fields' names; or null.</param>
    /// <param name="exempt">The top-level columns not from files (partition columns, the file path column): no id needed.</param>
    /// <exception cref="ArgumentException">A field without an id, or an id twice.</exception>
    public FieldIdNames(Schema schema, NameMapping? mapping, Func<string, bool> exempt)
    {
        _mapping = mapping;
        HashSet<int> ids = [];
        _top = Level([.. schema.FieldsList.Where(f => !exempt(f.Name))], "");

        Dictionary<int, Target> Level(IReadOnlyList<Field> fields, string parent)
        {
            Dictionary<int, Target> level = [];
            foreach (Field field in fields)
            {
                string path = parent.Length == 0 ? field.Name : $"{parent}.{field.Name}";
                if (ArrowFieldIds.Of(field) is not int id)
                    throw new ArgumentException($"The schema's field '{path}' has no field id ({ArrowFieldIds.MetadataKey}): matching by field id needs one on every column and struct field.", "options");
                if (!ids.Add(id)) throw new ArgumentException($"The schema's field '{path}' has the field id {id}, which another field has too.", "options");
                level[id] = new Target(field.Name, field.DataType);
                if (!Variant(field)) Nested(field.DataType, path); // a variant matches as a whole: its own fields carry no ids
            }
            return level;
        }

        static bool Variant(Field field) => field.Metadata?.GetValueOrDefault("ARROW:extension:name") == Parquet.Reading.VariantReads.ExtensionName;

        void Nested(IArrowType type, string path)
        {
            switch (type)
            {
                case StructType s:
                    _structs[s] = Level(s.Fields, path);
                    break;
                case ListType l:
                    Nested(l.ValueDataType, path + "[]");
                    break;
                case LargeListType l:
                    Nested(l.ValueDataType, path + "[]");
                    break;
                case FixedSizeListType l:
                    Nested(l.ValueDataType, path + "[]");
                    break;
                case MapType m:
                    Nested(m.KeyField.DataType, path + "{key}");
                    Nested(m.ValueField.DataType, path + "{value}");
                    break;
            }
        }
    }

    /// <summary>
    /// <paramref name="file"/> under the dataset's names; null when it has no field id at all and there is no name
    /// mapping (the caller refuses the file in its format's terms).
    /// </summary>
    public Schema? Rename(Schema file)
    {
        bool ids = file.FieldsList.Any(HasIds);
        if (!ids && _mapping is null) return null;
        int unmatched = 0;
        Field[] fields = [.. file.FieldsList.Select(f => Match(f, _top, ids ? null : _mapping!.Fields))];
        return new Schema(fields, file.Metadata);

        // A file field at a level: renamed to the dataset field of its id (from the file, or the mapping), its nested
        // fields matched below; out of reach when no dataset field has its id.
        Field Match(Field field, Dictionary<int, Target> level, IReadOnlyList<MappedField>? mapped)
        {
            MappedField? entry = mapped is null ? null : Find(mapped, field.Name);
            int? id = mapped is null ? ArrowFieldIds.Of(field) : entry?.FieldId;
            if (id is not int found || !level.TryGetValue(found, out Target? target))
                return new Field(Unmatched + unmatched++, field.DataType, field.IsNullable, field.Metadata);
            return new Field(target.Name, Descend(field.DataType, target.Type, mapped is null ? null : entry?.Fields ?? []), field.IsNullable, field.Metadata);
        }

        // Below a matched field: a struct's fields by id; a list's element, a map's key and value gone through.
        IArrowType Descend(IArrowType type, IArrowType target, IReadOnlyList<MappedField>? mapped)
        {
            switch (type)
            {
                case StructType s when target is StructType t && _structs.TryGetValue(t, out Dictionary<int, Target>? level):
                    return new StructType([.. s.Fields.Select(f => Match(f, level, mapped))]);
                case ListType l when ElementType(target) is { } element:
                    return new ListType(Item(l.ValueField, element, Below(mapped, l.ValueField.Name, 0)));
                case LargeListType l when ElementType(target) is { } element:
                    return new LargeListType(Item(l.ValueField, element, Below(mapped, l.ValueField.Name, 0)));
                case FixedSizeListType l when ElementType(target) is { } element:
                    return new FixedSizeListType(Item(l.ValueField, element, Below(mapped, l.ValueField.Name, 0)), l.ListSize);
                case MapType m when target is MapType t:
                    return new MapType(Item(m.KeyField, t.KeyField.DataType, Below(mapped, m.KeyField.Name, 0)),
                        Item(m.ValueField, t.ValueField.DataType, Below(mapped, m.ValueField.Name, 1)), m.KeySorted);
                default:
                    return type;
            }
        }

        // An element, key or value: its name kept, its type renamed.
        Field Item(Field field, IArrowType target, IReadOnlyList<MappedField>? mapped) =>
            new(field.Name, Descend(field.DataType, target, mapped), field.IsNullable, field.Metadata);
    }

    /// <summary>Whether a field or a field below it has an id.</summary>
    private static bool HasIds(Field field) => ArrowFieldIds.Of(field) is not null || field.DataType switch
    {
        StructType s => s.Fields.Any(HasIds),
        ListType l => HasIds(l.ValueField),
        LargeListType l => HasIds(l.ValueField),
        FixedSizeListType l => HasIds(l.ValueField),
        MapType m => HasIds(m.KeyField) || HasIds(m.ValueField),
        _ => false,
    };

    /// <summary>The entries of a list's element or a map's key or value: by the field's name, else by position.</summary>
    private static IReadOnlyList<MappedField>? Below(IReadOnlyList<MappedField>? mapped, string name, int position)
    {
        if (mapped is null) return null;
        MappedField? entry = Find(mapped, name);
        entry ??= mapped.Count == 1 ? mapped[0] : position < mapped.Count ? mapped[position] : null;
        return entry?.Fields ?? [];
    }

    private static MappedField? Find(IReadOnlyList<MappedField> mapped, string name)
    {
        foreach (MappedField entry in mapped)
        {
            foreach (string alias in entry.Names)
            {
                if (alias == name) return entry;
            }
        }
        return null;
    }

    private static IArrowType? ElementType(IArrowType type) => type switch
    {
        ListType l => l.ValueDataType,
        LargeListType l => l.ValueDataType,
        FixedSizeListType l => l.ValueDataType,
        _ => null,
    };
}
