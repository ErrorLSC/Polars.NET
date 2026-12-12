using System.Text.Json;
using Kaminari.Sazanami.Json;

namespace Kaminari.Seseragi.Files;

/// <summary>
/// Field ids for files written without them, by their fields' names (Iceberg's name mapping, the table property
/// <c>schema.name-mapping.default</c>): a file field takes the id of the mapped field listing its name at its level
/// (a struct's fields under the struct's entry, a list's element and a map's key and value under the list's or the
/// map's); a field no entry names has no id.
/// </summary>
/// <param name="Fields">The top-level fields' entries.</param>
public sealed record NameMapping(IReadOnlyList<MappedField> Fields)
{
    /// <summary>
    /// The mapping from its JSON (as Iceberg stores it): an array of objects with <c>names</c> (strings),
    /// <c>field-id</c> (optional) and <c>fields</c> (optional, the nested entries).
    /// </summary>
    /// <exception cref="FormatException">The text is not such an array.</exception>
    public static NameMapping Parse(string json)
    {
        ArgumentNullException.ThrowIfNull(json);
        try
        {
            return JsonFields.ReadText(json, static utf8 => new NameMapping(Entries(utf8, JsonFields.Root(utf8), "the mapping")));
        }
        catch (JsonSyntaxException e)
        {
            throw new FormatException($"The name mapping is not valid JSON: {e.Message}", e);
        }

        static MappedField[] Entries(ReadOnlySpan<byte> json, JsonSlot array, string where)
        {
            if (array.Type != JsonTokenType.StartArray) throw new FormatException($"The entries of {where} are not a JSON array.");
            JsonSlot[] items = JsonFields.Items(json, array, where);
            var entries = new MappedField[items.Length];
            for (int i = 0; i < items.Length; i++) entries[i] = Entry(json, items[i], where);
            return entries;
        }

        static MappedField Entry(ReadOnlySpan<byte> json, JsonSlot entry, string where)
        {
            if (entry.Type != JsonTokenType.StartObject) throw new FormatException($"An entry of {where} is not a JSON object.");
            Span<JsonSlot> f = stackalloc JsonSlot[3];
            JsonFields.Collect(json, entry, EntryFields, f, where);
            int? id = null;
            if (f[0].HasValue)
            {
                if (!JsonFields.TryInt32(json, f[0], out int parsed)) throw new FormatException($"An entry of {where} has a field-id that is not an integer.");
                id = parsed;
            }
            if (f[1].Type != JsonTokenType.StartArray) throw new FormatException($"An entry of {where} has no names array.");
            JsonSlot[] nameSlots = JsonFields.Items(json, f[1], where);
            string[] names = new string[nameSlots.Length];
            for (int i = 0; i < names.Length; i++)
            {
                names[i] = nameSlots[i].Type == JsonTokenType.String
                    ? JsonFields.String(json, nameSlots[i], "A name")!
                    : throw new FormatException($"An entry of {where} has a name that is not a string.");
            }
            string here = names.Length > 0 ? $"'{names[0]}'" : where;
            MappedField[]? fields = f[2].HasValue ? Entries(json, f[2], here) : null;
            return new MappedField(id, names, fields);
        }
    }

    private static readonly byte[][] EntryFields = JsonFields.Names("field-id", "names", "fields");
}

/// <summary>An entry of a <see cref="NameMapping"/>.</summary>
/// <param name="FieldId">The id of the fields named so (null: such fields have none).</param>
/// <param name="Names">The names the field had over time (any of them matches).</param>
/// <param name="Fields">The entries of the nested fields (a struct's fields, a list's element, a map's key and value).</param>
public sealed record MappedField(int? FieldId, IReadOnlyList<string> Names, IReadOnlyList<MappedField>? Fields = null);
