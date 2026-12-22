using System.Diagnostics.CodeAnalysis;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Seseragi.Files.Json.Reading;

namespace Kaminari.Seseragi.Files.Json;

/// <summary>
/// The columns rows of <typeparamref name="T"/> are written and read as JSON with: <see cref="ArrowRowBuilder{T}"/>'s
/// layout, with GUIDs as strings and dictionaries keyed by strings as objects (as JSON serializers write them).
/// </summary>
internal static class JsonRowSchema<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>
{
    // Both made when asked for, not by the type's initializer, which would wrap the layout's own refusal of T.

    /// <summary>The rows' batches as written: the layout's types, GUID and object columns marked.</summary>
    public static Schema Write => field ??= JsonRowSchema.Of(ArrowRowBuilder<T>.Schema, ArrowRowBuilder<T>.Columns, write: true);

    /// <summary>
    /// The columns read for the rows: GUIDs marked, dictionaries keyed by strings as maps, enums named by strings (names
    /// or numbers, as the rows read them).
    /// </summary>
    public static Schema Read => field ??= JsonRowSchema.Of(ArrowRowBuilder<T>.Schema, ArrowRowBuilder<T>.Columns, write: false);
}

internal static class JsonRowSchema
{
    public static Schema Of(Schema schema, IReadOnlyList<RowNode> columns, bool write) =>
        new([.. schema.FieldsList.Select((f, i) => Field(f, columns[i], write))], schema.Metadata);

    private static Field Field(Field field, RowNode node, bool write)
    {
        if (node.IsGuid) return ArrowFields.Marked(field, field.DataType, JsonColumn.GuidKey);
        switch (field.DataType)
        {
            case MapType map when node.IsMap:
            {
                RowNode entryNode = node.Children[0];
                Field key = Field(map.KeyField, entryNode.Children[0], write), value = Field(map.ValueField, entryNode.Children[1], write);
                if (key.DataType is StringType or LargeStringType or StringViewType)
                    return ArrowFields.Retyped(field, new MapType(key, value, map.KeySorted));
                // Other keys: an array of { "Key": …, "Value": … } objects, as serializers write key / value pairs. Written
                // from the map itself (marked), read as a list of such structs (the rows take it as their dictionary).
                if (write) return ArrowFields.Marked(field, new MapType(key, value, map.KeySorted), JsonColumn.EntriesKey);
                var entries = new StructType([new Field("Key", key.DataType, false, key.Metadata), new Field("Value", value.DataType, true, value.Metadata)]);
                return ArrowFields.Retyped(field, new LargeListType(new Field("item", entries, true)));
            }
            case LargeListType list:
                return ArrowFields.Retyped(field, new LargeListType(Field(list.ValueField, node.Children[0], write)));
            case StructType structType:
                return ArrowFields.Retyped(field, new StructType([.. structType.Fields.Select((f, i) => Field(f, node.Children[i], write))]));
            case DictionaryType when !write && node.EnumType is { } enumType:
                // An enum's names (in any case) or numbers, read as its member names.
                return ArrowFields.Marked(field, StringViewType.Default, JsonColumn.EnumKey, EnumNameColumn.Members(enumType));
            case DictionaryType when !write:
                return ArrowFields.Retyped(field, StringViewType.Default);
            default:
                return field;
        }
    }
}
