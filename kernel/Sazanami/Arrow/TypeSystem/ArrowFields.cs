using Apache.Arrow;
using Apache.Arrow.Types;

namespace Kaminari.Sazanami.Arrow.TypeSystem;

/// <summary>Fields made from others: another type, a metadata entry set, the rest (name, nullability, metadata) kept.</summary>
internal static class ArrowFields
{
    /// <summary><paramref name="field"/> with <paramref name="type"/>, its name, nullability and metadata kept.</summary>
    public static Field Retyped(Field field, IArrowType type) => new(field.Name, type, field.IsNullable, field.Metadata);

    /// <summary><paramref name="field"/> named <paramref name="name"/>.</summary>
    public static Field Renamed(Field field, string name) => new(name, field.DataType, field.IsNullable, field.Metadata);

    /// <summary>
    /// <paramref name="field"/> with <paramref name="type"/> and the metadata entry <paramref name="key"/> set to
    /// <paramref name="value"/> (a mark: empty by default), its other metadata kept.
    /// </summary>
    public static Field Marked(Field field, IArrowType type, string key, string value = "")
    {
        Dictionary<string, string> metadata = field.HasMetadata ? new(field.Metadata) : [];
        metadata[key] = value;
        return new(field.Name, type, field.IsNullable, metadata);
    }
}
