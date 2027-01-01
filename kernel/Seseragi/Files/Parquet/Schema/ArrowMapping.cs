using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Ipc;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Geo;
using Kaminari.Sazanami.Variants;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Reading;

namespace Kaminari.Seseragi.Files.Parquet.Schema;

/// <summary>A top-level column of the file: its Arrow field, its node, how to read it, and for a flat leaf its value mapping.</summary>
internal sealed record ColumnMapping(Field Field, SchemaNode Node, ReadNode Read, LeafType? Leaf)
{
    /// <summary>Whether the column is one leaf directly under the root (no nesting, no repetition).</summary>
    public bool IsFlat => Leaf is not null;

    /// <summary>Whether every leaf of the column has one entry a row: a flat one, and structs of such. A row read to be dropped then costs what it does in a flat column; a list's may be of any length.</summary>
    public bool HasEntryPerRow { get; } = OnePerRow(Read);

    private static bool OnePerRow(ReadNode node) => node.Kind == ReadKind.Leaf || node.Kind == ReadKind.Struct && node.Children.All(OnePerRow);
}

/// <summary>How a node of the Arrow schema is read.</summary>
/// <remarks>
/// A <see cref="Variant"/> is built as the struct of its Parquet fields (shredded or not) and handed out as
/// <c>struct&lt;metadata, value&gt;</c> (<see cref="VariantReads"/>): its <see cref="ReadNode.BuildType"/> differs from
/// its field's type, and so do its ancestors'.
/// </remarks>
internal enum ReadKind { Leaf, Struct, List, FixedSizeList, Map, Variant }

/// <summary>
/// A node of the Arrow schema with how it is assembled from Dremel levels. Each entry of a leaf (one value, null, or
/// absent element) carries a definition level <c>def</c> and a repetition level <c>rep</c>. An entry makes a slot of
/// this node when <c>rep &lt;= SlotRep</c> and <c>def &gt;= SlotDef</c>; the slot is null when <c>def &lt; NullDef</c>.
/// For lists and maps, an entry is an element when <c>def &gt;= ElementDef</c>, and entries at <c>rep ==
/// ElementRep</c> add elements to the current slot.
/// </summary>
internal sealed class ReadNode
{
    public required Field Field { get; init; }
    public required ReadKind Kind { get; init; }
    public ReadNode[] Children { get; init; } = [];

    /// <summary>For a leaf: its Parquet node and value mapping.</summary>
    public SchemaNode? Leaf { get; init; }

    /// <summary>The Parquet node the Arrow node is read from (a struct's children are its node's, in order); null for a map's entries.</summary>
    public SchemaNode? Node { get; init; }
    public LeafType? LeafType { get; init; }

    public int SlotDef { get; init; }
    public int SlotRep { get; init; }
    public int NullDef { get; init; }
    public int ElementDef { get; init; }
    public int ElementRep { get; init; }

    /// <summary>A map key: a null is an error (Arrow keys are never null).</summary>
    public bool RejectNulls { get; init; }

    /// <summary>
    /// For a <see cref="ReadKind.Variant"/> read for <see cref="ParquetReadOptions.VariantFields"/>: the path whose
    /// values the column is, converted to the type (null: as variants), and the variant column it is taken from; its
    /// children are the leaves the path needs.
    /// </summary>
    public (VariantPath Path, IArrowType? Type, string Column)? Extract { get; init; }

    public int ListSize => (Field.DataType as FixedSizeListType)?.ListSize ?? 0;

    /// <summary>Whether a variant is at or below this node.</summary>
    public bool ContainsVariant => Kind == ReadKind.Variant || Children.Any(static c => c.ContainsVariant);

    /// <summary>
    /// The type the column is assembled in: the field's type, but where variants are, their Parquet fields as they
    /// are (the struct <see cref="VariantReads"/> puts together).
    /// </summary>
    public IArrowType BuildType => field ??= Kind switch
    {
        ReadKind.Leaf => Field.DataType,
        ReadKind.Variant => new StructType([.. Children.Select(BuildField)]),
        _ when !ContainsVariant => Field.DataType,
        ReadKind.Struct => new StructType([.. Children.Select(BuildField)]),
        ReadKind.FixedSizeList => new FixedSizeListType(BuildField(Children[0]), ListSize),
        ReadKind.Map => new MapType(BuildField(Children[0].Children[0]), BuildField(Children[0].Children[1]), ((MapType)Field.DataType).KeySorted),
        _ => new ListType(BuildField(Children[0])),
    };

    private static Field BuildField(ReadNode child) =>
        new(child.Field.Name, child.BuildType, child.Field.IsNullable, child.Field.Metadata);

    /// <summary>The leaves under this node, in column order.</summary>
    public IEnumerable<ReadNode> Leaves() => Kind == ReadKind.Leaf ? [this] : Children.SelectMany(c => c.Leaves());

    /// <summary>The first leaf: its levels define this node's slots.</summary>
    public ReadNode FirstLeaf => Kind == ReadKind.Leaf ? this : Children[0].FirstLeaf;

    /// <summary>This leaf with values of another type.</summary>
    public ReadNode As(Field field, LeafType leaf) => new()
    {
        Field = field, Kind = Kind, Leaf = Leaf, Node = Node, LeafType = leaf, SlotDef = SlotDef, SlotRep = SlotRep, NullDef = NullDef,
        ElementDef = ElementDef, ElementRep = ElementRep, RejectNulls = RejectNulls, Extract = Extract,
    };

    /// <summary>This node with another field and children (and, when given, another <see cref="RejectNulls"/>).</summary>
    public ReadNode With(Field field, ReadNode[] children, bool? rejectNulls = null) => new()
    {
        Field = field, Kind = Kind, Children = children, Leaf = Leaf, Node = Node, LeafType = LeafType, SlotDef = SlotDef, SlotRep = SlotRep,
        NullDef = NullDef, ElementDef = ElementDef, ElementRep = ElementRep, RejectNulls = rejectNulls ?? RejectNulls, Extract = Extract,
    };
}

/// <summary>
/// Maps the Parquet schema tree to an Arrow schema: leaves by <see cref="LeafTypes"/>, groups as structs, lists and
/// maps by the rules of LogicalTypes.md (backward compatibility included), refined by the Arrow schema a writer stored
/// in the <c>ARROW:schema</c> key (time zones, durations, INT96 units, fixed-size lists, dictionary columns, field
/// metadata). Where that schema disagrees with the Parquet types, the Parquet types win, as in pyarrow: a timestamp
/// keeps its stored unit, an unannotated integer its physical width. GEOMETRY and GEOGRAPHY binaries, and the WKB
/// columns a GeoParquet <c>geo</c> key lists, are tagged <c>geoarrow.wkb</c> (see <see cref="GeoColumns"/>): the
/// logical type over the <c>geo</c> key over the stored schema's field metadata.
/// </summary>
internal static class ArrowMapping
{
    public const string ArrowSchemaKey = "ARROW:schema";

    /// <param name="tree">The file's schema tree.</param>
    /// <param name="stored">The Arrow schema the writer stored (see <see cref="StoredArrowSchema"/>), or null.</param>
    /// <param name="options">The options that shape types.</param>
    /// <param name="geo">What the file's key-value metadata says of geospatial columns, or null.</param>
    public static (Apache.Arrow.Schema Schema, ColumnMapping[] Columns) Map(ParquetSchemaTree tree, Apache.Arrow.Schema? stored, ParquetReadOptions options,
        GeoColumns? geo = null)
    {
        var columns = new ColumnMapping[tree.Root.Children.Length];
        for (int i = 0; i < columns.Length; i++)
        {
            SchemaNode node = tree.Root.Children[i];
            Field? hint = stored?.FieldsList.FirstOrDefault(f => f.Name == node.Name);
            ReadNode read = NodeRead(node, hint, options, geo);
            if (read.Kind == ReadKind.Leaf && GeoColumns.Native(node.Element, geo) is null && geo?.GeoParquet(i) is { } wkb && IsBinary(read.Field.DataType))
                read = read.With(GeoTagged(read.Field, wkb), read.Children);
            LeafType? leaf = read.Kind == ReadKind.Leaf ? read.LeafType : null;
            columns[i] = new ColumnMapping(read.Field, node, read, leaf);
        }
        return (new Apache.Arrow.Schema([.. columns.Select(c => c.Field)], null), columns);
    }

    /// <summary>A mapping with the columns of decimals among <paramref name="names"/> in 64 bits (<see cref="ParquetReadOptions.NarrowDecimals"/>).</summary>
    public static (Apache.Arrow.Schema Schema, ColumnMapping[] Columns) Narrowed((Apache.Arrow.Schema Schema, ColumnMapping[] Columns) mapped, IReadOnlyCollection<string>? names)
    {
        if (names is null || !mapped.Columns.Any(c => c.Leaf is not null && names.Contains(c.Field.Name) && Narrowed(c.Field.DataType) is not null)) return mapped;
        ColumnMapping[] columns = [.. mapped.Columns.Select(c =>
        {
            if (c.Leaf is null || !names.Contains(c.Field.Name) || Narrowed(c.Field.DataType) is not { } type) return c;
            Field field = ArrowFields.Retyped(c.Field, type);
            LeafType leaf = c.Leaf with { ArrowType = type };
            return c with { Field = field, Read = c.Read.As(field, leaf), Leaf = leaf };
        })];
        return (new Apache.Arrow.Schema([.. columns.Select(static c => c.Field)], mapped.Schema.Metadata), columns);
    }

    /// <summary>A schema with the decimals among <paramref name="names"/> in 64 bits, as <see cref="Narrowed(ValueTuple{Apache.Arrow.Schema, ColumnMapping[]}, IReadOnlyCollection{string})"/> reads them.</summary>
    public static Apache.Arrow.Schema Narrowed(Apache.Arrow.Schema schema, IReadOnlyCollection<string>? names) => names is null ? schema
        : new([.. schema.FieldsList.Select(f => names.Contains(f.Name) && Narrowed(f.DataType) is { } type ? ArrowFields.Retyped(f, type) : f)], schema.Metadata);

    /// <summary>A decimal type of 128 bits in 64, where its digits fit; null for any other type.</summary>
    public static Decimal64Type? Narrowed(IArrowType type) => type is Decimal128Type { Precision: <= 18 } d ? new(d.Precision, d.Scale) : null;

    /// <summary>
    /// The Arrow schema stored by the writer, or null (absent or unreadable: it only refines the mapping). The message is
    /// read by the IPC codec, which checks every FlatBuffer position and refuses what it does not know.
    /// </summary>
    public static Apache.Arrow.Schema? StoredArrowSchema(string? encoded)
    {
        if (string.IsNullOrEmpty(encoded)) return null;
        try
        {
            return IpcSchemaMessage.TryRead(Convert.FromBase64String(encoded));
        }
        catch (FormatException)
        {
            return null; // not base64
        }
    }

    // ------------------------------------------------------------------
    // Leaves
    // ------------------------------------------------------------------

    private static LeafType Leaf(SchemaNode node, Field? hint, ParquetReadOptions options)
    {
        LeafType leaf = Hinted(node, hint, options);
        return !options.ViewTypes || leaf.Dictionary ? leaf : leaf.ArrowType switch
        {
            StringType => leaf with { ArrowType = StringViewType.Default },
            BinaryType => leaf with { ArrowType = BinaryViewType.Default },
            _ => leaf,
        };
    }

    private static LeafType Hinted(SchemaNode node, Field? hint, ParquetReadOptions options)
    {
        LeafType leaf = LeafTypes.Resolve(node.Element, options);
        if (hint is null) return leaf;
        return (leaf.Kind, leaf.ArrowType, hint.DataType) switch
        {
            // The unit stays Parquet's (as pyarrow reads it): a writer that stored seconds as milliseconds, or nanoseconds
            // in format 1.0 as microseconds, gets back what the file holds.
            (ValueKind.Int64 or ValueKind.FlbaTimestamp, TimestampType ours, TimestampType theirs) =>
                leaf with { ArrowType = new TimestampType(ours.Unit, Zone(ours, theirs)) },
            // INT96 has no unit or zone of its own: the stored schema gives them (the read options otherwise).
            (ValueKind.Int96Timestamp, _, TimestampType theirs) => leaf with { ArrowType = new TimestampType(theirs.Unit, theirs.Timezone), Unit = theirs.Unit },
            (ValueKind.Int64, Int64Type, DurationType duration) => leaf with { ArrowType = duration },
            (ValueKind.Utf8 or ValueKind.Binary, _, DictionaryType { ValueType: StringType or LargeStringType or BinaryType or LargeBinaryType }) =>
                leaf with { ArrowType = new DictionaryType(Int32Type.Default, leaf.ArrowType, false), Dictionary = true },
            _ => leaf,
        };
    }

    /// <summary>
    /// The zone of a timestamp: the stored schema names the zone of a UTC-adjusted value; it cannot make a local
    /// value an instant or an instant local (Parquet's isAdjustedToUTC decides that).
    /// </summary>
    private static string? Zone(TimestampType ours, TimestampType theirs) =>
        ours.Timezone is not null && !string.IsNullOrEmpty(theirs.Timezone) ? theirs.Timezone : ours.Timezone;

    // ------------------------------------------------------------------
    // Nodes: leaves, structs, lists, maps, with their level rules
    // ------------------------------------------------------------------

    /// <summary>The definition level at which the nearest repeated ancestor's element exists (0 without one).</summary>
    private static int AncestorDef(SchemaNode node)
    {
        for (SchemaNode? p = node.Parent; p is not null; p = p.Parent)
        {
            if (p.Repetition == FieldRepetition.Repeated && p.Parent is not null) return p.MaxDefinition;
        }
        return 0;
    }

    /// <summary>Any node; a repeated node outside a LIST or MAP is a required list of required elements.</summary>
    private static ReadNode NodeRead(SchemaNode node, Field? hint, ParquetReadOptions options, GeoColumns? geo)
    {
        if (node.Repetition == FieldRepetition.Repeated)
        {
            ReadNode element = TypeRead(node, node.Name, hint is { DataType: ListType l } ? l.ValueField : null, options, geo, asElement: true, nullable: false);
            int ancestor = AncestorDef(node);
            return new ReadNode
            {
                Field = MakeField(node.Name, new ListType(element.Field), false, node, hint),
                Kind = ReadKind.List,
                Node = node,
                Children = [element],
                SlotDef = ancestor, SlotRep = node.MaxRepetition - 1, NullDef = ancestor,
                ElementDef = node.MaxDefinition, ElementRep = node.MaxRepetition,
            };
        }
        return TypeRead(node, node.Name, hint, options, geo, asElement: false, nullable: node.Repetition != FieldRepetition.Required);
    }

    /// <summary>
    /// A node read once: a leaf, a list or map when annotated so, else a struct. As a list element (a repeated node
    /// standing for the element itself), its slots are the entries where the element exists, never null.
    /// </summary>
    private static ReadNode TypeRead(SchemaNode node, string name, Field? hint, ParquetReadOptions options, GeoColumns? geo, bool asElement, bool nullable)
    {
        int slotDef = asElement ? node.MaxDefinition : AncestorDef(node);
        int nullDef = node.MaxDefinition;
        if (node.IsLeaf)
        {
            LeafType leaf = Leaf(node, hint, options);
            Field leafField = MakeField(name, leaf.ArrowType, nullable, node, hint);
            if (GeoColumns.Native(node.Element, geo) is { } wkb && IsBinary(leaf.ArrowType)) leafField = GeoTagged(leafField, wkb);
            return new ReadNode
            {
                Field = leafField,
                Kind = ReadKind.Leaf, Leaf = node, Node = node, LeafType = leaf,
                SlotDef = slotDef, SlotRep = node.MaxRepetition, NullDef = nullDef,
            };
        }
        SchemaElement e = node.Element;
        if (e.LogicalType?.Kind == LogicalTypeKind.Variant) return VariantRead(node, name, hint, options, geo, slotDef, nullDef, nullable);
        bool isList = e.LogicalType?.Kind is LogicalTypeKind.List or LogicalTypeKind.FiniteVector
                      || (e.LogicalType is null && e.ConvertedType == ConvertedType.List);
        bool isMap = e.LogicalType?.Kind == LogicalTypeKind.Map
                     || (e.LogicalType is null && e.ConvertedType == ConvertedType.Map)
                     || (e.ConvertedType == ConvertedType.MapKeyValue && node.Parent?.Element.ConvertedType != ConvertedType.Map);
        if (isList && ListRead(node, name, hint, options, geo, slotDef, nullDef, nullable) is { } list) return list;
        if (isMap && MapRead(node, name, hint, options, geo, slotDef, nullDef, nullable) is { } map) return map;

        if (node.Children.Length == 0)
            throw new ParquetFormatException($"The Parquet group '{string.Join('.', node.Path)}' has no fields, which an Arrow struct cannot hold.");
        var hints = hint?.DataType as StructType;
        ReadNode[] children = [.. node.Children.Select(c => NodeRead(c, hints?.Fields.FirstOrDefault(f => f.Name == c.Name), options, geo))];
        Field field = MakeField(name, new StructType([.. children.Select(c => c.Field)]), nullable, node, hint);
        return new ReadNode
        {
            Field = field, Kind = ReadKind.Struct, Children = children, Node = node,
            SlotDef = slotDef, SlotRep = node.MaxRepetition, NullDef = nullDef,
        };
    }

    /// <summary>
    /// A VARIANT-annotated group: its fields read as they are (binaries whatever the options say of them), checked
    /// against the Variant layout (<see cref="VariantReads.Check"/>), handed out as <c>struct&lt;metadata, value&gt;</c>
    /// tagged <c>arrow.parquet.variant</c>.
    /// </summary>
    private static ReadNode VariantRead(SchemaNode node, string name, Field? hint, ParquetReadOptions options, GeoColumns? geo, int slotDef, int nullDef, bool nullable)
    {
        VariantReads.Check(node);
        ParquetReadOptions binaries = options.BinaryAsString ? options with { BinaryAsString = false } : options;
        ReadNode[] children = [.. node.Children.Select(c => NodeRead(c, null, binaries, geo))];
        IArrowType binary = options.ViewTypes ? BinaryViewType.Default : BinaryType.Default;
        var type = new StructType([new Field("metadata", binary, false), new Field("value", binary, false)]);
        Field made = MakeField(name, type, nullable, node, hint);
        Field field = ArrowFields.Marked(made, made.DataType, "ARROW:extension:name", VariantReads.ExtensionName);
        var read = new ReadNode
        {
            Field = field, Kind = ReadKind.Variant, Children = children, Node = node,
            SlotDef = slotDef, SlotRep = node.MaxRepetition, NullDef = nullDef,
        };
        VariantReads.CheckArrow(read); // the shredded types, as the reassembly takes them
        return read;
    }

    /// <summary>A LIST-annotated group: its single repeated child, read by the backward-compatibility rules.</summary>
    private static ReadNode? ListRead(SchemaNode node, string name, Field? hint, ParquetReadOptions options, GeoColumns? geo, int slotDef, int nullDef, bool nullable)
    {
        if (node.Children is not [{ Repetition: FieldRepetition.Repeated } repeated]) return null; // not a list after all: a struct
        Field? elementHint = hint?.DataType switch
        {
            ListType l => l.ValueField,
            FixedSizeListType f => f.ValueField,
            _ => null,
        };
        ReadNode element;
        if (repeated.IsLeaf
            || repeated.Children.Length != 1                                                 // rule 2 (and empty groups)
            || repeated.Children is [{ Repetition: FieldRepetition.Repeated }]               // rule 3
            || repeated.Name == "array" || repeated.Name == node.Name + "_tuple")            // rule 4
            element = TypeRead(repeated, repeated.Name, elementHint, options, geo, asElement: true, nullable: false); // rule 1 for a leaf
        else
            element = NodeRead(repeated.Children[0], elementHint, options, geo);             // rule 5: three levels

        int size = node.Element.LogicalType is { Kind: LogicalTypeKind.FiniteVector, NumElements: > 0 } vector ? vector.NumElements
            : hint?.DataType is FixedSizeListType fixedSize ? fixedSize.ListSize : 0;
        // Fixed-size lists hold a placeholder per item of a null slot: read so when the items are leaves.
        bool fixedSizeList = size > 0 && element.Kind == ReadKind.Leaf;
        IArrowType type = fixedSizeList ? new FixedSizeListType(element.Field, size) : new ListType(element.Field);
        return new ReadNode
        {
            Field = MakeField(name, type, nullable, node, hint),
            Kind = fixedSizeList ? ReadKind.FixedSizeList : ReadKind.List,
            Node = node,
            Children = [element],
            SlotDef = slotDef, SlotRep = node.MaxRepetition, NullDef = nullDef,
            ElementDef = repeated.MaxDefinition, ElementRep = repeated.MaxRepetition,
        };
    }

    /// <summary>A MAP-annotated group: one repeated group of a key and, optionally, a value (by position).</summary>
    private static ReadNode? MapRead(SchemaNode node, string name, Field? hint, ParquetReadOptions options, GeoColumns? geo, int slotDef, int nullDef, bool nullable)
    {
        if (node.Children is not [{ Repetition: FieldRepetition.Repeated, IsLeaf: false } keyValue] || keyValue.Children.Length is < 1 or > 2) return null;
        if (keyValue.Children[0].Repetition == FieldRepetition.Repeated) return null;
        var hints = hint?.DataType as MapType;
        SchemaNode keyNode = keyValue.Children[0];
        ReadNode key = TypeRead(keyNode, "key", hints?.KeyField, options, geo, asElement: false, nullable: false);
        key = key.With(key.Field, key.Children, rejectNulls: key.Kind == ReadKind.Leaf);
        if (keyValue.Children.Length == 1)
        {
            // A map without values is the list of its keys (LogicalTypes.md allows a set of keys; Arrow C++ reads it so).
            ReadNode keys = key.With(Renamed(key.Field, keyNode.Name), key.Children);
            return new ReadNode
            {
                Field = MakeField(name, new ListType(keys.Field), nullable, node, hint),
                Kind = ReadKind.List, Children = [keys], Node = node,
                SlotDef = slotDef, SlotRep = node.MaxRepetition, NullDef = nullDef,
                ElementDef = keyValue.MaxDefinition, ElementRep = keyValue.MaxRepetition,
            };
        }
        ReadNode value = NodeRead(keyValue.Children[1], hints?.ValueField, options, geo);
        value = value.With(Renamed(value.Field, "value"), value.Children);
        var mapType = new MapType(key.Field, value.Field, hints?.KeySorted ?? false);
        var entries = new ReadNode
        {
            Field = new Field("entries", mapType.KeyValueType, false),
            Kind = ReadKind.Struct, Children = [key, value],
            SlotDef = keyValue.MaxDefinition, SlotRep = keyValue.MaxRepetition, NullDef = keyValue.MaxDefinition,
        };
        return new ReadNode
        {
            Field = MakeField(name, mapType, nullable, node, hint),
            Kind = ReadKind.Map, Children = [entries], Node = node,
            SlotDef = slotDef, SlotRep = node.MaxRepetition, NullDef = nullDef,
            ElementDef = keyValue.MaxDefinition, ElementRep = keyValue.MaxRepetition,
        };
    }

    // ------------------------------------------------------------------
    // Projection by path
    // ------------------------------------------------------------------

    /// <summary>
    /// The node with only the struct fields on <paramref name="paths"/> (relative to it; an empty path takes the
    /// whole node). Lists are traversed (paths name the element's fields), maps by <c>key</c> and <c>value</c>.
    /// </summary>
    /// <exception cref="ArgumentException">A path names a field the node does not have.</exception>
    public static ReadNode Prune(ReadNode node, IReadOnlyList<string[]> paths, string where)
    {
        if (paths.Count == 0 || paths.Any(p => p.Length == 0)) return node;
        switch (node.Kind)
        {
            case ReadKind.Struct:
            {
                List<ReadNode> kept = [];
                foreach (ReadNode child in node.Children)
                {
                    string[][] below = [.. paths.Where(p => p[0] == child.Field.Name).Select(p => p[1..])];
                    if (below.Length > 0) kept.Add(Prune(child, below, $"{where}.{child.Field.Name}"));
                }
                foreach (string[] p in paths)
                {
                    if (!node.Children.Any(c => c.Field.Name == p[0])) throw new ArgumentException($"'{where}' has no field '{p[0]}'.");
                }
                return node.With(ArrowFields.Retyped(node.Field, new StructType([.. kept.Select(k => k.Field)])), [.. kept]);
            }
            case ReadKind.List or ReadKind.FixedSizeList:
            {
                ReadNode element = Prune(node.Children[0], paths, where);
                IArrowType type = node.Kind == ReadKind.List ? new ListType(element.Field) : new FixedSizeListType(element.Field, node.ListSize);
                return node.With(ArrowFields.Retyped(node.Field, type), [element]);
            }
            case ReadKind.Map:
            {
                ReadNode entries = node.Children[0];
                ReadNode key = entries.Children[0], value = entries.Children[1];
                foreach (string[] p in paths)
                {
                    if (p[0] is not ("key" or "value")) throw new ArgumentException($"'{where}' is a map: paths go through 'key' or 'value', not '{p[0]}'.");
                }
                string[][] valuePaths = [.. paths.Where(p => p[0] == "value").Select(p => p[1..])];
                if (valuePaths.Length > 0) value = Prune(value, valuePaths, $"{where}.value");
                var type = new MapType(key.Field, value.Field, ((MapType)node.Field.DataType).KeySorted);
                ReadNode newEntries = entries.With(new Field("entries", type.KeyValueType, false), [key, value]);
                return node.With(ArrowFields.Retyped(node.Field, type), [newEntries]);
            }
            case ReadKind.Variant:
                throw new ArgumentException($"'{where}' is a variant: its fields cannot be selected (select the whole column).");
            default:
                throw new ArgumentException($"'{where}' is not a struct, list or map: no field below it can be selected.");
        }
    }

    private static Field Renamed(Field f, string name) => new(name, f.DataType, f.IsNullable, f.Metadata);

    /// <summary>A binary storage type <c>geoarrow.wkb</c> may extend.</summary>
    private static bool IsBinary(IArrowType type) => type.TypeId is ArrowTypeId.Binary or ArrowTypeId.LargeBinary or ArrowTypeId.BinaryView;

    /// <summary>The field tagged <c>geoarrow.wkb</c> with this metadata (replacing what the stored schema gave).</summary>
    private static Field GeoTagged(Field f, string metadata) =>
        ArrowFields.Marked(ArrowFields.Marked(f, f.DataType, GeoArrowWkb.NameKey, GeoArrowWkb.ExtensionName), f.DataType, GeoArrowWkb.MetadataKey, metadata);

    // ------------------------------------------------------------------

    /// <summary>A field with the node's field id and the stored schema's field metadata.</summary>
    private static Field MakeField(string name, IArrowType type, bool nullable, SchemaNode node, Field? hint)
    {
        Dictionary<string, string>? metadata = null;
        if (hint?.Metadata is { Count: > 0 } stored)
        {
            metadata = new(StringComparer.Ordinal);
            foreach (var (k, v) in stored) metadata[k] = v;
        }
        if (node.Element.FieldId is int id) (metadata ??= new(StringComparer.Ordinal))[ArrowFieldIds.MetadataKey] = id.ToString(CultureInfo.InvariantCulture);
        return new Field(name, type, nullable, metadata);
    }
}
