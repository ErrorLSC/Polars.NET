using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Variants;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Schema;

namespace Kaminari.Seseragi.Files.Parquet.Reading;

/// <summary>
/// VARIANT columns: their Parquet layout checked against the Variant shredding specification when the schema is
/// mapped, and each column assembled as its Parquet fields put together after export
/// (<see cref="VariantShredding.UnshredValues"/>) into <c>struct&lt;metadata, value&gt;</c>: the validity and the
/// metadata of the struct read are kept as they are, the <c>value</c> of an unshredded variant too.
/// </summary>
internal static class VariantReads
{
    /// <summary>Arrow's canonical extension name of a Parquet variant.</summary>
    public const string ExtensionName = "arrow.parquet.variant";

    /// <summary>
    /// Checks the Parquet layout of a VARIANT group: a required binary <c>metadata</c>; a binary <c>value</c>
    /// (required when nothing is shredded, or left out); a <c>typed_value</c> of a shredding type of the specification
    /// (by physical and logical type), a LIST of element groups or a group of field groups; nothing else.
    /// </summary>
    /// <exception cref="ParquetFormatException">The first problem, and where.</exception>
    public static void Check(SchemaNode variant)
    {
        string where = string.Join('.', variant.Path);
        SchemaNode? metadata = Child(variant, "metadata");
        if (metadata is null || !metadata.IsLeaf || metadata.Element.Type != ParquetType.ByteArray || metadata.Repetition != FieldRepetition.Required)
            throw Bad(where, "has no required binary 'metadata'");
        Pair(variant, where, top: true);
    }

    /// <summary>Checks a group of <c>value</c> and <c>typed_value</c> (the variant itself, an object field, an array element).</summary>
    private static void Pair(SchemaNode group, string where, bool top)
    {
        foreach (SchemaNode child in group.Children)
        {
            if (child.Name is "value" or "typed_value" || top && child.Name == "metadata") continue;
            throw Bad(where, $"has a field '{child.Name}' the Variant layout does not define");
        }
        SchemaNode? value = Child(group, "value"), typed = Child(group, "typed_value");
        if (value is not null && (!value.IsLeaf || value.Element.Type != ParquetType.ByteArray || value.Element.LogicalType is not null || value.Element.ConvertedType is not null))
            throw Bad(where, "has a 'value' that is no plain binary");
        if (typed is not null) Typed(typed, $"{where}.typed_value");
    }

    private static void Typed(SchemaNode typed, string where)
    {
        SchemaElement e = typed.Element;
        if (!typed.IsLeaf)
        {
            if (e.LogicalType?.Kind == LogicalTypeKind.List || e.LogicalType is null && e.ConvertedType == ConvertedType.List)
            {
                // A 3-level list: repeated group list { required group element { value, typed_value } }.
                if (typed.Children is not [{ Repetition: FieldRepetition.Repeated, IsLeaf: false } repeated] || repeated.Children is not [{ IsLeaf: false } element])
                    throw Bad(where, "is a LIST, but not of a repeated group holding one element group");
                Pair(element, $"{where}.element", top: false);
                return;
            }
            if (e.LogicalType is not null || e.ConvertedType is not null) throw Bad(where, "is an annotated group other than a LIST");
            foreach (SchemaNode field in typed.Children)
            {
                if (field.IsLeaf || field.Repetition == FieldRepetition.Repeated) throw Bad($"{where}.{field.Name}", "is a shredded field but no group of 'value' and 'typed_value'");
                Pair(field, $"{where}.{field.Name}", top: false);
            }
            return;
        }
        if (typed.Repetition == FieldRepetition.Repeated) throw Bad(where, "is repeated");
        LogicalType? logical = e.LogicalType;
        bool allowed = (e.Type, logical?.Kind) switch
        {
            (ParquetType.Boolean, null) => true,
            (ParquetType.Int32, null) => e.ConvertedType is null or ConvertedType.Int8 or ConvertedType.Int16 or ConvertedType.Int32 or ConvertedType.Decimal or ConvertedType.Date,
            (ParquetType.Int32, LogicalTypeKind.Integer) => logical!.IsSigned && logical.BitWidth <= 32,
            (ParquetType.Int32, LogicalTypeKind.Decimal or LogicalTypeKind.Date) => true,
            (ParquetType.Int64, null) => e.ConvertedType is null or ConvertedType.Int64 or ConvertedType.Decimal or ConvertedType.TimeMicros or ConvertedType.TimestampMicros,
            (ParquetType.Int64, LogicalTypeKind.Integer) => logical!.IsSigned && logical.BitWidth == 64,
            (ParquetType.Int64, LogicalTypeKind.Decimal) => true,
            (ParquetType.Int64, LogicalTypeKind.Time) => logical!.Unit == ParquetTimeUnit.Micros,
            (ParquetType.Int64, LogicalTypeKind.Timestamp) => logical!.Unit is ParquetTimeUnit.Micros or ParquetTimeUnit.Nanos,
            (ParquetType.Float or ParquetType.Double, null) => e.ConvertedType is null,
            (ParquetType.ByteArray, null) => e.ConvertedType is null or ConvertedType.Utf8 or ConvertedType.Decimal,
            (ParquetType.ByteArray, LogicalTypeKind.String or LogicalTypeKind.Decimal) => true,
            (ParquetType.FixedLenByteArray, LogicalTypeKind.Uuid) => e.TypeLength == 16,
            (ParquetType.FixedLenByteArray, LogicalTypeKind.Decimal) => true,
            (ParquetType.FixedLenByteArray, null) => e.ConvertedType == ConvertedType.Decimal,
            _ => false,
        };
        if (!allowed) throw Bad(where, $"is {Describe(e)}, which is not a type Variant values are shredded as");
    }

    /// <summary>Checks the Arrow types the variant's fields read as against what the reassembly takes (decimal digits, units).</summary>
    /// <exception cref="ParquetFormatException">The first problem.</exception>
    public static void CheckArrow(ReadNode variant)
    {
        try
        {
            VariantShredding.CheckLayout((StructType)variant.BuildType);
        }
        catch (ArgumentException e)
        {
            throw new ParquetFormatException($"The variant '{string.Join('.', variant.Node!.Path)}' {e.Message}", e);
        }
    }

    private static string Describe(SchemaElement e) =>
        e.LogicalType is { } logical ? $"{e.Type} annotated {logical.Kind}{(logical.Kind == LogicalTypeKind.Integer ? $"({logical.BitWidth}, {(logical.IsSigned ? "signed" : "unsigned")})" : "")}"
        : e.ConvertedType is { } converted ? $"{e.Type} annotated {converted}"
        : e.Type == ParquetType.FixedLenByteArray ? $"FIXED_LEN_BYTE_ARRAY({e.TypeLength})" : $"{e.Type}";

    private static SchemaNode? Child(SchemaNode group, string name) => System.Array.Find(group.Children, c => c.Name == name);

    private static ParquetFormatException Bad(string where, string what) => new($"The variant '{where}' {what}.");

    // ---- values taken out ------------------------------------------------------------------------------------------

    /// <summary>The path of a <see cref="VariantField"/> and the column of its values: of its type, or variants (nullable).</summary>
    /// <exception cref="ArgumentException">The path does not parse, or the type is not one variants convert to.</exception>
    public static (VariantPath Path, Field Field) Output(VariantField f, bool views)
    {
        VariantPath path;
        try
        {
            path = VariantPath.Parse(f.Path);
        }
        catch (FormatException e)
        {
            throw new ArgumentException($"VariantFields '{f.Name}': {e.Message}", "fields", e);
        }
        if (f.Type is { } type)
        {
            VariantGet.CheckType(type);
            return (path, new Field(f.Name, type, true));
        }
        IArrowType binary = views ? BinaryViewType.Default : BinaryType.Default;
        return (path, new Field(f.Name, new StructType([new Field("metadata", binary, false), new Field("value", binary, false)]), true,
            [new KeyValuePair<string, string>("ARROW:extension:name", ExtensionName)]));
    }

    /// <summary>The columns of <see cref="ParquetReadOptions.VariantFields"/>, each a variant read pruned to its path's leaves.</summary>
    /// <exception cref="ArgumentException">A column is no top-level VARIANT, a name is taken, a path does not parse, or a type does not convert.</exception>
    public static IEnumerable<ColumnMapping> Extractions(ColumnMapping[] all, ColumnMapping[] selected, IReadOnlyList<VariantField> fields, bool views)
    {
        HashSet<string> names = new(selected.Select(static c => c.Field.Name), StringComparer.Ordinal);
        foreach (VariantField f in fields)
        {
            ArgumentNullException.ThrowIfNull(f);
            ColumnMapping column = System.Array.Find(all, c => c.Field.Name == f.Column)
                ?? throw new ArgumentException($"VariantFields: the file has no top-level column '{f.Column}'.", nameof(fields));
            if (column.Read.Kind != ReadKind.Variant) throw new ArgumentException($"VariantFields: '{f.Column}' is not a VARIANT column.", nameof(fields));
            if (!names.Add(f.Name)) throw new ArgumentException($"VariantFields: the name '{f.Name}' is taken by another column.", nameof(fields));
            var (path, field) = Output(f, views);
            ReadNode read = column.Read;
            ReadNode? pruned = Pruned(read, path, 0, top: true);
            var node = new ReadNode
            {
                Field = field, Kind = ReadKind.Variant, Children = pruned!.Children, Node = read.Node, SlotDef = read.SlotDef, SlotRep = read.SlotRep,
                NullDef = read.NullDef, Extract = (path, f.Type, f.Column),
            };
            yield return new ColumnMapping(field, column.Node, node, null);
        }
    }

    /// <summary>
    /// A value / typed value group with only what the path from step <paramref name="k"/> needs (null: nothing, the
    /// path cannot go on here): the whole group where the path ends; else through a shredded field (no value: a
    /// shredded field is never in it) or a shredded array's elements (no value: arrays are never there), else the
    /// value alone (the path goes on in its bytes). The top group keeps its metadata.
    /// </summary>
    /// <remarks>Every node returned is new: leaves are read once per column (the variant may be selected too).</remarks>
    private static ReadNode? Pruned(ReadNode group, VariantPath path, int k, bool top)
    {
        if (k == path.Steps.Count) return Copy(group);
        ReadNode? metadata = top ? System.Array.Find(group.Children, static c => c.Field.Name == "metadata") : null;
        ReadNode? value = System.Array.Find(group.Children, static c => c.Field.Name == "value");
        ReadNode? typed = System.Array.Find(group.Children, static c => c.Field.Name == "typed_value");
        VariantPathStep step = path.Steps[k];
        ReadNode? kept = null;
        bool needValue = true;
        if (typed is { Kind: ReadKind.Struct } obj && !step.IsIndex && System.Array.Find(obj.Children, c => c.Field.Name == step.Name) is { } field)
        {
            needValue = false;
            if (Pruned(field, path, k + 1, top: false) is { } below)
                kept = obj.With(Retyped(obj.Field, [Field(below)]), [below]);
        }
        else if (typed is { Kind: ReadKind.List } list && step.IsIndex)
        {
            needValue = false;
            if (Pruned(list.Children[0], path, k + 1, top: false) is { } element)
                kept = list.With(Retyped(list.Field, [Field(element)]), [element]);
        }
        // A value read beside an object's shredded fields: one field kept (its cheapest column) to tell whether the
        // object's typed value is null, where a value that is an object is refused.
        if (needValue && value is not null && typed is { Kind: ReadKind.Struct, Children: [var first, ..] } shredded)
        {
            ReadNode probe = Presence(first);
            kept = shredded.With(Retyped(shredded.Field, [probe.Field]), [probe]);
        }
        ReadNode?[] candidates = [metadata is null ? null : Copy(metadata), needValue && value is not null ? Copy(value) : null, kept];
        ReadNode[] children = [.. candidates.OfType<ReadNode>()];
        if (!top && children.Length == 0) return null; // the path cannot go on here
        return group.With(Retyped(group.Field, [.. children.Select(Field)]), children);

        static Field Field(ReadNode n) => n.Field;

        static ReadNode Copy(ReadNode n) => n.With(n.Field, [.. n.Children.Select(Copy)]);

        // A shredded field read only for its presence: its value column when it has one (mostly nulls), else all of it.
        static ReadNode Presence(ReadNode field) =>
            System.Array.Find(field.Children, static c => c.Field.Name == "value") is { } v
                ? field.With(Retyped(field.Field, [v.Field]), [Copy(v)])
                : Copy(field);
    }

    private static Field Retyped(Field f, Field[] children) => f.DataType switch
    {
        ListType => new Field(f.Name, new ListType(children[0]), f.IsNullable, f.Metadata),
        _ => new Field(f.Name, new StructType(children), f.IsNullable, f.Metadata),
    };

    // ---- assembly -------------------------------------------------------------------------------------------------

    /// <summary>
    /// The column of <paramref name="node"/> (assembled in its <see cref="ReadNode.BuildType"/>) with its variants put
    /// together, in its field's type. On failure nothing is changed (the caller still owns <paramref name="array"/>).
    /// </summary>
    /// <exception cref="ParquetFormatException">A row breaks the Variant specification.</exception>
    public static IArrowArray Finish(IArrowArray array, ReadNode node, string where)
    {
        // First every variant's values (nothing given up yet), then the tree rebuilt over the arrays it keeps.
        List<(ArrayData Raw, ArrayData? Values)> variants = [];
        try
        {
            Collect(array.Data, node, where, variants);
        }
        catch
        {
            foreach (var (_, values) in variants) values?.Dispose();
            throw;
        }
        int next = 0;
        return ArrowArrayFactory.BuildArray(Rebuild(array.Data, node, variants, ref next));
    }

    private static void Collect(ArrayData data, ReadNode node, string where, List<(ArrayData Raw, ArrayData? Values)> variants)
    {
        if (!node.ContainsVariant) return;
        if (node.Kind == ReadKind.Variant && node.Extract is { } extract)
        {
            var (path, type, column) = extract;
            var pruned = (StructArray)ArrowArrayFactory.BuildArray(data);
            bool views = node.Field.DataType is StructType { Fields: [_, { DataType: BinaryViewType }] };
            try
            {
                variants.Add((data, (type is null ? VariantGet.Variants(pruned, path, views) : VariantGet.As(pruned, path, type)).Data));
            }
            catch (InvalidDataException e)
            {
                throw new ParquetFormatException($"Column '{where}' ({path} of the variant column '{column}'): {e.Message}", e);
            }
            return;
        }
        if (node.Kind == ReadKind.Variant)
        {
            var raw = (StructType)data.DataType;
            ArrayData? values = null;
            if (!VariantShredding.IsUnshredded(raw) || raw.Fields[raw.GetFieldIndex("value")].IsNullable)
            {
                bool views = ((StructType)node.Field.DataType).Fields[1].DataType is BinaryViewType;
                try
                {
                    values = VariantShredding.UnshredValues((StructArray)ArrowArrayFactory.BuildArray(data), views).Data;
                }
                catch (InvalidDataException e)
                {
                    throw new ParquetFormatException($"Column '{where}': {e.Message}", e);
                }
            }
            variants.Add((data, values));
            return;
        }
        for (int c = 0; c < node.Children.Length; c++) Collect(data.Children[c], node.Children[c], $"{where}.{node.Children[c].Field.Name}", variants);
    }

    private static ArrayData Rebuild(ArrayData data, ReadNode node, List<(ArrayData Raw, ArrayData? Values)> variants, ref int next)
    {
        if (!node.ContainsVariant) return data;
        ArrayData[] children;
        if (node.Kind == ReadKind.Variant && node.Extract is not null)
        {
            var (raw, taken) = variants[next++];
            raw.Dispose(); // the leaves read: the values taken out are the column
            return taken!;
        }
        if (node.Kind == ReadKind.Variant)
        {
            var (raw, values) = variants[next++];
            var type = (StructType)raw.DataType;
            int metadata = type.GetFieldIndex("metadata"), value = type.GetFieldIndex("value");
            if (values is not null)
            {
                for (int c = 0; c < raw.Children.Length; c++)
                {
                    if (c != metadata) raw.Children[c].Dispose(); // the value and typed value read: put together into values
                }
            }
            children = [raw.Children[metadata], values ?? raw.Children[value]];
        }
        else
        {
            children = new ArrayData[data.Children.Length];
            for (int c = 0; c < children.Length; c++) children[c] = Rebuild(data.Children[c], node.Children[c], variants, ref next);
        }
        return new ArrayData(node.Field.DataType, data.Length, data.NullCount, data.Offset, data.Buffers, children, data.Dictionary);
    }
}
