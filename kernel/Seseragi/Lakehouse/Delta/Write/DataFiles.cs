using System.Globalization;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Text;
using Kaminari.Sazanami.Variants;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Storage;
using ArrowTypes = Apache.Arrow.Types;
using DeltaArray = Kaminari.Seseragi.Lakehouse.Delta.Schema.ArrayType;
using DeltaMap = Kaminari.Seseragi.Lakehouse.Delta.Schema.MapType;
using DeltaStruct = Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType;
using StructType = Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>What the data files of a table are like, whoever writes their rows: their schema, their size, what the log says of them.</summary>
internal static class DataFiles
{
    /// <summary>The file size Spark compacts toward, and the default here.</summary>
    public const long DefaultTargetSize = 128L * 1024 * 1024;

    /// <summary>
    /// The schema the files are written with: the engine's, the table's field ids on the data columns' struct fields
    /// at any depth (as Spark writes them), and the paths of the map columns that come as lists of key/value structs,
    /// to be written as Parquet maps (Arrow maps are written as maps anyway).
    /// </summary>
    public static (Apache.Arrow.Schema Schema, IReadOnlySet<string>? Maps) WriterSchema(Apache.Arrow.Schema exported, StructField[] dataFields)
    {
        HashSet<string> maps = [];
        List<Field> fields = [.. exported.FieldsList];
        for (int f = 0; f < dataFields.Length && f < fields.Count; f++)
            fields[f] = With(fields[f], dataFields[f].Type, dataFields[f].FieldId, fields[f].Name, IcebergCompat.NestedIds(dataFields[f]), dataFields[f].PhysicalName);
        return (new Apache.Arrow.Schema(fields, null), maps.Count == 0 ? null : maps);

        // The field with its id, its nested fields with theirs, map paths noted (named as the writer names columns).
        // List elements and map keys and values take their ids from the nearest struct field's nested ids
        // (IcebergCompat 2 and 3), keyed by the path from its physical name.
        Field With(Field field, DeltaType type, int? id, string where, IReadOnlyDictionary<string, int> nested, string idPath)
        {
            ArrowTypes.IArrowType arrow = (type, field.DataType) switch
            {
                (DeltaStruct s, ArrowTypes.StructType st) => new ArrowTypes.StructType(
                    [.. st.Fields.Select((child, i) => i < s.Fields.Count
                        ? With(child, s.Fields[i].Type, s.Fields[i].FieldId, $"{where}.{child.Name}", IcebergCompat.NestedIds(s.Fields[i]), s.Fields[i].PhysicalName)
                        : child)]),
                (DeltaArray a, ArrowTypes.ListType l) =>
                    new ArrowTypes.ListType(With(l.ValueField, a.ElementType, Nested(idPath + ".element"), where + "[]", nested, idPath + ".element")),
                (DeltaArray a, ArrowTypes.LargeListType l) =>
                    new ArrowTypes.LargeListType(With(l.ValueField, a.ElementType, Nested(idPath + ".element"), where + "[]", nested, idPath + ".element")),
                (DeltaMap m, ArrowTypes.MapType map) => new ArrowTypes.MapType(
                    With(map.KeyField, m.KeyType, Nested(idPath + ".key"), where + ".key", nested, idPath + ".key"),
                    With(map.ValueField, m.ValueType, Nested(idPath + ".value"), where + ".value", nested, idPath + ".value"), map.KeySorted),
                (DeltaMap m, ArrowTypes.ListType { ValueDataType: ArrowTypes.StructType { Fields.Count: 2 } entry } l) =>
                    new ArrowTypes.ListType(new Field(l.ValueField.Name, Entries(entry, m, where, nested, idPath), l.ValueField.IsNullable)),
                (DeltaMap m, ArrowTypes.LargeListType { ValueDataType: ArrowTypes.StructType { Fields.Count: 2 } entry } l) =>
                    new ArrowTypes.LargeListType(new Field(l.ValueField.Name, Entries(entry, m, where, nested, idPath), l.ValueField.IsNullable)),
                _ => field.DataType,
            };
            return ArrowFieldIds.With(new Field(field.Name, arrow, field.IsNullable, field.HasMetadata ? field.Metadata : null), id);

            int? Nested(string path) => nested.TryGetValue(path, out int nestedId) ? nestedId : null;
        }

        ArrowTypes.StructType Entries(ArrowTypes.StructType entry, DeltaMap map, string where, IReadOnlyDictionary<string, int> nested, string idPath)
        {
            maps.Add(where);
            return new ArrowTypes.StructType(
            [
                With(entry.Fields[0], map.KeyType, nested.TryGetValue(idPath + ".key", out int key) ? key : null, where + ".key", nested, idPath + ".key"),
                With(entry.Fields[1], map.ValueType, nested.TryGetValue(idPath + ".value", out int value) ? value : null, where + ".value", nested, idPath + ".value"),
            ]);
        }
    }

    /// <summary>
    /// The file size the table aims at: <c>delta.targetFileSize</c> as a byte count (delta-rs) or a size such as
    /// <c>128mb</c> (as Spark reads a size: 1024-based), else 128 MiB.
    /// </summary>
    /// <exception cref="DeltaException">The property is set to something that is not a positive size.</exception>
    public static ulong TargetFileSize(IReadOnlyDictionary<string, string>? properties)
    {
        if (properties is null || !properties.TryGetValue("delta.targetFileSize", out string? text))
            return DefaultTargetSize;
        if (!ByteSizes.TryParseSpark(text, out long bytes) || bytes == 0)
            throw new DeltaException($"The table property delta.targetFileSize is '{text}', which is not a size (such as 134217728 or 128mb).");
        return (ulong)bytes;
    }

    private static bool HasNotNullInside(StructType type) =>
        type.Fields.Any(f => !f.Nullable || (f.Type is StructType s && HasNotNullInside(s)));

    /// <summary>
    /// The path of a new file under the table's root, as Spark names and places it: <c>part-00000-UUID-c000.snappy.parquet</c>, in a partitioned table (Spark's dynamic partition writer)
    /// <c>part-00000-UUID.c000.snappy.parquet</c> in the directories of its partition, and change data <c>_change_data/cdc-00000-UUID.c000.snappy.parquet</c>.
    /// The values are those of its partition, by the columns' logical names, and the index its number in the write; a prefix length other than 0
    /// (<see cref="FilePrefixes.ForDataFiles"/>) puts it into a random directory of that length in place of the others; the suffix tells the compression.
    /// </summary>
    public static string PathOf(StructType schema, string[] partitions, IReadOnlyDictionary<string, string?> values, long index, bool changeData, int prefixLength, string suffix)
    {
        string directory = prefixLength > 0
            ? FilePrefixes.New(prefixLength) + "/"
            : (changeData ? "_change_data/" : "") + string.Concat(partitions.Select(p => $"{HivePaths.Escape(schema.Field(p)!.PhysicalName)}={HivePaths.Escape(values[p] ?? HivePaths.NullValue)}/"));
        return changeData
            ? $"{directory}cdc-{index:D5}-{Guid.NewGuid()}.c000{suffix}"
            : $"{directory}part-{index:D5}-{Guid.NewGuid()}{(partitions.Length > 0 ? '.' : '-')}c000{suffix}";
    }

    /// <summary>Partition values as the log keys them: by the columns' physical names.</summary>
    public static Dictionary<string, string?> Logged(Dictionary<string, string?> values, StructType schema, string[] partitions) =>
        partitions.ToDictionary(p => schema.Field(p)!.PhysicalName, p => values[p]);

    /// <summary>
    /// The actions that add files to the table, with the statistics of their footers, which are disposed. With <c>checkNotNull</c> a null in a primitive column declared NOT NULL is
    /// refused, by the footers' counts (those of nested columns only the rows tell).
    /// </summary>
    /// <exception cref="DeltaNotNullViolationException">There is such a null.</exception>
    public static List<AddAction> Added(
        IReadOnlyList<WrittenFile> files, StructType schema, string[] partitions, long now, IReadOnlyDictionary<string, string>? tableProperties, bool checkNotNull)
    {
        List<AddAction> adds = [];
        try
        {
            StructField[] dataFields = [.. schema.Fields.Where(f => !partitions.Contains(f.Name))];
            StructField[] notNullLeaves = checkNotNull
                ? [.. dataFields.Where(static f => !f.Nullable && f.Type is not (DeltaStruct or DeltaArray or DeltaMap))]
                : [];
            var indexed = new StatisticsLeaves(FileStatistics.IndexedLeaves(dataFields, tableProperties)); // prepared once for the files
            IReadOnlyDictionary<string, string?>? tags = tableProperties is null ? null : IcebergCompat.TagsFor(tableProperties);
            foreach (WrittenFile file in files)
            {
                if (notNullLeaves.Length > 0)
                {
                    Dictionary<string, long> nulls = FileStatistics.NullCounts(file.Footer, indexed);
                    string[] violated = [.. notNullLeaves.Where(f => !nulls.TryGetValue(f.PhysicalName, out long n) || n > 0).Select(static f => f.Name)];
                    if (violated.Length > 0) throw new DeltaNotNullViolationException(violated);
                }
                adds.Add(new AddAction
                {
                    Path = StorageLocations.Encode(file.Relative),
                    PartitionValues = Logged(file.Values, schema, partitions),
                    Size = file.Size,
                    ModificationTime = now,
                    DataChange = true,
                    Stats = FileStatistics.FromFooter(file.Footer, indexed),
                    Tags = tags,
                });
            }
            return adds;
        }
        finally
        {
            foreach (WrittenFile file in files) file.Footer.Dispose();
        }
    }

    /// <summary>The actions of change data files, whose footers are disposed: no statistics are kept of them.</summary>
    public static List<CdcAction> Changes(IReadOnlyList<WrittenFile> files, StructType schema, string[] partitions)
    {
        try
        {
            return [.. files.Select(file => new CdcAction { Path = StorageLocations.Encode(file.Relative), PartitionValues = Logged(file.Values, schema, partitions), Size = file.Size })];
        }
        finally
        {
            foreach (WrittenFile file in files) file.Footer.Dispose();
        }
    }

    /// <summary>
    /// A column as the files have it: under its physical name, its structs' fields under theirs, and with nulls where the table lets it have some, or anywhere with
    /// <paramref name="asTheyAre"/>: of rows that are only moved, which may be older than what the table asks for now.
    /// </summary>
    public static Field InFile(Field field, StructField column, bool asTheyAre = false) => new(column.PhysicalName, Physical(field.DataType, column.Type, asTheyAre), column.Nullable || asTheyAre);

    private static ArrowTypes.IArrowType Physical(ArrowTypes.IArrowType type, DeltaType own, bool asTheyAre) => (type, own) switch
    {
        (ArrowTypes.StructType x, DeltaStruct y) => new ArrowTypes.StructType([.. x.Fields.Select((f, i) => InFile(f, y.Fields[i], asTheyAre))]),
        (ArrowTypes.MapType x, DeltaMap y) => new ArrowTypes.MapType(
            new Field("key", Physical(x.KeyField.DataType, y.KeyType, asTheyAre), false), new Field("value", Physical(x.ValueField.DataType, y.ValueType, asTheyAre), y.ValueContainsNull || asTheyAre), x.KeySorted),
        (ArrowTypes.ListType x, DeltaArray y) => new ArrowTypes.ListType(new Field("element", Physical(x.ValueDataType, y.ElementType, asTheyAre), y.ContainsNull || asTheyAre)),
        (ArrowTypes.LargeListType x, DeltaArray y) => new ArrowTypes.LargeListType(new Field("element", Physical(x.ValueDataType, y.ElementType, asTheyAre), y.ContainsNull || asTheyAre)),
        _ => type,
    };

    /// <summary>
    /// The path of a column or a field of a struct that is declared NOT NULL and has a null, as Spark checks it: a field only where all the structs around it are there. Null where there is none such.
    /// A column of plain values is not looked at, whose nulls the footers count (<see cref="Added"/>), nor are fields within lists and maps.
    /// </summary>
    public static string? NullInside(IArrowArray array, StructField column)
    {
        return LooksInside(column) ? Find(array, column, column.Name, []) : null;

        static string? Find(IArrowArray values, StructField field, string path, StructArray[] around)
        {
            if (!field.Nullable && values.NullCount != 0)
            {
                for (int row = 0; row < values.Length; row++)
                    if (values.IsNull(row) && IsThere(around, row)) return path;
            }
            if (field.Type is not DeltaStruct type || !HasNotNullInside(type) || values is not StructArray record) return null;
            for (int f = 0; f < type.Fields.Count; f++)
            {
                if (Find(record.Fields[f], type.Fields[f], $"{path}.{type.Fields[f].Name}", [.. around, record]) is { } found) return found;
            }
            return null;
        }

        static bool IsThere(StructArray[] around, int row)
        {
            foreach (StructArray record in around)
                if (record.IsNull(row)) return false;
            return true;
        }
    }

    /// <summary>Whether <see cref="NullInside"/> may find something in a column.</summary>
    public static bool LooksInside(StructField column) =>
        column.Type is DeltaStruct or DeltaArray or DeltaMap && (!column.Nullable || column.Type is DeltaStruct type && HasNotNullInside(type));

    /// <summary>The values of a partition in the text form of the log, by the columns' logical names, from the first of its rows, whose first keys they are (null: a table without partitions).</summary>
    /// <exception cref="DeltaNotNullViolationException">A partition column declared NOT NULL has none.</exception>
    /// <exception cref="NotSupportedException">A column is of a type whose values the log has no text for.</exception>
    public static Dictionary<string, string?> PartitionValues(PartitionRow? row, StructType schema, string[] partitions)
    {
        Dictionary<string, string?> values = new(StringComparer.Ordinal);
        for (int p = 0; p < partitions.Length; p++) values[partitions[p]] = PartitionText(row!.Value.Keys[p], row.Value.Row, schema.Field(partitions[p])!.Type);
        // (An empty text is none for a partition.)
        string[] missing = [.. partitions.Where(p => values[p] is null && !schema.Field(p)!.Nullable)];
        return missing.Length == 0 ? values : throw new DeltaNotNullViolationException(missing);
    }

    /// <summary>A partition's value as the log writes it; null for a null, and for an empty text, which is none to Hive's paths.</summary>
    private static string? PartitionText(IArrowArray values, int row, DeltaType type)
    {
        if (values.IsNull(row)) return null;
        return values switch
        {
            StringViewArray a => a.GetString(row) is { Length: > 0 } text ? text : null,
            StringArray a => a.GetString(row) is { Length: > 0 } text ? text : null,
            BooleanArray a => a.GetValue(row) == true ? "true" : "false",
            Int8Array a => a.Values[row].ToString(CultureInfo.InvariantCulture),
            Int16Array a => a.Values[row].ToString(CultureInfo.InvariantCulture),
            Int32Array a => a.Values[row].ToString(CultureInfo.InvariantCulture),
            Int64Array a => a.Values[row].ToString(CultureInfo.InvariantCulture),
            FloatArray a => JavaNumbers.Float(a.Values[row]),
            DoubleArray a => JavaNumbers.Double(a.Values[row]),
            Date32Array a => SparkDates.FormatDate(a.Values[row]),
            TimestampArray a => type is PrimitiveType { Name: PrimitiveType.Timestamp } ? SparkDates.FormatUtcPartition(a.Values[row]) : SparkDates.FormatNtzPartition(a.Values[row]),
            Decimal128Array a => DecimalText.Format(ArrowBytes.Unscaled(a, row), ((ArrowTypes.Decimal128Type)a.Data.DataType).Scale, strip: false),
            _ => throw new NotSupportedException($"Rows are not written to a table that is partitioned by a column of the type {type}: the log has no text for its values that reads back as they are."),
        };
    }
}

/// <summary>A file a write made: its path under the table, its partition values (by logical names), size and footer, disposed once it is read (<see cref="DataFiles.Added"/>).</summary>
internal readonly record struct WrittenFile(string Relative, Dictionary<string, string?> Values, long Size, ParquetFooter Footer);
