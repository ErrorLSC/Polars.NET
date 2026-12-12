using System.Globalization;
using System.Text.Json;
using Kaminari.Sazanami.Json;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>
/// Delta's IcebergCompat table features, the writer side of UniForm (Iceberg): a table that keeps them is written so
/// that Iceberg metadata can describe its data files as they are. Versions 2 and 3 are written (version 3 is the one
/// Iceberg format version 3 and Unity Catalog's managed tables use); version 1 is refused, as Delta upgrades it with
/// <c>REORG … UPGRADE UNIFORM</c>. The rules are Delta Spark 4.4's (<c>IcebergCompat.scala</c>,
/// <c>UniversalFormat.scala</c>): the checks every commit passes (<see cref="Check"/>), what a new table gets
/// automatically (<see cref="ForNewTable"/>), and what the data files carry: field ids on every Parquet field
/// (list elements and map keys and values from <see cref="NestedIdsKey"/>), the partition columns in the files, and
/// the <see cref="VersionTag"/> tag on every added file.
/// </summary>
/// <remarks>
/// Converting the commits to Iceberg metadata is the catalog's work (Delta Spark converts a commit only for a table in
/// a catalog). A table that Unity Catalog manages and that has UniForm Iceberg on is refused here: a commit it does not
/// convert would leave the catalog's Iceberg view behind.
/// </remarks>
public static class IcebergCompat
{
#pragma warning disable CS1591
    public const string V1Feature = "icebergCompatV1";
    public const string V2Feature = "icebergCompatV2";
    public const string V3Feature = "icebergCompatV3";
    public const string EnableV1Key = "delta.enableIcebergCompatV1";
    public const string EnableV2Key = "delta.enableIcebergCompatV2";
    public const string EnableV3Key = "delta.enableIcebergCompatV3";
#pragma warning restore CS1591

    /// <summary>The table property naming the formats UniForm keeps besides Delta (<c>iceberg</c>, <c>hudi</c>).</summary>
    public const string EnabledFormatsKey = "delta.universalFormat.enabledFormats";

    /// <summary>The property Delta sets on a table created with a compat version (its Iceberg metadata may be committed with the Delta commit).</summary>
    public const string AtomicConversionKey = "delta.universalFormat.iceberg.atomicConversion.supported";

    /// <summary>The tag every file added to a table with compat version 2 or 3 carries: the version.</summary>
    public const string VersionTag = "ICEBERG_COMPAT_VERSION";

    /// <summary>
    /// The field metadata holding the ids of the list elements and map keys and values inside a field, by path of
    /// physical names (<c>col-….element</c>, <c>col-….key</c>, <c>col-….value.element</c>): compat 2 and 3 give every
    /// one an id, as Iceberg needs.
    /// </summary>
    public const string NestedIdsKey = "delta.columnMapping.nested.ids";

    /// <summary>The Parquet field id of the materialized row id column under compat version 3: Iceberg's <c>_row_id</c>.</summary>
    public const int RowIdFieldId = RowLineage.RowIdFieldId;

    /// <summary>The Parquet field id of the materialized row commit version column under compat version 3: Iceberg's <c>_last_updated_sequence_number</c>.</summary>
    public const int RowCommitVersionFieldId = RowLineage.LastUpdatedFieldId;

    private static readonly (int Version, string Key, string Feature)[] Versions =
        [(1, EnableV1Key, V1Feature), (2, EnableV2Key, V2Feature), (3, EnableV3Key, V3Feature)];

    /// <summary>The compat version the table properties turn on (the lowest, when several are); null for none.</summary>
    public static int? EnabledVersion(IReadOnlyDictionary<string, string> configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        foreach (var (version, key, _) in Versions)
        {
            if (TableFeatures.IsTrue(configuration, key)) return version;
        }
        return null;
    }

    /// <summary>Whether the table's files must follow compat version 2 or 3 (field ids everywhere, partition columns in the files, the version tag).</summary>
    public static bool WritesIcebergFiles(IReadOnlyDictionary<string, string> configuration) => EnabledVersion(configuration) >= 2;

    /// <summary>The tags of a file added to the table: the compat version under compat 2 or 3; null otherwise.</summary>
    public static IReadOnlyDictionary<string, string?>? TagsFor(IReadOnlyDictionary<string, string> configuration) =>
        EnabledVersion(configuration) is int version and >= 2
            ? new Dictionary<string, string?>(StringComparer.Ordinal) { [VersionTag] = version.ToString(CultureInfo.InvariantCulture) }
            : null;

    /// <summary>Whether the table properties turn UniForm Iceberg on.</summary>
    public static bool UniformIceberg(IReadOnlyDictionary<string, string> configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        return configuration.TryGetValue(EnabledFormatsKey, out string? formats) && Formats(formats).Contains("iceberg");
    }

    /// <summary>
    /// The properties of a new table (or one a <c>REPLACE</c> redefines, <paramref name="previous"/> its properties)
    /// with what its compat version needs and was not given, as Delta sets them on <c>CREATE TABLE</c>: column mapping
    /// by name, row tracking under version 3, and <see cref="AtomicConversionKey"/> (the previous table's value when it
    /// set one). The properties as they are when no compat version is on.
    /// </summary>
    /// <exception cref="DeltaException">A property the compat version needs is set to a value it does not allow.</exception>
    public static IReadOnlyDictionary<string, string> ForNewTable(IReadOnlyDictionary<string, string> configuration, IReadOnlyDictionary<string, string>? previous = null)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        if (EnabledVersion(configuration) is not int version) return configuration;
        var result = new Dictionary<string, string>(configuration, StringComparer.Ordinal);
        if (!result.TryGetValue(TableFeatures.ColumnMappingModeKey, out string? mode)) result[TableFeatures.ColumnMappingModeKey] = "name";
        else if (mode is not ("name" or "id")) throw WrongProperty(version, TableFeatures.ColumnMappingModeKey, mode, "name");
        if (version >= 3)
        {
            if (!result.TryGetValue(RowTracking.EnableKey, out string? tracking)) result[RowTracking.EnableKey] = "true";
            else if (!string.Equals(tracking, "true", StringComparison.OrdinalIgnoreCase)) throw WrongProperty(version, RowTracking.EnableKey, tracking, "true");
        }
        if (!result.ContainsKey(AtomicConversionKey))
            result[AtomicConversionKey] = previous is not null && previous.TryGetValue(AtomicConversionKey, out string? kept) ? kept : "true";
        return result;
    }

    /// <summary>The table features the compat version the properties turn on needs: its own, column mapping, and row tracking for version 3.</summary>
    public static string[] RequiredFeatures(IReadOnlyDictionary<string, string> configuration) => EnabledVersion(configuration) switch
    {
        1 => [V1Feature, TableFeatures.ColumnMapping],
        2 => [V2Feature, TableFeatures.ColumnMapping],
        3 => [V3Feature, TableFeatures.ColumnMapping, RowTracking.Feature],
        _ => [],
    };

    /// <summary>The ids of the list elements and map keys and values inside a field (<see cref="NestedIdsKey"/>), by path; empty when it has none.</summary>
    public static Dictionary<string, int> NestedIds(StructField field)
    {
        ArgumentNullException.ThrowIfNull(field);
        var ids = new Dictionary<string, int>(StringComparer.Ordinal);
        if (!field.Metadata.TryGetValue(NestedIdsKey, out string? json)) return ids;
        try
        {
            return JsonFields.ReadText(json, ids, static (utf8, ids) =>
            {
                JsonSlot root = JsonFields.Root(utf8);
                if (root.Type != JsonTokenType.StartObject) return ids;
                foreach (var (name, value) in JsonFields.Members(utf8, root, "The nested ids"))
                {
                    if (JsonFields.TryInt32(utf8, value, out int id)) ids[name] = id;
                }
                return ids;
            });
        }
        catch (JsonSyntaxException e)
        {
            throw new DeltaProtocolException($"The field '{field.Name}' records its nested ids ({NestedIdsKey}) as '{json}', which is not JSON: {e.Message}");
        }
    }

    /// <summary>
    /// Checks a commit against the compat version and UniForm settings the table has after it, as Delta checks every
    /// commit: the properties agree with each other, the protocol has the features, the schema and partition columns
    /// use types Iceberg can hold, no partition evolution, no deletion vectors under version 2, every added file has a
    /// row count, and the rules of version 3.
    /// </summary>
    /// <param name="protocol">The protocol after the commit.</param>
    /// <param name="metadata">The metadata after the commit.</param>
    /// <param name="read">The table state the commit follows; null when it creates the table.</param>
    /// <param name="actions">The actions of the commit.</param>
    /// <param name="operation">The commit's operation name (<c>SET TBLPROPERTIES</c>, <see cref="UpgradeOperation"/>, …).</param>
    /// <exception cref="DeltaException">The commit breaks a rule.</exception>
    public static void Check(ProtocolAction protocol, MetadataAction metadata, Snapshot? read, IEnumerable<DeltaAction> actions, string operation)
    {
        ArgumentNullException.ThrowIfNull(protocol);
        ArgumentNullException.ThrowIfNull(metadata);
        ArgumentNullException.ThrowIfNull(actions);
        IReadOnlyDictionary<string, string> configuration = metadata.Configuration;
        bool iceberg = false;
        if (configuration.TryGetValue(EnabledFormatsKey, out string? formats))
        {
            foreach (string format in Formats(formats))
            {
                if (format == "hudi")
                    throw new DeltaException($"The property {EnabledFormatsKey} turns on UniForm Hudi, which this kernel does not support.");
                if (format != "iceberg")
                    throw new DeltaException($"The property {EnabledFormatsKey} names '{format}'; UniForm keeps iceberg or hudi.");
                iceberg = true;
            }
        }

        int[] enabled = [.. Versions.Where(v => TableFeatures.IsTrue(configuration, v.Key)).Select(v => v.Version)];
        int? before = read is null ? null : EnabledVersion(read.Metadata.Configuration);
        if (before >= 3 && !(enabled.Length > 0 && enabled.Max() >= 3))
            throw new DeltaException(
                "IcebergCompatV3 cannot be turned off: the table keeps delta.enableIcebergCompatV3 = true once it has it (as Delta does).");
        if (enabled.Length > 1)
            throw new DeltaException(
                $"Only one IcebergCompat version can be on: the table properties turn on {string.Join(" and ", enabled.Select(v => $"IcebergCompatV{v}"))}. " +
                "Set the others to false.");
        if (enabled.Length == 0)
        {
            if (iceberg)
                throw new DeltaException(before is null
                    ? $"UniForm Iceberg ({EnabledFormatsKey} = iceberg) needs an IcebergCompat version: set {EnableV2Key} or {EnableV3Key} to true as well."
                    : $"UniForm Iceberg ({EnabledFormatsKey} = iceberg) needs an IcebergCompat version, and this change turns IcebergCompatV{before} off: " +
                      $"set {(before == 2 ? EnableV2Key : EnableV1Key)} to false (which takes iceberg out of {EnabledFormatsKey}), or remove iceberg from {EnabledFormatsKey} in the same change.");
            return;
        }

        int version = enabled[0];
        EnsureWritable(protocol, metadata);

        // The properties first (as Delta reports a missing column mapping), then the features they need.
        if (TableFeatures.ColumnMappingModeOf(metadata) == ColumnMappingMode.None)
            throw WrongProperty(version, TableFeatures.ColumnMappingModeKey, configuration.GetValueOrDefault(TableFeatures.ColumnMappingModeKey) ?? "none", "name");
        List<string> features = [.. TableFeatures.WriterFeaturesOf(protocol)];
        foreach (string required in RequiredFeatures(configuration))
        {
            if (!features.Contains(required))
                throw new DeltaException($"IcebergCompatV{version} needs the table feature '{required}', which the protocol does not list.");
        }
        if (version >= 3 && !RowTracking.IsEnabled(protocol, metadata))
            throw WrongProperty(version, RowTracking.EnableKey, configuration.GetValueOrDefault(RowTracking.EnableKey) ?? "false", "true");

        StructType schema = StructType.Parse(metadata.SchemaString);
        foreach (StructField field in schema.Fields) CheckTypes(field.Type, field.Name, version);
        foreach (string column in metadata.PartitionColumns)
        {
            DeltaType type = schema.Field(column)?.Type ?? throw new DeltaException($"The partition column '{column}' is not in the schema.");
            if (type is not PrimitiveType { Name: PrimitiveType.Byte or PrimitiveType.Short or PrimitiveType.Integer or PrimitiveType.Long
                or PrimitiveType.Float or PrimitiveType.Double or PrimitiveType.String or PrimitiveType.Binary or PrimitiveType.Boolean
                or PrimitiveType.Timestamp or PrimitiveType.TimestampNtz or PrimitiveType.Date })
                throw new DeltaException(
                    $"IcebergCompatV{version} does not allow the partition column '{column}' of type {type}: partition columns must be " +
                    "byte, short, integer, long, float, double, string, binary, boolean, date, timestamp or timestamp_ntz (Delta refuses decimal ones too).");
        }
        if (read is not null && read.PartitionColumns.Count > 0 && !read.PartitionColumns.SequenceEqual(metadata.PartitionColumns))
            throw new DeltaException(
                $"IcebergCompatV{version} does not allow changing the partition columns: the table is partitioned by " +
                $"[{string.Join(", ", read.PartitionColumns)}], not [{string.Join(", ", metadata.PartitionColumns)}].");

        if (version == 2 && features.Contains(TableFeatures.DeletionVectors)
            && (DeletionVectorsOn(configuration) || (operation != UpgradeOperation && read is not null && DeletionVectorsOn(read.Metadata.Configuration))))
            throw new DeltaException(
                $"IcebergCompatV2 needs deletion vectors off: set {TableFeatures.EnableDeletionVectorsKey} to false, then purge the " +
                "deletion vectors from the files (Delta.Purge, as Spark's REORG TABLE … APPLY (PURGE)).");

        if (features.Contains(TableFeatures.TypeWidening) || features.Contains(TableFeatures.TypeWideningPreview))
            CheckTypeChanges(schema, version);

        if (version >= 3)
        {
            foreach (StructField field in schema.Fields)
            {
                if (field.Metadata.TryGetValue(Constraints.CurrentDefaultKey, out string? value) && !IsLiteral(value, field.Type))
                    throw new DeltaException(
                        $"IcebergCompatV3 needs column defaults that are literals: the default of '{field.Name}' is {value}.");
            }
            if (operation == AlterTable.Operation && read is not null && !(before >= 3) && RowTracking.IsEnabled(read.Protocol, read.Metadata))
                throw new DeltaException(
                    "Turning IcebergCompatV3 on by setting table properties is not supported while row tracking is on (as in Delta): " +
                    "turn row tracking off first.");
        }

        foreach (DeltaAction action in actions)
        {
            if (action is AddAction add && !HasRecordCount(add))
                throw new DeltaException(
                    $"IcebergCompatV{version} needs the row count (numRecords) in the statistics of every file added; {add.Path} has none.");
        }
    }

    /// <summary>
    /// Refuses a table this kernel does not write, before any work is done: one with IcebergCompatV1 on, and one its
    /// catalog manages with UniForm Iceberg on.
    /// </summary>
    /// <exception cref="DeltaException">The table is one of those.</exception>
    public static void EnsureWritable(ProtocolAction protocol, MetadataAction metadata)
    {
        ArgumentNullException.ThrowIfNull(protocol);
        ArgumentNullException.ThrowIfNull(metadata);
        if (EnabledVersion(metadata.Configuration) == 1)
            throw new DeltaException(
                "The table uses IcebergCompatV1, which this kernel does not write. Upgrade it to IcebergCompatV2 first " +
                "(Delta.UpgradeUniform with version 2, as Spark's REORG TABLE … APPLY (UPGRADE UNIFORM(ICEBERG_COMPAT_VERSION = 2))).");
        // A catalog-managed table's Iceberg metadata is converted with each commit (as Delta Spark does for Unity
        // Catalog), for IcebergCompatV3 tables: Unity Catalog's managed tables keep deletion vectors, which V2 forbids.
        if (UniformIceberg(metadata.Configuration) && CatalogManaged.IsCatalogManaged(protocol) && EnabledVersion(metadata.Configuration) < 3)
            throw new DeltaException(
                "The table is managed by its catalog and has UniForm Iceberg on with IcebergCompatV2: this kernel converts the " +
                "Iceberg metadata of catalog-managed tables with IcebergCompatV3 only (create the table with it); write this one with Spark.");
    }

    /// <summary>The operation name of the commit that turns a compat version on in an upgrade, as Spark records <c>REORG … UPGRADE UNIFORM</c>'s.</summary>
    public const string UpgradeOperation = "REORG TABLE UPGRADE UNIFORM";

    private static void CheckTypes(DeltaType type, string path, int version)
    {
        switch (type)
        {
            case StructType s:
                foreach (StructField field in s.Fields) CheckTypes(field.Type, $"{path}.{field.Name}", version);
                break;
            case ArrayType a:
                CheckTypes(a.ElementType, path + ".element", version);
                break;
            case MapType m:
                CheckTypes(m.KeyType, path + ".key", version);
                CheckTypes(m.ValueType, path + ".value", version);
                break;
            case DecimalType:
                break;
            case PrimitiveType { Name: PrimitiveType.Byte or PrimitiveType.Short or PrimitiveType.Integer or PrimitiveType.Long
                or PrimitiveType.Float or PrimitiveType.Double or PrimitiveType.String or PrimitiveType.Binary or PrimitiveType.Boolean
                or PrimitiveType.Timestamp or PrimitiveType.TimestampNtz or PrimitiveType.Date }:
                break;
            case PrimitiveType { Name: PrimitiveType.Variant } when version >= 3:
                break;
            default:
                throw new DeltaException($"IcebergCompatV{version} does not support the type {type} of the column '{path}'.");
        }
    }

    /// <summary>Refuses a recorded type change Iceberg cannot follow: only a wider integer, float to double, and a decimal's precision raised at the same scale.</summary>
    private static void CheckTypeChanges(StructType schema, int version)
    {
        foreach (StructField field in schema.Fields) Visit(field, field.Name);

        void Visit(StructField field, string path)
        {
            List<SchemaEvolution.TypeChange> changes = SchemaEvolution.TypeChanges(field)
                ?? throw new DeltaException($"IcebergCompatV{version} cannot check the type changes of '{path}': its {SchemaEvolution.TypeChangesKey} is not a JSON array of objects.");
            foreach (SchemaEvolution.TypeChange change in changes)
            {
                if (change is { FromType: { } from, ToType: { } to } && !IcebergWidens(from, to))
                    throw new DeltaException(
                        $"IcebergCompatV{version} does not allow the type change of '{(change.FieldPath is { } p ? $"{path}.{p}" : path)}' from {from} to {to}: Iceberg only widens " +
                        "integers, float to double, and a decimal's precision at the same scale.");
            }
            if (field.Type is StructType s)
            {
                foreach (StructField child in s.Fields) Visit(child, $"{path}.{child.Name}");
            }
        }

        static bool IcebergWidens(string from, string to)
        {
            if (from == to) return true;
            if (IntegerBytes(from) is int a && IntegerBytes(to) is int b) return a <= b;
            if (from == PrimitiveType.Float && to == PrimitiveType.Double) return true;
            return Decimal(from) is var (p1, s1) && Decimal(to) is var (p2, s2) && s1 == s2 && p1 <= p2;
        }

        static int? IntegerBytes(string name) => name switch
        {
            PrimitiveType.Byte => 1,
            PrimitiveType.Short => 2,
            PrimitiveType.Integer => 4,
            PrimitiveType.Long => 8,
            _ => null,
        };

        static (int Precision, int Scale)? Decimal(string name)
        {
            if (!name.StartsWith("decimal(", StringComparison.Ordinal) || !name.EndsWith(')')) return null;
            string[] parts = name[8..^1].Split(',');
            return parts.Length == 2 && int.TryParse(parts[0], CultureInfo.InvariantCulture, out int p) && int.TryParse(parts[1], CultureInfo.InvariantCulture, out int s)
                ? (p, s)
                : null;
        }
    }

    /// <summary>Whether a column default is a literal of the column's type, as Delta's <c>DeltaColumnDefaults.isLiteral</c> judges it.</summary>
    internal static bool IsLiteral(string text, DeltaType type)
    {
        return type switch
        {
            PrimitiveType { Name: PrimitiveType.String } => Quoted(text) is not null,
            PrimitiveType { Name: PrimitiveType.Long } => long.TryParse(text.EndsWith('l') || text.EndsWith('L') ? text[..^1] : text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out _),
            PrimitiveType { Name: PrimitiveType.Integer or PrimitiveType.Short or PrimitiveType.Byte } => int.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out _),
            PrimitiveType { Name: PrimitiveType.Float or PrimitiveType.Double } => double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out _),
            DecimalType => decimal.TryParse(text, NumberStyles.Number, CultureInfo.InvariantCulture, out _),
            PrimitiveType { Name: PrimitiveType.Boolean } => true, // Java's Boolean.valueOf takes any text (false unless "true")
            // X'hex' or a quoted string (its bytes); anything else is no literal.
            PrimitiveType { Name: PrimitiveType.Binary } => text.Length > 0 && (text[0] is 'x' or 'X' ? Quoted(text[1..]) is { } hex && hex.All(char.IsAsciiHexDigit) : Quoted(text) is not null),
            PrimitiveType { Name: PrimitiveType.Date } => Quoted(text) is { } date && DateOnly.TryParseExact(date, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out _),
            PrimitiveType { Name: PrimitiveType.Timestamp } => Quoted(text) is { } ts
                && (DateTimeOffset.TryParse(ts, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out _) || LocalTimestamp(ts)),
            PrimitiveType { Name: PrimitiveType.TimestampNtz } => Quoted(text) is { } ntz && LocalTimestamp(ntz),
            _ => false,
        };

        static string? Quoted(string s) =>
            s.Length > 1 && ((s[0] == '\'' && s[^1] == '\'') || (s[0] == '"' && s[^1] == '"')) ? s[1..^1] : null;

        static bool LocalTimestamp(string s) =>
            DateTime.TryParseExact(s, ["yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd'T'HH:mm:ss", "yyyy-MM-dd'T'HH:mm:ss.FFFFFFF"], CultureInfo.InvariantCulture, DateTimeStyles.None, out _);
    }

    private static bool HasRecordCount(AddAction add)
    {
        if (add.StatsText is { } text) return HasRecordCount(text.Span);
        if (add.Stats is not { } stats) return false;
        return JsonFields.ReadText(stats, HasRecordCount); // statistics given as a string: on the stack or in native scratch
    }

    private static readonly byte[][] RecordsName = JsonFields.Names("numRecords");

    /// <summary>Whether the statistics JSON has <c>numRecords</c> at its top level.</summary>
    private static bool HasRecordCount(ReadOnlySpan<byte> json)
    {
        try
        {
            var reader = JsonTokenReader.Value(json);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject) return false;
            while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
            {
                bool records = JsonFields.IndexOfName(in reader, RecordsName) == 0;
                reader.Read();
                if (records) return reader.TokenType == JsonTokenType.Number;
                reader.Skip();
            }
            return false;
        }
        catch (JsonSyntaxException)
        {
            return false;
        }
    }

    private static string[] Formats(string formats) =>
        [.. formats.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).Select(f => f.ToLowerInvariant())];

    private static bool DeletionVectorsOn(IReadOnlyDictionary<string, string> configuration) => TableFeatures.IsTrue(configuration, TableFeatures.EnableDeletionVectorsKey);

    private static DeltaException WrongProperty(int version, string key, string actual, string required) =>
        new($"IcebergCompatV{version} needs the table property {key} = {required}, not '{actual}'.");
}
