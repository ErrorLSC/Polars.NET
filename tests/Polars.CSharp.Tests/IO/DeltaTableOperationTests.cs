#nullable enable
using System.Text.Json;
using System.Text.Json.Nodes;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Storage;
using Polars.NET.Core.Exceptions;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// Table operations of the public Delta API, as Spark's: ADD COLUMNS, UNSET TBLPROPERTIES, DESCRIBE DETAIL, REPLACE
/// TABLE, SHALLOW CLONE and CONVERT TO DELTA (each checked against what delta-spark 4.4 commits for it).
/// </summary>
public class DeltaTableOperationTests
{
    private sealed record Row(int Id, string? S);
    private sealed record Wide(int Id, string? S, long? N);
    private sealed record Replaced(long K, string? V);
    private sealed record IdOnly(int Id);
    private sealed record IdLong(long Id);
    private sealed record Remapped(int ID, long? S, string? M);
    private sealed record Nested(int Id, Inner T);
    private sealed record Inner(int A, string? B);
    private sealed record NestedChanged(int Id, InnerChanged T);
    private sealed record InnerChanged(long A, string? B);

    private static void InDirectory(string name, Action<string> body)
    {
        string path = Path.Combine(Path.GetTempPath(), $"delta_ops_{name}_{Guid.NewGuid():N}");
        try
        {
            body(path);
        }
        finally
        {
            if (Directory.Exists(path)) Directory.Delete(path, true);
        }
    }

    private static void Write<T>(string path, IEnumerable<T> rows)
    {
        using DataFrame df = DataFrame.From(rows);
        df.WriteDelta(path, mode: DeltaSaveMode.Append, mkdir: true);
    }

    private static List<T> Rows<T>(string path, long? version = null)
    {
        using DataFrame read = DataFrame.ReadDelta(path, version: version).Sort("Id");
        return [.. read.AsEnumerable<T>()];
    }

    private static Snapshot Latest(string path) => Snapshot.Load(new LocalFileSystem(path));

    private static JsonElement CommitInfo(string path, long version) => Action(path, version, "commitInfo");

    private static JsonElement Action(string path, long version, string kind) => Actions(path, version, kind).First();

    private static List<JsonElement> Actions(string path, long version, string kind)
    {
        List<JsonElement> found = [];
        foreach (string line in File.ReadLines(Path.Combine(path, "_delta_log", $"{version:D20}.json")))
        {
            using JsonDocument doc = JsonDocument.Parse(line);
            if (doc.RootElement.TryGetProperty(kind, out JsonElement action)) found.Add(action.Clone());
        }
        return found;
    }

    private static string Parameter(JsonElement info, string name) =>
        info.GetProperty("operationParameters").GetProperty(name) is { ValueKind: JsonValueKind.String } text ? text.GetString()! : info.GetProperty("operationParameters").GetProperty(name).GetRawText();

    // Refused as Delta refuses it: a DeltaException of some kind.
    private static string Refusal(Action action) => Assert.ThrowsAny<DeltaException>(action).Message;

    // ---- ADD COLUMNS ----

    [Fact]
    public void Added_columns_go_where_asked_read_null_for_old_rows_and_are_recorded_as_Spark_records_them() => InDirectory("add", path =>
    {
        Write(path, [new Row(1, "a")]);
        Delta.AddColumns(path,
        [
            new DeltaNewColumn("N", DataType.Int64, Comment: "count"),
            new DeltaNewColumn("First", DataType.Int32, First: true),
            new DeltaNewColumn("Mid", DataType.String, After: "id"),
        ]);
        StructType schema = Latest(path).Schema;
        Assert.Equal(["First", "Id", "Mid", "S", "N"], schema.Fields.Select(f => f.Name));
        Assert.Equal("count", schema.Field("N")!.Metadata["comment"]);
        Assert.Equal(new PrimitiveType(PrimitiveType.Long).Name, ((PrimitiveType)schema.Field("N")!.Type).Name);
        JsonElement info = CommitInfo(path, 1);
        Assert.Equal("ADD COLUMNS", info.GetProperty("operation").GetString());
        Assert.Equal(
            """[{"column":{"name":"N","type":"long","nullable":true,"metadata":{"comment":"count"}}},{"column":{"name":"First","type":"integer","nullable":true,"metadata":{}},"position":"FIRST"},{"column":{"name":"Mid","type":"string","nullable":true,"metadata":{}},"position":"AFTER Id"}]""",
            Parameter(info, "columns"));

        Write(path, [new Wide(2, "b", 7)]);
        Assert.Equal([new Wide(1, "a", null), new Wide(2, "b", 7)], Rows<Wide>(path));
    });

    [Fact]
    public void Nested_fields_are_added_inside_structs_and_array_elements() => InDirectory("nested", path =>
    {
        Delta.CreateTable(path, PolarsSchema.From([
            ("Id", DataType.Int32),
            ("St", DataType.Struct([new Field("X", DataType.Int32)])),
            ("Items", DataType.List(DataType.Struct([new Field("P", DataType.Int32)]))),
        ]));
        Delta.AddColumns(path, [new DeltaNewColumn("st.Y", DataType.String, After: "x"), new DeltaNewColumn("items.element.Q", DataType.Int32)]);
        StructType schema = Latest(path).Schema;
        Assert.Equal(["X", "Y"], ((StructType)schema.Field("St")!.Type).Fields.Select(f => f.Name));
        Assert.Equal(["P", "Q"], ((StructType)((ArrayType)schema.Field("Items")!.Type).ElementType).Fields.Select(f => f.Name));
        Assert.Contains("\"name\":\"St.Y\"", Parameter(CommitInfo(path, 1), "columns"), StringComparison.Ordinal);
    });

    [Fact]
    public void Under_column_mapping_added_columns_get_ids_and_physical_names() => InDirectory("mapped", path =>
    {
        Delta.CreateTable(path, PolarsSchema.From<Row>(), properties: new() { ["delta.columnMapping.mode"] = "name" });
        Write(path, [new Row(1, "a")]);
        Delta.AddColumns(path, [new DeltaNewColumn("N", DataType.Int64)]);
        Snapshot table = Latest(path);
        StructField added = table.Schema.Field("N")!;
        Assert.Equal(3, added.FieldId);
        Assert.StartsWith("col-", added.PhysicalName, StringComparison.Ordinal);
        Assert.Equal("3", table.Metadata.Configuration["delta.columnMapping.maxColumnId"]);
        Write(path, [new Wide(2, "b", 9)]);
        Assert.Equal([new Wide(1, "a", null), new Wide(2, "b", 9)], Rows<Wide>(path));
    });

    [Fact]
    public void A_timestamp_without_time_zone_brings_its_feature() => InDirectory("ntz", path =>
    {
        Write(path, [new Row(1, "a")]);
        Delta.AddColumns(path, [new DeltaNewColumn("At", DataType.Datetime())]);
        Assert.Contains(TableFeatures.TimestampNtz, Latest(path).Protocol.WriterFeatures!);
    });

    [Theory]
    [InlineData("s", null, false, "Cannot add column 's': 'S' already exists.")]
    [InlineData("S.x", null, false, "Cannot add 'S.x': S is not a struct.")]
    [InlineData("Nope.x", null, false, "The column 'Nope.x' is not in the table's schema.")]
    [InlineData("N", "nope", false, "Cannot add 'N' after 'nope': the table has no column 'nope'.")]
    public void A_column_that_cannot_be_added_is_refused_and_nothing_committed(string column, string? after, bool first, string refusal) => InDirectory("addbad", path =>
    {
        Write(path, [new Row(1, "a")]);
        Assert.Equal(refusal, Refusal(() => Delta.AddColumns(path, [new DeltaNewColumn(column, DataType.Int32, After: after, First: first)])));
        Assert.Equal("Cannot add column 'f': 'F' already exists.",
            Refusal(() => Delta.AddColumns(path, [new DeltaNewColumn("F", DataType.Int32), new DeltaNewColumn("f", DataType.Int32)])));
        Assert.Equal(0, Latest(path).Version);
    });

    // ---- UNSET TBLPROPERTIES ----

    [Fact]
    public void Unset_removes_properties_in_any_case_of_a_delta_key_and_skips_missing_ones_only_when_asked() => InDirectory("unset", path =>
    {
        Delta.CreateTable(path, PolarsSchema.From<Row>(), properties: new()
        {
            ["foo"] = "1", [DeltaTableProperties.LogRetentionDuration] = "interval 40 days", [DeltaTableProperties.EnableChangeDataFeed] = "true",
        });
        Delta.UnsetTableProperties(path, ["foo", "DELTA.LOGRETENTIONDURATION"]);
        Snapshot table = Latest(path);
        Assert.Equal([DeltaTableProperties.EnableChangeDataFeed], table.Metadata.Configuration.Keys);
        JsonElement info = CommitInfo(path, 1);
        Assert.Equal("UNSET TBLPROPERTIES", info.GetProperty("operation").GetString());
        Assert.Equal("""["foo","DELTA.LOGRETENTIONDURATION"]""", Parameter(info, "properties"));

        Assert.Equal("The table has no property 'foo'. To skip properties the table does not have, pass ifExists.",
            Refusal(() => Delta.UnsetTableProperties(path, ["foo"])));
        Delta.UnsetTableProperties(path, ["foo"], ifExists: true);
        Assert.Equal(1, Latest(path).Version);
        // The feature stays in the protocol, unused.
        Delta.UnsetTableProperties(path, [DeltaTableProperties.EnableChangeDataFeed]);
        Assert.Empty(Latest(path).Metadata.Configuration);
        Assert.Contains(TableFeatures.ChangeDataFeed, TableFeatures.WriterFeaturesOf(Latest(path).Protocol));
    });

    [Theory]
    [InlineData("delta.columnMapping.mode", "drop column mapping with Delta.DropFeature(\"columnMapping\")")]
    [InlineData("delta.constraints.c", "drop CHECK constraints with Delta.DropConstraint")]
    [InlineData("delta.feature.deletionVectors", "drop table features with Delta.DropFeature")]
    [InlineData("delta.minWriterVersion", "drop table features with Delta.DropFeature")]
    [InlineData("delta.columnMapping.maxColumnId", "the table keeps it itself")]
    [InlineData("delta.rowTracking.materializedRowIdColumnName", "the table keeps it itself")]
    public void Properties_only_another_operation_changes_are_refused(string key, string why) => InDirectory("unsetbad", path =>
    {
        Delta.CreateTable(path, PolarsSchema.From<Row>(), properties: new() { ["delta.columnMapping.mode"] = "name", [DeltaTableProperties.EnableRowTracking] = "true" });
        Delta.AddConstraint(path, "c", "Id > 0");
        string message = Refusal(() => Delta.UnsetTableProperties(path, [key]));
        Assert.StartsWith($"The property {key} cannot be removed: ", message);
        Assert.Contains(why, message);
        Assert.Equal(1, Latest(path).Version);
    });

    // ---- DESCRIBE DETAIL ----

    [Fact]
    public void Detail_tells_what_DESCRIBE_DETAIL_tells() => InDirectory("detail", path =>
    {
        DateTimeOffset before = DateTimeOffset.UtcNow.AddSeconds(-1);
        Delta.CreateTable(path, PolarsSchema.From<Row>(), clusterBy: ["Id"], properties: new() { ["foo"] = "1" });
        Write(path, [new Row(1, "a"), new Row(2, "b")]);
        DeltaTableDetail detail = Delta.Detail(path);
        Snapshot table = Latest(path);
        Assert.Equal(("delta", table.Metadata.Id, Path.GetFullPath(path), 1L), (detail.Format, detail.Id, detail.Location, detail.Version));
        Assert.Equal((table.Files.Count, table.Files.Sum(f => f.Size)), (detail.NumFiles, detail.SizeInBytes));
        Assert.Empty(detail.PartitionColumns);
        Assert.Equal(["Id"], detail.ClusteringColumns);
        Assert.Equal("1", detail.Properties["foo"]);
        Assert.Equal((1, 7), (detail.MinReaderVersion, detail.MinWriterVersion));
        Assert.Equal(["appendOnly", "clustering", "domainMetadata", "invariants"], detail.TableFeatures);
        Assert.InRange(detail.CreatedAt!.Value, before, DateTimeOffset.UtcNow);
        Assert.InRange(detail.LastModified, detail.CreatedAt.Value.AddSeconds(-1), DateTimeOffset.UtcNow.AddSeconds(1));
        Assert.Equal("No Delta table at " + path + "_none.", Refusal(() => Delta.Detail(path + "_none")));
    });

    [Fact]
    public void Protocol_properties_at_create_go_into_the_protocol_as_Spark_takes_them() => InDirectory("protocolprops", path =>
    {
        // A mapping mode in another case, a feature asked for by name, versions given: the protocol says so, and none
        // of the protocol properties stays a table property (Spark's Protocol.forNewTable).
        Delta.CreateTable(path, PolarsSchema.From<Row>(), properties: new()
        {
            ["delta.columnMapping.mode"] = "Name", ["delta.feature.deletionVectors"] = "supported", ["delta.minWriterVersion"] = "7",
            ["delta.ignoreProtocolDefaults"] = "true", ["foo"] = "1",
        });
        Snapshot table = Latest(path);
        Assert.Equal(3, table.Protocol.MinReaderVersion);
        Assert.Equal(7, table.Protocol.MinWriterVersion);
        Assert.Contains("deletionVectors", table.Protocol.ReaderFeatures!);
        Assert.Contains("columnMapping", table.Protocol.WriterFeatures!);
        Assert.Equal(["delta.columnMapping.maxColumnId", "delta.columnMapping.mode", "foo"], table.Metadata.Configuration.Keys.Order(StringComparer.Ordinal));
        Write(path, [new Row(1, "a")]);
        Assert.Equal([new Row(1, "a")], Rows<Row>(path));

        // Versions alone: the lowest protocol that says so, as Spark's denormalizedNormalized: (2, 5) needs reader 2
        // for column mapping, (2, 3) is (1, 3), (1, 5) is (1, 4) (column mapping needs reader 2 too), and writer 7
        // with only the features writer 2 implies is (1, 2).
        string versions = path + "_versions";
        try
        {
            Assert.Equal((2, 5), Created("2", "5"));
            Assert.Empty(Latest(versions).Metadata.Configuration);
            Assert.Equal((1, 3), Created("2", "3"));
            Assert.Equal((1, 4), Created(null, "5"));
            Assert.Equal((1, 2), Created(null, "7"));
            Assert.Null(Latest(versions).Protocol.WriterFeatures);
            Assert.Equal("The property delta.feature.deletionVectors takes 'supported', not 'on'.",
                Refusal(() => Delta.CreateTable(versions + "_bad", PolarsSchema.From<Row>(), properties: new() { ["delta.feature.deletionVectors"] = "on" })));
        }
        finally
        {
            if (Directory.Exists(versions)) Directory.Delete(versions, true);
        }

        (int, int) Created(string? reader, string writer)
        {
            if (Directory.Exists(versions)) Directory.Delete(versions, true);
            Dictionary<string, string> properties = new() { ["delta.minWriterVersion"] = writer };
            if (reader is not null) properties["delta.minReaderVersion"] = reader;
            Delta.CreateTable(versions, PolarsSchema.From<Row>(), properties: properties);
            Snapshot raised = Latest(versions);
            return (raised.Protocol.MinReaderVersion, raised.Protocol.MinWriterVersion);
        }
    });

    [Fact]
    public void Optimize_resolves_z_order_columns_in_any_case_and_refuses_partition_filters_on_clustered_tables() => InDirectory("zorder", path =>
    {
        Delta.CreateTable(path, PolarsSchema.From<Row>(), partitionBy: ["S"]);
        Write(path, [new Row(2, "a"), new Row(1, "a")]);
        Write(path, [new Row(3, "a")]);
        Delta.Optimize(path, zOrderColumns: ["ID"]);
        Assert.Equal("[\"ID\"]", Parameter(CommitInfo(path, 3), "zOrderBy"));
        Assert.Equal([new Row(1, "a"), new Row(2, "a"), new Row(3, "a")], Rows<Row>(path));
        Assert.StartsWith("'s' is a partition column", Refusal(() => Delta.Optimize(path, zOrderColumns: ["s"])));
        Assert.StartsWith("The table has no column 'nope' to Z-order by (its columns: Id, S)", Refusal(() => Delta.Optimize(path, zOrderColumns: ["nope"])));

        string clustered = path + "_clustered";
        try
        {
            Delta.CreateTable(clustered, PolarsSchema.From<Row>(), clusterBy: ["Id"]);
            Assert.Equal("OPTIMIZE command for Delta table with clustering doesn't support partition predicates. Please remove the predicates: (Id = 1).",
                Refusal(() => Delta.Optimize(clustered, partitionFilters: new() { ["Id"] = "1" })));
        }
        finally
        {
            if (Directory.Exists(clustered)) Directory.Delete(clustered, true);
        }
    });

    [Fact]
    public void A_row_index_offset_past_the_engines_is_refused_before_reading() => InDirectory("rowindex", path =>
    {
        Write(path, [new Row(1, "a")]);
        var refused = Assert.ThrowsAny<ArgumentOutOfRangeException>(() => LazyFrame.ScanDelta(path, rowIndexName: "i", rowIndexOffset: 3_000_000_000u).Dispose());
        Assert.Contains("The row index offset 3000000000 is above 2147483647", refused.Message);
    });

    [Fact]
    public void An_unreadable_type_change_record_reads_each_file_in_its_own_types() => InDirectory("typechanges", path =>
    {
        Write(path, [new Row(1, "a")]);
        var fs = new LocalFileSystem(path);
        Snapshot snapshot = Snapshot.Load(fs);
        StructType schema = new([.. snapshot.Schema.Fields.Select(f => f.Name != "Id" ? f : new StructField
        {
            Name = f.Name, Type = f.Type, Nullable = f.Nullable, JsonMetadataKeys = f.JsonMetadataKeys,
            Metadata = new Dictionary<string, string>(f.Metadata) { [SchemaEvolution.TypeChangesKey] = "{not json" },
        })]);
        MetadataAction m = snapshot.Metadata;
        Transaction.Start(fs, snapshot, "CHANGE COLUMN").SetMetadata(new MetadataAction
        {
            Id = m.Id, SchemaString = schema.ToJson(), PartitionColumns = m.PartitionColumns, Configuration = m.Configuration, CreatedTime = m.CreatedTime,
        }).Commit();
        Assert.Equal([new Row(1, "a")], Rows<Row>(path));
    });

    [Fact]
    public void Columns_that_constraints_or_generated_columns_read_are_not_dropped_renamed_or_retyped() => InDirectory("dependents", path =>
    {
        Delta.CreateTable(path, PolarsSchema.From<Wide>(), generatedColumns: [new("N", "CAST(Id AS BIGINT) * 2")], properties: new()
        {
            ["delta.columnMapping.mode"] = "name", ["delta.enableTypeWidening"] = "true",
        });
        Delta.AddConstraint(path, "named", "length(S) > 0");
        const string ByConstraint = "because this column is referenced by the following check constraint(s):\ndelta.constraints.named -> length(S) > 0";
        Assert.Equal($"Cannot alter column S {ByConstraint}", Refusal(() => Delta.DropColumns(path, ["s"])));
        Assert.Equal($"Cannot alter column S {ByConstraint}", Refusal(() => Delta.RenameColumn(path, "S", "T")));
        const string ByGenerated = "because this column is referenced by the following generated column(s):\nN -> CAST(Id AS BIGINT) * 2";
        Assert.Equal($"Cannot alter column Id {ByGenerated}", Refusal(() => Delta.ChangeColumnType(path, "Id", DataType.Int64)));
        Assert.Equal($"Cannot alter column Id {ByGenerated}", Refusal(() => Delta.RenameColumn(path, "Id", "Key")));
        Assert.Equal(1, Latest(path).Version); // nothing committed after the constraint

        // Once the constraint is gone, the column goes too.
        Delta.DropConstraint(path, "named");
        Delta.DropColumns(path, ["S"]);
        Assert.Equal(["Id", "N"], Latest(path).Schema.Fields.Select(f => f.Name));
    });

    private sealed record Shouted(int ID, string? s);
    private sealed record ShoutedNested(int ID, ShoutedInner t);
    private sealed record ShoutedInner(int a, string? B);
    private sealed record Twins(int Id, int ID);

    [Fact]
    public void Written_columns_and_fields_match_the_tables_in_any_case() => InDirectory("anycase", path =>
    {
        // As Spark (normalizeColumnNames): the data's names take the table's spelling, at any depth.
        Write(path, [new Row(1, "a")]);
        Write(path, [new Shouted(2, "b")]);
        Assert.Equal(["Id", "S"], Latest(path).Schema.Fields.Select(f => f.Name));
        Assert.Equal([new Row(1, "a"), new Row(2, "b")], Rows<Row>(path));

        string nested = path + "_nested";
        try
        {
            Write(nested, [new Nested(1, new Inner(10, "x"))]);
            Write(nested, [new ShoutedNested(2, new ShoutedInner(20, "y"))]);
            Assert.Equal([new Nested(1, new Inner(10, "x")), new Nested(2, new Inner(20, "y"))], Rows<Nested>(nested));
            // With evolution too: a new column is added, the others keep the table's names.
            using (DataFrame more = DataFrame.From<Wide>([new(3, "c", 7)]).Rename(["Id", "S"], ["ID", "s"]))
                more.WriteDelta(path, mode: DeltaSaveMode.Append, canEvolve: true);
            Assert.Equal(["Id", "S", "N"], Latest(path).Schema.Fields.Select(f => f.Name));
            Assert.Equal("The data has the columns 'Id' and 'ID', which differ only in case: Delta matches column names without regard to case; rename one of them.",
                Refusal(() => Write(path, [new Twins(4, 4)])));
        }
        finally
        {
            if (Directory.Exists(nested)) Directory.Delete(nested, true);
        }
    });

    // ---- REPLACE TABLE ----

    [Fact]
    public void Replace_writes_a_checkpoint_when_one_is_due() => InDirectory("replacecheckpoint", path =>
    {
        Delta.CreateTable(path, PolarsSchema.From<Row>(), properties: new() { ["delta.checkpointInterval"] = "2" });
        Write(path, [new Row(1, "a")]);
        Delta.ReplaceTable(path, PolarsSchema.From<Replaced>(), properties: new() { ["delta.checkpointInterval"] = "2" });
        Assert.True(File.Exists(Path.Combine(path, "_delta_log", "00000000000000000002.checkpoint.parquet")));
    });

    [Fact]
    public void Dates_outside_years_1_to_9999_are_partition_values_too() => InDirectory("farDates", path =>
    {
        // Days since 1970 in the years 10183 and -2 (Spark writes a sign before such a year).
        using DataFrame rows = DataFrame.From<IdOnly>([new(1), new(2)])
            .WithColumns(When(Col("Id") == 1).Then(Lit(3_000_000)).Otherwise(Lit(-720_000)).Cast(DataType.Date).Alias("D"));
        rows.WriteDelta(path, mode: DeltaSaveMode.Append, partitionBy: "D", mkdir: true);
        Assert.Equal(["+10183-09-21", "-0002-09-16"], Latest(path).Files.Select(f => f.PartitionValues["D"]!).Order(StringComparer.Ordinal));
        using DataFrame read = DataFrame.ReadDelta(path).Sort("Id").WithColumns(Col("D").Cast(DataType.Int32));
        Assert.Equal([3_000_000, -720_000], read["D"].ToArray<int>());
    });

    [Fact]
    public void Replace_gives_a_new_definition_removes_the_rows_and_keeps_history_and_what_Spark_keeps() => InDirectory("replace", path =>
    {
        Delta.CreateTable(path, PolarsSchema.From<Row>(), partitionBy: ["S"], properties: new()
        {
            ["delta.enableDeletionVectors"] = "true", [DeltaTableProperties.EnableChangeDataFeed] = "true", ["foo"] = "1",
            [DeltaTableProperties.EnableRowTracking] = "true",
        });
        Write(path, [new Row(1, "a"), new Row(2, "b")]);
        Delta.AddConstraint(path, "c", "Id > 0");
        Snapshot old = Latest(path);

        Delta.ReplaceTable(path, PolarsSchema.From<Replaced>(), properties: new() { ["bar"] = "2" });
        Snapshot table = Latest(path);
        Assert.Equal(3, table.Version);
        Assert.NotEqual(old.Metadata.Id, table.Metadata.Id);
        Assert.Equal(["K", "V"], table.Schema.Fields.Select(f => f.Name));
        Assert.Empty(table.PartitionColumns);
        Assert.Empty(table.Files);
        Assert.Equal(
            ["bar", "delta.enableDeletionVectors", "delta.enableRowTracking", RowTracking.MaterializedRowCommitVersionKey, RowTracking.MaterializedRowIdKey],
            table.Metadata.Configuration.Keys.Order(StringComparer.Ordinal));
        Assert.Equal(old.Metadata.Configuration[RowTracking.MaterializedRowIdKey], table.Metadata.Configuration[RowTracking.MaterializedRowIdKey]);
        Assert.Equal(old.Protocol.WriterFeatures!.Order(), table.Protocol.WriterFeatures!.Order()); // not lowered
        Assert.Equal("REPLACE TABLE", CommitInfo(path, 3).GetProperty("operation").GetString());
        // The log says the properties the table keeps, those carried over and worked out among them, as Spark does.
        Assert.Equal(table.Metadata.Configuration, JsonSerializer.Deserialize<Dictionary<string, string>>(CommitInfo(path, 3).GetProperty("operationParameters").GetProperty("properties").GetString()!));
        Assert.Equal(2, Actions(path, 3, "remove").Count);

        // Time travel reads the old definition and rows.
        Assert.Equal([new Row(1, "a"), new Row(2, "b")], Rows<Row>(path, version: 2));
        // The row ids go on after the old ones.
        Write(path, [new Replaced(5, "x")]);
        Assert.True(Latest(path).Files.Single().BaseRowId >= 2);
    });

    private sealed record SameNames(int Id, int ID);

    private sealed record SameFields(int Id, SameNames S);

    [Fact]
    public void Columns_no_table_can_have_are_refused_where_it_is_made() => InDirectory("nocolumns", path =>
    {
        const string SameName = "Two columns are named 'Id' and 'ID' (case does not tell names apart): give one of them another name.";
        const string NoneLeft = "A table needs a column beside those it is partitioned by (Id, S), which its files do not hold: leave one of them out of the partition columns.";
        Assert.Equal(SameName, Assert.Throws<DeltaException>(() => Delta.CreateTable(path, PolarsSchema.From<SameNames>())).Message);
        Assert.Equal("Two fields are named 'S.Id' and 'S.ID' (case does not tell names apart): give one of them another name.",
            Assert.Throws<DeltaException>(() => Delta.CreateTable(path, PolarsSchema.From<SameFields>())).Message);
        Assert.Equal(NoneLeft, Assert.Throws<DeltaException>(() => Delta.CreateTable(path, PolarsSchema.From<Row>(), partitionBy: ["Id", "S"])).Message);
        using DataFrame twins = DataFrame.From<SameNames>([new(1, 2)]), rows = DataFrame.From<Row>([new(1, "a")]);
        Assert.Equal(SameName, Assert.Throws<DeltaException>(() => twins.Lazy().SinkDelta(path)).Message);
        Assert.Equal(NoneLeft, Assert.Throws<DeltaException>(() => rows.Lazy().SinkDelta(path, partitionBy: Col("*"))).Message);
        Assert.False(Directory.Exists(path) && Directory.EnumerateFiles(path, "*", SearchOption.AllDirectories).Any());
    });

    [Fact]
    public void Replace_needs_a_table_unless_orCreate() => InDirectory("replacenone", path =>
    {
        Assert.Equal($"No Delta table at {path} to replace; use orCreate to create one.", Refusal(() => Delta.ReplaceTable(path, PolarsSchema.From<Row>())));
        Delta.ReplaceTable(path, PolarsSchema.From<Row>(), orCreate: true);
        Assert.Equal("CREATE OR REPLACE TABLE", CommitInfo(path, 0).GetProperty("operation").GetString());
        Write(path, [new Row(1, "a")]);
        Delta.ReplaceTable(path, PolarsSchema.From<Replaced>(), orCreate: true);
        Assert.Equal("CREATE OR REPLACE TABLE", CommitInfo(path, 2).GetProperty("operation").GetString());
        Assert.Empty(Latest(path).Files);
    });

    [Fact]
    public void A_clustered_table_replaced_unclustered_keeps_an_empty_clustering_domain() => InDirectory("replacecluster", path =>
    {
        Delta.CreateTable(path, PolarsSchema.From<Row>(), clusterBy: ["Id"]);
        Delta.ReplaceTable(path, PolarsSchema.From<Row>());
        Assert.Equal("""{"clusteringColumns":[],"domainName":"delta.clustering"}""", Action(path, 1, "domainMetadata").GetProperty("configuration").GetString());
        Assert.Empty(Delta.Detail(path).ClusteringColumns);
    });

    private static Dictionary<string, StructField> Mapped(Snapshot table)
    {
        Dictionary<string, StructField> fields = [];
        Walk(table.Schema, "");
        return fields;

        void Walk(StructType type, string path)
        {
            foreach (StructField field in type.Fields)
            {
                fields[path + field.Name] = field;
                if (field.Type is StructType inner) Walk(inner, path + field.Name + ".");
            }
        }
    }

    [Fact]
    public void Replaced_under_column_mapping_a_column_whose_name_and_type_stay_keeps_its_id_and_new_ones_go_on() => InDirectory("replacemapped", path =>
    {
        Dictionary<string, string> mapped = new() { ["delta.columnMapping.mode"] = "name" };
        Delta.CreateTable(path, PolarsSchema.From<Wide>(), properties: mapped);
        Dictionary<string, StructField> old = Mapped(Latest(path));
        Assert.Equal((1, 2, 3), (old["Id"].FieldId, old["S"].FieldId, old["N"].FieldId));

        // As Spark: a name matched in any case and the same type keep the id and physical name; a changed type or a
        // new column takes the next id after the old highest one.
        Delta.ReplaceTable(path, PolarsSchema.From<Remapped>(), properties: mapped);
        Snapshot table = Latest(path);
        Dictionary<string, StructField> now = Mapped(table);
        Assert.Equal((1, old["Id"].PhysicalName), (now["ID"].FieldId, now["ID"].PhysicalName));
        Assert.Equal((4, 5), (now["S"].FieldId, now["M"].FieldId));
        Assert.NotEqual(old["S"].PhysicalName, now["S"].PhysicalName);
        Assert.Equal("5", table.Metadata.Configuration["delta.columnMapping.maxColumnId"]);

        // Another mode: every column gets a new id, still after the highest.
        Delta.ReplaceTable(path, PolarsSchema.From<Remapped>(), properties: new() { ["delta.columnMapping.mode"] = "id" });
        Assert.Equal([6, 7, 8], Mapped(Latest(path)).Values.Select(f => f.FieldId!.Value).Order());
        // Without column mapping given again, none (as Spark: the path table does not keep it).
        Delta.ReplaceTable(path, PolarsSchema.From<Remapped>());
        Assert.All(Mapped(Latest(path)).Values, f => Assert.Null(f.FieldId));
    });

    [Fact]
    public void Replaced_under_column_mapping_a_struct_whose_type_changes_gets_a_new_id_and_its_unchanged_children_keep_theirs() => InDirectory("replacenested", path =>
    {
        Dictionary<string, string> mapped = new() { ["delta.columnMapping.mode"] = "name" };
        Delta.CreateTable(path, PolarsSchema.From<Nested>(), properties: mapped);
        Dictionary<string, StructField> old = Mapped(Latest(path));
        Delta.ReplaceTable(path, PolarsSchema.From<NestedChanged>(), properties: mapped);
        Dictionary<string, StructField> now = Mapped(Latest(path));
        Assert.Equal(old["Id"].FieldId, now["Id"].FieldId);
        Assert.Equal(old["T.B"].PhysicalName, now["T.B"].PhysicalName);
        // Numbered parent first, as Spark: T, then T.A.
        Assert.Equal((5, 6), (now["T"].FieldId!.Value, now["T.A"].FieldId!.Value));
        // An unchanged struct keeps its id and its children's.
        Delta.ReplaceTable(path, PolarsSchema.From<NestedChanged>(), properties: mapped);
        Assert.Equal([.. now.Select(p => (p.Key, p.Value.FieldId))], Mapped(Latest(path)).Select(p => (p.Key, p.Value.FieldId)));
    });

    [Fact]
    public void A_table_with_rows_column_mapping_and_the_change_data_feed_cannot_be_replaced_without_one_of_its_columns() => InDirectory("replacecdf", path =>
    {
        Dictionary<string, string> both = new() { ["delta.columnMapping.mode"] = "name", [DeltaTableProperties.EnableChangeDataFeed] = "true" };
        Delta.CreateTable(path, PolarsSchema.From<Row>(), properties: both);
        Write(path, [new Row(1, "a")]);

        // As Spark: dropping (or renaming, or retyping) a column is refused.
        string refusal = Refusal(() => Delta.ReplaceTable(path, PolarsSchema.From<IdOnly>(), properties: both));
        Assert.StartsWith(
            """Operation "REPLACE TABLE" is not allowed when the table has enabled change data feed (CDF) and has undergone schema changes using DROP COLUMN or RENAME COLUMN: the new schema drops or renames 'S'""",
            refusal);
        Assert.Equal(1, Latest(path).Version);
        // Adding one is not; nor, on a table without rows, anything.
        Delta.ReplaceTable(path, PolarsSchema.From<Wide>(), properties: both);
        Delta.ReplaceTable(path, PolarsSchema.From<IdOnly>(), properties: both);
        // Nor, once it has rows again, a definition without the change data feed (a path table does not keep it).
        Write(path, [new IdOnly(1)]);
        Delta.ReplaceTable(path, PolarsSchema.From<IdLong>(), properties: new() { ["delta.columnMapping.mode"] = "name" });
        Assert.Equal(5, Latest(path).Version);
    });

    // ---- SHALLOW CLONE ----

    [Fact]
    public void A_clones_lite_vacuum_leaves_the_sources_files_alone() => InDirectory("clonelite", root =>
    {
        // The clone's log removes a source file (file:/… as Spark writes it): a lite vacuum of the clone must not delete it.
        string source = Path.Combine(root, "source"), clone = Path.Combine(root, "clone");
        Write(source, [new Row(1, "a")]);
        Write(source, [new Row(2, "b")]);
        Delta.Clone(source, clone);
        string[] sources = [.. Directory.GetFiles(source, "*.parquet")];
        Delta.Delete(clone, Col("Id") == 1);
        Assert.Equal(0, Delta.Vacuum(clone, retentionHours: 0, enforceRetention: false, dryRun: true, vacuumModeFull: false));
        Assert.Equal(0, Delta.Vacuum(clone, retentionHours: 0, enforceRetention: false, vacuumModeFull: false));
        Assert.All(sources, f => Assert.True(File.Exists(f), f));
        Assert.Equal([new Row(2, "b")], Rows<Row>(clone));
        Assert.Equal([new Row(1, "a"), new Row(2, "b")], Rows<Row>(source));
    });

    [Fact]
    public void A_clone_of_a_source_at_an_odd_path_reads_purges_restores_and_vacuums() => InDirectory("cloneodd", root =>
    {
        // The source's files have %, # and a space in their paths (its directory, a partition value's escape): the
        // clone's log names them, and their deletion vectors, by encoded file: URIs, which each operation decodes once.
        string source = Path.Combine(root, "so urce#%41"), clone = Path.Combine(root, "clone");
        Delta.CreateTable(source, PolarsSchema.From<Labeled>(), partitionBy: ["S"], properties: new() { ["delta.enableDeletionVectors"] = "true" });
        Write(source, [new Labeled(1, "a%41#b"), new Labeled(2, "a%41#b"), new Labeled(3, "c d"), new Labeled(4, "c d")]);
        Delta.Delete(source, Col("Id") == 2);
        Labeled[] live = [new(1, "a%41#b"), new(3, "c d"), new(4, "c d")];
        string[] sources = [.. Directory.GetFiles(source, "*.*", SearchOption.AllDirectories).Where(f => !f.Contains("_delta_log"))];
        Delta.Clone(source, clone);

        Snapshot table = Latest(clone);
        Assert.All(table.Files, f => Assert.StartsWith("file:" + Path.GetDirectoryName(Path.GetFullPath(source)) + "/so%20urce%23%2541/S=", f.Path));
        Assert.Contains(table.Files, f => f.Path.Contains("/S=a%252541%2523b/") && f.DeletionVector is { StorageType: "p" } dv
            && dv.PathOrInlineDv.Contains("/so%20urce%23%2541/"));
        Assert.Equal(live, Rows<Labeled>(clone));
        Delta.Purge(clone); // reads every file's footer, and rewrites the one with deleted rows into the clone
        Assert.Equal(live, Rows<Labeled>(clone));
        Delta.Delete(clone, Col("Id") == 3); // a deletion vector of the clone on a file of the source
        Assert.Equal([new Labeled(1, "a%41#b"), new Labeled(4, "c d")], Rows<Labeled>(clone));
        Delta.Restore(clone, version: 0); // finds the source's files where they are
        Assert.Equal(live, Rows<Labeled>(clone));
        // Vacuums delete the clone's own files the restore removed (the purge's, the delete's vector), never the source's.
        Assert.True(Delta.Vacuum(clone, retentionHours: 0, enforceRetention: false, vacuumModeFull: false) > 0);
        Delta.Vacuum(clone, retentionHours: 0, enforceRetention: false);
        Assert.All(sources, f => Assert.True(File.Exists(f), f));
        Assert.Equal(live, Rows<Labeled>(clone));
        Assert.Equal(live, Rows<Labeled>(source));
    });

    [Fact]
    public void A_table_at_a_file_url_lives_in_the_directory_its_plain_text_names() => InDirectory("fileurl", root =>
    {
        // A file:// URL names its directory by plain text (as Hadoop's Path reads one): "a b%41" is that directory, for
        // the data files, the log and every read; it is a local table, cloned as one.
        string dir = Path.Combine(root, "a b%41"), url = "file://" + dir, clone = Path.Combine(root, "clone");
        Row[] rows = [new(1, "a"), new(2, "b")];
        using (DataFrame df = DataFrame.From(rows)) df.WriteDelta(url, mkdir: true);
        Assert.True(Directory.Exists(Path.Combine(dir, "_delta_log")));
        Assert.NotEmpty(Directory.GetFiles(dir, "*.parquet"));
        Assert.Equal(["_delta_log", "a b%41"], Directory.GetFileSystemEntries(root, "*", SearchOption.AllDirectories)
            .Where(Directory.Exists).Select(Path.GetFileName).Order(StringComparer.Ordinal));
        Assert.Equal(rows, Rows<Row>(url));
        Assert.Equal(rows, Rows<Row>(dir));

        Delta.Clone(url, clone);
        Assert.All(Latest(clone).Files, f => Assert.StartsWith(StorageLocations.EncodeAbsolute(dir) + "/", f.Path));
        Assert.Equal(rows, Rows<Row>(clone));
    });

    [Fact]
    public void A_clone_refers_to_the_sources_files_and_lives_on_its_own() => InDirectory("clone", root =>
    {
        string source = Path.Combine(root, "source"), clone = Path.Combine(root, "clone");
        Delta.CreateTable(source, PolarsSchema.From<Row>(), properties: new() { ["delta.enableDeletionVectors"] = "true", ["foo"] = "1" });
        Write(source, [new Row(1, "a"), new Row(2, "b"), new Row(3, "c")]);
        Delta.Delete(source, Col("Id") == 2);
        Delta.Clone(source, clone, properties: new() { ["bar"] = "2" });

        Snapshot table = Latest(clone);
        Assert.Equal(0, table.Version);
        Assert.NotEqual(Latest(source).Metadata.Id, table.Metadata.Id);
        Assert.Equal(("1", "2"), (table.Metadata.Configuration["foo"], table.Metadata.Configuration["bar"]));
        Assert.All(table.Files, f => Assert.StartsWith("file:/" + Path.GetFullPath(source).TrimStart('/'), f.Path, StringComparison.Ordinal));
        Assert.Contains(table.Files, f => f.DeletionVector is { StorageType: "p" });
        JsonElement info = CommitInfo(clone, 0);
        Assert.Equal("CLONE", info.GetProperty("operation").GetString());
        Assert.Equal(($"delta.`{Path.GetFullPath(source)}`", "2"), (Parameter(info, "source"), Parameter(info, "sourceVersion")));
        Assert.Equal([new Row(1, "a"), new Row(3, "c")], Rows<Row>(clone));

        // Its writes stay in it, and its vacuum leaves the source's files alone.
        Write(clone, [new Row(9, "z")]);
        Delta.Delete(clone, Col("Id") == 1);
        Delta.Vacuum(clone, retentionHours: 0, enforceRetention: false);
        Assert.Equal([new Row(3, "c"), new Row(9, "z")], Rows<Row>(clone));
        Assert.Equal([new Row(1, "a"), new Row(3, "c")], Rows<Row>(source));

        // A clone of the clone refers to the original files; a clone of an older version.
        string again = Path.Combine(root, "again"), old = Path.Combine(root, "old");
        Delta.Clone(clone, again);
        Assert.Equal(Rows<Row>(clone), Rows<Row>(again));
        Delta.Clone(source, old, version: 1);
        Assert.Equal([new Row(1, "a"), new Row(2, "b"), new Row(3, "c")], Rows<Row>(old));
    });

    [Fact]
    public void A_clone_needs_an_empty_location_outside_the_source_on_its_store() => InDirectory("clonebad", root =>
    {
        string source = Path.Combine(root, "source");
        Write(source, [new Row(1, "a")]);
        string taken = Path.Combine(root, "taken");
        Directory.CreateDirectory(taken);
        File.WriteAllText(Path.Combine(taken, "x.txt"), "x");
        Assert.Equal($"Cannot clone into {taken}: the location is not empty.", Refusal(() => Delta.Clone(source, taken)));
        Assert.StartsWith("Cannot clone", Refusal(() => Delta.Clone(source, Path.Combine(source, "inner"))));
        Assert.StartsWith("Cannot clone", Refusal(() => Delta.Clone(source, "s3://bucket/clone")));
        // Buckets of two providers: the clone reads the source's files with the target's settings.
        Assert.Equal("Cannot clone s3://bucket/source into gs://other/clone: the source lies with Aws and the target with Gcp; "
                     + "the clone reads the source's files with the target's settings, so both must lie with one provider.",
            Refusal(() => Delta.Clone("s3://bucket/source", "gs://other/clone")));
        Assert.Throws<ArgumentException>(() => Delta.Clone(source, Path.Combine(root, "both"), version: 0, asOf: DateTimeOffset.UtcNow));
    });

    // ---- CONVERT TO DELTA ----

    private static void Parquet<T>(string file, IEnumerable<T> rows)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(file)!);
        using DataFrame df = DataFrame.From(rows);
        df.WriteParquet(file, statistics: true);
    }

    [Fact]
    public void Convert_lists_the_files_with_their_schema_and_statistics() => InDirectory("convert", path =>
    {
        Parquet(Path.Combine(path, "a.parquet"), [new Row(1, "a")]);
        Parquet(Path.Combine(path, "b.parquet"), [new Wide(2, "b", 5)]);
        Parquet(Path.Combine(path, "_skipped", "c.parquet"), [new Row(3, "c")]);
        Parquet(Path.Combine(path, ".hidden.parquet"), [new Row(4, "d")]);
        Delta.ConvertToDelta(path);

        Snapshot table = Latest(path);
        Assert.Equal(["Id", "S", "N"], table.Schema.Fields.Select(f => f.Name));
        Assert.Equal(["a.parquet", "b.parquet"], table.Files.Select(f => f.Path).Order(StringComparer.Ordinal));
        Assert.All(table.Files, f => Assert.NotNull(f.Stats));
        JsonElement info = CommitInfo(path, 0);
        Assert.Equal("CONVERT", info.GetProperty("operation").GetString());
        Assert.Equal(("2", "[]", "true", "parquet"), (Parameter(info, "numFiles"), Parameter(info, "partitionedBy"), Parameter(info, "collectStats"), Parameter(info, "sourceFormat")));
        Assert.Equal([new Wide(1, "a", null), new Wide(2, "b", 5)], Rows<Wide>(path));

        // Converting a table again does nothing.
        Delta.ConvertToDelta(path);
        Assert.Equal(0, Latest(path).Version);
    });

    [Fact]
    public void Convert_reads_partition_values_from_Hive_directories() => InDirectory("convertparts", path =>
    {
        Parquet(Path.Combine(path, "S=a b", "f.parquet"), [new IdOnly(1)]);
        Parquet(Path.Combine(path, "S=x%2Fy", "f.parquet"), [new IdOnly(2)]);
        Parquet(Path.Combine(path, "S=__HIVE_DEFAULT_PARTITION__", "f.parquet"), [new IdOnly(3)]);
        Delta.ConvertToDelta(path, partitionBy: PolarsSchema.From([("S", DataType.String)]), collectStatistics: false);

        Snapshot table = Latest(path);
        Assert.Equal(["S"], table.PartitionColumns);
        Assert.Equal(["S=__HIVE_DEFAULT_PARTITION__/f.parquet", "S=a%20b/f.parquet", "S=x%252Fy/f.parquet"], table.Files.Select(f => f.Path).Order(StringComparer.Ordinal));
        Assert.All(table.Files, f => Assert.Null(f.Stats));
        Assert.Equal([new Row(1, "a b"), new Row(2, "x/y"), new Row(3, null)], Rows<Row>(path));
    });

    [Fact]
    public void Convert_reads_escaped_bytes_of_directories_as_UTF8() => InDirectory("convertutf8", path =>
    {
        Parquet(Path.Combine(path, "S=%C3%A9", "f.parquet"), [new IdOnly(1)]);
        Parquet(Path.Combine(path, "S=%41+b", "f.parquet"), [new IdOnly(2)]);
        Delta.ConvertToDelta(path, partitionBy: PolarsSchema.From([("S", DataType.String)]), collectStatistics: false);

        Assert.Equal([new Row(1, "é"), new Row(2, "A+b")], Rows<Row>(path).OrderBy(r => r.Id));
    });

    [Fact]
    public void Convert_writes_partition_values_as_Spark_writes_them() => InDirectory("converttext", root =>
    {
        // A directory's value of the column's type goes into the log as Spark writes that value; other text is refused.
        var partitions = PolarsSchema.From([("I", DataType.Int32), ("D", DataType.Float64), ("M", DataType.Decimal(10, 2)), ("B", DataType.Boolean)]);
        string path = Path.Combine(root, "good");
        Parquet(Path.Combine(path, "I=01", "D=1e2", "M=1.5", "B=TRUE", "f.parquet"), [new IdOnly(1)]);
        Delta.ConvertToDelta(path, partitionBy: partitions, collectStatistics: false);
        Assert.Equal(new Dictionary<string, string?> { ["I"] = "1", ["D"] = "100.0", ["M"] = "1.50", ["B"] = "true" },
            Assert.Single(Latest(path).Files).PartitionValues);

        string bad = Path.Combine(root, "bad");
        Parquet(Path.Combine(bad, "I=1.0", "D=1", "M=1.239", "B=true", "f.parquet"), [new IdOnly(1)]);
        var refused = Assert.Throws<DeltaException>(() => Delta.ConvertToDelta(bad, partitionBy: partitions, collectStatistics: false));
        Assert.Contains("The partition value '1.0' of I=1.0/D=1/M=1.239/B=true/f.parquet (the partition column I) is not a value of integer", refused.Message);
    });

    private sealed record Part(int Id, int P);

    [Fact]
    public void Partition_text_that_is_no_value_of_its_type_is_refused() => InDirectory("partitiontext", path =>
    {
        using (DataFrame df = DataFrame.From([new Part(1, 7)])) df.WriteDelta(path, partitionBy: "P", mkdir: true);
        Assert.Equal([new Part(1, 7)], Rows<Part>(path));
        // The log as a foreign writer may give it: a fraction in an integer column.
        string log = Path.Combine(path, "_delta_log", $"{0:D20}.json");
        File.WriteAllText(log, File.ReadAllText(log).Replace("\"P\":\"7\"", "\"P\":\"7.0\"", StringComparison.Ordinal));
        var refused = Assert.Throws<DeltaException>(() => Rows<Part>(path));
        Assert.StartsWith("The partition value '7.0' of column 'P' of the file P=7/", refused.Message);
        Assert.Contains("is not a value of integer: digits with an optional sign", refused.Message);
    });

    private sealed record Typed(int Id, decimal M, float F, double D, bool B, long L);

    [Fact]
    public void A_table_with_variant_columns_reads_partition_values_as_any_table() => InDirectory("variantparts", path =>
    {
        // A table with a variant column is read by the managed scan, its partition values handed to it as values.
        Typed[] rows = [new(1, 1.5m, 0.1f, 1e10, true, 7), new(2, -0.25m, -2.5e-5f, double.NegativeInfinity, false, -9_000_000_000)];
        using (DataFrame df = DataFrame.From(rows)) df.WriteDelta(path, partitionBy: Selectors.ByName("M", "F", "D", "B", "L"), mkdir: true);
        Assert.Equal(rows, Rows<Typed>(path));

        // The same table with a variant column (no file holds it) and the variantType feature.
        AddVariantColumn(path);
        using DataFrame read = DataFrame.ReadDelta(path);
        using DataFrame typed = read.Drop("V").Sort("Id");
        Assert.Equal(rows, typed.AsEnumerable<Typed>());
    });

    [Fact]
    public void A_table_with_variant_columns_reads_the_Hive_null_marker_as_a_string() => InDirectory("variantmarker", path =>
    {
        // A log's partition value "__HIVE_DEFAULT_PARTITION__" is that string (as Spark reads it); null is a JSON null.
        Labeled[] rows = [new(1, "__HIVE_DEFAULT_PARTITION__"), new(2, null), new(3, "x")];
        using (DataFrame df = DataFrame.From(rows)) df.WriteDelta(path, partitionBy: Selectors.ByName("S"), mkdir: true);
        Assert.Equal(rows, Rows<Labeled>(path));
        AddVariantColumn(path);
        using DataFrame read = DataFrame.ReadDelta(path);
        using DataFrame typed = read.Drop("V").Sort("Id");
        Assert.Equal(rows, typed.AsEnumerable<Labeled>());
    });

    private sealed record Labeled(int Id, string? S);

    [Fact]
    public void Float_partition_values_are_written_as_Spark_writes_them() => InDirectory("floatparts", path =>
    {
        // Java's Double.toString / Float.toString, as Spark writes them: a float's own shortest digits, not its double's.
        Floating[] rows =
        [
            new(1, 0.1f, 1e16), new(2, 1e7f, 1e7), new(3, 1e-4f, 1e-4), new(4, -0.0f, -0.0),
            new(5, float.MaxValue, 0.1), new(6, float.NaN, double.PositiveInfinity), new(7, 1.5f, 12345678.0),
        ];
        using (DataFrame df = DataFrame.From(rows)) df.WriteDelta(path, partitionBy: Selectors.ByName("F", "D"), mkdir: true);
        string[] expected = ["0.1|1.0E16", "1.0E7|1.0E7", "1.0E-4|1.0E-4", "-0.0|-0.0", "3.4028235E38|0.1", "NaN|Infinity", "1.5|1.2345678E7"];
        Assert.Equal(expected.Order(StringComparer.Ordinal),
            Latest(path).Files.Select(f => $"{f.PartitionValues["F"]}|{f.PartitionValues["D"]}").Order(StringComparer.Ordinal));
        // Directory names follow the text.
        Assert.Contains(Latest(path).Files, f => f.Path.StartsWith("F=0.1/D=1.0E16/", StringComparison.Ordinal));
        Assert.Equal(rows, Rows<Floating>(path));
    });

    private sealed record Floating(int Id, float F, double D);

    // Adds a variant column V (no file holds it) and the variantType feature to version 0's log: the managed scan reads the table.
    private static void AddVariantColumn(string path)
    {
        string log = Path.Combine(path, "_delta_log", $"{0:D20}.json");
        IEnumerable<string> lines = File.ReadAllLines(log).Select(line =>
        {
            JsonNode action = JsonNode.Parse(line)!;
            if (action["protocol"] is JsonObject protocol)
            {
                protocol["minReaderVersion"] = 3;
                protocol["minWriterVersion"] = 7;
                foreach (string features in (string[])["readerFeatures", "writerFeatures"])
                {
                    if (protocol[features] is not JsonArray list) protocol[features] = list = [];
                    list.Add("variantType");
                }
            }
            if (action["metaData"] is JsonObject metadata)
            {
                JsonNode schema = JsonNode.Parse(metadata["schemaString"]!.GetValue<string>())!;
                schema["fields"]!.AsArray().Add(JsonNode.Parse("""{"name":"V","type":"variant","nullable":true,"metadata":{}}"""));
                metadata["schemaString"] = schema.ToJsonString();
            }
            return action.ToJsonString();
        });
        File.WriteAllLines(log, [.. lines]);
    }

    [Fact]
    public void Convert_lists_as_Spark_lists_and_indexes_the_first_32_columns() => InDirectory("convertspark", root =>
    {
        // A directory whose name starts with _ is a partition directory when it holds a =; other hidden names are passed over.
        string parts = Path.Combine(root, "parts");
        Parquet(Path.Combine(parts, "_p=1", "f.parquet"), [new IdOnly(1)]);
        Parquet(Path.Combine(parts, "_tmp", "g.parquet"), [new IdOnly(2)]);
        Parquet(Path.Combine(parts, "_p=2", "_h.parquet"), [new IdOnly(3)]);
        Delta.ConvertToDelta(parts, partitionBy: PolarsSchema.From([("_p", DataType.Int64)]));
        Assert.Equal(["_p=1/f.parquet"], Latest(parts).Files.Select(f => f.Path));

        // Statistics for the first 32 columns only (delta.dataSkippingNumIndexedCols' default), as a write gives them.
        string wide = Path.Combine(root, "wide");
        Directory.CreateDirectory(wide);
        using (DataFrame df = DataFrame.FromSeries(Enumerable.Range(0, 34).Select(static i => new Series($"c{i}", [(long)i]))))
            df.WriteParquet(Path.Combine(wide, "f.parquet"), statistics: true);
        Delta.ConvertToDelta(wide);
        using JsonDocument stats = JsonDocument.Parse(Assert.Single(Latest(wide).Files).Stats!);
        JsonElement minValues = stats.RootElement.GetProperty("minValues");
        Assert.True(minValues.TryGetProperty("c31", out _));
        Assert.False(minValues.TryGetProperty("c32", out _));
    });

    [Fact]
    public void Convert_reads_the_types_as_Spark_reads_them() => InDirectory("converttypes", root =>
    {
        string path = Path.Combine(root, "types");
        Directory.CreateDirectory(path);
        using (DataFrame df = DataFrame.FromSeries(
            Series.From("U8", [(byte)1]), Series.From("U16", [(ushort)1]), Series.From("U32", [uint.MaxValue]),
            Series.From("Local", [new DateTime(2020, 1, 1, 10, 0, 0)])))
            df.WriteParquet(Path.Combine(path, "f.parquet"), statistics: true);
        Delta.ConvertToDelta(path);
        Snapshot table = Latest(path);
        Assert.Equal(
            """{"type":"struct","fields":[{"name":"U8","type":"short","nullable":true,"metadata":{}},{"name":"U16","type":"integer","nullable":true,"metadata":{}},{"name":"U32","type":"long","nullable":true,"metadata":{}},{"name":"Local","type":"timestamp_ntz","nullable":true,"metadata":{}}]}""",
            table.Metadata.SchemaString);
        Assert.Contains(TableFeatures.TimestampNtz, table.Protocol.WriterFeatures!);
        using DataFrame read = DataFrame.ReadDelta(path);
        Assert.Equal((long)uint.MaxValue, read["U32"].ToArray<long>()[0]);

        string unsigned = Path.Combine(root, "unsigned");
        Directory.CreateDirectory(unsigned);
        using (DataFrame df = DataFrame.FromSeries(Series.From("U64", [ulong.MaxValue])))
            df.WriteParquet(Path.Combine(unsigned, "f.parquet"));
        Assert.StartsWith("The column 'U64' of f.parquet is of a type Delta has no counterpart for (UINT64", Refusal(() => Delta.ConvertToDelta(unsigned)));

        string nanos = Path.Combine(root, "nanos");
        Directory.CreateDirectory(nanos);
        using (DataFrame df = DataFrame.FromSeries(Series.From("T", [new DateTime(2020, 1, 1)])).WithColumns(Col("T").Cast(DataType.Datetime(TimeUnit.Nanoseconds))))
            df.WriteParquet(Path.Combine(nanos, "f.parquet"));
        Assert.StartsWith("The column 'T' of f.parquet is of a type Delta has no counterpart for (TIMESTAMP(NANOS))", Refusal(() => Delta.ConvertToDelta(nanos)));
    });

    [Fact]
    public void What_Spark_cannot_convert_is_refused() => InDirectory("convertbad", root =>
    {
        string empty = Path.Combine(root, "empty");
        Directory.CreateDirectory(empty);
        Assert.Equal("No file found in the directory: there is nothing to convert.", Refusal(() => Delta.ConvertToDelta(empty)));

        string conflict = Path.Combine(root, "conflict");
        Parquet(Path.Combine(conflict, "a.parquet"), [new IdOnly(1)]);
        Parquet(Path.Combine(conflict, "b.parquet"), [new IdLong(1)]);
        Assert.StartsWith("Failed to merge the column 'Id': b.parquet holds it as long, earlier files as integer.", Refusal(() => Delta.ConvertToDelta(conflict)));

        string text = Path.Combine(root, "text");
        Parquet(Path.Combine(text, "a.parquet"), [new IdOnly(1)]);
        File.WriteAllText(Path.Combine(text, "notes.txt"), "hi");
        Assert.StartsWith("Could not read the footers of the files", Refusal(() => Delta.ConvertToDelta(text)));

        string parts = Path.Combine(root, "parts");
        Parquet(Path.Combine(parts, "P=1", "a.parquet"), [new IdOnly(1)]);
        Assert.StartsWith("Expecting 0 partition column(s)", Refusal(() => Delta.ConvertToDelta(parts)));
        Assert.StartsWith("The partition value 'x' of", Refusal(() =>
        {
            Parquet(Path.Combine(parts, "P=x", "a.parquet"), [new IdOnly(1)]);
            Delta.ConvertToDelta(parts, partitionBy: PolarsSchema.From([("P", DataType.Int32)]));
        }));
        Assert.False(Directory.Exists(Path.Combine(parts, "_delta_log")) && Directory.EnumerateFiles(Path.Combine(parts, "_delta_log")).Any());

        string latin1 = Path.Combine(root, "latin1");
        Parquet(Path.Combine(latin1, "S=caf%E9", "a.parquet"), [new IdOnly(1)]);
        Assert.StartsWith("The directory 'S=caf%E9' of S=caf%E9/a.parquet escapes bytes that are not UTF-8 text",
            Refusal(() => Delta.ConvertToDelta(latin1, partitionBy: PolarsSchema.From([("S", DataType.String)]))));
    });

    [Fact]
    public void Convert_writes_dates_and_timestamps_of_directories_as_Spark_writes_them() => InDirectory("converttemporal", path =>
    {
        // Read as Spark's cast reads them (unpadded, an offset); a date written as Spark's CONVERT writes it, an instant
        // as Delta writes a partition instant since 3.3 (UTC, with its zone).
        Parquet(Path.Combine(path, "D=2024-1-5", "T=2024-01-01 08%3A00%3A00%2B08%3A00", "f.parquet"), [new IdOnly(1)]);
        Delta.ConvertToDelta(path, partitionBy: PolarsSchema.From([("D", DataType.Date), ("T", DataType.Datetime(TimeUnit.Microseconds, "UTC"))]), collectStatistics: false);
        IReadOnlyDictionary<string, string?> values = Assert.Single(Latest(path).Files).PartitionValues;
        Assert.Equal("2024-01-05", values["D"]);
        Assert.Equal("2024-01-01T00:00:00.000000Z", values["T"]);
    });

    private sealed record Moment(int Id, DateOnly D, DateTime W);

    [Fact]
    public void Scan_reads_partition_dates_and_timestamps_as_skipping_reads_them() => InDirectory("scantemporal", path =>
    {
        // A log another writer wrote: an unpadded date, a wall time with a zone. Read as Spark's cast reads them (the
        // zone left out), the same in the rows as in file skipping, so filters find the row.
        using (DataFrame df = DataFrame.From([new Moment(1, new DateOnly(2024, 1, 5), new DateTime(2024, 1, 1, 8, 0, 0))]))
            df.WriteDelta(path, partitionBy: Selectors.ByName("D", "W"), mkdir: true);
        string commit = Path.Combine(path, "_delta_log", $"{0:D20}.json");
        string log = File.ReadAllText(commit);
        log = System.Text.RegularExpressions.Regex.Replace(log, "\"D\":\"[^\"]*\"", "\"D\":\"2024-1-5\"");
        log = System.Text.RegularExpressions.Regex.Replace(log, "\"W\":\"[^\"]*\"", "\"W\":\"2024-01-01 08:00:00+08:00\"");
        File.WriteAllText(commit, log);

        Assert.Equal([new Moment(1, new DateOnly(2024, 1, 5), new DateTime(2024, 1, 1, 8, 0, 0))], Rows<Moment>(path));
        static long Count(string path, Expr filter)
        {
            using DataFrame found = LazyFrame.ScanDelta(path).Filter(filter).Collect();
            return found.Height;
        }
        Assert.Equal(1, Count(path, Col("D") == Lit(new DateOnly(2024, 1, 5))));
        Assert.Equal(1, Count(path, Col("W") == Lit(new DateTime(2024, 1, 1, 8, 0, 0))));
        Assert.Equal(0, Count(path, Col("W") == Lit(new DateTime(2024, 1, 1, 0, 0, 0))));
    });

    [Fact]
    public void Vacuum_is_full_by_default_as_in_Spark() => InDirectory("vacuumdefault", path =>
    {
        Write(path, [new Row(1, "a")]);
        string orphan = Path.Combine(path, "orphan.parquet");
        File.WriteAllText(orphan, "never committed");
        File.SetLastWriteTimeUtc(orphan, DateTime.UtcNow.AddDays(-30));
        Assert.Equal(0, Delta.Vacuum(path, dryRun: true, vacuumModeFull: false)); // the log removed nothing
        Assert.Equal(1, Delta.Vacuum(path, dryRun: true));                         // the listing finds the orphan
    });
}
