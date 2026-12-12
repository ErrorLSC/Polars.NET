#nullable enable
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Parquet;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// Delta tables with IcebergCompat 2 and 3 (the writer side of UniForm), written as Delta Spark 4.4 writes them: field
/// ids on every Parquet field (list elements and map keys and values from <c>delta.columnMapping.nested.ids</c>), the
/// partition columns in the files after the data columns, the <c>ICEBERG_COMPAT_VERSION</c> tag on every file, and
/// Delta's checks. The facts (ids numbered after the struct ids, pre-order; tags; file layout; refusals) are from
/// Spark's own tables (probe, 2026-12-04).
/// </summary>
public class DeltaIcebergCompatTests
{
    private sealed record Inner(int A, string[] L);
    private sealed record Row(int Id, string S, int[]? Arr, Dictionary<string, Inner>? M, Inner? St, string P);
    private sealed record Flat(int Id, string S, string P);
    private sealed record Plain(int Id, string S);
    private sealed record WithList(int Id, string S, int[]? More);
    private sealed record Priced(int Id, decimal Price);

    private static Dictionary<string, string> Compat(int version, bool uniform = true)
    {
        var properties = new Dictionary<string, string> { [$"delta.enableIcebergCompatV{version}"] = "true" };
        if (uniform) properties["delta.universalFormat.enabledFormats"] = "iceberg";
        return properties;
    }

    private static void InTable(string name, Action<string> body)
    {
        string path = Path.Combine(Path.GetTempPath(), $"delta_iceberg_compat_{name}_{Guid.NewGuid():N}");
        try
        {
            body(path);
        }
        finally
        {
            if (Directory.Exists(path)) Directory.Delete(path, true);
        }
    }

    private static void Append<T>(string path, IEnumerable<T> rows)
    {
        using DataFrame df = DataFrame.From(rows);
        df.WriteDelta(path, mode: DeltaSaveMode.Append, mkdir: true);
    }

    private static Snapshot Latest(string path) => Snapshot.Load(new LocalFileSystem(path));

    private static string[] Operations(string path, long from) =>
        [.. History.Read(new LocalFileSystem(path)).Where(h => h.Version >= from).OrderBy(h => h.Version).Select(h => h.CommitInfo?.Operation ?? "(none)")];

    private static Dictionary<string, ParquetMetadata> Footers(string path)
    {
        Snapshot snapshot = Latest(path);
        var footers = ParquetFooters.Read(new LocalFileSystem(path), [.. snapshot.Files.Select(f => f.DecodedPath)]);
        return snapshot.Files.Select((f, i) => (f.Path, footers[i].Footer)).ToDictionary(p => p.Path, p => p.Footer);
    }

    /// <summary>A footer's fields by dotted path (root left out), with their field ids.</summary>
    private static List<(string Path, int? Id)> FooterFields(ParquetMetadata footer)
    {
        var fields = new List<(string, int?)>();
        int at = 1;
        for (int child = 0; child < footer.Schema[0].ChildCount; child++) Walk("");
        return fields;

        void Walk(string parent)
        {
            ParquetSchemaElement e = footer.Schema[at++];
            string path = parent.Length == 0 ? e.Name : $"{parent}.{e.Name}";
            fields.Add((path, e.FieldId));
            for (int child = 0; child < e.ChildCount; child++) Walk(path);
        }
    }

    /// <summary>The fields Iceberg needs an id on: all but the repeated groups of lists and maps.</summary>
    private static IEnumerable<(string Path, int? Id)> IdBearing(ParquetMetadata footer) =>
        FooterFields(footer).Where(f => !f.Path.EndsWith(".list", StringComparison.Ordinal) && !f.Path.EndsWith(".key_value", StringComparison.Ordinal));

    private static Dictionary<string, int> NestedIds(StructType schema, string column) =>
        new(IcebergCompat.NestedIds(schema.Field(column)!));

    [Fact]
    public void CreateTable_TurnsOnWhatCompatV2Needs_AndNumbersListAndMapFields()
    {
        InTable("create_v2", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Row>(), partitionBy: ["P"], properties: Compat(2));

            Snapshot table = Latest(path);
            Assert.Equal("name", table.Metadata.Configuration["delta.columnMapping.mode"]);
            Assert.Equal("true", table.Metadata.Configuration["delta.universalFormat.iceberg.atomicConversion.supported"]);
            Assert.Contains("icebergCompatV2", table.Protocol.WriterFeatures!);
            Assert.Contains("columnMapping", table.Protocol.WriterFeatures!);
            Assert.DoesNotContain("rowTracking", table.Protocol.WriterFeatures!);

            // Struct ids first (1..9: Id S Arr M M.A M.L St St.A St.L P = 10), then the nested ones in pre-order.
            StructType schema = table.Schema;
            Assert.Equal(10, schema.Fields.Max(f => f.FieldId));
            string arr = schema.Field("Arr")!.PhysicalName, m = schema.Field("M")!.PhysicalName;
            Assert.Equal(new Dictionary<string, int> { [arr + ".element"] = 11 }, NestedIds(schema, "Arr"));
            Assert.Equal(new Dictionary<string, int> { [m + ".key"] = 12, [m + ".value"] = 13 }, NestedIds(schema, "M"));
            var inner = (StructType)((MapType)schema.Field("M")!.Type).ValueType;
            Assert.Equal(14, IcebergCompat.NestedIds(inner.Field("L")!)[inner.Field("L")!.PhysicalName + ".element"]);
            var st = (StructType)schema.Field("St")!.Type;
            Assert.Equal(15, IcebergCompat.NestedIds(st.Field("L")!)[st.Field("L")!.PhysicalName + ".element"]);
            Assert.Empty(NestedIds(schema, "Id")); // every struct field has the key, empty when it holds no list or map
            Assert.True(schema.Field("Id")!.Metadata.ContainsKey(IcebergCompat.NestedIdsKey));
            Assert.Equal("15", table.Metadata.Configuration["delta.columnMapping.maxColumnId"]);
        });
    }

    [Fact]
    public void Files_HoldIdsOnEveryField_ThePartitionColumnsLast_AndTheVersionTag()
    {
        InTable("files_v2", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Row>(), partitionBy: ["P"], properties: Compat(2));
            Append<Row>(path, [
                new(1, "a", [1, 2], new() { ["k"] = new(1, ["u"]) }, new(7, ["w"]), "x"),
                new(2, "b", null, null, null, "y")]);

            Snapshot table = Latest(path);
            Assert.Equal(2, table.Files.Count);
            Assert.All(table.Files, f => Assert.Equal("2", f.Tags![IcebergCompat.VersionTag]));
            StructType schema = table.Schema;
            foreach (ParquetMetadata footer in Footers(path).Values)
            {
                List<(string Path, int? Id)> fields = [.. IdBearing(footer)];
                Assert.All(fields, f => Assert.True(f.Id is not null, $"{f.Path} has no field id"));
                Assert.Equal(fields.Count, fields.Select(f => f.Id).Distinct().Count());
                // Top level: the data columns in schema order, then the partition column, each with its column id.
                string[] top = [.. FooterFields(footer).Where(f => !f.Path.Contains('.')).Select(f => f.Path)];
                Assert.Equal([.. new[] { "Id", "S", "Arr", "M", "St", "P" }.Select(c => schema.Field(c)!.PhysicalName)], top);
                Assert.Equal(schema.Field("P")!.FieldId, fields.Single(f => f.Path == schema.Field("P")!.PhysicalName).Id);
                string arr = schema.Field("Arr")!.PhysicalName;
                Assert.Equal(11, fields.Single(f => f.Path == arr + ".list.element").Id);
                string m = schema.Field("M")!.PhysicalName;
                Assert.Equal(12, fields.Single(f => f.Path == m + ".key_value.key").Id);
                Assert.Equal(13, fields.Single(f => f.Path == m + ".key_value.value").Id);
            }
            // The statistics stay without the partition column (as Spark's).
            Assert.All(table.Files, f => Assert.DoesNotContain(schema.Field("P")!.PhysicalName, f.Stats!));
            using DataFrame read = DataFrame.ReadDelta(path).Sort("Id");
            Assert.Equal(["x", "y"], read.Column("P").ToArray<string>());
            Assert.Equal([1, 2], read.Column("Id").ToArray<int>());
        });
    }

    [Fact]
    public void CompatV3_TurnsRowTrackingOn_AndRewrittenFilesCarryIcebergsLineageIds()
    {
        InTable("v3", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Flat>(), partitionBy: ["P"], properties: Compat(3));
            Append<Flat>(path, [new(1, "a", "x"), new(2, "b", "x")]);
            Delta.Update(path, Col("Id") == 1, new Dictionary<string, Expr> { ["S"] = Lit("u") });

            Snapshot table = Latest(path);
            Assert.Equal("true", table.Metadata.Configuration["delta.enableRowTracking"]);
            Assert.Contains("rowTracking", table.Protocol.WriterFeatures!);
            Assert.Contains("icebergCompatV3", table.Protocol.WriterFeatures!);
            Assert.All(table.Files, f => Assert.Equal("3", f.Tags![IcebergCompat.VersionTag]));
            (string rowId, string version) = RowTracking.MaterializedColumns(table.Metadata)!.Value;
            ParquetMetadata rewritten = Footers(path).Values.Single();
            List<(string Path, int? Id)> fields = FooterFields(rewritten);
            Assert.Equal(IcebergCompat.RowIdFieldId, fields.Single(f => f.Path == rowId).Id);
            Assert.Equal(IcebergCompat.RowCommitVersionFieldId, fields.Single(f => f.Path == version).Id);
            Assert.Equal(2147483540, IcebergCompat.RowIdFieldId);
            Assert.Equal(2147483539, IcebergCompat.RowCommitVersionFieldId);
            using DataFrame read = DataFrame.ReadDelta(path).Sort("Id");
            Assert.Equal(["u", "b"], read.Column("S").ToArray<string>());
        });
    }

    [Fact]
    public void Optimize_KeepsTheTag()
    {
        InTable("optimize", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Flat>(), partitionBy: ["P"], properties: Compat(2));
            Append<Flat>(path, [new(1, "a", "x")]);
            Append<Flat>(path, [new(2, "b", "x")]);

            Assert.Equal(1, Delta.Optimize(path)); // one new file

            Snapshot table = Latest(path);
            Assert.Equal("2", Assert.Single(table.Files).Tags![IcebergCompat.VersionTag]);
            Assert.Equal(Latest(path).Schema.Field("P")!.FieldId, FooterFields(Footers(path).Values.Single()).Single(f => f.Path == table.Schema.Field("P")!.PhysicalName).Id);
        });
    }

    [Fact]
    public void ClusteredOptimize_KeepsTheTagBesideTheCubeTags()
    {
        InTable("clustered", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Plain>(), clusterBy: ["Id"], properties: Compat(2));
            Append<Plain>(path, [new(2, "b")]);
            Append<Plain>(path, [new(1, "a")]);

            Delta.Optimize(path);

            Assert.All(Latest(path).Files, f =>
            {
                Assert.Equal("2", f.Tags![IcebergCompat.VersionTag]);
                Assert.True(f.Tags.Count > 1, "the clustering tags stay too");
            });
        });
    }

    [Fact]
    public void NewListColumns_GetTheirNestedIds_ByAddColumnsAndBySchemaEvolution()
    {
        InTable("evolve", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Plain>(), properties: Compat(2));
            using (DataFrame df = DataFrame.From<WithList>([new(1, "a", [5])]))
                df.WriteDelta(path, mode: DeltaSaveMode.Append, canEvolve: true);
            Delta.AddColumns(path, [new("Tags", DataType.List(DataType.String))]);

            StructType schema = Latest(path).Schema;
            string more = schema.Field("More")!.PhysicalName, tags = schema.Field("Tags")!.PhysicalName;
            // Id 1, S 2, More 3 then its element 4; Tags 5 then its element 6.
            Assert.Equal(new Dictionary<string, int> { [more + ".element"] = 4 }, NestedIds(schema, "More"));
            Assert.Equal(new Dictionary<string, int> { [tags + ".element"] = 6 }, NestedIds(schema, "Tags"));
            ParquetMetadata written = Footers(path).Values.Single();
            Assert.Equal(4, FooterFields(written).Single(f => f.Path == more + ".list.element").Id);
            Assert.All(IdBearing(written), f => Assert.NotNull(f.Id));
        });
    }

    [Fact]
    public void UpgradeUniform_TurnsCompatV2On_PurgesDeletionVectors_AndRewritesTheFiles()
    {
        InTable("upgrade", path =>
        {
            Append<Flat>(path, [new(1, "a", "x"), new(2, "b", "y")]);
            Delta.SetTableProperties(path, new() { ["delta.enableDeletionVectors"] = "true" });
            Delta.Delete(path, Col("Id") == 2);
            long before = Latest(path).Version;

            long rewritten = Delta.UpgradeUniform(path);

            Snapshot table = Latest(path);
            Assert.Equal(["REORG TABLE UPGRADE UNIFORM", "REORG", "SET TBLPROPERTIES"], Operations(path, before + 1));
            Assert.Equal(1, rewritten);
            Assert.Equal("true", table.Metadata.Configuration["delta.enableIcebergCompatV2"]);
            Assert.Equal("false", table.Metadata.Configuration["delta.enableDeletionVectors"]);
            Assert.Equal("name", table.Metadata.Configuration["delta.columnMapping.mode"]);
            Assert.Equal("iceberg", table.Metadata.Configuration["delta.universalFormat.enabledFormats"]);
            Assert.Equal(3, table.Protocol.MinReaderVersion);
            Assert.All(table.Files, f =>
            {
                Assert.Equal("2", f.Tags![IcebergCompat.VersionTag]);
                Assert.Null(f.DeletionVector);
            });
            Assert.All(Footers(path).Values, footer => Assert.All(IdBearing(footer), f => Assert.NotNull(f.Id)));
            using (DataFrame read = DataFrame.ReadDelta(path))
                Assert.Equal([1], read.Column("Id").ToArray<int>());

            // Again: every file has the tag, nothing is committed.
            long after = Latest(path).Version;
            Assert.Equal(0, Delta.UpgradeUniform(path));
            Assert.Equal(after, Latest(path).Version);
        });
    }

    [Fact]
    public void UpgradeUniform_NumbersTheListsTheTableHasAlready()
    {
        InTable("upgrade_lists", path =>
        {
            Append<WithList>(path, [new(1, "a", [5, 6])]);

            Delta.UpgradeUniform(path);

            // Column mapping gives Id 1, S 2, More 3; the element of More comes after them.
            StructType schema = Latest(path).Schema;
            string more = schema.Field("More")!.PhysicalName;
            Assert.Equal(new Dictionary<string, int> { [more + ".element"] = 4 }, NestedIds(schema, "More"));
            Assert.True(schema.Field("Id")!.Metadata.ContainsKey(IcebergCompat.NestedIdsKey));
            Assert.Equal("4", Latest(path).Metadata.Configuration["delta.columnMapping.maxColumnId"]);
            ParquetMetadata rewritten = Footers(path).Values.Single();
            Assert.Equal(4, FooterFields(rewritten).Single(f => f.Path == more + ".list.element").Id);
            using DataFrame read = DataFrame.ReadDelta(path);
            Assert.Equal([5, 6], read.Column("More").ToArray<List<int?>>()[0]!);
        });
    }

    [Fact]
    public void UpgradeUniform_RewritesOnlyTheFilesWithoutTheTag()
    {
        InTable("upgrade_some", path =>
        {
            Append<Plain>(path, [new(1, "a")]);
            Delta.SetTableProperties(path, new() { ["delta.columnMapping.mode"] = "name" });
            Delta.SetTableProperties(path, Compat(2, uniform: false));
            Append<Plain>(path, [new(2, "b")]); // written under compat: tagged
            Snapshot mixed = Latest(path);
            AddAction tagged = mixed.Files.Single(f => f.Tags?.ContainsKey(IcebergCompat.VersionTag) == true);

            Assert.Equal(1, Delta.UpgradeUniform(path));

            Snapshot table = Latest(path);
            Assert.Contains(table.Files, f => f.Path == tagged.Path);
            Assert.Equal(["REORG", "SET TBLPROPERTIES"], Operations(path, mixed.Version + 1));
        });
    }

    [Fact]
    public void UpgradeUniform_ReachesVersion2Only()
    {
        InTable("upgrade_v3", path =>
        {
            Append<Plain>(path, [new(1, "a")]);
            var e = Assert.ThrowsAny<Exception>(() => Delta.UpgradeUniform(path, 3));
            Assert.Contains("IcebergCompatV2 only", e.Message);
            Assert.Contains("delta.enableIcebergCompatV3", e.Message);
        });
    }

    [Fact]
    public void AlterTable_RefusesCompatWithoutColumnMapping_AsDelta()
    {
        InTable("alter_no_mapping", path =>
        {
            Append<Plain>(path, [new(1, "a")]);
            var e = Assert.ThrowsAny<Exception>(() => Delta.SetTableProperties(path, Compat(2)));
            Assert.Contains("delta.columnMapping.mode = name", e.Message);
        });
    }

    [Fact]
    public void AlterTable_TurningCompatOnOverColumnMapping_NumbersTheListsTheTableHas()
    {
        InTable("alter_lists", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<WithList>(), properties: new() { ["delta.columnMapping.mode"] = "name" });
            Delta.SetTableProperties(path, Compat(2));

            StructType schema = Latest(path).Schema;
            string more = schema.Field("More")!.PhysicalName;
            Assert.Equal(new Dictionary<string, int> { [more + ".element"] = 4 }, NestedIds(schema, "More"));
            Assert.Equal("4", Latest(path).Metadata.Configuration["delta.columnMapping.maxColumnId"]);
            Append<WithList>(path, [new(1, "a", [5])]);
            Assert.Equal(4, FooterFields(Footers(path).Values.Single()).Single(f => f.Path == more + ".list.element").Id);
        });
    }

    [Fact]
    public void AlterTable_TurningCompatV3On_TurnsRowTrackingOn()
    {
        InTable("alter_v3", path =>
        {
            Append<Plain>(path, [new(1, "a")]);
            Delta.SetTableProperties(path, new() { ["delta.columnMapping.mode"] = "name" });
            Delta.SetTableProperties(path, Compat(3));

            Snapshot table = Latest(path);
            Assert.Equal("true", table.Metadata.Configuration["delta.enableRowTracking"]);
            Assert.Contains("rowTracking", table.Protocol.WriterFeatures!);
            Assert.All(table.Files, f => Assert.NotNull(f.BaseRowId)); // backfilled in the same commit
        });
    }

    [Fact]
    public void AlterTable_RefusesCompatV3_WhenRowTrackingWasOnBefore_AsDelta()
    {
        InTable("alter_v3_tracked", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Plain>(), properties: new() { ["delta.enableRowTracking"] = "true", ["delta.columnMapping.mode"] = "name" });
            var e = Assert.ThrowsAny<Exception>(() => Delta.SetTableProperties(path, Compat(3)));
            Assert.Contains("row tracking", e.Message);
        });
    }

    [Fact]
    public void TurningCompatOff_TakesIcebergOutOfTheFormats_AndV3CannotBeTurnedOff()
    {
        InTable("off_v2", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Plain>(), properties: Compat(2));
            Delta.SetTableProperties(path, new() { ["delta.enableIcebergCompatV2"] = "false" });
            Assert.False(Latest(path).Metadata.Configuration.ContainsKey("delta.universalFormat.enabledFormats"));
        });
        InTable("off_v3", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Plain>(), properties: Compat(3));
            var e = Assert.ThrowsAny<Exception>(() => Delta.SetTableProperties(path, new() { ["delta.enableIcebergCompatV3"] = "false" }));
            Assert.Contains("cannot be turned off", e.Message);
        });
    }

    [Theory]
    [InlineData("uniform_without_compat")]
    [InlineData("two_versions")]
    [InlineData("v1")]
    [InlineData("hudi")]
    [InlineData("v2_with_deletion_vectors")]
    [InlineData("mapping_none")]
    public void CreateTable_RefusesPropertiesCompatDoesNotAllow(string kind)
    {
        Dictionary<string, string> properties = kind switch
        {
            "uniform_without_compat" => new() { ["delta.universalFormat.enabledFormats"] = "iceberg" },
            "two_versions" => new() { ["delta.enableIcebergCompatV2"] = "true", ["delta.enableIcebergCompatV3"] = "true" },
            "v1" => new() { ["delta.enableIcebergCompatV1"] = "true" },
            "hudi" => new() { ["delta.universalFormat.enabledFormats"] = "hudi" },
            "v2_with_deletion_vectors" => new() { ["delta.enableIcebergCompatV2"] = "true", ["delta.enableDeletionVectors"] = "true" },
            _ => new() { ["delta.enableIcebergCompatV2"] = "true", ["delta.columnMapping.mode"] = "none" },
        };
        string expected = kind switch
        {
            "uniform_without_compat" => "needs an IcebergCompat version",
            "two_versions" => "Only one IcebergCompat version",
            "v1" => "IcebergCompatV1, which this kernel does not write",
            "hudi" => "UniForm Hudi",
            "v2_with_deletion_vectors" => "deletion vectors off",
            _ => "delta.columnMapping.mode = name",
        };
        InTable("refused_" + kind, path =>
        {
            var e = Assert.ThrowsAny<Exception>(() => Delta.CreateTable(path, PolarsSchema.From<Plain>(), properties: properties));
            Assert.Contains(expected, e.Message);
            Assert.False(Directory.Exists(Path.Combine(path, "_delta_log")) && Directory.EnumerateFiles(Path.Combine(path, "_delta_log"), "*.json").Any());
        });
    }

    [Fact]
    public void DeletionVectors_CannotBeTurnedOnUnderCompatV2()
    {
        InTable("dv_on", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Plain>(), properties: Compat(2));
            var e = Assert.ThrowsAny<Exception>(() => Delta.SetTableProperties(path, new() { ["delta.enableDeletionVectors"] = "true" }));
            Assert.Contains("deletion vectors off", e.Message);
        });
    }

    [Fact]
    public void DecimalPartitionColumns_AreRefused_AsDelta()
    {
        InTable("decimal_partition", path =>
        {
            var e = Assert.ThrowsAny<Exception>(() => Delta.CreateTable(path, PolarsSchema.From<Priced>(), partitionBy: ["Price"], properties: Compat(2)));
            Assert.Contains("partition column 'Price'", e.Message);
        });
    }

    [Fact]
    public void ThePartitionColumns_CannotChange()
    {
        InTable("repartition", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Flat>(), partitionBy: ["P"], properties: Compat(2));
            Append<Flat>(path, [new(1, "a", "x")]);
            using DataFrame df = DataFrame.From<Flat>([new(2, "b", "y")]);
            var e = Assert.ThrowsAny<Exception>(() => df.WriteDelta(path, partitionBy: "S", mode: DeltaSaveMode.Overwrite, canEvolve: true));
            Assert.Contains("does not allow changing the partition columns", e.Message);
        });
    }

    [Fact]
    public void TypeChanges_IcebergCannotFollow_AreRefused()
    {
        InTable("widen", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Plain>(), properties: new(Compat(2)) { ["delta.enableTypeWidening"] = "true" });
            Delta.ChangeColumnType(path, "Id", DataType.Int64); // integer to long: Iceberg widens it too
            var e = Assert.ThrowsAny<Exception>(() => Delta.ChangeColumnType(path, "Id", DataType.Float64));
            Assert.Contains("from long to double", e.Message);
        });
    }

    [Fact]
    public void CompatV3_NeedsLiteralColumnDefaults()
    {
        InTable("defaults", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Plain>(), properties: Compat(3));
            Delta.SetColumnDefault(path, "S", "'x'");
            var e = Assert.ThrowsAny<Exception>(() => Delta.SetColumnDefault(path, "S", "concat('a', 'b')"));
            Assert.Contains("literals", e.Message);
        });
    }

    [Fact]
    public void TheTagAndTheFileRules_FollowTheCompatSwitch_NotTheFormats()
    {
        InTable("compat_only", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Flat>(), partitionBy: ["P"], properties: Compat(2, uniform: false));
            Append<Flat>(path, [new(1, "a", "x")]);
            Snapshot table = Latest(path);
            Assert.Equal("2", Assert.Single(table.Files).Tags![IcebergCompat.VersionTag]);
            Assert.Contains(table.Schema.Field("P")!.PhysicalName, FooterFields(Footers(path).Values.Single()).Select(f => f.Path));
        });
    }

    [Fact]
    public void WithoutCompat_FilesStayAsBefore()
    {
        InTable("no_compat", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Flat>(), partitionBy: ["P"]);
            Append<Flat>(path, [new(1, "a", "x")]);
            Snapshot table = Latest(path);
            Assert.Null(Assert.Single(table.Files).Tags);
            Assert.DoesNotContain("P", FooterFields(Footers(path).Values.Single()).Select(f => f.Path));
        });
    }
}
