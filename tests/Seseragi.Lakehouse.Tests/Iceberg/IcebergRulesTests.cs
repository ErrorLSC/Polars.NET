using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// The spec's rules where the corpus's writers never go: v1 metadata without partition field ids, refs or a current
/// snapshot (-1); a version hint lagging the files; time travel at a commit's exact time; which delete files apply to
/// which data files (sequence numbers equal or not, partitions, unpartitioned specs, referenced files, deletion
/// vectors over position files); deletion vector blobs damaged; identity partition values of every temporal type.
/// </summary>
public sealed class IcebergRulesTests
{
    private static TableMetadata Parse(string json) => MetadataParser.Parse(System.Text.Encoding.UTF8.GetBytes(json));

    private const string V1Schema = """
        "schema": {"type": "struct", "fields": [{"id": 1, "name": "a", "required": false, "type": "int"}, {"id": 2, "name": "d", "required": false, "type": "date"}]},
        "partition-spec": [{"name": "a_bucket", "transform": "bucket[4]", "source-id": 1}, {"name": "d", "transform": "identity", "source-id": 2}]
        """;

    [Fact]
    public void V1MetadataWithoutIdsRefsOrSnapshots()
    {
        TableMetadata none = Parse($$"""{"format-version": 1, "location": "file:/t", "last-updated-ms": 1, "last-column-id": 2, {{V1Schema}}, "current-snapshot-id": -1}""");
        Assert.Null(none.CurrentSnapshotId);
        Assert.Empty(none.Refs);
        Assert.Equal([1000, 1001], none.Spec(0).Fields.Select(f => f.FieldId));
        Assert.Equal(1001, none.LastPartitionId);
        Assert.Equal(0, none.CurrentSchemaId);

        TableMetadata one = Parse($$"""
            {"format-version": 1, "location": "file:/t", "last-updated-ms": 1, "last-column-id": 2, {{V1Schema}}, "current-snapshot-id": 5,
             "snapshots": [{"snapshot-id": 5, "timestamp-ms": 10, "manifests": ["file:/t/m.avro"]}]}
            """);
        Assert.Equal(5, one.Refs["main"].SnapshotId);
        Assert.False(one.Refs["main"].IsTag);
        Assert.Equal(0, one.CurrentSnapshot!.SequenceNumber); // v1: no sequence numbers
        Assert.Equal(["file:/t/m.avro"], one.CurrentSnapshot.Manifests!);
    }

    [Fact]
    public void ALaggingHintIsFollowedToTheLastVersionThatFollowsIt()
    {
        using var dir = new TempDirectory("iceberg-hint-");
        string copy = dir.Path;
        string metadata = Path.Combine(copy, "metadata");
        Directory.CreateDirectory(metadata);
        foreach (string f in Directory.GetFiles(Path.Combine(IcebergCorpus.Root, "warehouse/db/travel_v2/metadata")))
            File.Copy(f, Path.Combine(metadata, Path.GetFileName(f)));
        int last = Directory.GetFiles(metadata, "v*.metadata.json").Length;
        Assert.True(last >= 5);
        File.WriteAllText(Path.Combine(metadata, "version-hint.text"), "2");
        Assert.Equal($"metadata/v{last}.metadata.json", MetadataFiles.Load(new LocalFileSystem(copy)).Path);
        // Versions must follow each other: with v4 gone, the hint's v2 is followed to v3 only (not the highest).
        File.Delete(Path.Combine(metadata, "v4.metadata.json"));
        Assert.Equal("metadata/v3.metadata.json", MetadataFiles.Load(new LocalFileSystem(copy)).Path);
    }

    [Fact]
    public void TimeTravelAtACommitsTimeReadsThatCommit()
    {
        TableMetadata m = MetadataFiles.Load(IcebergCorpus.Storage("travel_v2")).Metadata;
        for (int i = 0; i < m.SnapshotLog.Count; i++)
        {
            SnapshotLogEntry e = m.SnapshotLog[i];
            Assert.Equal(e.SnapshotId, TableScan.Choose(m, new SnapshotSelector(AsOfMs: e.TimestampMs)).Item1!.SnapshotId);
            if (i > 0) Assert.Equal(m.SnapshotLog[i - 1].SnapshotId, TableScan.Choose(m, new SnapshotSelector(AsOfMs: e.TimestampMs - 1)).Item1!.SnapshotId);
        }
        Assert.Throws<IcebergException>(() => TableScan.Choose(m, new SnapshotSelector(AsOfMs: m.SnapshotLog[0].TimestampMs - 1)));
        // Tags read their snapshot's schema, branches the current one.
        Assert.True(TableScan.Choose(m, new SnapshotSelector(Reference: "t1")).Item2);
        Assert.False(TableScan.Choose(m, new SnapshotSelector(Reference: "b1")).Item2);
    }

    // ------------------------------------------------------------------ which deletes apply

    private static readonly TableMetadata TwoSpecs = Parse("""
        {"format-version": 2, "table-uuid": "u", "location": "file:/t", "last-sequence-number": 9, "last-updated-ms": 1, "last-column-id": 2,
         "schemas": [{"schema-id": 0, "type": "struct", "fields": [{"id": 1, "name": "a", "required": false, "type": "int"}, {"id": 2, "name": "x", "required": false, "type": "float"}]}],
         "current-schema-id": 0, "default-spec-id": 1, "last-partition-id": 1001,
         "partition-specs": [{"spec-id": 0, "fields": []}, {"spec-id": 1, "fields": [{"source-id": 1, "field-id": 1000, "name": "a", "transform": "identity"}]},
                             {"spec-id": 2, "fields": [{"source-id": 2, "field-id": 1001, "name": "x", "transform": "identity"}]}]}
        """);

    private static ContentFile Content(string path, FileContent content, int spec, object?[] partition, long seq, string? referenced = null, string format = "PARQUET") => new()
    {
        Status = EntryStatus.Added, DataSequenceNumber = seq, FileSequenceNumber = seq, Content = content, FilePath = path, FileFormat = format, SpecId = spec,
        Partition = partition, RecordCount = 10, FileSizeInBytes = 100, ReferencedDataFile = referenced,
    };

    [Fact]
    public void EqualityDeletesApplyToOlderDataOfTheirPartitionOrToAllWhenUnpartitioned()
    {
        ContentFile data = Content("a", FileContent.Data, 1, [1], 5);
        List<ContentFile> deletes =
        [
            Content("e-same-seq", FileContent.EqualityDeletes, 1, [1], 5),     // same commit: not applied
            Content("e-later", FileContent.EqualityDeletes, 1, [1], 6),
            Content("e-other-partition", FileContent.EqualityDeletes, 1, [2], 9),
            Content("e-global", FileContent.EqualityDeletes, 0, [], 9),        // unpartitioned spec: every partition
            Content("e-older", FileContent.EqualityDeletes, 1, [1], 4),
        ];
        ScanTask task = TableScan.Assign(TwoSpecs, [data], deletes).Single();
        Assert.Equal(["e-later", "e-global"], task.EqualityDeletes.Select(d => d.FilePath));
    }

    [Fact]
    public void PositionDeletesApplyToDataOfTheirPartitionNoNewerThanThem()
    {
        ContentFile data = Content("a", FileContent.Data, 1, [1], 5);
        List<ContentFile> deletes =
        [
            Content("p-same-seq", FileContent.PositionDeletes, 1, [1], 5),     // same commit: applied
            Content("p-older", FileContent.PositionDeletes, 1, [1], 4),
            Content("p-for-b", FileContent.PositionDeletes, 1, [1], 6, referenced: "b"),
            Content("p-for-a", FileContent.PositionDeletes, 1, [1], 6, referenced: "a"),
            Content("p-other-partition", FileContent.PositionDeletes, 1, [2], 6),
            Content("p-unpartitioned", FileContent.PositionDeletes, 0, [], 6), // position deletes are never global
        ];
        ScanTask task = TableScan.Assign(TwoSpecs, [data], deletes).Single();
        Assert.Equal(["p-same-seq", "p-for-a"], task.PositionDeletes.Select(d => d.FilePath));
        Assert.Null(task.DeletionVector);
    }

    [Fact]
    public void ADeletionVectorReplacesPositionDeleteFiles()
    {
        ContentFile data = Content("a", FileContent.Data, 1, [1], 5);
        ContentFile position = Content("p", FileContent.PositionDeletes, 1, [1], 6);
        ContentFile vector = Content("v.puffin", FileContent.PositionDeletes, 1, [1], 7, referenced: "a", format: "PUFFIN");
        ScanTask task = TableScan.Assign(TwoSpecs, [data], [position, vector]).Single();
        Assert.Same(vector, task.DeletionVector);
        Assert.Empty(task.PositionDeletes);
        // A vector older than the data file does not apply: the position file does.
        ContentFile old = Content("old.puffin", FileContent.PositionDeletes, 1, [1], 4, referenced: "a", format: "PUFFIN");
        ScanTask later = TableScan.Assign(TwoSpecs, [data], [position, old]).Single();
        Assert.Null(later.DeletionVector);
        Assert.Equal(["p"], later.PositionDeletes.Select(d => d.FilePath));
    }

    [Fact]
    public void FloatPartitionsAreEqualByTheirBitsWithNaNNormalized()
    {
        ContentFile data = Content("a", FileContent.Data, 2, [float.NaN], 5);
        ContentFile otherNaN = Content("e", FileContent.EqualityDeletes, 2, [BitConverter.Int32BitsToSingle(unchecked((int)0xFFC00001))], 6);
        ContentFile negativeZero = Content("z", FileContent.EqualityDeletes, 2, [-0.0f], 6);
        Assert.Equal(["e"], TableScan.Assign(TwoSpecs, [data], [otherNaN, negativeZero]).Single().EqualityDeletes.Select(d => d.FilePath));
        ContentFile zero = Content("b", FileContent.Data, 2, [0.0f], 5);
        Assert.Empty(TableScan.Assign(TwoSpecs, [zero], [negativeZero]).Single().EqualityDeletes); // -0.0 is not 0.0 by bits
    }

    [Fact]
    public void A_widened_sources_old_partition_values_read_as_the_new_type_and_match_deletes_written_after()
    {
        // Spec 1 is identity(a), spec 2 identity(x); after the widening a is long and x double (as Java binds the specs).
        TableMetadata widened = TwoSpecs with
        {
            Schemas = [.. TwoSpecs.Schemas, new IcebergSchema(1, new IcebergStruct([new(1, "a", false, IcebergPrimitive.Long), new(2, "x", false, IcebergPrimitive.Double)]), [])],
            CurrentSchemaId = 1,
        };
        using var dir = new TempDirectory("iceberg-widened-");
        var fs = new LocalFileSystem(dir.Path);
        ContentFile oldA = Content("a", FileContent.Data, 1, [5], 5), oldX = Content("b", FileContent.Data, 2, [0.1f], 5);
        ManifestWriter.WriteManifest(fs, "m1.avro", TwoSpecs, TwoSpecs.Spec(1), [new ManifestEntry(EntryStatus.Added, 1, null, null, oldA)]);
        ManifestWriter.WriteManifest(fs, "m2.avro", TwoSpecs, TwoSpecs.Spec(2), [new ManifestEntry(EntryStatus.Added, 1, null, null, oldX)]);

        Assert.Equal([5], Assert.Single(ManifestReader.ReadEntries(fs, ManifestReader.Inline("m1.avro", 1))).Partition); // as the manifest holds it
        ContentFile a = Assert.Single(ManifestReader.ReadEntries(fs, ManifestReader.Inline("m1.avro", 1), widened)) with { DataSequenceNumber = 5 };
        ContentFile x = Assert.Single(ManifestReader.ReadEntries(fs, ManifestReader.Inline("m2.avro", 2), widened)) with { DataSequenceNumber = 5 };
        Assert.Equal([5L], a.Partition);
        Assert.Equal([(double)0.1f], x.Partition);

        // Deletes written after the widening hold the new type: they apply to the old files.
        List<ContentFile> deletes =
        [
            Content("e-a", FileContent.EqualityDeletes, 1, [5L], 6), Content("p-a", FileContent.PositionDeletes, 1, [5L], 6),
            Content("e-x", FileContent.EqualityDeletes, 2, [(double)0.1f], 6), Content("e-x-other", FileContent.EqualityDeletes, 2, [0.1], 6),
        ];
        ScanTask[] tasks = TableScan.Assign(widened, [a, x], deletes);
        Assert.Equal(["e-a"], tasks[0].EqualityDeletes.Select(d => d.FilePath));
        Assert.Equal(["p-a"], tasks[0].PositionDeletes.Select(d => d.FilePath));
        Assert.Equal(["e-x"], tasks[1].EqualityDeletes.Select(d => d.FilePath)); // 0.1 as a double is another value
    }

    [Fact]
    public void A_spec_whose_source_no_schema_holds_is_read_as_its_manifests_hold_it()
    {
        // Another engine removed every schema with column a (id 1): spec 1's identity(a) values stay ints.
        TableMetadata gone = TwoSpecs with { Schemas = [new IcebergSchema(0, new IcebergStruct([new(2, "x", false, IcebergPrimitive.Float)]), [])] };
        using var dir = new TempDirectory("iceberg-gone-");
        var fs = new LocalFileSystem(dir.Path);
        ManifestWriter.WriteManifest(fs, "m1.avro", TwoSpecs, TwoSpecs.Spec(1), [new ManifestEntry(EntryStatus.Added, 1, null, null, Content("a", FileContent.Data, 1, [5], 5))]);
        ContentFile a = Assert.Single(ManifestReader.ReadEntries(fs, ManifestReader.Inline("m1.avro", 1), gone)) with { DataSequenceNumber = 5 };
        Assert.Equal([5], a.Partition);
        Assert.Equal(["e"], TableScan.Assign(gone, [a], [Content("e", FileContent.EqualityDeletes, 1, [5], 6)]).Single().EqualityDeletes.Select(d => d.FilePath));
        // A spec the metadata does not have: read as the manifest holds it too.
        Assert.Equal([5], Assert.Single(ManifestReader.ReadEntries(fs, ManifestReader.Inline("m1.avro", 7), gone)).Partition);
    }

    [Fact]
    public void A_manifest_that_is_not_valid_Avro_is_an_Iceberg_error_wherever_it_breaks()
    {
        using var dir = new TempDirectory("iceberg-broken-");
        var fs = new LocalFileSystem(dir.Path);
        ManifestWriter.WriteManifest(fs, "m.avro", TwoSpecs, TwoSpecs.Spec(1),
            [.. Enumerable.Range(0, 50).Select(i => new ManifestEntry(EntryStatus.Added, 1, null, null, Content($"f{i}", FileContent.Data, 1, [i], 5)))]);
        byte[] whole = File.ReadAllBytes(Path.Combine(dir.Path, "m.avro"));
        File.WriteAllBytes(Path.Combine(dir.Path, "cut.avro"), whole[..^40]); // its header whole, its block cut
        File.WriteAllBytes(Path.Combine(dir.Path, "junk.avro"), "not avro at all"u8.ToArray());

        Assert.Equal(50, ManifestReader.ReadEntries(fs, ManifestReader.Inline("m.avro", 1)).Count);
        Assert.StartsWith("The manifest 'cut.avro' is not valid Avro: ", Assert.Throws<IcebergException>(() => ManifestReader.ReadEntries(fs, ManifestReader.Inline("cut.avro", 1))).Message);
        Assert.StartsWith("The manifest 'junk.avro' is not valid Avro: ", Assert.Throws<IcebergException>(() => ManifestReader.ReadEntries(fs, ManifestReader.Inline("junk.avro", 1))).Message);
        Assert.StartsWith("The manifest 'junk.avro' is not valid Avro: ", Assert.Throws<IcebergException>(() => ManifestReader.HeaderSpecId(fs, "junk.avro")).Message);
    }

    [Fact]
    public void A_partition_source_that_is_a_struct_is_refused_by_name()
    {
        var schema = new IcebergSchema(0, new IcebergStruct([new(1, "s", false, new IcebergStruct([new(2, "x", false, IcebergPrimitive.Int)]))]), []);
        var spec = new PartitionSpec(0, [new PartitionField([1], 1000, "s", MetadataParser.ParseTransform("identity"))]);
        Assert.Equal("The source of partition field 's' (identity) is a struct: a partition source is a primitive column.",
            Assert.Throws<IcebergException>(() => new PartitionKeys(spec, schema)).Message);
    }

    [Fact]
    public void Equality_delete_files_added_are_counted_in_the_summary_as_Java_counts_them()
    {
        ContentFile deletes = Content("e", FileContent.EqualityDeletes, 1, [1], 6) with { RecordCount = 7 };
        Dictionary<string, string> summary = SnapshotSummary.Of(null, new SnapshotChange { AddedDeletes = [deletes] }, [], [], 1, 0, 0);
        Assert.Equal(("1", "7", "1"), (summary["added-equality-delete-files"], summary["added-equality-deletes"], summary["added-delete-files"]));
        Assert.False(summary.ContainsKey("added-position-delete-files"));
    }

    [Fact]
    public void Whole_number_properties_read_as_Java_parses_them_and_refuse_the_rest()
    {
        Dictionary<string, string> p = new() { ["plus"] = "+5", ["minus"] = "-5", ["zeros"] = "007", ["big"] = "3000000000" };
        Assert.Equal((5L, -5L, 7L, 3_000_000_000L), (TableProperties.Long(p, "plus"), TableProperties.Long(p, "minus"), TableProperties.Long(p, "zeros"), TableProperties.Long(p, "big")));
        Assert.Null(TableProperties.Long(p, "unset"));
        Assert.Null(TableProperties.Int(p, "unset"));
        Assert.Equal("The table's big is '3000000000', which is not a whole number of 32 bits: give one (digits, no spaces), or remove the property for its default.",
            Assert.Throws<IcebergException>(() => TableProperties.Int(p, "big")).Message);
        string[] bads = [" 5", "5 ", "5.0", "", "1e3", "0x10", "--5"];
        foreach (string bad in bads)
            Assert.Equal($"The table's k is '{bad}', which is not a whole number: give one (digits, no spaces), or remove the property for its default.",
                Assert.Throws<IcebergException>(() => TableProperties.Long(new Dictionary<string, string> { ["k"] = bad }, "k")).Message);
        // Where a commit reads them: refused, not passed over for the default.
        Assert.Contains("commit.retry.num-retries is 'four', which is not a whole number",
            Assert.Throws<IcebergException>(() => RetryPolicy.Of(new Dictionary<string, string> { ["commit.retry.num-retries"] = "four" })).Message);
        Assert.Equal(7, RetryPolicy.Of(new Dictionary<string, string> { ["commit.retry.num-retries"] = "+7" }).Retries);
    }

    [Fact]
    public void Partition_directories_name_values_as_Javas_library_prints_them()
    {
        IcebergPrimitive[] types =
        [
            IcebergPrimitive.Float, IcebergPrimitive.Double, IcebergPrimitive.Timestamp, IcebergPrimitive.TimestampTz, IcebergPrimitive.TimestampNs,
            IcebergPrimitive.Date, IcebergPrimitive.Timestamp, IcebergPrimitive.Timestamp,
        ];
        string[] transforms = ["identity", "identity", "identity", "identity", "identity", "identity", "day", "hour"];
        var schema = new IcebergSchema(0, new IcebergStruct([.. types.Select((t, i) => new IcebergField(i + 1, $"c{i}", false, t))]), []);
        var spec = new PartitionSpec(0, [.. transforms.Select((t, i) => new PartitionField([i + 1], 1000 + i, $"p{i}", MetadataParser.ParseTransform(t)))]);
        var keys = new PartitionKeys(spec, schema);
        string Path(params object?[] values) => keys.PathOf(values).Replace("%3A", ":").Replace("%2B", "+");

        // Floats and doubles as Float.toString and Double.toString print them (the shortest digits, Java's layout).
        Assert.Equal("p0=0.1/p1=1.0E20/p2=1970-01-01T00:00:00/p3=1970-01-01T00:00:00+00:00/p4=1970-01-01T00:00:00/p5=1970-01-01/p6=1970-01-01/p7=1970-01-01-00",
            Path(0.1f, 1e20, 0L, 0L, 0L, 0, 0, 0));
        Assert.Equal("p0=1.0E10/p1=1.0E-5/p2=1970-01-01T00:00:00.1/p3=1969-12-31T23:59:59.999999+00:00/p4=1970-01-01T00:00:00.000000001/p5=1969-12-31/p6=1969-12-31/p7=1969-12-31-23",
            Path(1e10f, 1e-5, 100_000L, -1L, 1L, -1, -1, -1));
        Assert.Equal("p0=-0.0/p1=1.0E7/p2=1970-01-01T00:00:00.000001/p3=null/p4=1969-12-31T23:59:59.9/p5=null/p6=null/p7=null",
            Path(-0.0f, 1e7, 1L, null, -100_000_000L, null, null, null));
        Assert.Equal("p0=NaN/p1=0.001", Path(float.NaN, 0.001, 0L, 0L, 0L, 0, 0, 0)[..15]);
    }

    [Fact]
    public void Truncated_strings_keep_whole_characters_and_years_count_past_9999()
    {
        var schema = new IcebergSchema(0, new IcebergStruct([new(1, "s", false, IcebergPrimitive.String), new(2, "d", false, IcebergPrimitive.Date)]), []);
        var spec = new PartitionSpec(0,
        [
            new PartitionField([1], 1000, "s_trunc", MetadataParser.ParseTransform("truncate[2]")), new PartitionField([2], 1001, "d_year", MetadataParser.ParseTransform("year")),
            new PartitionField([2], 1002, "d_month", MetadataParser.ParseTransform("month")),
        ]);
        var keys = new PartitionKeys(spec, schema);
        // "a€b" (€ is 3 bytes): two characters are "a€"; "é" alone (2 bytes) and "" stay whole.
        using StringArray s = new StringArray.Builder().Append("a€b").Append("é").Append("").Build(PooledArrowAllocator.Instance);
        using Date32Array d = new Date32Array.Builder().Append(new DateTime(1969, 12, 31)).Append(new DateTime(1970, 2, 1)).Append(new DateTime(2000, 1, 1)).Build(PooledArrowAllocator.Instance);
        using var batch = new RecordBatch(new Schema.Builder().Field(new Field("s", StringType.Default, false)).Field(new Field("d", Date32Type.Default, false)).Build(), [s, d], 3);
        IArrowArray[] computed = keys.Compute(batch);
        try
        {
            Assert.Equal(["a€", -1, -1], keys.Values(computed, 0));
            Assert.Equal(["é", 0, 1], keys.Values(computed, 1));
            Assert.Equal(["", 30, 360], keys.Values(computed, 2));
        }
        finally
        {
            foreach (IArrowArray a in computed) a.Dispose();
        }
        Assert.Equal("s_trunc=a/d_year=10000/d_month=10000-01", keys.PathOf(["a", 10000 - 1970, (10000 - 1970) * 12]));
    }

    [Fact]
    public void The_summary_counts_partitions_whose_texts_join_alike_apart()
    {
        // Two string partition fields: ("a\u0001b", "c") and ("a", "b\u0001c") are two partitions.
        ContentFile one = Content("1", FileContent.Data, 3, ["a\u0001b", "c"], 1), other = Content("2", FileContent.Data, 3, ["a", "b\u0001c"], 1);
        Assert.Equal("2", SnapshotSummary.Of(null, new SnapshotChange { Added = [one, other] }, [], [], 1, 0, 0)["changed-partition-count"]);
        // Floats by their bits, NaN by one: -0.0 and 0.0 are two, two NaNs one.
        ContentFile zero = Content("z", FileContent.Data, 2, [0.0f], 1), negativeZero = Content("n", FileContent.Data, 2, [-0.0f], 1);
        ContentFile nan = Content("q", FileContent.Data, 2, [float.NaN], 1), otherNaN = Content("r", FileContent.Data, 2, [BitConverter.Int32BitsToSingle(unchecked((int)0xFFC00001))], 1);
        Assert.Equal("3", SnapshotSummary.Of(null, new SnapshotChange { Added = [zero, negativeZero, nan, otherNaN] }, [], [], 1, 0, 0)["changed-partition-count"]);
    }

    [Fact]
    public async Task A_version_1_snapshots_inline_manifests_take_their_spec_from_their_headers()
    {
        using var dir = new TempDirectory("iceberg-inline-");
        var fs = new LocalFileSystem(dir.Path);
        ManifestWriter.WriteManifest(fs, "m1.avro", TwoSpecs, TwoSpecs.Spec(1), [new ManifestEntry(EntryStatus.Added, 1, null, null, Content("a", FileContent.Data, 1, [5], 5))]);
        ManifestWriter.WriteManifest(fs, "m2.avro", TwoSpecs, TwoSpecs.Spec(2), [new ManifestEntry(EntryStatus.Added, 1, null, null, Content("b", FileContent.Data, 2, [0.5f], 5))]);
        var snapshot = new Snapshot(5, null, 0, 10, null, ["m1.avro", "m2.avro"], new Dictionary<string, string>(), 0, null, null);
        IReadOnlyList<ManifestFile> manifests = await ManifestReader.OfSnapshotAsync(fs, snapshot, async: true, default);
        Assert.Equal([("m1.avro", 1), ("m2.avro", 2)], manifests.Select(m => (m.Path, m.SpecId)));
    }

    [Fact]
    public void Partition_tuples_whose_texts_join_alike_are_other_keys()
    {
        Assert.NotEqual(PartitionTuples.TupleKey(["a\u0001Stringb"]), PartitionTuples.TupleKey(["a", "b"]));
        Assert.NotEqual(PartitionTuples.TupleKey(["a:Stringb"]), PartitionTuples.TupleKey(["a", "b"]));
        Assert.NotEqual(PartitionTuples.TupleKey([null, "x"]), PartitionTuples.TupleKey(["", "x"]));
        Assert.NotEqual(PartitionTuples.TupleKey([5]), PartitionTuples.TupleKey([5L])); // values are of the table's types: no mixing
        Assert.Equal(PartitionTuples.TupleKey([float.NaN]), PartitionTuples.TupleKey([BitConverter.Int32BitsToSingle(unchecked((int)0xFFC00001))]));
        Assert.Equal(PartitionTuples.TupleKey([double.NaN]), PartitionTuples.TupleKey([BitConverter.Int64BitsToDouble(unchecked((long)0xFFF8000000000001))]));
    }

    [Fact]
    public void V1SnapshotsListingTheirManifestsInlineRead()
    {
        // types_v1 rewritten as a v1 writer without manifest lists writes it: each snapshot lists its manifests.
        TableMetadata m = MetadataFiles.Load(IcebergCorpus.Storage("types_v1")).Metadata;
        IReadOnlyList<ManifestFile> manifests = ManifestReader.ReadList(IcebergCorpus.Storage("types_v1"), m.CurrentSnapshot!.ManifestList!);
        TableMetadata inline = m with { Snapshots = [.. m.Snapshots.Select(s => s.SnapshotId == m.CurrentSnapshotId
            ? s with { ManifestList = null, Manifests = [.. manifests.Select(f => f.Path)] } : s)] };
        Assert.Equal(0, ManifestReader.HeaderSpecId(IcebergCorpus.Storage("types_v1"), manifests[0].Path));
        TableScan scan = TableScan.Plan(IcebergCorpus.Storage("types_v1"), inline);
        Assert.Equal(TableScan.Plan(IcebergCorpus.Storage("types_v1"), m).Tasks.Select(t => t.File.FilePath).Order(),
            scan.Tasks.Select(t => t.File.FilePath).Order());
        Assert.All(scan.Tasks, t => Assert.Equal(0, t.File.DataSequenceNumber)); // v1: no sequence numbers
    }

    [Fact]
    public void V3DataFilesInheritTheirFirstRowIds()
    {
        TableMetadata m = MetadataFiles.Load(IcebergCorpus.Storage("del_mor_v3")).Metadata;
        IFileSystem storage = IcebergCorpus.Storage("del_mor_v3");
        foreach (ManifestFile manifest in ManifestReader.ReadList(storage, m.CurrentSnapshot!.ManifestList!))
        {
            IReadOnlyList<ContentFile> files = ManifestReader.ReadEntries(storage, manifest);
            if (manifest.Content == ManifestContent.Deletes) Assert.All(files, f => Assert.Null(f.FirstRowId)); // never for delete files
            else Assert.All(files, f => Assert.NotNull(f.FirstRowId));
        }
        // The first snapshot's data files were added (first_row_id null in the entries): from the manifest's first row
        // id, each starts where the files before it end.
        ManifestFile added = ManifestReader.ReadList(storage, m.Snapshots[0].ManifestList!).Single(f => f.Content == ManifestContent.Data);
        IReadOnlyList<ContentFile> entries = ManifestReader.ReadEntries(storage, added with { FirstRowId = 1000 });
        long next = 1000;
        foreach (ContentFile f in entries)
        {
            Assert.Equal(next, f.FirstRowId);
            next += f.RecordCount;
        }
        Assert.Equal(added.FirstRowId, ManifestReader.ReadEntries(storage, added)[0].FirstRowId);
    }

    // ------------------------------------------------------------------ equality deletes refused

    [Fact]
    public void EqualityDeletesThatCannotBeAppliedAreRefused()
    {
        (TableScan scan, var opened) = IcebergReadTests.Open("eqdel_v2", SnapshotSelector.Current);
        opened.Dispose();
        ContentFile data = scan.Tasks[0].File;
        ContentFile delete = scan.Tasks.SelectMany(t => t.EqualityDeletes).First();
        using var deletes = new EqualityDeletes(scan, new Kaminari.Seseragi.Files.IO.LocalFileStore(), IcebergCorpus.Map);
        IcebergException Refused(ContentFile d) => Assert.Throws<IcebergException>(() => deletes.For(new ScanTask(data, [], null, [d])));
        Assert.Contains("deletes by field 99, which the table's schema read no longer has", Refused(delete with { EqualityIds = [99] }).Message);
        Assert.Contains("names no equality columns", Refused(delete with { EqualityIds = [] }).Message);
        Assert.Contains("is LANCE: this kernel reads Parquet, Avro and ORC delete files", Refused(delete with { FileFormat = "LANCE", FilePath = delete.FilePath + ".lance" }).Message);
    }

    // ------------------------------------------------------------------ deletion vector blobs

    [Theory]
    [InlineData("checksum", "fails its checksum")]
    [InlineData("magic", "does not start with the magic number of deletion-vector-v1")]
    [InlineData("length", "does not match its size")]
    [InlineData("truncated", "the Puffin file ends before the vector does")]
    [InlineData("missing", "the Puffin file does not exist")]
    public void DamagedDeletionVectorsAreRefused(string damage, string message)
    {
        (TableScan scan, var dataset) = IcebergReadTests.Open("del_mor_v3", SnapshotSelector.Current);
        dataset.Dispose();
        ContentFile vector = scan.Tasks.First(t => t.DeletionVector is not null).DeletionVector!;
        using var dir = new TempDirectory("iceberg-dv-");
        string copy = Path.Combine(dir.Path, "v.puffin");
        File.Copy(IcebergCorpus.Map(vector.FilePath), copy);
        byte[] bytes = File.ReadAllBytes(copy);
        int at = (int)vector.ContentOffset!.Value;
        switch (damage)
        {
            case "checksum": bytes[at + 12] ^= 0x01; break;   // inside the bitmap
            case "magic": bytes[at + 4] ^= 0xFF; break;
            case "length": bytes[at + 3] ^= 0x01; break;
            case "truncated": bytes = bytes[..(at + 10)]; break;
        }
        File.WriteAllBytes(copy, bytes);
        if (damage == "missing") File.Delete(copy);
        var deletes = new PositionDeletes(null, static path => path);
        var error = Assert.Throws<IcebergException>(() => deletes.ReadVector(vector with { FilePath = copy }));
        Assert.Contains(message, error.Message);
        // Undamaged, it reads.
        using var bitmap = new PositionDeletes(new Kaminari.Seseragi.Files.IO.LocalFileStore(), IcebergCorpus.Map).ReadVector(vector);
        Assert.True(bitmap.Cardinality > 0);
    }

    // ------------------------------------------------------------------ identity partition values as defaults

    [Fact]
    public void IdentityPartitionValuesOfEveryTemporalTypeAreExact()
    {
        IcebergSchema schema = Parse("""
            {"format-version": 2, "table-uuid": "u", "location": "file:/t", "last-sequence-number": 0, "last-updated-ms": 1, "last-column-id": 6,
             "schemas": [{"schema-id": 0, "type": "struct", "fields": [
               {"id": 1, "name": "d", "required": false, "type": "date"}, {"id": 2, "name": "ts", "required": false, "type": "timestamp"},
               {"id": 3, "name": "tz", "required": false, "type": "timestamptz"}, {"id": 4, "name": "ns", "required": false, "type": "timestamp_ns"},
               {"id": 5, "name": "t", "required": false, "type": "time"}, {"id": 6, "name": "s", "required": false, "type": {"type": "struct", "fields": [
                 {"id": 7, "name": "dec", "required": false, "type": "decimal(38, 10)"}]}}]}],
             "current-schema-id": 0, "default-spec-id": 0, "last-partition-id": 1005, "partition-specs": [{"spec-id": 0, "fields": []}]}
            """).CurrentSchema;
        PartitionSpec spec = new(0, [.. new[] { 1, 2, 3, 4, 5, 7 }.Select((id, i) => new PartitionField([id], 1000 + i, $"p{i}", MetadataParser.ParseTransform("identity")))]);
        long micros = 1_709_210_096_123_456; // 2024-02-29T12:34:56.123456
        Int128 dec = Int128.Parse("-12345678901234567890123456789012345678");
        ContentFile file = Content("f", FileContent.Data, 0, [19782, micros, micros, micros * 1000 + 789, 45_296_000_001L, new IcebergDecimal(dec, 10)], 1);
        ColumnDefault[] defaults = [.. IcebergDefaults.Identity(file, spec, schema)];
        Assert.Equal(new DateOnly(2024, 2, 29), defaults[0].Value);
        Assert.Equal(new DateTime(2024, 2, 29, 12, 34, 56, DateTimeKind.Utc).AddTicks(1_234_560), defaults[1].Value);
        Assert.Equal(new DateTimeOffset(2024, 2, 29, 12, 34, 56, TimeSpan.Zero).AddTicks(1_234_560), defaults[2].Value);
        Assert.Equal("2024-02-29T12:34:56.123456789", defaults[3].Value);
        Assert.Equal(new TimeSpan(0, 12, 34, 56).Add(TimeSpan.FromTicks(10)), defaults[4].Value);
        Assert.Equal(["s", "dec"], defaults[5].Path);
        Assert.Equal("-1234567890123456789012345678.9012345678", defaults[5].Value);
    }

    [Theory]
    [InlineData(0L)]                    // a whole second: no fraction
    [InlineData(1L)]                    // finer than a microsecond
    [InlineData(-1L)]                   // before the epoch
    [InlineData(1_709_210_096_000_000_100L)]
    public void Nanosecond_identity_values_are_given_as_text_the_dataset_reads_back_exactly(long nanos)
    {
        var schema = new IcebergSchema(0, new IcebergStruct([new(1, "ns", false, IcebergPrimitive.TimestampNs), new(2, "tz", false, IcebergPrimitive.TimestampTzNs)]), []);
        PartitionSpec spec = new(0, [new PartitionField([1], 1000, "ns", MetadataParser.ParseTransform("identity")), new PartitionField([2], 1001, "tz", MetadataParser.ParseTransform("identity"))]);
        ColumnDefault[] defaults = [.. IcebergDefaults.Identity(Content("f", FileContent.Data, 0, [nanos, nanos], 1), spec, schema)];
        foreach ((ColumnDefault d, bool zoned) in defaults.Zip((bool[])[false, true]))
        {
            Assert.True(Kaminari.Sazanami.Text.IsoTemporal.TryParseDatetime(System.Text.Encoding.UTF8.GetBytes((string)d.Value!), out Int128 read, out bool offset));
            Assert.Equal(((Int128)nanos, zoned), (read, offset));
        }
        if (nanos == 0) Assert.Equal(["1970-01-01T00:00:00", "1970-01-01T00:00:00+00:00"], defaults.Select(d => d.Value));
    }

    [Fact]
    public void InitialDefaultsOfEveryKind()
    {
        static object? V(string json, IcebergType type) => IcebergDefaults.Value(json, type, "f").Value;
        Assert.Equal("42", V("42", IcebergPrimitive.Long));
        Assert.Equal(true, V("true", IcebergPrimitive.Boolean));
        Assert.Equal(new byte[] { 0, 1, 0xFF }, V("\"0001ff\"", IcebergPrimitive.Binary));
        Assert.Equal(Convert.FromHexString("f79c3e09677c4bbda4793f349cb785e7"), V("\"f79c3e09-677c-4bbd-a479-3f349cb785e7\"", IcebergPrimitive.Uuid));
        Assert.Equal("2E+20", V("\"2E+20\"", new IcebergPrimitive(PrimitiveKind.Decimal, 21, -20)));
        Assert.Same(ColumnDefault.Struct, V("{}", new IcebergStruct([])));
        Assert.False(IcebergDefaults.Value("null", IcebergPrimitive.Int, "f").Has);
        Assert.Contains("defaults of lists and maps", Assert.Throws<IcebergException>(() => V("[1]", new IcebergList(3, false, IcebergPrimitive.Int))).Message);
        Assert.Contains("is not valid", Assert.Throws<IcebergException>(() => V("\"x\"", IcebergPrimitive.Int)).Message);
    }
}
