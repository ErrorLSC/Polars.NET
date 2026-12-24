using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Geo;
using Kaminari.Sazanami.Rows;
using Kaminari.Sazanami.Variants;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// Variants and geometries through the rest of the read path: DuckDB's shredded file against DuckDB's JSON; many row
/// groups and small batches, row ranges, a row limit and one thread or many, with the column and with values taken
/// out, against a whole read; damaged values refused with <see cref="InvalidDataException"/> only; every corpus value
/// valid; datasets matching names ignoring case and fields by id.
/// </summary>
public sealed class VariantGeoReadPathTests
{
    private static string Fixture(string name) => ParquetFixtures.FullPath(Path.Combine("variant", name));

    private static List<(byte[] Metadata, byte[] Value)?> Read(byte[] file, ParquetReadOptions options, string column)
    {
        using var parquet = ParquetFile.Open(file);
        using var reader = parquet.OpenReader(options);
        List<(byte[] Metadata, byte[] Value)?> rows = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                Assert.True(batch.Length <= options.BatchSize);
                rows.AddRange(ShreddedVariantTests.Rows(batch.Column(column)));
            }
        }
        return rows;
    }

    private static string? Json((byte[] Metadata, byte[] Value)? v) => v is { } x ? VariantJson.ToJson(x.Metadata, x.Value) : null;

    [Fact]
    public void DuckDbsShreddedColumn_ReadsAsDuckDbReadsIt()
    {
        string?[] duck = JsonSerializer.Deserialize(File.ReadAllText(Fixture("duckdb_variants.json")), ReadPathJson.Default.StringArray)!;
        var rows = Read(File.ReadAllBytes(Fixture("duckdb_shredded.parquet")), new ParquetReadOptions(), "v");
        Assert.Equal(duck.Length, rows.Count);
        for (int i = 0; i < duck.Length; i++)
        {
            if (duck[i] is null)
            {
                Assert.Null(rows[i]);
                continue;
            }
            Assert.True(JsonNode.DeepEquals(JsonNode.Parse(duck[i]!), JsonNode.Parse(Json(rows[i])!)), $"row {i}: DuckDB {duck[i]}, ours {Json(rows[i])}");
        }
    }

    /// <summary>DuckDB's values shredded in its layout and written in row groups of 7 rows, with an id column (and one named k that holds the ids too).</summary>
    private static (byte[] File, List<(byte[] Metadata, byte[] Value)?> Values) ManyRowGroups(bool key = false)
    {
        byte[] duck = File.ReadAllBytes(Fixture("duckdb_shredded.parquet"));
        using var stored = ParquetFile.Open(ShreddedVariantTests.WithoutVariants(duck));
        using var reader = stored.OpenReader(new ParquetReadOptions { ViewTypes = false, Columns = ["v"] });
        using RecordBatch raw = reader.ReadBatches().Single();
        var layout = (StructType)raw.Column(0).Data.DataType;
        using StructArray together = VariantShredding.Unshred((StructArray)raw.Column(0));
        using StructArray shredded = VariantShredder.Shred(together, layout);
        Int64Array ids = new Int64Array.Builder().AppendRange(Enumerable.Range(0, shredded.Length).Select(static i => (long)i)).Build(PooledArrowAllocator.Instance);
        Field[] before = key ? [new Field("id", Int64Type.Default, false), new Field("k", Int64Type.Default, false)] : [new Field("id", Int64Type.Default, false)];
        var schema = new Apache.Arrow.Schema([.. before,
            new Field("v", layout, true, new Dictionary<string, string> { ["ARROW:extension:name"] = "arrow.parquet.variant" })], null);
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter.Create(stream, schema, new ParquetWriteOptions { RowGroupRows = 7 }))
        {
            writer.Write(new RecordBatch(schema, key ? [ids, ids, shredded] : [ids, shredded], shredded.Length));
            writer.Complete();
        }
        return (stream.ToArray(), [.. ShreddedVariantTests.Rows(together)]);
    }

    /// <summary>Keeps every row: a test of rows that only has its column read.</summary>
    private sealed class KeepsAll(string column) : Kaminari.Sazanami.Filters.IRowTest
    {
        public int Calls;

        public IReadOnlyList<string> Columns => [column];

        public IReadOnlyList<IArrowType> Types => [Int64Type.Default];

        public bool Asks => true;

        public void Keep(ReadOnlySpan<IArrowArray> columns, int length, Span<ulong> keep) => Interlocked.Increment(ref Calls);
    }

    /// <summary>
    /// A value taken out of a variant under the name of a file's column that is not selected, while a test of rows beside a filter
    /// reads that column: the batches hold the variant's value, not the column the test had read.
    /// </summary>
    [Fact]
    public void AValueTakenOut_NamedAsAColumnATestOfRowsReads_IsTheVariants()
    {
        var (file, _) = ManyRowGroups(key: true);
        ParquetReadOptions options = new()
        {
            Columns = ["id"], VariantFields = [new VariantField("k", "v", "$.n.k[1]", Int64Type.Default)], MaxDegreeOfParallelism = 1,
            Filter = Kaminari.Samidare.IR.ScalarExpr.NewBinary(Kaminari.Samidare.IR.BinaryOp.GtEq, Kaminari.Samidare.IR.ScalarExpr.NewColumn("id"),
                Kaminari.Samidare.IR.ScalarExpr.NewLiteral(Kaminari.Samidare.IR.LiteralValue.NewInt64(0))),
            FilterRows = true,
        };
        List<long?> Taken(ParquetReadOptions read)
        {
            List<long?> values = [];
            using var parquet = ParquetFile.Open(file);
            using var reader = parquet.OpenReader(read);
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                using (batch)
                {
                    var taken = Assert.IsType<Int64Array>(batch.Column("k"));
                    for (int i = 0; i < batch.Length; i++) values.Add(taken.GetValue(i));
                }
            }
            return values;
        }
        List<long?> expected = Taken(options);
        Assert.False(expected.SequenceEqual(Enumerable.Range(0, expected.Count).Select(static i => (long?)i)), "the values taken out are the ids"); // what the column k holds
        KeepsAll test = new("k");
        Assert.Equal(expected, Taken(options with { RowTests = [test] }));
        Assert.True(test.Calls > 0, "the test was not asked");
    }

    [Fact]
    public void ManyRowGroupsAndBatches_ReadAsOneWholeRead()
    {
        var (file, values) = ManyRowGroups();
        using (var parquet = ParquetFile.Open(file)) Assert.True(parquet.Metadata.RowGroups.Count >= 8);
        string?[] whole = [.. values.Select(Json)];
        RowRanges ranges = RowRanges.Of([(2, 9), (20, 1), (33, 20)]);
        int[] picked = [.. ranges.SelectMany(static r => Enumerable.Range((int)r.Start, (int)r.Count))];
        foreach (int threads in (int[])[1, 8])
        {
            foreach (int batch in (int[])[1, 4, 65_536])
            {
                var all = Read(file, new ParquetReadOptions { BatchSize = batch, MaxDegreeOfParallelism = threads }, "v");
                Assert.Equal(whole, all.Select(Json));
                var some = Read(file, new ParquetReadOptions { BatchSize = batch, MaxDegreeOfParallelism = threads, Rows = ranges }, "v");
                Assert.Equal(picked.Select(i => whole[i]), some.Select(Json));
                var first = Read(file, new ParquetReadOptions { BatchSize = batch, MaxDegreeOfParallelism = threads, MaxRows = 17 }, "v");
                Assert.Equal(whole.Take(17), first.Select(Json));
                // Values taken out, beside the column: the same rows.
                using var parquet = ParquetFile.Open(file);
                using var reader = parquet.OpenReader(new ParquetReadOptions
                {
                    BatchSize = batch, MaxDegreeOfParallelism = threads, Rows = ranges, Columns = ["id"],
                    VariantFields = [new VariantField("a", "v", "$.a", StringType.Default), new VariantField("k", "v", "$.n.k[1]", Int64Type.Default)],
                });
                int at = 0;
                foreach (RecordBatch b in reader.ReadBatches())
                {
                    using (b)
                    {
                        var ids = (Int64Array)b.Column("id");
                        for (int i = 0; i < b.Length; i++, at++)
                        {
                            Assert.Equal(picked[at], ids.Values[i]);
                            var v = values[picked[at]];
                            string? a = null;
                            long? k = null;
                            if (v is { } x && VariantGet.TryGet(new VariantValue(new VariantMetadata(x.Metadata), x.Value), VariantPath.Parse("$.a"), out VariantValue av))
                                a = av.Kind == VariantKind.String ? System.Text.Encoding.UTF8.GetString(av.GetBytes()) : av.Kind == VariantKind.Null ? null : VariantJson.ToJson(x.Metadata, av.Bytes);
                            if (v is { } y && VariantGet.TryGet(new VariantValue(new VariantMetadata(y.Metadata), y.Value), VariantPath.Parse("$.n.k[1]"), out VariantValue kv)) k = kv.GetInt64();
                            Assert.Equal(a, b.Column("a").IsNull(i) ? null : ((StringArray)b.Column("a")).GetString(i));
                            Assert.Equal(k, b.Column("k").IsNull(i) ? null : ((Int64Array)b.Column("k")).Values[i]);
                        }
                    }
                }
                Assert.Equal(picked.Length, at);
            }
        }
    }

    [Fact]
    public void DamagedValues_AreRefusedAsData_NeverCrash()
    {
        // DuckDB's stored struct, its top-level value bytes flipped one bit at a time.
        byte[] duck = File.ReadAllBytes(Fixture("duckdb_shredded.parquet"));
        using var stored = ParquetFile.Open(ShreddedVariantTests.WithoutVariants(duck));
        using var reader = stored.OpenReader(new ParquetReadOptions { ViewTypes = false, Columns = ["v"] });
        using RecordBatch raw = reader.ReadBatches().Single();
        var variant = (StructArray)raw.Column(0);
        var type = (StructType)variant.Data.DataType;
        int valueAt = type.GetFieldIndex("value");
        var values = (BinaryArray)variant.Fields[valueAt];
        var random = new Random(9);
        int refused = 0, read = 0;
        for (int round = 0; round < 1500; round++)
        {
            var b = new BinaryArray.Builder();
            for (int i = 0; i < values.Length; i++)
            {
                if (values.IsNull(i))
                {
                    b.AppendNull();
                    continue;
                }
                byte[] bytes = values.GetBytes(i).ToArray();
                if (bytes.Length > 0 && random.Next(3) == 0) bytes[random.Next(bytes.Length)] ^= (byte)(1 << random.Next(8));
                b.Append(bytes.AsSpan());
            }
            IArrowArray[] children = [.. variant.Fields.Select((f, k) => k == valueAt ? b.Build(PooledArrowAllocator.Instance) : f)];
            var damaged = new StructArray(type, variant.Length, children, variant.NullBitmapBuffer, variant.NullCount);
            try
            {
                VariantShredding.UnshredValues(damaged).Dispose();
                VariantGet.As(damaged, VariantPath.Parse("$.a"), StringType.Default).Dispose();
                VariantGet.Variants(damaged, VariantPath.Parse("$.n.k[0]")).Dispose();
                read++;
            }
            catch (InvalidDataException)
            {
                refused++;
            }
            children[valueAt].Dispose();
        }
        Assert.True(refused > 100 && read > 10, $"refused {refused}, read {read}");
    }

    [Fact]
    public void EveryCorpusValue_IsValid()
    {
        string[] bins = Directory.GetFiles(ParquetFixtures.FullPath(Path.Combine("apache", "shredded_variant")), "*.variant.bin");
        Assert.True(bins.Length > 100);
        foreach (string bin in bins)
        {
            byte[] bytes = File.ReadAllBytes(bin);
            int length = new VariantMetadata(bytes).Length;
            VariantValue.Validate(bytes.AsSpan(0, length), bytes.AsSpan(length));
        }
    }

    // ---- datasets ---------------------------------------------------------------------------------------------------

    /// <summary>A file of a variant (unshredded, three values) and a geometry column, by the given names and field ids.</summary>
    private static byte[] VariantAndGeometry(string variant, string geometry, int offset, int? variantId = null, int? geometryId = null)
    {
        var meta = new System.Buffers.ArrayBufferWriter<byte>();
        VariantMetadataWriter.Write(["a"], meta);
        var dictionary = new VariantMetadata(meta.WrittenSpan);
        var m = new BinaryArray.Builder();
        var v = new BinaryArray.Builder();
        var g = new BinaryArray.Builder();
        using var builder = new VariantBuilder();
        for (int i = 0; i < 3; i++)
        {
            builder.Clear();
            int o = builder.BeginObject();
            builder.Field(0);
            builder.Int64(offset + i);
            builder.EndObject(o, dictionary);
            m.Append(meta.WrittenSpan);
            v.Append(builder.Written);
            g.Append((byte[])[1, 1, 0, 0, 0, .. BitConverter.GetBytes((double)(offset + i)), .. BitConverter.GetBytes(0.0)]);
        }
        var variantType = new StructType([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, false)]);
        Dictionary<string, string> variantMeta = new() { ["ARROW:extension:name"] = "arrow.parquet.variant" };
        Dictionary<string, string> geoMeta = new() { [GeoArrowWkb.NameKey] = GeoArrowWkb.ExtensionName, [GeoArrowWkb.MetadataKey] = """{"crs":"EPSG:3857"}""" };
        if (variantId is { } vi) variantMeta[ArrowFieldIds.MetadataKey] = vi.ToString(System.Globalization.CultureInfo.InvariantCulture);
        if (geometryId is { } gi) geoMeta[ArrowFieldIds.MetadataKey] = gi.ToString(System.Globalization.CultureInfo.InvariantCulture);
        var schema = new Apache.Arrow.Schema([new Field(variant, variantType, true, variantMeta), new Field(geometry, BinaryType.Default, true, geoMeta)], null);
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter.Create(stream, schema, new ParquetWriteOptions()))
        {
            writer.Write(new RecordBatch(schema, [new StructArray(variantType, 3, [m.Build(PooledArrowAllocator.Instance), v.Build(PooledArrowAllocator.Instance)], ArrowBuffer.Empty),
                g.Build(PooledArrowAllocator.Instance)], 3));
            writer.Complete();
        }
        return stream.ToArray();
    }

    private static void AssertRows(ParquetDataset dataset, string variant, string geometry)
    {
        Assert.Equal("arrow.parquet.variant", dataset.Schema.GetFieldByName(variant).Metadata["ARROW:extension:name"]);
        Assert.Equal(GeoArrowWkb.ExtensionName, dataset.Schema.GetFieldByName(geometry).Metadata[GeoArrowWkb.NameKey]);
        using var reader = dataset.OpenReader();
        List<string> a = [];
        List<double> x = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                a.AddRange(ShreddedVariantTests.Rows(batch.Column(variant)).Select(Json)!);
                var g = (BinaryViewArray)batch.Column(geometry);
                for (int i = 0; i < batch.Length; i++) x.Add(WkbBounds.Box(g.GetBytes(i))!.Value.XMin);
            }
        }
        Assert.Equal(["{\"a\":0}", "{\"a\":1}", "{\"a\":2}", "{\"a\":10}", "{\"a\":11}", "{\"a\":12}"], a);
        Assert.Equal([0.0, 1, 2, 10, 11, 12], x);
        // Taken out of the variant by each file's reader, under the dataset's name.
        using var taken = dataset.OpenReader(new ParquetReadOptions { Columns = [], VariantFields = [new VariantField("a", variant, "$.a", Int64Type.Default)] });
        List<long?> values = [];
        foreach (RecordBatch batch in taken.ReadBatches())
        {
            using (batch) values.AddRange((Int64Array)batch.Column("a"));
        }
        Assert.Equal([0L, 1, 2, 10, 11, 12], values);
    }

    [Fact]
    public void Datasets_MatchVariantAndGeometryColumns_IgnoringCase()
    {
        var store = new MemoryFileStore();
        store.Add("d/a.parquet", VariantAndGeometry("v", "g", 0));
        store.Add("d/b.parquet", VariantAndGeometry("V", "G", 10));
        using ParquetDataset dataset = ParquetDataset.Open("d/", new ParquetDatasetOptions { Store = store, CaseInsensitiveNames = true });
        AssertRows(dataset, "v", "g");
    }

    [Fact]
    public void Datasets_MatchVariantAndGeometryColumns_ByFieldId()
    {
        var store = new MemoryFileStore();
        store.Add("d/a.parquet", VariantAndGeometry("old_v", "old_g", 0, variantId: 1, geometryId: 2));
        store.Add("d/b.parquet", VariantAndGeometry("new_v", "new_g", 10, variantId: 1, geometryId: 2));
        Field Id(Field f, int id) => new(f.Name, f.DataType, f.IsNullable, new Dictionary<string, string>(f.Metadata) { [ArrowFieldIds.MetadataKey] = id.ToString(System.Globalization.CultureInfo.InvariantCulture) });
        Apache.Arrow.Schema fileSchema;
        using (var first = ParquetFile.Open(VariantAndGeometry("v", "g", 0))) fileSchema = first.Schema;
        var given = new Apache.Arrow.Schema([Id(fileSchema.FieldsList[0], 1), Id(fileSchema.FieldsList[1], 2)], null);
        using ParquetDataset dataset = ParquetDataset.Open("d/", new ParquetDatasetOptions { Store = store, Schema = given, FieldMatching = ParquetFieldMatching.ByFieldId });
        AssertRows(dataset, "v", "g");
    }
}

[System.Text.Json.Serialization.JsonSerializable(typeof(string[]))]
internal sealed partial class ReadPathJson : System.Text.Json.Serialization.JsonSerializerContext;
