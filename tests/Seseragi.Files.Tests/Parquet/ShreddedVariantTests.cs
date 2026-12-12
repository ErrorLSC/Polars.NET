using System.Buffers.Binary;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Variants;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Thrift;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// VARIANT columns read as <c>struct&lt;metadata, value&gt;</c> (<c>arrow.parquet.variant</c>), shredded ones put
/// back together: parquet-testing's shredded_variant corpus (Iceberg's cases: every valid one byte for byte, every
/// error case refused), the same groups nested in structs, lists and maps, Spark 4.2's plain and shredded files
/// against its to_json, a dataset of differently shredded files.
/// </summary>
public sealed class ShreddedVariantTests
{
    private static readonly string Corpus = ParquetFixtures.FullPath(Path.Combine("apache", "shredded_variant"));

    private static string Fixture(string name) => ParquetFixtures.FullPath(Path.Combine("variant", name));

    private static readonly Lazy<JsonElement[]> Cases = new(() =>
        [.. JsonDocument.Parse(File.ReadAllBytes(Path.Combine(Corpus, "cases.json"))).RootElement.EnumerateArray().Where(static c => c.TryGetProperty("parquet_file", out _))]);

    public static TheoryData<int> CaseNumbers => [.. Cases.Value.Select(static c => c.GetProperty("case_number").GetInt32())];

    /// <summary>
    /// Cases the corpus reads (the shredded field wins) that are refused here: a field both shredded and in the value
    /// breaks the specification ("must never contain"), and Spark refuses them too.
    /// </summary>
    internal static readonly int[] RefusedOnPurpose = [43, 125];

    private static JsonElement Case(int number) => Cases.Value.Single(c => c.GetProperty("case_number").GetInt32() == number);

    /// <summary>The expected (metadata, value) of each row of a case, null for a null variant.</summary>
    private static (byte[] Metadata, byte[] Value)?[] Expected(JsonElement c)
    {
        string?[] files = c.TryGetProperty("variant_file", out JsonElement one) ? [one.GetString()]
            : [.. c.GetProperty("variant_files").EnumerateArray().Select(static f => f.ValueKind == JsonValueKind.Null ? null : f.GetString())];
        return [.. files.Select(f =>
        {
            if (f is null) return ((byte[], byte[])?)null;
            byte[] bin = File.ReadAllBytes(Path.Combine(Corpus, f));
            int length = new VariantMetadata(bin).Length;
            return (bin[..length], bin[length..]);
        })];
    }

    /// <summary>The (metadata, value) of each row of a variant array (binaries or views), null for a null row.</summary>
    internal static List<(byte[] Metadata, byte[] Value)?> Rows(IArrowArray column)
    {
        var s = (StructArray)column;
        var type = (StructType)s.Data.DataType;
        Assert.Equal(["metadata", "value"], type.Fields.Select(static f => f.Name));
        for (int k = 0; k < 2; k++) Assert.Equal(type.Fields[k].DataType.TypeId, s.Fields[k].Data.DataType.TypeId); // the arrays are what the type says
        List<(byte[], byte[])?> rows = [];
        for (int i = 0; i < s.Length; i++) rows.Add(s.IsNull(i) ? null : (Bytes(s.Fields[0], i), Bytes(s.Fields[1], i)));
        return rows;

        static byte[] Bytes(IArrowArray a, int i) => a switch
        {
            BinaryViewArray v => v.GetBytes(i).ToArray(),
            BinaryArray b => b.GetBytes(i).ToArray(),
            _ => throw new InvalidOperationException(),
        };
    }

    private static List<(byte[] Metadata, byte[] Value)?> Read(string path, string column, bool views)
    {
        using var file = ParquetFile.Open(path);
        using var reader = file.OpenReader(new ParquetReadOptions { ViewTypes = views });
        Field field = reader.Schema.GetFieldByName(column);
        Assert.Equal("arrow.parquet.variant", field.Metadata["ARROW:extension:name"]);
        Assert.All(((StructType)field.DataType).Fields, f => Assert.IsType(views ? typeof(BinaryViewType) : typeof(BinaryType), f.DataType));
        List<(byte[], byte[])?> rows = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch) rows.AddRange(Rows(batch.Column(column)));
        }
        return rows;
    }

    // ---- the corpus -------------------------------------------------------------------------------------------------

    [Theory]
    [MemberData(nameof(CaseNumbers))]
    public void CorpusCases_ReadByteForByte_OrAreRefused(int number)
    {
        JsonElement c = Case(number);
        string path = Path.Combine(Corpus, c.GetProperty("parquet_file").GetString()!);
        if (RefusedOnPurpose.Contains(number))
        {
            Assert.Contains("in its value too (a shredded field must not be in the value)", Assert.Throws<ParquetFormatException>(() => Read(path, "var", views: true)).Message);
            return;
        }
        if (c.TryGetProperty("error_message", out JsonElement error))
        {
            string expected = error.GetString() switch
            {
                "Invalid variant, conflicting value and typed_value" => "has both a value and a shredded value",
                "Invalid variant, non-object value with shredded fields" => "shreds fields of a value that is no object",
                "Unsupported shredded value type: INTEGER(32,false)" => "Int32 annotated Integer(32, unsigned), which is not a type Variant values are shredded as",
                "Unsupported shredded value type: optional fixed_len_byte_array(4) typed_value" => "FIXED_LEN_BYTE_ARRAY(4), which is not a type Variant values are shredded as",
                var other => throw new InvalidOperationException(other),
            };
            var refused = Assert.Throws<ParquetFormatException>(() => Read(path, "var", views: true));
            Assert.Contains(expected, refused.Message);
            return;
        }
        (byte[] Metadata, byte[] Value)?[] rows = Expected(c);
        foreach (bool views in (bool[])[true, false])
        {
            List<(byte[] Metadata, byte[] Value)?> read = Read(path, "var", views);
            Assert.Equal(rows.Length, read.Count);
            for (int i = 0; i < rows.Length; i++)
            {
                Assert.Equal(rows[i] is null, read[i] is null);
                if (rows[i] is not { } want) continue;
                Assert.Equal(want.Metadata, read[i]!.Value.Metadata);
                Assert.Equal(want.Value, read[i]!.Value.Value);
            }
        }
    }

    [Fact]
    public void CorpusCases_ReadAsOneDataset_ThoughEachShredsItsOwnWay()
    {
        JsonElement[] valid = [.. Cases.Value.Where(static c => !c.TryGetProperty("error_message", out _) && !RefusedOnPurpose.Contains(c.GetProperty("case_number").GetInt32()))];
        string[] paths = [.. valid.Select(c => Path.Combine(Corpus, c.GetProperty("parquet_file").GetString()!))];
        using ParquetDataset dataset = ParquetDataset.Open(paths, new ParquetDatasetOptions { FilePathColumn = "file", SchemaMode = DatasetSchemaMode.UnionByName });
        Field var = dataset.Schema.GetFieldByName("var");
        Assert.Equal(["metadata", "value"], ((StructType)var.DataType).Fields.Select(static f => f.Name));
        Dictionary<string, List<(byte[] Metadata, byte[] Value)?>> byFile = [];
        using var reader = dataset.OpenReader();
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                var files = (StringViewArray)batch.Column("file");
                List<(byte[] Metadata, byte[] Value)?> rows = Rows(batch.Column("var"));
                for (int i = 0; i < batch.Length; i++)
                {
                    string name = Path.GetFileName(files.GetString(i));
                    if (!byFile.TryGetValue(name, out var list)) byFile[name] = list = [];
                    list.Add(rows[i]);
                }
            }
        }
        Assert.Equal(valid.Length, byFile.Count);
        foreach (JsonElement c in valid)
        {
            (byte[] Metadata, byte[] Value)?[] rows = Expected(c);
            List<(byte[] Metadata, byte[] Value)?> read = byFile[c.GetProperty("parquet_file").GetString()!];
            Assert.Equal(rows.Select(static r => r?.Value), read.Select(static r => r?.Value));
        }
    }

    // ---- nested positions --------------------------------------------------------------------------------------

    /// <summary>
    /// The file with the groups at <paramref name="paths"/> (dotted, from the root's children) annotated VARIANT(1)
    /// in its footer (LIST for a path given as <c>list:</c>path): the layouts no writer at hand nests (pyarrow writes
    /// no VARIANT, DuckDB nests none).
    /// </summary>
    internal static byte[] Annotate(byte[] file, params string[] paths)
    {
        int length = BinaryPrimitives.ReadInt32LittleEndian(file.AsSpan(file.Length - 8));
        FileMetaData meta = FileMetaData.Parse(file.AsSpan(file.Length - 8 - length, length));
        SchemaElement[] schema = [.. meta.Schema];
        int at = 1;
        for (int i = 0; i < (schema[0].NumChildren ?? 0); i++) Walk("");
        var patched = new FileMetaData
        {
            Version = meta.Version, Schema = schema, NumRows = meta.NumRows, RowGroups = meta.RowGroups, KeyValueMetadata = meta.KeyValueMetadata,
            CreatedBy = meta.CreatedBy, ColumnOrders = meta.ColumnOrders,
        };
        var thrift = new ThriftCompactWriter();
        patched.Write(thrift);
        byte[] footer = thrift.ToArray();
        return [.. file.AsSpan(0, file.Length - 8 - length), .. footer, .. BitConverter.GetBytes(footer.Length), .. "PAR1"u8];

        void Walk(string parent)
        {
            int index = at++;
            SchemaElement e = schema[index];
            string path = parent.Length == 0 ? e.Name : $"{parent}.{e.Name}";
            bool list = paths.Contains("list:" + path);
            if (paths.Contains(path) || list)
            {
                schema[index] = new SchemaElement
                {
                    Type = e.Type, TypeLength = e.TypeLength, Repetition = e.Repetition, Name = e.Name, NumChildren = e.NumChildren,
                    ConvertedType = e.ConvertedType, Scale = e.Scale, Precision = e.Precision, FieldId = e.FieldId,
                    LogicalType = list ? new LogicalType(LogicalTypeKind.List) : new LogicalType(LogicalTypeKind.Variant) { SpecificationVersion = 1 },
                };
            }
            for (int c = 0; c < (e.NumChildren ?? 0); c++) Walk(path);
        }
    }

    /// <summary>The file with its VARIANT annotations taken out of the footer: its variants read as the structs they are stored in (as pyarrow reads them).</summary>
    internal static byte[] WithoutVariants(byte[] file)
    {
        int length = BinaryPrimitives.ReadInt32LittleEndian(file.AsSpan(file.Length - 8));
        FileMetaData meta = FileMetaData.Parse(file.AsSpan(file.Length - 8 - length, length));
        SchemaElement[] schema = [.. meta.Schema.Select(static e => e.LogicalType?.Kind != LogicalTypeKind.Variant ? e : new SchemaElement
        {
            Type = e.Type, TypeLength = e.TypeLength, Repetition = e.Repetition, Name = e.Name, NumChildren = e.NumChildren,
            ConvertedType = e.ConvertedType, Scale = e.Scale, Precision = e.Precision, FieldId = e.FieldId,
        })];
        var thrift = new ThriftCompactWriter();
        new FileMetaData
        {
            Version = meta.Version, Schema = schema, NumRows = meta.NumRows, RowGroups = meta.RowGroups, KeyValueMetadata = meta.KeyValueMetadata,
            CreatedBy = meta.CreatedBy, ColumnOrders = meta.ColumnOrders,
        }.Write(thrift);
        byte[] footer = thrift.ToArray();
        return [.. file.AsSpan(0, file.Length - 8 - length), .. footer, .. BitConverter.GetBytes(footer.Length), .. "PAR1"u8];
    }

    public static TheoryData<string> NestedCases => ["045", "083", "126", "134", "136"];

    [Theory]
    [MemberData(nameof(NestedCases))]
    public void ShreddedGroups_ArePutTogether_InStructsListsAndMaps(string number)
    {
        byte[] file = Annotate(File.ReadAllBytes(Fixture($"nested_case-{number}.parquet")), "v", "s.w", "l.list.element", "m.key_value.value");
        (byte[] Metadata, byte[] Value)?[] expected = Expected(Case(int.Parse(number, System.Globalization.CultureInfo.InvariantCulture)));
        foreach (bool views in (bool[])[true, false])
        {
            using var parquet = ParquetFile.Open(file);
            using var reader = parquet.OpenReader(new ParquetReadOptions { ViewTypes = views });
            List<byte[]?> top = [], inStruct = [], inList = [], inMap = [];
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                using (batch)
                {
                    top.AddRange(Rows(batch.Column("v")).Select(static r => r?.Value));
                    inStruct.AddRange(Rows(((StructArray)batch.Column("s")).Fields[1]).Select(static r => r?.Value));
                    inList.AddRange(Rows(((ListArray)batch.Column("l")).Values).Select(static r => r?.Value));
                    inMap.AddRange(Rows(((MapArray)batch.Column("m")).Values).Select(static r => r?.Value)); // a map's values (not its entries)
                }
            }
            byte[]?[] want = [.. expected.Select(static e => e?.Value)];
            Assert.Equal(want, top);
            Assert.Equal(want, inStruct);
            Assert.Equal(want, inList);
            Assert.Equal(want, inMap);
        }
    }

    // ---- Spark --------------------------------------------------------------------------------------------------

    private static readonly Lazy<JsonDocument> SparkJson = new(() => JsonDocument.Parse(File.ReadAllBytes(Fixture("spark_to_json.json"))));

    private static string Json((byte[] Metadata, byte[] Value)? v) => v is { } x ? VariantJson.ToJson(x.Metadata, x.Value) : "null";

    [Theory]
    [InlineData("spark_plain")]
    [InlineData("spark_nested")]
    [InlineData("spark_shredded")]
    public void SparkFiles_ReadAsSparksToJson(string name)
    {
        using var file = ParquetFile.Open(Fixture(name + ".parquet"));
        using var reader = file.OpenReader();
        JsonElement[] expected = [.. SparkJson.Value.RootElement.GetProperty(name).EnumerateArray()];
        int row = 0;
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                Dictionary<string, List<string>> json = [];
                foreach (string column in expected[0].EnumerateObject().Select(static p => p.Name).Where(static n => n != "id"))
                {
                    json[column] = column switch
                    {
                        "s.w" => [.. Rows(((StructArray)batch.Column("s")).Fields[1]).Select(Json)],
                        "a" => Lists((ListArray)batch.Column("a"), static items => "[" + string.Join(',', items) + "]"),
                        "m" => Lists((MapArray)batch.Column("m"), static items => "{\"k\":" + items.Single() + "}"),
                        _ => [.. Rows(batch.Column(column)).Select(Json)],
                    };
                }
                for (int i = 0; i < batch.Length; i++, row++)
                {
                    foreach (var (column, values) in json) Assert.Equal(expected[row].GetProperty(column).GetString(), values[i]);
                }
            }
        }
        Assert.Equal(expected.Length, row);

        static List<string> Lists(ListArray lists, Func<IEnumerable<string>, string> render)
        {
            IArrowArray values = lists is MapArray map ? map.Values : lists.Values; // a map's values (not its entries)
            List<string> items = [.. Rows(values).Select(Json)];
            return [.. Enumerable.Range(0, lists.Length).Select(i => render(items.GetRange(lists.ValueOffsets[i], lists.ValueOffsets[i + 1] - lists.ValueOffsets[i])))];
        }
    }

    // ---- schema and options --------------------------------------------------------------------------------------

    [Fact]
    public void VariantColumns_StayBinaries_UnderBinaryAsString()
    {
        using var file = ParquetFile.Open(Fixture("spark_shredded.parquet"));
        using var reader = file.OpenReader(new ParquetReadOptions { BinaryAsString = true, ViewTypes = false });
        Assert.All(((StructType)reader.Schema.GetFieldByName("o").DataType).Fields, f => Assert.IsType<BinaryType>(f.DataType));
        int rows = 0;
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch) rows += Rows(batch.Column("o")).Count(static r => r is not null);
        }
        Assert.Equal(1000, rows);
    }

    [Fact]
    public void FieldsInsideAVariant_CannotBeSelected()
    {
        using var file = ParquetFile.Open(Fixture("spark_shredded.parquet"));
        var error = Assert.Throws<ArgumentException>(() =>
        {
            using var reader = file.OpenReader(new ParquetReadOptions { ColumnPaths = [["o", "typed_value", "a"]] });
            foreach (RecordBatch batch in reader.ReadBatches()) batch.Dispose();
        });
        Assert.Contains("is a variant", error.Message);
        using var whole = file.OpenReader(new ParquetReadOptions { Columns = ["o"] });
        Assert.Equal(["o"], whole.Schema.FieldsList.Select(static f => f.Name));
    }

    [Fact]
    public void LayoutsTheSpecificationDoesNotDefine_AreRefused()
    {
        // A field of another name; a STRING value; no metadata.
        byte[] file = File.ReadAllBytes(Fixture("nested_case-134.parquet"));
        Assert.Contains("The variant 'x' has a field 'extra' the Variant layout does not define",
            Assert.Throws<ParquetFormatException>(() => Read(Annotate(file, "x"), "x")).Message);
        Assert.Contains("The variant 'y' has a 'value' that is no plain binary", Assert.Throws<ParquetFormatException>(() => Read(Annotate(file, "y"), "y")).Message);
        Assert.Contains("The variant 'v.typed_value' has no required binary 'metadata'",
            Assert.Throws<ParquetFormatException>(() => Read(Annotate(file, "v.typed_value"), "v")).Message);
        Assert.Contains("The variant 's' has no required binary 'metadata'", Assert.Throws<ParquetFormatException>(() => Read(Annotate(file, "s"), "s")).Message);
        // An optional metadata; a shredded field that is a leaf; a LIST of no repeated group.
        Assert.Contains("The variant 'o' has no required binary 'metadata'", Assert.Throws<ParquetFormatException>(() => Read(Annotate(file, "o"), "o")).Message);
        Assert.Contains("The variant 't.typed_value.a' is a shredded field but no group of 'value' and 'typed_value'",
            Assert.Throws<ParquetFormatException>(() => Read(Annotate(file, "t"), "t")).Message);
        Assert.Contains("The variant 'v.typed_value' is a LIST, but not of a repeated group holding one element group",
            Assert.Throws<ParquetFormatException>(() => Read(Annotate(file, "v", "list:v.typed_value"), "v")).Message);
        Assert.Contains("The variant 'q.typed_value' is a LIST, but not of a repeated group holding one element group",
            Assert.Throws<ParquetFormatException>(() => Read(Annotate(file, "q", "list:q.typed_value"), "q")).Message); // its one group is not repeated
        // Sixteen bytes without the UUID annotation: no shredding type (the Arrow layout alone would take it for one).
        Assert.Contains("FIXED_LEN_BYTE_ARRAY(16), which is not a type Variant values are shredded as",
            Assert.Throws<ParquetFormatException>(() => Read(Annotate(file, "u"), "u")).Message);

        static void Read(byte[] file, string column)
        {
            using var parquet = ParquetFile.Open(file);
            using var reader = parquet.OpenReader();
            foreach (RecordBatch batch in reader.ReadBatches()) batch.Dispose();
        }
    }
}
