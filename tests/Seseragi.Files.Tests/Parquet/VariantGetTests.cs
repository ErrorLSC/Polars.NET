using System.Buffers;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Variants;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// <see cref="VariantGet"/> and <see cref="VariantPath"/> against Spark 4.2's <c>try_variant_get</c>
/// (spark_variant_get.json over the values of spark_variant_values.parquet, made by variant_get_spark.py): every
/// value, path and type Spark was asked, our result rendered as Spark's cast to string renders it; and on shredded
/// columns (the corpus groups read as plain structs) against the same paths walked in the put-together bytes.
/// </summary>
public sealed class VariantGetTests
{
    private static string Fixture(string name) => ParquetFixtures.FullPath(Path.Combine("variant", name));

    private static readonly Lazy<JsonDocument> Oracle = new(() => JsonDocument.Parse(File.ReadAllBytes(Fixture("spark_variant_get.json"))));

    /// <summary>Spark's values by their expression: (metadata, value).</summary>
    private static readonly Lazy<Dictionary<string, (byte[] Metadata, byte[] Value)>> Values = new(() =>
    {
        using var file = ParquetFile.Open(Fixture("spark_variant_values.parquet"));
        using var reader = file.OpenReader(new ParquetReadOptions { ViewTypes = false });
        Dictionary<string, (byte[], byte[])> values = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                var e = (StringArray)batch.Column("e");
                var v = (StructArray)batch.Column("v");
                for (int i = 0; i < batch.Length; i++)
                    values[e.GetString(i)] = (((BinaryArray)v.Fields[0]).GetBytes(i).ToArray(), ((BinaryArray)v.Fields[1]).GetBytes(i).ToArray());
            }
        }
        return values;
    });

    /// <summary>A one-row variant column of a Spark value (or of the variant string after <c>string:</c>).</summary>
    private static StructArray Column(string expression)
    {
        byte[] metadata, value;
        if (expression.StartsWith("string:", StringComparison.Ordinal))
        {
            metadata = [0x11, 0, 0];
            using var builder = new VariantBuilder();
            builder.String(expression["string:".Length..]);
            value = builder.Written.ToArray();
        }
        else (metadata, value) = Values.Value[expression];
        BinaryArray m = new BinaryArray.Builder().Append(metadata.AsSpan()).Build(PooledArrowAllocator.Instance);
        BinaryArray v = new BinaryArray.Builder().Append(value.AsSpan()).Build(PooledArrowAllocator.Instance);
        return new StructArray(new StructType([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, false)]), 1, [m, v], ArrowBuffer.Empty);
    }

    private static IArrowType Type(string spark) => spark switch
    {
        "boolean" => BooleanType.Default,
        "tinyint" => Int8Type.Default,
        "smallint" => Int16Type.Default,
        "int" => Int32Type.Default,
        "bigint" => Int64Type.Default,
        "float" => FloatType.Default,
        "double" => DoubleType.Default,
        "string" => StringType.Default,
        "binary" => BinaryType.Default,
        "date" => Date32Type.Default,
        "timestamp" => new TimestampType(TimeUnit.Microsecond, "UTC"),
        "timestamp_ntz" => new TimestampType(TimeUnit.Microsecond, (string?)null),
        _ when spark.StartsWith("decimal(", StringComparison.Ordinal) => Decimal(spark),
        _ => throw new InvalidOperationException(spark),
    };

    private static Decimal128Type Decimal(string spark)
    {
        string[] parts = spark["decimal(".Length..^1].Split(',');
        return new Decimal128Type(int.Parse(parts[0], System.Globalization.CultureInfo.InvariantCulture), int.Parse(parts[1], System.Globalization.CultureInfo.InvariantCulture));
    }

    /// <summary>Row 0 of a result as Spark's <c>cast(r as string)</c> (<c>hex(r)</c> for binaries) renders it; null for a null.</summary>
    private static string? Spark(IArrowArray result)
    {
        if (result.IsNull(0)) return null;
        return result switch
        {
            BooleanArray b => b.GetValue(0)!.Value ? "true" : "false",
            Int8Array a => a.Values[0].ToString(System.Globalization.CultureInfo.InvariantCulture),
            Int16Array a => a.Values[0].ToString(System.Globalization.CultureInfo.InvariantCulture),
            Int32Array a => a.Values[0].ToString(System.Globalization.CultureInfo.InvariantCulture),
            Int64Array a => a.Values[0].ToString(System.Globalization.CultureInfo.InvariantCulture),
            FloatArray f => JavaNumbers.Float(f.Values[0]),
            DoubleArray d => JavaNumbers.Double(d.Values[0]),
            Decimal128Array d => Kaminari.Sazanami.Text.DecimalText.Format(System.Buffers.Binary.BinaryPrimitives.ReadInt128LittleEndian(d.ValueBuffer.Span[..16]), ((Decimal128Type)d.Data.DataType).Scale, strip: false),
            StringArray s => s.GetString(0),
            BinaryArray b => Convert.ToHexString(b.GetBytes(0)),
            Date32Array d => JavaTime.Date(d.Values[0]),
            TimestampArray t => JavaTime.DateTime(t.Values[0]),
            _ => throw new InvalidOperationException(result.GetType().Name),
        };
    }

    public static TheoryData<int> Cells => [.. Enumerable.Range(0, Oracle.Value.RootElement.GetProperty("cells").GetArrayLength())];

    [Theory]
    [MemberData(nameof(Cells))]
    public void TryVariantGet_IsSparks(int cell)
    {
        JsonElement c = Oracle.Value.RootElement.GetProperty("cells")[cell];
        string value = c.GetProperty("value").GetString()!, path = c.GetProperty("path").GetString()!, type = c.GetProperty("type").GetString()!;
        if (c.TryGetProperty("error", out _))
        {
            Assert.Throws<FormatException>(() => VariantPath.Parse(path));
            return;
        }
        string? expected = c.GetProperty("result").GetString();
        using StructArray column = Column(value);
        VariantPath parsed = VariantPath.Parse(path);
        if (type == "variant")
        {
            using StructArray found = VariantGet.Variants(column, parsed);
            string? json = found.IsNull(0) ? null : VariantJson.ToJson(((BinaryArray)found.Fields[0]).GetBytes(0), ((BinaryArray)found.Fields[1]).GetBytes(0));
            Assert.Equal(expected, json);
            return;
        }
        using IArrowArray result = VariantGet.As(column, parsed, Type(type));
        Assert.True(expected == Spark(result), $"{value} at {path} as {type}: Spark {expected ?? "null"}, ours {Spark(result) ?? "null"}");
        if (result is StringArray text && !text.IsNull(0)) Assert.Equal(Encoding.UTF8.GetBytes(expected!), text.GetBytes(0).ToArray()); // the bytes too: Spark's text is UTF-8
    }

    [Fact]
    public void Paths_ParseAsSparkReadsThem()
    {
        foreach (JsonElement bad in Oracle.Value.RootElement.GetProperty("bad_paths").EnumerateArray())
        {
            string path = bad.GetProperty("path").GetString()!;
            if (bad.GetProperty("error").ValueKind == JsonValueKind.Null) Assert.Equal(path, VariantPath.Parse(path).Text);
            else Assert.Throws<FormatException>(() => VariantPath.Parse(path));
        }
        VariantPath p = VariantPath.Parse("$.a b['c.d'][\"e\"][12]");
        Assert.Equal([new VariantPathStep("a b", 0), new VariantPathStep("c.d", 0), new VariantPathStep("e", 0), new VariantPathStep(null, 12)], p.Steps);
        Assert.Empty(VariantPath.Parse("$").Steps);
        Assert.Throws<FormatException>(() => VariantPath.Parse("$[99999999999]"));
    }

    [Fact]
    public void UnsupportedTypes_AreRefused()
    {
        using StructArray column = Column("parse_json('1')");
        Assert.Throws<ArgumentException>(() => VariantGet.As(column, VariantPath.Parse("$"), UInt32Type.Default));
        Assert.Throws<ArgumentException>(() => VariantGet.As(column, VariantPath.Parse("$"), new TimestampType(TimeUnit.Nanosecond, "UTC")));
        Assert.Throws<ArgumentException>(() => VariantGet.As(column, VariantPath.Parse("$"), new Time64Type(TimeUnit.Microsecond)));
    }

    // ---- shredded columns ------------------------------------------------------------------------------------------

    /// <summary>Every path into a value (fields, elements, up to three steps), and some that go nowhere.</summary>
    private static List<string> PathsOf(VariantValue v, string prefix, int depth)
    {
        List<string> paths = [prefix];
        if (depth == 3) return paths;
        switch (v.Kind)
        {
            case VariantKind.Object:
                for (int i = 0; i < v.Count; i++) paths.AddRange(PathsOf(v.FieldValue(i), $"{prefix}['{Encoding.UTF8.GetString(v.FieldName(i))}']", depth + 1));
                paths.Add(prefix + ".nowhere");
                paths.Add(prefix + "[0]");
                break;
            case VariantKind.Array:
                for (int i = 0; i < v.Count; i++) paths.AddRange(PathsOf(v[i], $"{prefix}[{i}]", depth + 1));
                paths.Add($"{prefix}[{v.Count}]");
                paths.Add(prefix + ".a");
                break;
            default:
                paths.Add(prefix + ".a");
                paths.Add(prefix + "[0]");
                break;
        }
        return paths;
    }

    [Theory]
    [InlineData("045")]
    [InlineData("083")]
    [InlineData("126")]
    [InlineData("134")]
    [InlineData("136")]
    public void ShreddedColumns_FollowTheirTypedFields_AsTheBytesWouldGo(string number)
    {
        string path = Fixture($"nested_case-{number}.parquet");
        using var file = ParquetFile.Open(path);
        using var reader = file.OpenReader(new ParquetReadOptions { Columns = ["v"], ViewTypes = false });
        using var annotated = ParquetFile.Open(ShreddedVariantTests.Annotate(File.ReadAllBytes(path), "v"));
        using var whole = annotated.OpenReader(new ParquetReadOptions { Columns = ["v"], ViewTypes = false });
        using RecordBatch raw = reader.ReadBatches().Single(), together = whole.ReadBatches().Single();
        var shredded = (StructArray)raw.Column(0);
        var put = (StructArray)together.Column(0);
        int compared = 0;
        for (int row = 0; row < put.Length; row++)
        {
            if (put.IsNull(row)) continue;
            byte[] metadata = ((BinaryArray)put.Fields[0]).GetBytes(row).ToArray(), value = ((BinaryArray)put.Fields[1]).GetBytes(row).ToArray();
            var expected = new VariantValue(new VariantMetadata(metadata), value);
            foreach (string p in PathsOf(expected, "$", 0))
            {
                VariantPath parsed = VariantPath.Parse(p);
                var one = (StructArray)shredded.Slice(row, 1); // a view: owns nothing, not disposed
                using StructArray found = VariantGet.Variants(one, parsed);
                bool hit = VariantGet.TryGet(new VariantValue(new VariantMetadata(metadata), value), parsed, out VariantValue want); // a Variant null found is a variant
                Assert.Equal(!hit, found.IsNull(0));
                if (hit) Assert.Equal(VariantJson.ToJson(metadata, want.Bytes), VariantJson.ToJson(((BinaryArray)found.Fields[0]).GetBytes(0), ((BinaryArray)found.Fields[1]).GetBytes(0)));
                using IArrowArray text = VariantGet.As(one, parsed, StringType.Default);
                string? expectedText = null;
                var written = new ArrayBufferWriter<byte>();
                if (hit && VariantCast.TryText(want, written)) expectedText = Encoding.UTF8.GetString(written.WrittenSpan);
                Assert.Equal(expectedText, text.IsNull(0) ? null : ((StringArray)text).GetString(0));
                compared++;
            }
        }
        Assert.True(compared > 5);
    }
}
