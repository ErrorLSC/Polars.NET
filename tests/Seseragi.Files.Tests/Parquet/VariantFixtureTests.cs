using Apache.Arrow;
using Kaminari.Sazanami.Variants;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// The Sazanami Variant decoder over parquet-testing's corpus: the Spark- and Iceberg-made values of
/// <c>apache/variant</c> validate and read as their names say; every file of <c>bad_data/variants</c> is refused.
/// </summary>
public sealed class VariantFixtureTests
{
    private static readonly string Values = ParquetFixtures.FullPath(Path.Combine("apache", "variant"));

    public static TheoryData<string> Names => [.. Directory.GetFiles(Values, "*.value").Select(static f => Path.GetFileNameWithoutExtension(f)).Order()];

    [Theory]
    [MemberData(nameof(Names))]
    public void CorpusValues_ValidateAndRead(string name)
    {
        byte[] metadata = File.ReadAllBytes(Path.Combine(Values, name + ".metadata")), value = File.ReadAllBytes(Path.Combine(Values, name + ".value"));
        VariantValue.Validate(metadata, value);
        var v = new VariantValue(new VariantMetadata(metadata), value);
        VariantKind expected = name switch
        {
            _ when name.StartsWith("array", StringComparison.Ordinal) => VariantKind.Array,
            _ when name.StartsWith("object", StringComparison.Ordinal) => VariantKind.Object,
            "short_string" or "long_string" or "primitive_string" => VariantKind.String,
            "primitive_boolean_true" or "primitive_boolean_false" => VariantKind.Boolean,
            "primitive_timestampntz" => VariantKind.TimestampNtz,
            "primitive_timestamp_nanos" => VariantKind.TimestampNanos,
            "primitive_timestampntz_nanos" => VariantKind.TimestampNtzNanos,
            _ => Enum.Parse<VariantKind>(name["primitive_".Length..].Replace("_", ""), ignoreCase: true),
        };
        Assert.Equal(expected, v.Kind);
        Assert.NotEmpty(VariantJson.ToJson(metadata, value));
        switch (name)
        {
            case "primitive_int8": Assert.Equal(42, v.GetInt64()); break;
            case "primitive_boolean_true": Assert.True(v.GetBoolean()); break;
            case "primitive_decimal4":
                Assert.Equal(1234, (long)v.GetDecimal(out int scale));
                Assert.Equal(2, scale);
                break;
            case "object_primitive":
                Assert.True(v.TryGetField("string_field", out VariantValue text));
                Assert.Equal("Apache Parquet"u8.ToArray(), text.GetBytes().ToArray());
                break;
            case "array_primitive": Assert.Equal([2L, 1, 5, 9], Enumerable.Range(0, v.Count).Select(i => new VariantValue(new VariantMetadata(metadata), value)[i].GetInt64())); break;
        }
    }

    public static TheoryData<string> BadFiles =>
        [.. Directory.GetFiles(ParquetFixtures.FullPath(Path.Combine("apache", "bad_data", "variants")), "*.parquet").Select(static f => Path.GetFileName(f)).Order()];

    [Theory]
    [MemberData(nameof(BadFiles))]
    public void MalformedValues_AreRefused(string file)
    {
        using var parquet = ParquetFile.Open(ParquetFixtures.FullPath(Path.Combine("apache", "bad_data", "variants", file)));
        using var reader = parquet.OpenReader(new ParquetReadOptions { ViewTypes = false });
        int rows = 0;
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                var metadata = (BinaryArray)batch.Column("metadata");
                var value = (BinaryArray)batch.Column("value");
                for (int i = 0; i < batch.Length; i++, rows++)
                {
                    byte[] m = metadata.GetBytes(i).ToArray(), v = value.GetBytes(i).ToArray();
                    Assert.Throws<InvalidDataException>(() => VariantValue.Validate(m, v));
                    Assert.Throws<InvalidDataException>(() => VariantJson.ToJson(m, v));
                }
            }
        }
        Assert.True(rows > 0);
    }
}
