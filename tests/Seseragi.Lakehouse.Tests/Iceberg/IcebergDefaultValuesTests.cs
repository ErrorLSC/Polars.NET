using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// A column default's JSON as Iceberg 1.12's Java library writes it into a schema (<c>UpdateSchema.addColumn</c> with a
/// <c>Literal</c>; the texts below are what it wrote for these values), and the values it refuses.
/// </summary>
public class IcebergDefaultValuesTests
{
    private static IcebergPrimitive P(PrimitiveKind kind, int precision = 0, int scale = 0, int length = 0) => new(kind, precision, scale, length);

    public static TheoryData<object, string, string> Java => new()
    {
        { true, "boolean", "true" },
        { 5, "long", "5" },
        { 9_000_000_000L, "long", "9000000000" },
        { 2f, "float", "2.0" },
        { 0.1f, "float", "0.1" },
        { 2.5f, "float", "2.5" },
        { 1.5, "double", "1.5" },
        { 1e20, "double", "1.0E20" },
        { 1e-7, "double", "1.0E-7" },
        { -0.0, "double", "-0.0" },
        { 1234567.0, "double", "1234567.0" },
        { 12345678.0, "double", "1.2345678E7" },
        { 0.001, "double", "0.001" },
        { 0.0001, "double", "1.0E-4" },
        { double.Epsilon, "double", "4.9E-324" }, // Java's two digits, the closest (not 5.0E-324)
        { float.Epsilon, "float", "1.4E-45" },
        { -0.5m, "decimal(10, 2)", "\"-0.50\"" },
        { 7, "decimal(5, 0)", "\"7\"" },
        { 12.3m, "decimal(10, 2)", "\"12.30\"" },
        { 1.500m, "decimal(10, 2)", "\"1.50\"" },
        { 0.05m, "decimal(10, 2)", "\"0.05\"" },
        { -0.00m, "decimal(10, 2)", "\"0.00\"" },
        { 99999999.99m, "decimal(10, 2)", "\"99999999.99\"" },
        { (Int128)(-12), "decimal(10, 2)", "\"-12.00\"" },
        { "a\"bé\n", "string", "\"a\\\"bé\\n\"" },
        { new DateOnly(2024, 1, 2), "date", "\"2024-01-02\"" },
        { new DateOnly(1, 1, 1), "date", "\"0001-01-01\"" },
        { new TimeOnly(3, 4), "time", "\"03:04:00\"" },
        { new TimeOnly(3, 4, 5, 500), "time", "\"03:04:05.5\"" },
        { new TimeOnly(3, 4, 5).Add(TimeSpan.FromTicks(1_234_560)), "time", "\"03:04:05.123456\"" },
        { new DateTime(2024, 1, 2), "timestamp", "\"2024-01-02T00:00:00\"" },
        { new DateTime(2024, 1, 2, 3, 4, 5).AddTicks(1_234_560), "timestamp", "\"2024-01-02T03:04:05.123456\"" },
        { new DateTimeOffset(2024, 1, 2, 3, 4, 0, TimeSpan.Zero), "timestamptz", "\"2024-01-02T03:04:00+00:00\"" },
        { new DateTimeOffset(2024, 1, 2, 3, 4, 5, 100, TimeSpan.Zero), "timestamptz", "\"2024-01-02T03:04:05.1+00:00\"" },
        { new DateTimeOffset(2024, 1, 2, 5, 4, 5, TimeSpan.FromHours(2)), "timestamptz", "\"2024-01-02T03:04:05+00:00\"" },
        { new DateTime(2024, 1, 2, 3, 4, 5, 500), "timestamp_ns", "\"2024-01-02T03:04:05.5\"" },
        { new DateTimeOffset(2024, 1, 2, 3, 4, 5, TimeSpan.Zero).AddTicks(1_234_567), "timestamptz_ns", "\"2024-01-02T03:04:05.1234567+00:00\"" },
        { (byte[])[0x01, 0xab], "binary", "\"01AB\"" },
        { (byte[])[], "binary", "\"\"" },
        { (byte[])[0x01, 0xab], "fixed[2]", "\"01AB\"" },
        { Guid.Parse("F79C3E09-677C-4BBD-A479-3F349CB785E7"), "uuid", "\"f79c3e09-677c-4bbd-a479-3f349cb785e7\"" },
    };

    private static IcebergPrimitive Parse(string type) => type switch
    {
        "boolean" => IcebergPrimitive.Boolean,
        "long" => IcebergPrimitive.Long,
        "float" => IcebergPrimitive.Float,
        "double" => IcebergPrimitive.Double,
        "decimal(10, 2)" => P(PrimitiveKind.Decimal, 10, 2),
        "decimal(5, 0)" => P(PrimitiveKind.Decimal, 5, 0),
        "string" => IcebergPrimitive.String,
        "date" => IcebergPrimitive.Date,
        "time" => IcebergPrimitive.Time,
        "timestamp" => IcebergPrimitive.Timestamp,
        "timestamptz" => IcebergPrimitive.TimestampTz,
        "timestamp_ns" => IcebergPrimitive.TimestampNs,
        "timestamptz_ns" => IcebergPrimitive.TimestampTzNs,
        "binary" => IcebergPrimitive.Binary,
        "fixed[2]" => P(PrimitiveKind.Fixed, length: 2),
        "uuid" => IcebergPrimitive.Uuid,
        _ => throw new ArgumentException(type),
    };

    [Theory]
    [MemberData(nameof(Java))]
    public void Defaults_are_written_as_Java_writes_them(object value, string type, string json) =>
        Assert.Equal(json, DefaultValues.Json(value, Parse(type), "c"));

    [Fact]
    public void A_float_widened_to_double_is_the_double_the_float_is() =>
        Assert.Equal("0.10000000149011612", DefaultValues.FloatToDouble("0.1", "c"));

    public static TheoryData<object, string, string> Refused => new()
    {
        { double.NaN, "double", "not a finite number" },
        { double.PositiveInfinity, "double", "not a finite number" },
        { float.NegativeInfinity, "float", "not a finite number" },
        { 0.1, "float", "give a float (0.5f)" },
        { 3_000_000_000L, "int", "within the range of a 32-bit integer" },
        { 1.234m, "decimal(10, 2)", "more digits after the point than its scale (2)" },
        { 100000000m, "decimal(10, 2)", "more digits than its precision (10)" },
        { 100000000, "decimal(10, 2)", "more digits than its precision (10)" },
        { "1.5", "decimal(10, 2)", "give a decimal or an integer" },
        { (byte[])[1], "fixed[2]", "a byte[] of 2 bytes" },
        { new DateTime(2024, 1, 2), "timestamptz", "a DateTime of DateTimeKind.Utc" },
        { new DateTime(2024, 1, 2).AddTicks(1), "timestamp", "finer than microseconds" },
        { "f79c3e09-677c-4bbd-a479-3f349cb785e7", "uuid", "give a Guid" },
    };

    [Theory]
    [MemberData(nameof(Refused))]
    public void Values_a_column_cannot_take_are_refused(object value, string type, string message) =>
        Assert.Contains(message, Assert.Throws<ArgumentException>(() => DefaultValues.Json(value, type == "int" ? IcebergPrimitive.Int : Parse(type), "c")).Message);
}
