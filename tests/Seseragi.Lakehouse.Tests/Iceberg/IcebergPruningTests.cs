using System.Buffers.Binary;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;
using Kaminari.Seseragi.Files.Pruning;
using Microsoft.FSharp.Collections;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Data files left out by their metrics (<see cref="DataFileSkipping"/>), by the spec's rules: bounds in the
/// single-value serialization, bounds written before a type promotion (by their length), cut string bounds, NaN and
/// null counts, columns without metrics. Every case where a file may hold a matching row must keep it.
/// </summary>
public sealed class IcebergPruningTests
{
    // id long (1), l long promoted from int (2), x double (3), f double promoted from float (4), ts timestamp promoted
    // from date (5), d decimal(18,2) (6), s string (7), b boolean (8), st struct<y int (10)> (9), added int (11), u uuid (12)
    private static readonly IcebergSchema Schema = new(0, new IcebergStruct([
        new IcebergField(1, "id", false, IcebergPrimitive.Long),
        new IcebergField(2, "l", false, IcebergPrimitive.Long),
        new IcebergField(3, "x", false, IcebergPrimitive.Double),
        new IcebergField(4, "f", false, IcebergPrimitive.Double),
        new IcebergField(5, "ts", false, IcebergPrimitive.Timestamp),
        new IcebergField(6, "d", false, new IcebergPrimitive(PrimitiveKind.Decimal, Precision: 18, Scale: 2)),
        new IcebergField(7, "s", false, IcebergPrimitive.String),
        new IcebergField(8, "b", false, IcebergPrimitive.Boolean),
        new IcebergField(9, "st", false, new IcebergStruct([new IcebergField(10, "y", false, IcebergPrimitive.Int)])),
        new IcebergField(11, "added", false, IcebergPrimitive.Int),
        new IcebergField(12, "u", false, new IcebergPrimitive(PrimitiveKind.Uuid)),
    ]), []);

    private static ContentFile File(long records = 10, (int, long)[]? nulls = null, (int, long)[]? nans = null,
        (int, byte[])[]? lower = null, (int, byte[])[]? upper = null) => new()
    {
        Status = EntryStatus.Added, DataSequenceNumber = 1, FileSequenceNumber = 1, Content = FileContent.Data, FilePath = "f.parquet",
        FileFormat = "PARQUET", SpecId = 0, Partition = [], RecordCount = records, FileSizeInBytes = 100,
        NullValueCounts = nulls ?? [], NanValueCounts = nans ?? [], LowerBounds = lower ?? [], UpperBounds = upper ?? [],
    };

    private static bool Might(ScalarExpr filter, ContentFile file) =>
        DataFileSkipping.Create(null, Schema, filter) is not { } skipping || skipping.MightMatch(file);

    private static ScalarExpr Col(string name) => ScalarExpr.NewColumn(name);
    private static ScalarExpr Field(string parent, string name) =>
        ScalarExpr.NewFunction(ScalarFunction.StructFieldByName, ListModule.OfSeq([Col(parent), Lit(name)]), LogicalType.Unknown);
    private static ScalarExpr Lit(long v) => ScalarExpr.NewLiteral(LiteralValue.NewInt64(v));
    private static ScalarExpr Lit(int v) => ScalarExpr.NewLiteral(LiteralValue.NewInt32(v));
    private static ScalarExpr Lit(double v) => ScalarExpr.NewLiteral(LiteralValue.NewFloat64(v));
    private static ScalarExpr Lit(decimal v) => ScalarExpr.NewLiteral(LiteralValue.NewDecimal(v));
    private static ScalarExpr Lit(string v) => ScalarExpr.NewLiteral(LiteralValue.NewString(v));
    private static ScalarExpr Lit(bool v) => ScalarExpr.NewLiteral(LiteralValue.NewBool(v));
    private static ScalarExpr Lit(DateTime v) => ScalarExpr.NewLiteral(LiteralValue.NewDateTime(v));
    private static ScalarExpr Bin(BinaryOp op, ScalarExpr l, ScalarExpr r) => ScalarExpr.NewBinary(op, l, r);
    private static ScalarExpr IsNull(ScalarExpr e) => ScalarExpr.NewUnary(UnaryOp.IsNull, e);
    private static ScalarExpr StartsWith(string column, string prefix) =>
        ScalarExpr.NewFunction(ScalarFunction.StartsWith, ListModule.OfSeq([Col(column), Lit(prefix)]), LogicalType.Unknown);

    private static byte[] I32(int v) { var b = new byte[4]; BinaryPrimitives.WriteInt32LittleEndian(b, v); return b; }
    private static byte[] I64(long v) { var b = new byte[8]; BinaryPrimitives.WriteInt64LittleEndian(b, v); return b; }
    private static byte[] F32(float v) { var b = new byte[4]; BinaryPrimitives.WriteSingleLittleEndian(b, v); return b; }
    private static byte[] F64(double v) { var b = new byte[8]; BinaryPrimitives.WriteDoubleLittleEndian(b, v); return b; }
    private static byte[] Utf8(string s) => System.Text.Encoding.UTF8.GetBytes(s);
    private static string HI32(int v) => Convert.ToHexString(I32(v));
    private static string HI64(long v) => Convert.ToHexString(I64(v));
    private static string HF64(double v) => Convert.ToHexString(F64(v));
    private static string HUtf8(string v) => Convert.ToHexString(Utf8(v));

    [Fact]
    public void LongBoundsAndIntBoundsOfAPromotedLongRuleFilesOut()
    {
        foreach (ContentFile file in (ContentFile[])[
            File(lower: [(1, I64(10)), (2, I32(10))], upper: [(1, I64(20)), (2, I32(20))]),
        ])
        {
            foreach (string column in (string[])["id", "l"])
            {
                Assert.False(Might(Bin(BinaryOp.Lt, Col(column), Lit(5L)), file));
                Assert.False(Might(Bin(BinaryOp.Gt, Col(column), Lit(25L)), file));
                Assert.True(Might(Bin(BinaryOp.Eq, Col(column), Lit(15L)), file));
                Assert.True(Might(Bin(BinaryOp.GtEq, Col(column), Lit(20L)), file));
                Assert.True(Might(Bin(BinaryOp.LtEq, Col(column), Lit(10L)), file));
            }
        }
        // A bound of no length a long or an int has tells nothing.
        Assert.True(Might(Bin(BinaryOp.Lt, Col("id"), Lit(5L)), File(lower: [(1, new byte[3])], upper: [(1, new byte[3])])));
    }

    [Fact]
    public void FloatBoundsOfAPromotedDoubleAreRead()
    {
        // NaN counts known to be 0 (as Spark writes them): the bounds hold every value.
        ContentFile file = File(nans: [(3, 0), (4, 0)], lower: [(3, F64(1.5)), (4, F32(1.5f))], upper: [(3, F64(2.5)), (4, F32(2.5f))]);
        foreach (string column in (string[])["x", "f"])
        {
            Assert.False(Might(Bin(BinaryOp.Gt, Col(column), Lit(3.0)), file));
            Assert.False(Might(Bin(BinaryOp.Lt, Col(column), Lit(1.0)), file));
            Assert.True(Might(Bin(BinaryOp.Eq, Col(column), Lit(2.5)), file));
        }
    }

    [Fact]
    public void DateBoundsOfAPromotedTimestampAreItsDaysAtMidnight()
    {
        // 2024-01-01 and 2024-01-02 as days from 1970-01-01, written while the column was a date.
        int first = DateOnly.FromDateTime(new DateTime(2024, 1, 1)).DayNumber - DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber;
        ContentFile file = File(lower: [(5, I32(first))], upper: [(5, I32(first + 1))]);
        Assert.False(Might(Bin(BinaryOp.Lt, Col("ts"), Lit(new DateTime(2024, 1, 1))), file));
        Assert.False(Might(Bin(BinaryOp.Gt, Col("ts"), Lit(new DateTime(2024, 1, 2))), file));
        Assert.True(Might(Bin(BinaryOp.Eq, Col("ts"), Lit(new DateTime(2024, 1, 2))), file));
        Assert.True(Might(Bin(BinaryOp.GtEq, Col("ts"), Lit(new DateTime(2024, 1, 1, 12, 0, 0))), file));
    }

    [Fact]
    public void DecimalBoundsInTheFewestBytesAreSignExtended()
    {
        // Unscaled -150 (-1.50) in two bytes, 250 (2.50) in two bytes.
        ContentFile file = File(lower: [(6, [0xFF, 0x6A])], upper: [(6, [0x00, 0xFA])]);
        Assert.False(Might(Bin(BinaryOp.Lt, Col("d"), Lit(-2.00m)), file));
        Assert.False(Might(Bin(BinaryOp.Gt, Col("d"), Lit(3.00m)), file));
        Assert.True(Might(Bin(BinaryOp.Eq, Col("d"), Lit(-1.00m)), file));
        Assert.True(Might(Bin(BinaryOp.Eq, Col("d"), Lit(-1.50m)), file));
        // One byte: -1 (-0.01).
        Assert.False(Might(Bin(BinaryOp.Gt, Col("d"), Lit(0m)), File(lower: [(6, [0xFF])], upper: [(6, [0xFF])])));
    }

    [Fact]
    public void CutStringBoundsAreStillBounds()
    {
        // Values between "ab…" and "ac" (an upper bound cut and incremented, as Iceberg writes truncate(2)).
        ContentFile file = File(lower: [(7, Utf8("ab"))], upper: [(7, Utf8("ac"))]);
        Assert.True(Might(Bin(BinaryOp.Eq, Col("s"), Lit("abzzz")), file));
        Assert.True(Might(StartsWith("s", "ab"), file));
        Assert.False(Might(Bin(BinaryOp.Eq, Col("s"), Lit("ad")), file));
        Assert.False(Might(Bin(BinaryOp.Lt, Col("s"), Lit("aa")), file));
        Assert.False(Might(StartsWith("s", "b"), file));
    }

    [Fact]
    public void NullCountsAloneRuleFilesOut()
    {
        // Metrics mode "counts": no bounds.
        ContentFile allNull = File(nulls: [(7, 10)]), noNull = File(nulls: [(7, 0)]);
        Assert.False(Might(Bin(BinaryOp.Eq, Col("s"), Lit("x")), allNull));
        Assert.True(Might(IsNull(Col("s")), allNull));
        Assert.False(Might(IsNull(Col("s")), noNull));
        Assert.True(Might(Bin(BinaryOp.Eq, Col("s"), Lit("x")), noNull));
    }

    [Fact]
    public void NanIsNoBound()
    {
        // Bounds of the values that are not NaN, and NaNs besides. NaN is above every number (the engine's order): a
        // file with NaNs may hold a row above any bound, none below its lower bound.
        ContentFile withNan = File(nans: [(3, 4)], lower: [(3, F64(1.0))], upper: [(3, F64(2.0))]);
        Assert.True(Might(Bin(BinaryOp.Gt, Col("x"), Lit(5.0)), withNan));
        Assert.False(Might(Bin(BinaryOp.Lt, Col("x"), Lit(0.5)), withNan));
        Assert.True(Might(Bin(BinaryOp.Eq, Col("x"), Lit(1.5)), withNan));
        // Without NaN counts, NaN is possible: nothing above the bounds is ruled out.
        Assert.True(Might(Bin(BinaryOp.Gt, Col("x"), Lit(5.0)), File(lower: [(3, F64(1.0))], upper: [(3, F64(2.0))])));
        Assert.False(Might(Bin(BinaryOp.Gt, Col("x"), Lit(5.0)), File(nans: [(3, 0)], lower: [(3, F64(1.0))], upper: [(3, F64(2.0))])));
        // Only NaNs (no bounds): whatever the comparisons the compiler can tell, a NaN test keeps the file.
        ContentFile onlyNan = File(nulls: [(3, 0)], nans: [(3, 10)]);
        Assert.True(Might(ScalarExpr.NewUnary(UnaryOp.IsNan, Col("x")), onlyNan));
    }

    [Fact]
    public void ColumnsWithoutMetricsMayHoldAnything()
    {
        // No metrics at all (metrics mode "none"), or a column added after the file was written (it reads as its
        // initial default, which no metric of the file describes).
        ContentFile none = File(lower: [(1, I64(10))], upper: [(1, I64(20))]);
        Assert.True(Might(Bin(BinaryOp.Eq, Col("added"), Lit(42)), none));
        Assert.True(Might(IsNull(Col("added")), none));
        Assert.True(Might(Bin(BinaryOp.Eq, Col("s"), Lit("anything")), File()));
        // A bound of the wrong length (a uuid's must be 16 bytes) tells nothing.
        Assert.True(Might(IsNull(Col("u")), File(lower: [(12, new byte[8])], upper: [(12, new byte[8])])));
    }

    [Fact]
    public void BooleanAndNestedFieldBoundsRuleFilesOut()
    {
        ContentFile file = File(lower: [(8, [0]), (10, I32(100))], upper: [(8, [0]), (10, I32(200))]);
        Assert.False(Might(Bin(BinaryOp.Eq, Col("b"), Lit(true)), file));
        Assert.True(Might(Bin(BinaryOp.Eq, Col("b"), Lit(false)), file));
        // Any byte but 0 is true.
        Assert.False(Might(Bin(BinaryOp.Eq, Col("b"), Lit(false)), File(lower: [(8, [2])], upper: [(8, [2])])));
        Assert.False(Might(Bin(BinaryOp.Gt, Field("st", "y"), Lit(300)), file));
        Assert.True(Might(Bin(BinaryOp.Eq, Field("st", "y"), Lit(150)), file));
    }

    [Fact]
    public void ConjunctionsAndDisjunctionsCombine()
    {
        ContentFile file = File(lower: [(1, I64(10)), (7, Utf8("m"))], upper: [(1, I64(20)), (7, Utf8("n"))]);
        Assert.False(Might(Bin(BinaryOp.And, Bin(BinaryOp.Gt, Col("id"), Lit(15L)), Bin(BinaryOp.Eq, Col("s"), Lit("z"))), file));
        Assert.True(Might(Bin(BinaryOp.Or, Bin(BinaryOp.Gt, Col("id"), Lit(15L)), Bin(BinaryOp.Eq, Col("s"), Lit("z"))), file));
        Assert.False(Might(Bin(BinaryOp.Or, Bin(BinaryOp.Gt, Col("id"), Lit(25L)), Bin(BinaryOp.Eq, Col("s"), Lit("z"))), file));
    }

    // ------------------------------------------------------------------ partition values as source ranges

    private static (string? Min, string? Max, long? Nulls, long? Nans) RangeOf(object? value, TransformKind kind, IcebergPrimitive source, int parameter = 0)
    {
        var range = DataFileSkipping.Range(value, new Transform(kind, parameter, kind.ToString()), source, 10);
        Assert.NotNull(range);
        return (Hex(range.Value.Min), Hex(range.Value.Max), range.Value.NullCount, range.Value.NanCount);
    }

    private static string? Hex(byte[]? bytes) => bytes is null ? null : Convert.ToHexString(bytes);

    private static long Days(int y, int m, int d) => new DateOnly(y, m, d).DayNumber - DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber;
    private static long Micros(int y, int m, int d, int h = 0) => (new DateTime(y, m, d, h, 0, 0).Ticks - DateTime.UnixEpoch.Ticks) / 10;

    [Fact]
    public void IdentityValuesAndNullsAreTheSource()
    {
        Assert.Equal((HI64(5), HI64(5), 0L, (long?)null), RangeOf(5L, TransformKind.Identity, IcebergPrimitive.Long));
        Assert.Equal((HI64(5), HI64(5), 0L, (long?)null), RangeOf(5, TransformKind.Identity, IcebergPrimitive.Long)); // an int partition of a promoted long
        Assert.Equal(((string?)null, (string?)null, 10L, (long?)null), RangeOf(null, TransformKind.Day, IcebergPrimitive.Timestamp));
        Assert.Equal(((string?)null, (string?)null, 0L, (long?)10), RangeOf(double.NaN, TransformKind.Identity, IcebergPrimitive.Double));
        Assert.Equal((HF64(1.5), HF64(1.5), 0L, (long?)0), RangeOf(1.5, TransformKind.Identity, IcebergPrimitive.Double));
        Assert.Null(DataFileSkipping.Range("x", new Transform(TransformKind.Identity, 0, "identity"), IcebergPrimitive.Long, 10));
    }

    [Fact]
    public void TruncatedValuesStandForTheirWidth()
    {
        Assert.Equal((HI32(20), HI32(29)), (RangeOf(20, TransformKind.Truncate, IcebergPrimitive.Int, 10).Min, RangeOf(20, TransformKind.Truncate, IcebergPrimitive.Int, 10).Max));
        Assert.Equal((HI32(-10), HI32(-1)), (RangeOf(-10, TransformKind.Truncate, IcebergPrimitive.Int, 10).Min, RangeOf(-10, TransformKind.Truncate, IcebergPrimitive.Int, 10).Max));
        Assert.Equal(HI64(long.MaxValue), RangeOf(long.MaxValue - 3, TransformKind.Truncate, IcebergPrimitive.Long, 10).Max);
        var dec = new IcebergPrimitive(PrimitiveKind.Decimal, Precision: 9, Scale: 2);
        var (dMin, dMax, _, _) = RangeOf(new IcebergDecimal(1050, 2), TransformKind.Truncate, dec, 50);
        Assert.Equal((Int128)1050, BinaryPrimitives.ReadInt128BigEndian(Convert.FromHexString(dMin!)));
        Assert.Equal((Int128)1099, BinaryPrimitives.ReadInt128BigEndian(Convert.FromHexString(dMax!)));
        Assert.Equal((HUtf8("ab"), HUtf8("ac")), (RangeOf("ab", TransformKind.Truncate, IcebergPrimitive.String, 2).Min, RangeOf("ab", TransformKind.Truncate, IcebergPrimitive.String, 2).Max));
        // The bytes after the last one below 0xFF are dropped.
        Assert.Equal("02", RangeOf((byte[])[0x01, 0xFF], TransformKind.Truncate, new IcebergPrimitive(PrimitiveKind.Binary), 2).Max);
        Assert.Null(RangeOf((byte[])[0xFF, 0xFF], TransformKind.Truncate, new IcebergPrimitive(PrimitiveKind.Binary), 2).Max);
    }

    [Fact]
    public void TemporalValuesAreTheirPeriods()
    {
        // 2024 (years from 1970: 54), January 2024 (months: 648), 2024-01-01 (days), 2024-01-01 05:00 (hours).
        Assert.Equal((HI32((int)Days(2024, 1, 1)), HI32((int)Days(2024, 12, 31))), Pair(RangeOf(54, TransformKind.Year, IcebergPrimitive.Date)));
        Assert.Equal((HI64(Micros(2024, 1, 1)), HI64(Micros(2025, 1, 1) - 1)), Pair(RangeOf(54, TransformKind.Year, IcebergPrimitive.TimestampTz)));
        Assert.Equal((HI32((int)Days(2024, 1, 1)), HI32((int)Days(2024, 1, 31))), Pair(RangeOf(648, TransformKind.Month, IcebergPrimitive.Date)));
        Assert.Equal((HI32((int)Days(1969, 12, 1)), HI32((int)Days(1969, 12, 31))), Pair(RangeOf(-1, TransformKind.Month, IcebergPrimitive.Date)));
        int day = (int)Days(2024, 1, 1);
        Assert.Equal((HI64(Micros(2024, 1, 1)), HI64(Micros(2024, 1, 2) - 1)), Pair(RangeOf(day, TransformKind.Day, IcebergPrimitive.Timestamp)));
        Assert.Equal((HI64(Micros(2024, 1, 1) * 1000), HI64(Micros(2024, 1, 2) * 1000 - 1)), Pair(RangeOf(day, TransformKind.Day, IcebergPrimitive.TimestampNs)));
        Assert.Equal((HI32(day), HI32(day)), Pair(RangeOf(day, TransformKind.Day, IcebergPrimitive.Date)));
        int hour = (int)(Micros(2024, 1, 1, 5) / 3_600_000_000L);
        Assert.Equal((HI64(Micros(2024, 1, 1, 5)), HI64(Micros(2024, 1, 1, 6) - 1)), Pair(RangeOf(hour, TransformKind.Hour, IcebergPrimitive.TimestampTz)));
        // Periods beyond what the source holds tell nothing.
        Assert.Null(DataFileSkipping.Range(int.MaxValue, new Transform(TransformKind.Hour, 0, "hour"), IcebergPrimitive.TimestampNs, 10));
        Assert.Null(DataFileSkipping.Range(9000, new Transform(TransformKind.Year, 0, "year"), IcebergPrimitive.Date, 10));
        Assert.Null(DataFileSkipping.Range(1, new Transform(TransformKind.Hour, 0, "hour"), IcebergPrimitive.Date, 10));

        static (string?, string?) Pair((string? Min, string? Max, long?, long?) r) => (r.Min, r.Max);
    }

    private static readonly TableMetadata Partitioned = MetadataParser.Parse(System.Text.Encoding.UTF8.GetBytes("""
        {"format-version": 2, "table-uuid": "u", "location": "file:/t", "last-sequence-number": 1, "last-updated-ms": 1, "last-column-id": 3,
         "schemas": [{"schema-id": 0, "type": "struct", "fields": [{"id": 1, "name": "id", "required": false, "type": "long"},
           {"id": 2, "name": "ts", "required": false, "type": "timestamp"}, {"id": 3, "name": "s", "required": false, "type": "string"}]}],
         "current-schema-id": 0, "default-spec-id": 1, "last-partition-id": 1004,
         "partition-specs": [{"spec-id": 0, "fields": [{"source-id": 2, "field-id": 1000, "name": "ts_day", "transform": "day"},
                                                        {"source-id": 9, "field-id": 1001, "name": "gone", "transform": "identity"}]},
                             {"spec-id": 1, "fields": [{"source-id": 1, "field-id": 1002, "name": "id_bucket", "transform": "bucket[4]"},
                                                        {"source-id": 3, "field-id": 1003, "name": "s_trunc", "transform": "truncate[2]"}]},
                             {"spec-id": 2, "fields": [{"source-id": 3, "field-id": 1004, "name": "s_bucket", "transform": "bucket[5]"}]}]}
        """));

    private static bool MightIn(ScalarExpr filter, ContentFile file) =>
        DataFileSkipping.Create(Partitioned, Partitioned.CurrentSchema, filter) is not { } skipping || skipping.MightMatch(file);

    [Fact]
    public void EachFileIsJudgedByThePartitionValuesOfItsSpec()
    {
        int day = (int)Days(2024, 1, 1);
        ContentFile daily = File() with { SpecId = 0, Partition = [day, "whatever"] }; // the second field's source was dropped
        Assert.False(MightIn(Bin(BinaryOp.Lt, Col("ts"), Lit(new DateTime(2024, 1, 1))), daily));
        Assert.False(MightIn(Bin(BinaryOp.GtEq, Col("ts"), Lit(new DateTime(2024, 1, 2))), daily));
        Assert.True(MightIn(Bin(BinaryOp.Eq, Col("ts"), Lit(new DateTime(2024, 1, 1, 12, 0, 0))), daily));
        Assert.True(MightIn(Bin(BinaryOp.Eq, Col("s"), Lit("zz")), daily)); // spec 0 tells nothing of s

        ContentFile cut = File() with { SpecId = 1, Partition = [3, "ab"] };
        Assert.False(MightIn(Bin(BinaryOp.Eq, Col("s"), Lit("ad")), cut));
        Assert.True(MightIn(Bin(BinaryOp.Eq, Col("s"), Lit("ac")), cut)); // "ac" bounds "ab…" from above: kept, as it must not be wrongly
        Assert.True(MightIn(Bin(BinaryOp.Eq, Col("s"), Lit("abc")), cut));
        Assert.True(MightIn(StartsWith("s", "ab"), cut));
        Assert.False(MightIn(StartsWith("s", "b"), cut));
        Assert.True(MightIn(Bin(BinaryOp.Lt, Col("ts"), Lit(new DateTime(2024, 1, 1))), cut)); // spec 1 tells nothing of ts

        // A bucket: an equality with a value of another bucket holds for no row (bucket[4] of id).
        long inBucket = Enumerable.Range(0, 100).Select(i => (long)i).First(v => IcebergBuckets.Of(IcebergBuckets.Hash(v), 4) == 3);
        long elsewhere = Enumerable.Range(0, 100).Select(i => (long)i).First(v => IcebergBuckets.Of(IcebergBuckets.Hash(v), 4) != 3);
        Assert.True(MightIn(Bin(BinaryOp.Eq, Col("id"), Lit(inBucket)), cut));
        Assert.False(MightIn(Bin(BinaryOp.Eq, Col("id"), Lit(elsewhere)), cut));
        Assert.True(MightIn(Bin(BinaryOp.Or, Bin(BinaryOp.Eq, Col("id"), Lit(elsewhere)), Bin(BinaryOp.Eq, Col("id"), Lit(inBucket))), cut));
        Assert.True(MightIn(Bin(BinaryOp.Lt, Col("id"), Lit(elsewhere)), cut)); // a range: buckets tell nothing
        Assert.False(MightIn(Bin(BinaryOp.Eq, Col("id"), Lit(inBucket)), File() with { SpecId = 1, Partition = [null, "ab"] })); // null bucket: null ids

        // A string's bucket hashes its UTF-8.
        int sBucket = IcebergBuckets.Of(IcebergBuckets.Hash("iceberg"u8), 5);
        Assert.True(MightIn(Bin(BinaryOp.Eq, Col("s"), Lit("iceberg")), File() with { SpecId = 2, Partition = [sBucket] }));
        Assert.False(MightIn(Bin(BinaryOp.Eq, Col("s"), Lit("iceberg")), File() with { SpecId = 2, Partition = [(sBucket + 1) % 5] }));

        // The metrics and the partition values each rule files out.
        ContentFile both = File(lower: [(1, I64(10))], upper: [(1, I64(20))]) with { SpecId = 0, Partition = [day, null] };
        Assert.False(MightIn(Bin(BinaryOp.Gt, Col("id"), Lit(30L)), both));
        Assert.False(MightIn(Bin(BinaryOp.And, Bin(BinaryOp.Eq, Col("id"), Lit(15L)), Bin(BinaryOp.Lt, Col("ts"), Lit(new DateTime(2023, 6, 1)))), both));
        Assert.True(MightIn(Bin(BinaryOp.And, Bin(BinaryOp.Eq, Col("id"), Lit(15L)), Bin(BinaryOp.Lt, Col("ts"), Lit(new DateTime(2024, 6, 1)))), both));
        // A null partition value: the source is null in every row.
        ContentFile nullDay = File() with { SpecId = 0, Partition = [null, null] };
        Assert.False(MightIn(Bin(BinaryOp.Eq, Col("ts"), Lit(new DateTime(2024, 1, 1))), nullDay));
        Assert.True(MightIn(IsNull(Col("ts")), nullDay));
    }

    // ------------------------------------------------------------------ manifests by their partition summaries

    private static ManifestFile Manifest(int spec, params FieldSummary[] summaries) =>
        new("m.avro", 100, spec, ManifestContent.Data, 1, 1, null, 1, 0, 0, 10, 0, 0, summaries, null);

    private static bool MightManifest(ScalarExpr filter, ManifestFile manifest) =>
        DataFileSkipping.Create(Partitioned, Partitioned.CurrentSchema, filter) is not { } skipping || skipping.MightMatch(manifest);

    [Fact]
    public void ManifestsAreJudgedByTheirPartitionSummaries()
    {
        int day = (int)Days(2024, 1, 1);
        // Spec 0: day(ts), from 2024-01-01 to 2024-01-03 (the second field's source was dropped).
        ManifestFile days = Manifest(0, new FieldSummary(false, null, I32(day), I32(day + 2)), new FieldSummary(true, null, null, null));
        Assert.False(MightManifest(Bin(BinaryOp.Lt, Col("ts"), Lit(new DateTime(2024, 1, 1))), days));
        Assert.False(MightManifest(Bin(BinaryOp.GtEq, Col("ts"), Lit(new DateTime(2024, 1, 4))), days));
        Assert.True(MightManifest(Bin(BinaryOp.Eq, Col("ts"), Lit(new DateTime(2024, 1, 3, 23, 0, 0))), days));
        Assert.False(MightManifest(IsNull(Col("ts")), days)); // no null partition value: no null ts
        Assert.True(MightManifest(IsNull(Col("ts")), Manifest(0, new FieldSummary(true, null, I32(day), I32(day)))));

        // Spec 1: bucket[4] of id from 1 to 2, truncate[2] of s from "ab" to "ad".
        ManifestFile spec1 = Manifest(1, new FieldSummary(false, null, I32(1), I32(2)), new FieldSummary(false, null, Utf8("ab"), Utf8("ad")));
        long inside = Enumerable.Range(0, 100).Select(i => (long)i).First(v => IcebergBuckets.Of(IcebergBuckets.Hash(v), 4) is 1 or 2);
        long outside = Enumerable.Range(0, 100).Select(i => (long)i).First(v => IcebergBuckets.Of(IcebergBuckets.Hash(v), 4) is 0 or 3);
        foreach (long v in Enumerable.Range(0, 100).Select(i => (long)i).Where(v => IcebergBuckets.Of(IcebergBuckets.Hash(v), 4) is 1 or 2).Take(10))
            Assert.True(MightManifest(Bin(BinaryOp.Eq, Col("id"), Lit(v)), spec1)); // both ends of the bucket range
        Assert.True(MightManifest(Bin(BinaryOp.Eq, Col("id"), Lit(inside)), spec1));
        Assert.False(MightManifest(Bin(BinaryOp.Eq, Col("id"), Lit(outside)), spec1));
        Assert.True(MightManifest(Bin(BinaryOp.Eq, Col("s"), Lit("adzz")), spec1));
        Assert.False(MightManifest(Bin(BinaryOp.Eq, Col("s"), Lit("b")), spec1));
        Assert.False(MightManifest(Bin(BinaryOp.Lt, Col("s"), Lit("aa")), spec1));

        // Every value null: no value matches; no summaries, or none of the filter's columns: anything.
        Assert.False(MightManifest(Bin(BinaryOp.Eq, Col("ts"), Lit(new DateTime(2024, 1, 1))), Manifest(0, new FieldSummary(true, false, null, null))));
        Assert.True(MightManifest(Bin(BinaryOp.Eq, Col("ts"), Lit(new DateTime(2024, 1, 1))), Manifest(0)));
        Assert.True(MightManifest(Bin(BinaryOp.Eq, Col("ts"), Lit(new DateTime(2000, 1, 1))),
            new ManifestFile("m.avro", 100, 0, ManifestContent.Data, 1, 1, null, 1, 0, 0, 10, 0, 0, null, null)));
        // A bound that does not decode tells nothing.
        Assert.True(MightManifest(Bin(BinaryOp.Lt, Col("ts"), Lit(new DateTime(2000, 1, 1))), Manifest(0, new FieldSummary(false, null, [1, 2], [3]))));
    }

    [Fact]
    public void PartitionBoundsDecodeByTheirTransformAndSource()
    {
        Assert.Equal(7, DataFileSkipping.Decode(I32(7), new Transform(TransformKind.Day, 0, "day"), IcebergPrimitive.Timestamp));
        Assert.Equal(5L, DataFileSkipping.Decode(I64(5), new Transform(TransformKind.Identity, 0, "identity"), IcebergPrimitive.Long));
        Assert.Equal(5, DataFileSkipping.Decode(I32(5), new Transform(TransformKind.Identity, 0, "identity"), IcebergPrimitive.Long)); // an int of a promoted long
        Assert.Equal("ab", DataFileSkipping.Decode(Utf8("ab"), new Transform(TransformKind.Truncate, 2, "truncate[2]"), IcebergPrimitive.String));
        Assert.Equal(new IcebergDecimal(-150, 2), DataFileSkipping.Decode([0xFF, 0x6A], new Transform(TransformKind.Identity, 0, "identity"),
            new IcebergPrimitive(PrimitiveKind.Decimal, Precision: 9, Scale: 2)));
        Assert.Equal(1.5f, DataFileSkipping.Decode(F32(1.5f), new Transform(TransformKind.Identity, 0, "identity"), IcebergPrimitive.Double)); // a float of a promoted double
        Assert.Null(DataFileSkipping.Decode([1, 2, 3], new Transform(TransformKind.Bucket, 4, "bucket[4]"), IcebergPrimitive.Long));
    }
    [Fact]
    public void NanosecondTimestampsCompareInNanoseconds()
    {
        var schema = new IcebergSchema(0, new IcebergStruct([
            new IcebergField(1, "tsn", false, IcebergPrimitive.TimestampNs),
            new IcebergField(2, "tzn", false, IcebergPrimitive.TimestampTzNs),
        ]), []);
        var t0 = new DateTime(2024, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        long nanos = (t0 - DateTime.UnixEpoch).Ticks * 100;
        ContentFile file = File(lower: [(1, I64(nanos)), (2, I64(nanos))], upper: [(1, I64(nanos + 999)), (2, I64(nanos + 999))]);
        bool Might(ScalarExpr filter) => DataFileSkipping.Create(null, schema, filter) is not { } skipping || skipping.MightMatch(file);
        ScalarExpr Offset(DateTimeOffset v) => ScalarExpr.NewLiteral(LiteralValue.NewDateTimeOffset(v));

        Assert.False(Might(Bin(BinaryOp.Gt, Col("tsn"), Lit(t0.AddDays(1)))));
        Assert.False(Might(Bin(BinaryOp.Gt, Col("tzn"), Offset(new DateTimeOffset(t0).AddDays(1)))));
        Assert.False(Might(Bin(BinaryOp.Lt, Col("tzn"), Offset(new DateTimeOffset(t0)))));
        Assert.True(Might(Bin(BinaryOp.Eq, Col("tzn"), Offset(new DateTimeOffset(t0).AddTicks(5))))); // 500 ns in
        Assert.True(Might(Bin(BinaryOp.GtEq, Col("tsn"), Lit(t0))));
    }
}
