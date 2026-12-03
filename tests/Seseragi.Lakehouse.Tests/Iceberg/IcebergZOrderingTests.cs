using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Z-ordering in the kernel: the bytes of the Iceberg types Java keys in its own way (uuids by the text Spark reads them
/// as, booleans, timestamps with a zone by seconds), the keys of several columns, and the columns taken or refused.
/// (Java's bytes of the other types: Sazanami's OrderedPrefixTests; the layout of files: Polars.CSharp.Tests.)
/// </summary>
public sealed class IcebergZOrderingTests
{
    private static ulong[] Images(IArrowArray column, PrimitiveKind kind)
    {
        var images = new ulong[column.Length];
        ZOrdering.Image(column, kind, images);
        return images;
    }

    [Fact]
    public void A_uuid_is_keyed_by_the_first_eight_characters_of_its_lower_case_text_given_as_text_or_bytes()
    {
        using StringArray text = new StringArray.Builder().Append("ABCDEF12-3456-7890-abcd-ef1234567890").AppendNull().Append("0012abcd-0000-0000-0000-000000000000")
            .Build(PooledArrowAllocator.Instance);
        using BinaryArray bytes = new BinaryArray.Builder()
            .Append([0xAB, 0xCD, 0xEF, 0x12, 0x34, 0x56, 0x78, 0x90, 0xAB, 0xCD, 0xEF, 0x12, 0x34, 0x56, 0x78, 0x90]).AppendNull()
            .Append([0x00, 0x12, 0xAB, 0xCD, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]).Build(PooledArrowAllocator.Instance);
        ulong[] expected = [System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian("abcdef12"u8), 0, System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian("0012abcd"u8)];

        Assert.Equal(expected, Images(text, PrimitiveKind.Uuid));
        Assert.Equal(expected, Images(bytes, PrimitiveKind.Uuid));
    }

    [Fact]
    public void Booleans_and_timestamps_take_Javas_and_Sparks_bytes()
    {
        using BooleanArray booleans = new BooleanArray.Builder().Append(true).Append(false).AppendNull().Build(PooledArrowAllocator.Instance);
        Assert.Equal([0x8100_0000_0000_0000UL, 0, 0], Images(booleans, PrimitiveKind.Boolean));

        // -1.5 s: whole seconds (rounded down) for a timestamp with a zone, microseconds for one without.
        using TimestampArray zoned = new TimestampArray.Builder(new TimestampType(TimeUnit.Microsecond, "UTC"))
            .Append(DateTimeOffset.UnixEpoch.AddMilliseconds(-1500)).Build(PooledArrowAllocator.Instance);
        Assert.Equal([0x7FFF_FFFF_FFFF_FFFEUL], Images(zoned, PrimitiveKind.TimestampTz));
        Assert.Equal([unchecked((ulong)-1_500_000L) ^ 0x8000_0000_0000_0000UL], Images(zoned, PrimitiveKind.Timestamp));
    }

    [Fact]
    public void Keys_interleave_the_columns_bytes_in_native_memory()
    {
        using Int32Array a = new Int32Array.Builder().Append(0).Append(-1).Build(PooledArrowAllocator.Instance);
        using StringArray s = new StringArray.Builder().Append("ab").AppendNull().Build(PooledArrowAllocator.Instance);

        using Apache.Arrow.Arrays.FixedSizeBinaryArray keys = ZOrdering.Keys([a, s], [new ZOrderColumn("a", IcebergPrimitive.Int), new ZOrderColumn("s", IcebergPrimitive.String)]);

        Apache.Arrow.Arrays.FixedSizeBinaryArray fixedKeys = keys;
        Assert.Equal(16, ((FixedSizeBinaryType)keys.Data.DataType).ByteWidth);
        // a = 0 → 80 00..; s = "ab" → 61 62 00..: bits interleaved a first.
        Assert.Equal("9401140400000000" + "0000000000000000", Convert.ToHexStringLower(fixedKeys.GetBytes(0)));
        // a = -1 → 7f ff..; s null → 00..: a's bits spread over every other bit.
        Assert.Equal("2aaaaaaaaaaaaaaa" + "aaaaaaaaaaaaaaaa", Convert.ToHexStringLower(fixedKeys.GetBytes(1)));
        Assert.Throws<ArgumentException>(() => ZOrdering.Keys([a], [new ZOrderColumn("a", IcebergPrimitive.Int), new ZOrderColumn("s", IcebergPrimitive.String)]));
    }

    [Fact]
    public void Columns_are_top_level_and_named_exactly_identity_partition_columns_passed_over()
    {
        var schema = new IcebergSchema(0, new IcebergStruct(
        [
            new(1, "id", false, IcebergPrimitive.Long), new(2, "part", false, IcebergPrimitive.String),
            new(3, "st", false, new IcebergStruct([new(4, "y", false, IcebergPrimitive.Int)])), new(5, "d", false, new IcebergPrimitive(PrimitiveKind.Decimal, 9, 2)),
            new(6, "bucketed", false, IcebergPrimitive.Long),
        ]), []);
        var m = new TableMetadata
        {
            FormatVersion = 2, Location = "/t", LastUpdatedMs = 1, LastColumnId = 6, Schemas = [schema], CurrentSchemaId = 0,
            Specs = [new PartitionSpec(0, [new PartitionField([2], 1000, "part", new Transform(TransformKind.Identity, 0, "identity")),
                new PartitionField([6], 1001, "bucketed_bucket", new Transform(TransformKind.Bucket, 4, "bucket[4]"))])],
            DefaultSpecId = 0, Properties = new Dictionary<string, string>(),
        };

        // part is passed over; a bucketed column is not; a name given twice stays twice (as Spark keeps it).
        Assert.Equal(["id", "bucketed", "id"], ZOrdering.Columns(m, ["part", "id", "bucketed", "id"], "T: ").Select(static c => c.Name));
        Assert.Equal("T: 'st.y' is a field of a struct: rows are Z-ordered by top-level columns.",
            Assert.Throws<IcebergException>(() => ZOrdering.Columns(m, ["st.y"], "T: ")).Message);
        Assert.StartsWith("T: the column 'd' is of type decimal(9, 2), which rows are not Z-ordered by",
            Assert.Throws<IcebergException>(() => ZOrdering.Columns(m, ["d"], "T: ")).Message);
        Assert.Equal("T: the table has no column 'Id' to Z-order by (names are matched exactly): its columns are 'id', 'part', 'st', 'd', 'bucketed'.",
            Assert.Throws<IcebergException>(() => ZOrdering.Columns(m, ["Id"], "T: ")).Message);
    }
}
