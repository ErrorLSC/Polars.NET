using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Manifest lists' partition summaries as Java's library writes them: a uuid partition's bounds in
/// <c>java.util.UUID.compareTo</c>'s order (each half signed; Spark 4.1 + Iceberg 1.12 wrote 8c5e… as the lower and
/// 0e3b… as the upper bound of these two, and prunes by that order), a fixed one's unsigned.
/// </summary>
public sealed class IcebergPartitionSummaryTests
{
    private static ContentFile File(object value) => new()
    {
        Status = EntryStatus.Added, DataSequenceNumber = 1, FileSequenceNumber = 1, Content = FileContent.Data, FilePath = "/t/data/f.parquet",
        FileFormat = "PARQUET", SpecId = 0, Partition = [value], RecordCount = 1, FileSizeInBytes = 1,
    };

    private static (string Lower, string Upper) Bounds(IcebergPrimitive type, params byte[][] values)
    {
        var schema = new IcebergSchema(0, new IcebergStruct([new(1, "c", false, type)]), []);
        var spec = new PartitionSpec(0, [new PartitionField([1], 1000, "c", MetadataParser.ParseTransform("identity"))]);
        FieldSummary summary = PartitionSummaries.Of(PartitionTypes.PartitionType(spec, schema), [.. values.Select(v => File(v))])[0];
        return (Convert.ToHexString(summary.Lower!), Convert.ToHexString(summary.Upper!));
    }

    [Fact]
    public void A_uuid_partitions_bounds_are_in_Javas_uuid_order_and_a_fixed_ones_unsigned()
    {
        byte[] high = Convert.FromHexString("8C5E2F1A0B3C4D5E8F60718293A4B5C6"), low = Convert.FromHexString("0E3B9D143A1F4C559A7E2F6B1C0D9E81");
        Assert.Equal(("8C5E2F1A0B3C4D5E8F60718293A4B5C6", "0E3B9D143A1F4C559A7E2F6B1C0D9E81"), Bounds(new IcebergPrimitive(PrimitiveKind.Uuid), high, low));
        // The second half signed too: 8000… below 0000… after equal first halves.
        byte[] a = Convert.FromHexString("00000000000000008000000000000000"), b = Convert.FromHexString("00000000000000000000000000000001");
        Assert.Equal(("00000000000000008000000000000000", "00000000000000000000000000000001"), Bounds(new IcebergPrimitive(PrimitiveKind.Uuid), b, a));
        Assert.Equal(("0E3B", "8C5E"), Bounds(new IcebergPrimitive(PrimitiveKind.Fixed, Length: 2), high[..2], low[..2]));
    }
}
