using System.Buffers.Binary;
using System.Text;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>A manifest's partition summaries (manifest list entries) and partition values in Iceberg's single-value serialization.</summary>
internal static class PartitionSummaries
{
    /// <summary>A manifest's summary of each partition field over its files: nulls, NaN (floats), and the bounds of the values.</summary>
    /// <param name="partition">The partition tuple the manifest is written with (<see cref="ManifestWriter.PartitionType(PartitionSpec, TableMetadata)"/>).</param>
    /// <param name="files">The files.</param>
    public static IReadOnlyList<FieldSummary> Of(IcebergStruct partition, IReadOnlyList<ContentFile> files)
    {
        var summaries = new FieldSummary[partition.Fields.Count];
        for (int i = 0; i < summaries.Length; i++)
        {
            var type = (IcebergPrimitive)partition.Fields[i].Type;
            bool nulls = false, nan = false;
            byte[]? lower = null, upper = null;
            foreach (ContentFile file in files)
            {
                object? value = file.Partition[i];
                if (value is null)
                {
                    nulls = true;
                    continue;
                }
                if (value is float.NaN or double.NaN)
                {
                    nan = true;
                    continue;
                }
                byte[] bytes = SingleValue(value);
                if (lower is null || Compare(bytes, lower, type.Kind) < 0) lower = bytes;
                if (upper is null || Compare(bytes, upper, type.Kind) > 0) upper = bytes;
            }
            summaries[i] = new FieldSummary(nulls, type.Kind is PrimitiveKind.Float or PrimitiveKind.Double ? nan : false, lower, upper);
        }
        return summaries;
    }

    /// <summary>
    /// Two partition values in the order Java's library summarizes them by: uuids as <c>java.util.UUID.compareTo</c> orders
    /// them (each 8-byte half as a signed number, as Spark's manifest lists hold them: their pruning compares so too;
    /// a data file's own bounds come from Parquet, unsigned), the others as their bounds compare.
    /// </summary>
    internal static int Compare(byte[] a, byte[] b, PrimitiveKind kind)
    {
        if (kind != PrimitiveKind.Uuid) return DataFileMetrics.Compare(a, b, kind);
        int high = BinaryPrimitives.ReadInt64BigEndian(a).CompareTo(BinaryPrimitives.ReadInt64BigEndian(b));
        return high != 0 ? high : BinaryPrimitives.ReadInt64BigEndian(a.AsSpan(8)).CompareTo(BinaryPrimitives.ReadInt64BigEndian(b.AsSpan(8)));
    }

    /// <summary>A partition value in Iceberg's single-value serialization.</summary>
    public static byte[] SingleValue(object value)
    {
        switch (value)
        {
            case int i:
                return LittleEndianBytes.Int32(i);
            case long l:
                return LittleEndianBytes.Int64(l);
            case float f:
                return LittleEndianBytes.Single(f);
            case double d:
                return LittleEndianBytes.Double(d);
            case bool bo:
                return [(byte)(bo ? 1 : 0)];
            case string s:
                return Encoding.UTF8.GetBytes(s);
            case byte[] bytes:
                return bytes;
            case IcebergDecimal dec:
                return TwosComplement.MinimalBigEndian(dec.Unscaled);
            default:
                throw new IcebergException($"A partition value {value} ({value.GetType().Name}) has no single-value serialization.");
        }
    }
}
