using System.Buffers.Binary;
using System.Text;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>A manifest's partition summaries (manifest list entries) and partition values in Iceberg's single-value serialization.</summary>
internal static class PartitionSummaries
{
    /// <summary>A manifest's summary of each partition field over its files: nulls, NaN (floats), and the bounds of the values.</summary>
    public static IReadOnlyList<FieldSummary> Of(PartitionSpec spec, IcebergSchema schema, IReadOnlyList<ContentFile> files)
    {
        var summaries = new FieldSummary[spec.Fields.Count];
        for (int i = 0; i < summaries.Length; i++)
        {
            IcebergPrimitive type = ManifestWriter.ResultType(spec.Fields[i], schema);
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
            {
                var b = new byte[4];
                BinaryPrimitives.WriteInt32LittleEndian(b, i);
                return b;
            }
            case long l:
            {
                var b = new byte[8];
                BinaryPrimitives.WriteInt64LittleEndian(b, l);
                return b;
            }
            case float f:
            {
                var b = new byte[4];
                BinaryPrimitives.WriteSingleLittleEndian(b, f);
                return b;
            }
            case double d:
            {
                var b = new byte[8];
                BinaryPrimitives.WriteDoubleLittleEndian(b, d);
                return b;
            }
            case bool bo:
                return [(byte)(bo ? 1 : 0)];
            case string s:
                return Encoding.UTF8.GetBytes(s);
            case byte[] bytes:
                return bytes;
            case IcebergDecimal dec:
                return DataFileMetrics.MinimalBigEndian(dec.Unscaled);
            default:
                throw new IcebergException($"A partition value {value} ({value.GetType().Name}) has no single-value serialization.");
        }
    }
}
