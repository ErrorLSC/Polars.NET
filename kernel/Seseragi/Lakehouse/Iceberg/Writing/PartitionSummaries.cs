using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>A manifest's partition summaries (manifest list entries).</summary>
internal static class PartitionSummaries
{
    /// <summary>A manifest's summary of each partition field over its files: nulls, NaN (floats), and the bounds of the values.</summary>
    /// <param name="partition">The partition tuple the manifest is written with (<see cref="PartitionTypes.PartitionType(PartitionSpec, TableMetadata)"/>).</param>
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
                byte[] bytes = SingleValues.Of(value);
                if (lower is null || SingleValues.Compare(bytes, lower, type.Kind) < 0) lower = bytes;
                if (upper is null || SingleValues.Compare(bytes, upper, type.Kind) > 0) upper = bytes;
            }
            summaries[i] = new FieldSummary(nulls, type.Kind is PrimitiveKind.Float or PrimitiveKind.Double ? nan : false, lower, upper);
        }
        return summaries;
    }
}
