using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

/// <summary>A table's metadata as rows, under the names and types of Spark's metadata tables; each batch is the caller's to dispose.</summary>
internal static class MetadataTables
{
    /// <summary>
    /// The branches and tags, as <c>refs</c> lists them, sorted by name: <c>name</c>, <c>type</c> (<c>BRANCH</c> or
    /// <c>TAG</c>), <c>snapshot_id</c>, <c>max_reference_age_in_ms</c>, <c>min_snapshots_to_keep</c> and
    /// <c>max_snapshot_age_in_ms</c> (null: not set).
    /// </summary>
    public static RecordBatch Refs(TableMetadata metadata)
    {
        var schema = new Schema([
            new Field("name", StringType.Default, true),
            new Field("type", StringType.Default, true),
            new Field("snapshot_id", Int64Type.Default, true),
            new Field("max_reference_age_in_ms", Int64Type.Default, true),
            new Field("min_snapshots_to_keep", Int32Type.Default, true),
            new Field("max_snapshot_age_in_ms", Int64Type.Default, true)], null);
        using var root = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
        NativeColumnBuilder[] c = root.Children;
        foreach (SnapshotRef r in metadata.Refs.Values.OrderBy(static r => r.Name, StringComparer.Ordinal))
        {
            Text(c[0], r.Name);
            Text(c[1], r.IsTag ? "TAG" : "BRANCH");
            Number(c[2], r.SnapshotId);
            Number(c[3], r.MaxRefAgeMs);
            if (r.MinSnapshotsToKeep is int min) ((NativeFixedWidthBuilder<int>)c[4]).Append(min);
            else c[4].AppendNull();
            Number(c[5], r.MaxSnapshotAgeMs);
            root.EndStruct();
        }
        return root.ExportBatch(schema);
    }

    /// <summary>
    /// When each snapshot became the current one, as <c>history</c> lists the snapshot log: <c>made_current_at</c> (UTC,
    /// microseconds), <c>snapshot_id</c>, <c>parent_id</c> and <c>is_current_ancestor</c> (whether it is the current
    /// snapshot or an ancestor of it).
    /// </summary>
    public static RecordBatch History(TableMetadata metadata)
    {
        var schema = new Schema([
            new Field("made_current_at", new TimestampType(TimeUnit.Microsecond, "UTC"), true),
            new Field("snapshot_id", Int64Type.Default, true),
            new Field("parent_id", Int64Type.Default, true),
            new Field("is_current_ancestor", BooleanType.Default, true)], null);
        HashSet<long> ancestors = [.. metadata.Ancestors(metadata.CurrentSnapshot).Select(static s => s.SnapshotId)];
        using var root = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
        NativeColumnBuilder[] c = root.Children;
        foreach (SnapshotLogEntry e in metadata.SnapshotLog)
        {
            Number(c[0], e.TimestampMs * 1000);
            Number(c[1], e.SnapshotId);
            Number(c[2], metadata.FindSnapshot(e.SnapshotId)?.ParentSnapshotId);
            ((NativeBooleanBuilder)c[3]).Append(ancestors.Contains(e.SnapshotId));
            root.EndStruct();
        }
        return root.ExportBatch(schema);
    }

    /// <summary>
    /// The snapshots, as <c>snapshots</c> lists them, in the metadata's order: <c>committed_at</c> (UTC, microseconds),
    /// <c>snapshot_id</c>, <c>parent_id</c>, <c>operation</c>, <c>manifest_list</c> and <c>summary</c> (a map of the rest
    /// of the summary).
    /// </summary>
    public static RecordBatch Snapshots(TableMetadata metadata)
    {
        var entry = new StructType([
            new Field("key", StringType.Default, false), new Field("value", StringType.Default, true)]);
        var schema = new Schema([
            new Field("committed_at", new TimestampType(TimeUnit.Microsecond, "UTC"), true),
            new Field("snapshot_id", Int64Type.Default, true),
            new Field("parent_id", Int64Type.Default, true),
            new Field("operation", StringType.Default, true),
            new Field("manifest_list", StringType.Default, true),
            new Field("summary", new MapType(new Field("entries", entry, false), false), true)], null);
        using var root = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
        NativeColumnBuilder[] c = root.Children;
        var summaries = (NativeListBuilder)c[5];
        var entries = (NativeStructBuilder)summaries.Values;
        foreach (Snapshot s in metadata.Snapshots)
        {
            Number(c[0], s.TimestampMs * 1000);
            Number(c[1], s.SnapshotId);
            Number(c[2], s.ParentSnapshotId);
            Text(c[3], s.Summary.GetValueOrDefault("operation"));
            Text(c[4], s.ManifestList);
            foreach (var (key, value) in s.Summary)
            {
                if (key == "operation") continue;
                Text(entries.Children[0], key);
                Text(entries.Children[1], value);
                entries.EndStruct();
            }
            summaries.EndList();
            root.EndStruct();
        }
        return root.ExportBatch(schema);
    }

    private static void Number(NativeColumnBuilder b, long? v)
    {
        if (v is long value) ((NativeFixedWidthBuilder<long>)b).Append(value);
        else b.AppendNull();
    }

    private static void Text(NativeColumnBuilder b, string? v)
    {
        if (v is null) b.AppendNull();
        else ((NativeBinaryBuilder)b).AppendUtf8(v);
    }
}
