using System.Collections.Frozen;
using System.Text.Json;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Json;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

internal static partial class MetadataJson
{
    /// <summary>
    /// The metadata after <paramref name="commit"/>: <paramref name="original"/> (the file committed on) with the
    /// snapshots and refs changed (<c>main</c> set: the current snapshot, and an entry of the snapshot log at the commit's
    /// time, as Java's library logs every change of <c>main</c>), the logs changed with them (the metadata log extended and cut to
    /// <paramref name="previousVersionsMax"/> entries, the oldest left out), every other member as it was.
    /// </summary>
    /// <exception cref="IcebergException">The original is not a JSON object.</exception>
    public static NativeBufferWriter Commit(ReadOnlySpan<byte> original, MetadataCommit commit, int previousVersionsMax)
    {
        var change = new Resolved(commit, previousVersionsMax);
        (string Name, JsonSlot Value)[] members;
        try
        {
            members = JsonFields.Members(original, JsonFields.Root(original), "The table metadata");
        }
        catch (Exception e) when (e is FormatException or JsonSyntaxException)
        {
            throw new IcebergException($"The table metadata is not valid: {e.Message}", e);
        }
        foreach (var (name, value) in members)
        {
            if (name == "current-snapshot-id" && JsonFields.Int64(original, value, name) is long id and not -1) change.CurrentMain = id;
        }
        var buffer = new NativeBufferWriter(original.Length + 4096);
        try
        {
            using var w = new Utf8JsonWriter(buffer, Options);
            w.WriteStartObject();
            HashSet<string> written = new(StringComparer.Ordinal);
            foreach (var (name, value) in members)
            {
                written.Add(name);
                if (ByName.GetValueOrDefault(name) is { } member && (member.Adds(change) || member.Edits(change))) Write(w, member, original, value);
                else Raw(w, name, original, value);
            }
            // Members the original lacks (writers of older versions of the spec leave some out).
            foreach (Member member in Members)
            {
                if (!written.Contains(member.Name) && member.Adds(change)) Write(w, member, original, default);
            }
            w.WriteEndObject();
        }
        catch
        {
            buffer.Dispose();
            throw;
        }
        return buffer;

        void Write(Utf8JsonWriter w, Member member, ReadOnlySpan<byte> source, JsonSlot value)
        {
            w.WritePropertyName(member.Name);
            member.Write(w, change, source, value, member.Name);
        }
    }

    // ------------------------------------------------------------------ the members a commit changes

    /// <summary>Writes the value of a member as a commit leaves it.</summary>
    /// <param name="w">Where to.</param>
    /// <param name="change">What the commit changes.</param>
    /// <param name="source">The original metadata.</param>
    /// <param name="value">The member's value there; without one where the original lacks it.</param>
    /// <param name="name">The member.</param>
    private delegate void MemberWriter(Utf8JsonWriter w, Resolved change, ReadOnlySpan<byte> source, JsonSlot value, string name);

    /// <summary>A member a commit may change: when it does, and how it is written then.</summary>
    private sealed record Member(string Name, MemberWriter Write)
    {
        /// <summary>Whether a commit puts something into it: it is written, also where the original lacks it.</summary>
        public Func<Resolved, bool> Adds { get; init; } = static _ => false;

        /// <summary>Whether a commit changes only what the original has there: it is written where the original has it.</summary>
        public Func<Resolved, bool> Edits { get; init; } = static _ => false;
    }

    /// <summary>Every member a commit may change, those it adds to an original without them in the order it adds them; any other is copied.</summary>
    private static readonly Member[] Members =
    [
        new("last-sequence-number", LastSequenceNumber) { Adds = static c => c.Added is not null || c.LastSequenceNumber is not null },
        new("last-updated-ms", static (w, c, _, _, _) => w.WriteNumberValue(c.Commit.UpdatedMs)) { Adds = static _ => true },
        new("current-snapshot-id", static (w, c, _, _, _) => w.WriteNumberValue(c.Main!.SnapshotId)) { Adds = static c => c.Main is not null },
        new("next-row-id", NextRowId) { Adds = static c => c.FormatVersion >= 3 || c.Added?.AddedRows is not null || c.NextRowId is not null },
        new("refs", WriteRefs) { Adds = static c => c.Refs.Count > 0 },
        new("snapshots", Snapshots) { Adds = static c => c.Added is not null, Edits = static c => c.Removed.Count > 0 },
        new("snapshot-log", SnapshotLog) { Adds = static c => c.Main is not null, Edits = static c => c.Removed.Count > 0 },
        new("metadata-log", MetadataLog) { Adds = static _ => true },
        new("properties", Properties) { Adds = static c => c.Properties.Count > 0 },
        new("sort-orders", static (w, c, source, value, name) => Appended(w, source, value, name, c.SortOrders, WriteSortOrder)) { Adds = static c => c.SortOrders.Count > 0 },
        new("default-sort-order-id", static (w, c, _, _, _) => w.WriteNumberValue(c.DefaultSortOrder!.Value)) { Adds = static c => c.DefaultSortOrder is not null },

        new("format-version", FormatVersionRaised) { Edits = static c => c.FormatVersion is not null },
        new("last-column-id", LastColumnId) { Edits = static c => c.Schemas.Count > 0 },
        new("schemas", static (w, c, source, value, name) => Appended(w, source, value, name, c.Schemas, static (w, s) => WriteSchema(w, s.Schema))) { Edits = static c => c.Schemas.Count > 0 },
        new("current-schema-id", static (w, c, _, _, _) => w.WriteNumberValue(c.CurrentSchema!.Value)) { Edits = static c => c.CurrentSchema is not null },
        new("partition-specs", static (w, c, source, value, name) => Appended(w, source, value, name, c.Specs, WriteSpec)) { Edits = static c => c.Specs.Count > 0 },
        new("last-partition-id", LastPartitionId) { Edits = static c => c.Specs.Any(static s => s.Fields.Count > 0) },
        new("default-spec-id", static (w, c, _, _, _) => w.WriteNumberValue(c.DefaultSpec!.Value)) { Edits = static c => c.DefaultSpec is not null },
        new("statistics", WithoutRemoved) { Edits = static c => c.Removed.Count > 0 },
        new("partition-statistics", WithoutRemoved) { Edits = static c => c.Removed.Count > 0 },
    ];

    private static readonly FrozenDictionary<string, Member> ByName = Members.ToFrozenDictionary(static m => m.Name, StringComparer.Ordinal);

    /// <summary>A commit's updates as what each member is to hold: what is added, the last of what is set, the highest of what is raised.</summary>
    private sealed class Resolved
    {
        public Resolved(MetadataCommit commit, int previousVersionsMax)
        {
            TableChange change = commit.Change;
            (Commit, PreviousVersionsMax, Added, Removed, Refs, Properties) =
                (commit, previousVersionsMax, change.Added, [.. change.RemovedSnapshots], change.RefChanges, change.PropertyChanges);
            Schemas = [.. Of<TableUpdate.AddSchema>()];
            Specs = [.. Of<TableUpdate.AddSpec>().Select(static a => a.Spec)];
            SortOrders = [.. Of<TableUpdate.AddSortOrder>().Select(static a => a.Order)];
            CurrentSchema = Current(Of<TableUpdate.SetCurrentSchema>().LastOrDefault()?.SchemaId, Schemas.LastOrDefault()?.Schema.SchemaId);
            DefaultSpec = Current(Of<TableUpdate.SetDefaultSpec>().LastOrDefault()?.SpecId, Specs.LastOrDefault()?.SpecId);
            DefaultSortOrder = Current(Of<TableUpdate.SetDefaultSortOrder>().LastOrDefault()?.OrderId, SortOrders.LastOrDefault()?.OrderId);
            FormatVersion = Of<TableUpdate.UpgradeFormatVersion>().Max(static u => (int?)u.FormatVersion);
            NextRowId = Of<TableUpdate.RaiseNextRowId>().Max(static u => (long?)u.NextRowId);
            LastSequenceNumber = Of<TableUpdate.SetLastSequenceNumber>().Max(static u => (long?)u.SequenceNumber);
            foreach (var (name, r) in Refs)
            {
                if (name != "main") continue;
                Main = r ?? throw new ArgumentException("The main branch is never removed.", nameof(commit));
                if (r.IsTag) throw new ArgumentException("The main branch is never a tag.", nameof(commit));
            }

            IEnumerable<T> Of<T>() where T : TableUpdate => change.Updates.OfType<T>();

            static int? Current(int? set, int? added) => set == TableUpdate.LastAdded
                ? added ?? throw new ArgumentException("A change names what it added, and added nothing of the kind.", nameof(commit))
                : set;
        }

        public MetadataCommit Commit { get; }

        /// <summary>The most entries the metadata log keeps.</summary>
        public int PreviousVersionsMax { get; }

        public Snapshot? Added { get; }

        public HashSet<long> Removed { get; }

        /// <summary>The refs set, and those removed (null).</summary>
        public IReadOnlyList<(string Name, SnapshotRef? Ref)> Refs { get; }

        /// <summary><c>main</c> as the commit sets it; null when it does not.</summary>
        public SnapshotRef? Main { get; }

        /// <summary>The original's current snapshot: <c>main</c>, where a writer left the refs out, or it out of them.</summary>
        public long? CurrentMain { get; set; }

        /// <summary>The properties set, and those removed (null).</summary>
        public Dictionary<string, string?> Properties { get; }

        public List<TableUpdate.AddSchema> Schemas { get; }

        public List<PartitionSpec> Specs { get; }

        public List<SortOrder> SortOrders { get; }

        public int? CurrentSchema { get; }

        public int? DefaultSpec { get; }

        public int? DefaultSortOrder { get; }

        /// <summary>The format version the table is raised to.</summary>
        public int? FormatVersion { get; }

        /// <summary>What the next row id is at least.</summary>
        public long? NextRowId { get; }

        /// <summary>The sequence number set without a snapshot.</summary>
        public long? LastSequenceNumber { get; }
    }

    private static void FormatVersionRaised(Utf8JsonWriter w, Resolved change, ReadOnlySpan<byte> source, JsonSlot value, string name)
    {
        int was = JsonFields.Int32(source, value, name) ?? 1, now = change.FormatVersion!.Value;
        if (now < was) throw new ArgumentException($"A table's format version is never lowered ({was} to {now}).", nameof(change));
        w.WriteNumberValue(now);
    }

    private static void LastSequenceNumber(Utf8JsonWriter w, Resolved change, ReadOnlySpan<byte> source, JsonSlot value, string name)
    {
        long was = JsonFields.Int64(source, value, name) ?? 0, now = Math.Max(change.Added?.SequenceNumber ?? was, change.LastSequenceNumber ?? was);
        if (now < was) throw new ArgumentException($"A table's last sequence number is never lowered ({was} to {now}).", nameof(change));
        w.WriteNumberValue(now);
    }

    /// <summary>
    /// The next row id: kept when there (an upgrade of a table that has it changes nothing), 0 when the upgrade starts it;
    /// the row ids a snapshot added assigned after it, raised to what the change asks for.
    /// </summary>
    private static void NextRowId(Utf8JsonWriter w, Resolved change, ReadOnlySpan<byte> source, JsonSlot value, string name)
    {
        long next = (JsonFields.Int64(source, value, name) ?? 0) + (change.Added?.AddedRows ?? 0);
        w.WriteNumberValue(Math.Max(next, change.NextRowId ?? next));
    }

    private static void LastColumnId(Utf8JsonWriter w, Resolved change, ReadOnlySpan<byte> source, JsonSlot value, string name) =>
        w.WriteNumberValue(Math.Max(JsonFields.Int32(source, value, name) ?? 0, change.Schemas.Max(static a => a.LastColumnId)));

    private static void LastPartitionId(Utf8JsonWriter w, Resolved change, ReadOnlySpan<byte> source, JsonSlot value, string name) =>
        w.WriteNumberValue(Math.Max(JsonFields.Int32(source, value, name) ?? PartitionSpec.NoFieldId, change.Specs.SelectMany(static s => s.Fields).Max(static f => f.FieldId)));

    /// <summary>An array as it was, with what is added after it.</summary>
    private static void Appended<T>(Utf8JsonWriter w, ReadOnlySpan<byte> source, JsonSlot array, string name, List<T> added, Action<Utf8JsonWriter, T> write)
    {
        w.WriteStartArray();
        CopyItems(w, source, Items(source, array, name));
        foreach (T item in added) write(w, item);
        w.WriteEndArray();
    }

    private static void Snapshots(Utf8JsonWriter w, Resolved change, ReadOnlySpan<byte> source, JsonSlot value, string name)
    {
        w.WriteStartArray();
        CopyKept(w, source, value, name, change.Removed);
        if (change.Added is not null) WriteSnapshot(w, change.Added);
        w.WriteEndArray();
    }

    private static void WithoutRemoved(Utf8JsonWriter w, Resolved change, ReadOnlySpan<byte> source, JsonSlot value, string name)
    {
        w.WriteStartArray();
        CopyKept(w, source, value, name, change.Removed);
        w.WriteEndArray();
    }

    /// <summary>The snapshot log: Java's rule, an entry of a removed snapshot drops it and every entry before it; an entry added when <c>main</c> is set.</summary>
    private static void SnapshotLog(Utf8JsonWriter w, Resolved change, ReadOnlySpan<byte> source, JsonSlot value, string name)
    {
        w.WriteStartArray();
        JsonSlot[] log = Items(source, value, name);
        int from = 0;
        for (int i = 0; i < log.Length; i++)
        {
            if (SnapshotIdOf(source, log[i], name) is long id && change.Removed.Contains(id)) from = i + 1;
        }
        CopyItems(w, source, log.AsSpan(from));
        if (change.Main is { } main)
        {
            w.WriteStartObject();
            w.WriteNumber("timestamp-ms", change.Commit.UpdatedMs);
            w.WriteNumber("snapshot-id", main.SnapshotId);
            w.WriteEndObject();
        }
        w.WriteEndArray();
    }

    /// <summary>
    /// The metadata log: an entry of the file committed on (none for a table's first metadata file) and the newest of
    /// the old ones, together at most the most the table keeps.
    /// </summary>
    private static void MetadataLog(Utf8JsonWriter w, Resolved change, ReadOnlySpan<byte> source, JsonSlot value, string name)
    {
        w.WriteStartArray();
        JsonSlot[] log = Items(source, value, name);
        string? previous = change.Commit.PreviousMetadataFile;
        int keep = Math.Max(1, change.PreviousVersionsMax), extra = previous is null ? 0 : 1;
        CopyItems(w, source, log.AsSpan(Math.Max(0, log.Length + extra - keep)));
        if (previous is not null)
        {
            w.WriteStartObject();
            w.WriteNumber("timestamp-ms", change.Commit.PreviousLastUpdatedMs);
            w.WriteString("metadata-file", previous);
            w.WriteEndObject();
        }
        w.WriteEndArray();
    }

    /// <summary>The properties: each set one where it was (a new one after the others), each removed one left out, the others as they were.</summary>
    private static void Properties(Utf8JsonWriter w, Resolved change, ReadOnlySpan<byte> source, JsonSlot value, string name)
    {
        w.WriteStartObject();
        HashSet<string> had = new(StringComparer.Ordinal);
        if (value.HasValue)
        {
            foreach (var (key, v) in JsonFields.Members(source, value, name))
            {
                had.Add(key);
                if (!change.Properties.TryGetValue(key, out string? changed)) Raw(w, key, source, v);
                else if (changed is not null) w.WriteString(key, changed);
            }
        }
        foreach (var (key, changed) in change.Properties)
        {
            if (!had.Contains(key) && changed is not null) w.WriteString(key, changed);
        }
        w.WriteEndObject();
    }

    /// <summary>
    /// The refs: each set one where it was (a new one after the others, in the order the change names them), each removed
    /// one left out, the others as they were; <c>main</c> at the current snapshot when the refs leave it out and the
    /// change does not set it.
    /// </summary>
    private static void WriteRefs(Utf8JsonWriter w, Resolved change, ReadOnlySpan<byte> source, JsonSlot refs, string what)
    {
        w.WriteStartObject();
        Dictionary<string, SnapshotRef?> changed = new(StringComparer.Ordinal);
        foreach (var (name, r) in change.Refs) changed[name] = r;
        HashSet<string> written = new(StringComparer.Ordinal);
        if (refs.HasValue)
        {
            foreach (var (name, value) in JsonFields.Members(source, refs, what))
            {
                written.Add(name);
                if (!changed.TryGetValue(name, out SnapshotRef? r)) Raw(w, name, source, value);
                else if (r is not null) WriteRef(w, r);
            }
        }
        if (change.CurrentMain is long main && !written.Contains("main") && !changed.ContainsKey("main"))
            WriteRef(w, new SnapshotRef("main", main, false, null, null, null));
        foreach (var (name, r) in change.Refs)
        {
            if (r is not null && !written.Contains(name)) WriteRef(w, r);
        }
        w.WriteEndObject();
    }

    // ------------------------------------------------------------------ copies

    /// <summary>The items of an array of the original; none where it lacks the array.</summary>
    private static JsonSlot[] Items(ReadOnlySpan<byte> source, JsonSlot array, string name) => array.HasValue ? JsonFields.Items(source, array, name) : [];

    private static void CopyItems(Utf8JsonWriter w, ReadOnlySpan<byte> source, ReadOnlySpan<JsonSlot> items)
    {
        foreach (JsonSlot item in items) w.WriteRawValue(JsonFields.Text(source, item), skipInputValidation: true);
    }

    /// <summary>The items of an array, but those whose <c>snapshot-id</c> is one of <paramref name="leftOut"/>.</summary>
    private static void CopyKept(Utf8JsonWriter w, ReadOnlySpan<byte> source, JsonSlot array, string name, HashSet<long> leftOut)
    {
        foreach (JsonSlot item in Items(source, array, name))
        {
            if (leftOut.Count > 0 && SnapshotIdOf(source, item, name) is long id && leftOut.Contains(id)) continue;
            w.WriteRawValue(JsonFields.Text(source, item), skipInputValidation: true);
        }
    }

    private static readonly byte[][] SnapshotIdName = JsonFields.Names("snapshot-id");

    /// <summary>The <c>snapshot-id</c> of an object of a list, or null.</summary>
    private static long? SnapshotIdOf(ReadOnlySpan<byte> source, JsonSlot item, string what)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[1];
        JsonFields.Collect(source, item, SnapshotIdName, f, $"An entry of {what}");
        return JsonFields.Int64(source, f[0], $"a snapshot id of {what}");
    }

    private static void Raw(Utf8JsonWriter w, string name, ReadOnlySpan<byte> source, JsonSlot value)
    {
        w.WritePropertyName(name);
        w.WriteRawValue(JsonFields.Text(source, value), skipInputValidation: true);
    }
}
