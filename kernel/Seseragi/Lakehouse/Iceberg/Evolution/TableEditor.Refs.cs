using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Evolution;

internal static partial class TableEditor
{
    /// <summary>
    /// Whether <paramref name="edits"/> may need an empty snapshot (a branch made without a snapshot on a table that has
    /// no current one: Java's library makes it an empty snapshot of its own).
    /// </summary>
    public static bool NeedsEmptySnapshot(TableMetadata m, IReadOnlyList<TableEdit> edits) =>
        m.CurrentSnapshotId is null && edits.Any(static e => e is TableEdit.CreateBranch { SnapshotId: null } or TableEdit.ReplaceBranch { SnapshotId: null, OrCreate: true });

    /// <summary>
    /// The refs as the edits so far left them; a ref change is checked as Java's library checks its
    /// <c>ManageSnapshots</c> calls (Spark 4.1 + Iceberg 1.12), and committed as the difference to the table's refs.
    /// </summary>
    private sealed partial class State
    {
        private readonly Dictionary<string, SnapshotRef> _refs = new(m.Refs, StringComparer.Ordinal);
        private bool _emptyUsed;

        /// <summary>Applies a ref edit; false for an edit of another kind.</summary>
        private bool ApplyRef(TableEdit edit)
        {
            switch (edit)
            {
                case TableEdit.CreateBranch create: CreateBranch(create.Name, create.SnapshotId, create.Retention, create.IfNotExists); return true;
                case TableEdit.CreateTag create: CreateTag(create.Name, create.SnapshotId, create.MaxRefAgeMs, create.IfNotExists); return true;
                case TableEdit.ReplaceBranch replace: ReplaceBranch(replace); return true;
                case TableEdit.ReplaceTag replace: ReplaceTag(replace); return true;
                case TableEdit.DropBranch drop: Drop(drop.Name, false, drop.IfExists); return true;
                case TableEdit.DropTag drop: Drop(drop.Name, true, drop.IfExists); return true;
                case TableEdit.RenameBranch rename: RenameBranch(rename.Name, rename.NewName); return true;
                case TableEdit.SetRetention set: SetRetention(set.Name, set.Retention); return true;
                case TableEdit.FastForward forward: FastForward(forward.Branch, forward.To); return true;
                case TableEdit.RollbackTo rollback: RollbackTo(rollback.SnapshotId); return true;
                case TableEdit.RollbackToTime rollback: RollbackToTime(rollback.TimestampMs); return true;
                case TableEdit.SetCurrentSnapshot current: SetCurrent(current.SnapshotId, current.Ref); return true;
                default: return false;
            }
        }

        private void CreateBranch(string name, long? snapshotId, RefRetention retention, bool ifNotExists)
        {
            if (_refs.ContainsKey(name))
            {
                if (ifNotExists) return;
                throw Error($"it has a {Kind(_refs[name])} '{name}' already (ReplaceBranch moves a branch).");
            }
            CheckRetention(name, retention, tag: false);
            long id = snapshotId is long given ? Known(given) : Main()?.SnapshotId ?? Empty();
            _refs[name] = new SnapshotRef(name, id, false, retention.MinSnapshotsToKeep, retention.MaxSnapshotAgeMs, retention.MaxRefAgeMs);
        }

        private void CreateTag(string name, long? snapshotId, long? maxRefAgeMs, bool ifNotExists)
        {
            if (_refs.ContainsKey(name))
            {
                if (ifNotExists) return;
                throw Error($"it has a {Kind(_refs[name])} '{name}' already (ReplaceTag moves a tag).");
            }
            CheckRetention(name, new RefRetention(MaxRefAgeMs: maxRefAgeMs), tag: true);
            long id = snapshotId is long given ? Known(given) : MainOrRefuse($"tag '{name}'");
            _refs[name] = new SnapshotRef(name, id, true, null, null, maxRefAgeMs);
        }

        private void ReplaceBranch(TableEdit.ReplaceBranch replace)
        {
            if (!_refs.TryGetValue(replace.Name, out SnapshotRef? r))
            {
                if (!replace.OrCreate) throw Error($"it has no branch '{replace.Name}' (CreateBranch makes one).");
                CreateBranch(replace.Name, replace.SnapshotId, replace.Retention, false);
                return;
            }
            if (r.IsTag) throw Error($"'{replace.Name}' is a tag, not a branch (ReplaceTag moves a tag).");
            CheckRetention(replace.Name, replace.Retention, tag: false);
            long id = replace.SnapshotId is long given ? Known(given) : MainOrRefuse($"branch '{replace.Name}'");
            _refs[replace.Name] = With(r with { SnapshotId = id }, replace.Retention);
        }

        private void ReplaceTag(TableEdit.ReplaceTag replace)
        {
            if (!_refs.TryGetValue(replace.Name, out SnapshotRef? r))
            {
                if (!replace.OrCreate) throw Error($"it has no tag '{replace.Name}' (CreateTag makes one).");
                CreateTag(replace.Name, replace.SnapshotId, replace.MaxRefAgeMs, false);
                return;
            }
            if (!r.IsTag) throw Error($"'{replace.Name}' is a branch, not a tag (ReplaceBranch moves a branch).");
            var retention = new RefRetention(MaxRefAgeMs: replace.MaxRefAgeMs);
            CheckRetention(replace.Name, retention, tag: true);
            long id = replace.SnapshotId is long given ? Known(given) : MainOrRefuse($"tag '{replace.Name}'");
            _refs[replace.Name] = With(r with { SnapshotId = id }, retention);
        }

        private void Drop(string name, bool tag, bool ifExists)
        {
            if (!tag && name == "main") throw Error("the main branch is never dropped.");
            if (!_refs.TryGetValue(name, out SnapshotRef? r))
            {
                if (ifExists) return;
                throw Error($"it has no {(tag ? "tag" : "branch")} '{name}' to drop.");
            }
            if (r.IsTag != tag) throw Error($"'{name}' is a {Kind(r)}, not a {(tag ? "tag" : "branch")} (Drop{(r.IsTag ? "Tag" : "Branch")} drops it).");
            _refs.Remove(name);
        }

        private void RenameBranch(string name, string newName)
        {
            if (name == "main") throw Error("the main branch is never renamed.");
            if (!_refs.TryGetValue(name, out SnapshotRef? r)) throw Error($"it has no branch '{name}' to rename.");
            if (r.IsTag) throw Error($"'{name}' is a tag, not a branch: tags are not renamed (make a new one and drop the old).");
            if (_refs.TryGetValue(newName, out SnapshotRef? there)) throw Error($"it has a {Kind(there)} '{newName}' already.");
            _refs.Remove(name);
            _refs[newName] = r with { Name = newName };
        }

        private void SetRetention(string name, RefRetention retention)
        {
            if (!_refs.TryGetValue(name, out SnapshotRef? r)) throw Error($"it has no branch or tag '{name}'.");
            CheckRetention(name, retention, r.IsTag);
            _refs[name] = With(r, retention);
        }

        private void FastForward(string branch, string to)
        {
            if (!_refs.TryGetValue(to, out SnapshotRef? target)) throw Error($"it has no branch or tag '{to}' to fast-forward '{branch}' to.");
            if (!_refs.TryGetValue(branch, out SnapshotRef? r))
            {
                _refs[branch] = new SnapshotRef(branch, target.SnapshotId, false, null, null, null);
                return;
            }
            if (r.IsTag) throw Error($"'{branch}' is a tag, not a branch: only a branch is fast-forwarded.");
            if (r.SnapshotId == target.SnapshotId) return;
            if (!Ancestors(target.SnapshotId).Contains(r.SnapshotId))
                throw Error($"'{branch}' is not an ancestor of '{to}': it cannot be fast-forwarded (ReplaceBranch moves it to '{to}''s snapshot anyway).");
            _refs[branch] = r with { SnapshotId = target.SnapshotId };
        }

        private void RollbackTo(long snapshotId)
        {
            Known(snapshotId);
            if (Main() is not { } main || !Ancestors(main.SnapshotId).Contains(snapshotId))
                throw Error($"snapshot {snapshotId} is not an ancestor of the current snapshot, so it is not rolled back to (SetCurrentSnapshot makes any snapshot current).");
            SetMain(snapshotId);
        }

        private void RollbackToTime(long timestampMs)
        {
            // Java's findLatestAncestorOlderThan: strictly before the time, the newest by timestamp.
            Snapshot? found = null;
            if (Main() is { } main)
            {
                foreach (long id in Ancestors(main.SnapshotId))
                {
                    Snapshot s = Find(id)!;
                    if (s.TimestampMs < timestampMs && s.TimestampMs > (found?.TimestampMs ?? 0)) found = s;
                }
            }
            if (found is null)
                throw Error($"no ancestor of the current snapshot was made before {DateTimeOffset.FromUnixTimeMilliseconds(timestampMs):O}, so nothing is rolled back to.");
            SetMain(found.SnapshotId);
        }

        private void SetCurrent(long? snapshotId, string? refName)
        {
            long id = snapshotId is long given ? Known(given)
                : _refs.TryGetValue(refName!, out SnapshotRef? r) ? r.SnapshotId
                : throw Error($"it has no branch or tag '{refName}' whose snapshot to make current.");
            SetMain(id);
        }

        private void SetMain(long snapshotId) =>
            _refs["main"] = _refs.TryGetValue("main", out SnapshotRef? main) ? main with { SnapshotId = snapshotId } : new SnapshotRef("main", snapshotId, false, null, null, null);

        private SnapshotRef? Main() => _refs.GetValueOrDefault("main");

        private long MainOrRefuse(string what) =>
            Main()?.SnapshotId ?? throw Error($"it has no current snapshot for the {what} to name: give the snapshot.");

        /// <summary>The empty snapshot, used.</summary>
        private long Empty()
        {
            Snapshot snapshot = empty ?? throw new InvalidOperationException("A branch of a table without a current snapshot needs the empty snapshot made for it.");
            _emptyUsed = true;
            return snapshot.SnapshotId;
        }

        private Snapshot? Find(long id) => m.FindSnapshot(id) ?? (_emptyUsed && empty?.SnapshotId == id ? empty : null);

        private long Known(long snapshotId) =>
            Find(snapshotId) is null ? throw Error($"it keeps no snapshot {snapshotId} (Iceberg.Snapshots lists those it keeps).") : snapshotId;

        /// <summary>The snapshot and its ancestors, as far as the table keeps them.</summary>
        private List<long> Ancestors(long snapshotId)
        {
            List<long> ids = [];
            for (Snapshot? s = Find(snapshotId); s is not null && ids.Count <= m.Snapshots.Count; s = s.ParentSnapshotId is long p ? Find(p) : null)
                ids.Add(s.SnapshotId);
            return ids;
        }

        private void CheckRetention(string name, RefRetention retention, bool tag)
        {
            if (tag && (retention.MinSnapshotsToKeep is not null || retention.MaxSnapshotAgeMs is not null))
                throw Error($"'{name}' is a tag: a tag keeps its one snapshot, so only its own age (maxRefAge) is set.");
            if (retention.MinSnapshotsToKeep is <= 0) throw Error($"minSnapshotsToKeep of '{name}' is {retention.MinSnapshotsToKeep}: it is 1 or more.");
            if (retention.MaxSnapshotAgeMs is <= 0) throw Error($"maxSnapshotAge of '{name}' is {retention.MaxSnapshotAgeMs} ms: it is more than 0.");
            if (retention.MaxRefAgeMs is <= 0) throw Error($"maxRefAge of '{name}' is {retention.MaxRefAgeMs} ms: it is more than 0.");
        }

        private static SnapshotRef With(SnapshotRef r, RefRetention retention) => r with
        {
            MinSnapshotsToKeep = retention.MinSnapshotsToKeep ?? r.MinSnapshotsToKeep,
            MaxSnapshotAgeMs = retention.MaxSnapshotAgeMs ?? r.MaxSnapshotAgeMs,
            MaxRefAgeMs = retention.MaxRefAgeMs ?? r.MaxRefAgeMs,
        };

        private static string Kind(SnapshotRef r) => r.IsTag ? "tag" : "branch";

        /// <summary>
        /// The updates of the refs changed (removed ones first, then those set, as Java's library commits them; the empty
        /// snapshot added before them when used), and the requirement that every ref is as it was seen (one made: none of the name).
        /// </summary>
        private void RefUpdates(List<TableUpdate> updates, List<TableRequirement> requirements)
        {
            List<TableUpdate> changed = [];
            foreach (string name in m.Refs.Keys.Where(n => !_refs.ContainsKey(n)).Order(StringComparer.Ordinal)) changed.Add(new TableUpdate.RemoveRef(name));
            foreach (SnapshotRef r in _refs.Values)
            {
                if (!m.Refs.TryGetValue(r.Name, out SnapshotRef? was) || was != r) changed.Add(new TableUpdate.SetRef(r));
            }
            if (changed.Count == 0) return;
            if (_emptyUsed) updates.Add(new TableUpdate.AddSnapshot(empty!));
            updates.AddRange(changed);
            requirements.AddRange(m.Refs.Values.OrderBy(static r => r.Name, StringComparer.Ordinal).Select(static r => new RefRequirement(r.Name, r.SnapshotId)));
            requirements.AddRange(_refs.Keys.Where(n => !m.Refs.ContainsKey(n)).Order(StringComparer.Ordinal).Select(static n => new RefRequirement(n, null)));
        }
    }
}
