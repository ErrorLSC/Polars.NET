using System.Globalization;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Evolution;

/// <summary>
/// Applies <see cref="TableEdit"/>s to a table's metadata, one after another (each sees what the ones before it made, as
/// the <c>ALTER TABLE</c> statements run in turn), checked as Iceberg's Java library checks its schema and spec updates
/// (Spark 4.1 + Iceberg 1.12), and makes the one <see cref="TableChange"/> that commits them all.
/// </summary>
/// <remarks>
/// A schema changed gets the next schema id and new field ids after the table's last (none is ever reused); one equal to
/// a schema the table had is made current again instead (Java's reuse). A spec changed likewise: the next spec id, its
/// new fields the next partition field ids, but a transform of a column some spec of the table had keeps that field's id,
/// and a spec equal to an earlier one is made default again. Nothing changed: no change.
/// </remarks>
internal static partial class TableEditor
{
    /// <summary>The properties a table's metadata keeps for itself: never set or removed as properties.</summary>
    private static readonly HashSet<string> Reserved = new(StringComparer.Ordinal)
    {
        "format-version", "uuid", "snapshot-count", "current-snapshot-id", "current-snapshot-summary", "current-snapshot-timestamp-ms",
        "current-schema", "default-partition-spec", "default-sort-order",
    };

    /// <summary>The change <paramref name="edits"/> make to the table <paramref name="m"/> describes; null when they change nothing.</summary>
    /// <param name="m">The table's metadata.</param>
    /// <param name="edits">The edits, in order.</param>
    /// <param name="table">The table, as messages name it.</param>
    /// <param name="empty">
    /// The empty snapshot a branch made on a table without a current snapshot points at (<see cref="NeedsEmptySnapshot"/>);
    /// null when none is needed. Added by the change only when an edit used it.
    /// </param>
    /// <exception cref="IcebergException">An edit is not one the table can take (the message names it and why).</exception>
    public static TableChange? Apply(TableMetadata m, IReadOnlyList<TableEdit> edits, string table, Snapshot? empty = null)
    {
        var state = new State(m, table, empty);
        foreach (TableEdit edit in edits) state.Apply(edit);
        return state.Change();
    }

    /// <summary>The schema, spec and properties as the edits so far left them.</summary>
    private sealed partial class State(TableMetadata m, string table, Snapshot? empty)
    {
        private IcebergStruct _schema = m.CurrentSchema.Struct;
        private int _lastColumnId = m.LastColumnId;
        private List<PartitionField> _spec = [.. m.Spec(m.DefaultSpecId).Fields];
        private int _lastPartitionId = Math.Max(m.LastPartitionId, m.Specs.SelectMany(static s => s.Fields).Select(static f => f.FieldId).DefaultIfEmpty(999).Max());
        private readonly Dictionary<string, string?> _properties = new(StringComparer.Ordinal);
        // The sort order's fields as the edits left them; null while no edit set one.
        private SortField[]? _sort;
        // The format version an edit raises the table to; null while none does.
        private int? _upgrade;

        public void Apply(TableEdit edit)
        {
            switch (edit)
            {
                case TableEdit.AddColumn add: AddColumn(add); break;
                case TableEdit.RenameColumn rename: RenameColumn(rename.Path, rename.NewName); break;
                case TableEdit.DropColumn drop: DropColumn(drop.Path, drop.IfExists); break;
                case TableEdit.ChangeColumnType type: ChangeType(type.Path, type.Type); break;
                case TableEdit.DropNotNull optional: DropNotNull(optional.Path); break;
                case TableEdit.SetComment comment: SetComment(comment.Path, comment.Doc); break;
                case TableEdit.SetColumnDefault value: SetDefault(value.Path, value.Value); break;
                case TableEdit.MoveColumn move: MoveColumn(move.Path, move.After); break;
                case TableEdit.AddPartitionField add: AddPartitionField(add.Column, add.Transform, add.Name); break;
                case TableEdit.DropPartitionField drop: DropPartitionField(drop.Name); break;
                case TableEdit.ReplacePartitionField replace:
                    DropPartitionField(replace.Name);
                    AddPartitionField(replace.Column, replace.Transform, replace.NewName);
                    break;
                case TableEdit.SetSortOrder order:
                    _sort = SortOrders.Fields(new IcebergSchema(0, _schema, []), order.Fields, $"The table {table} was not changed: ");
                    break;
                case TableEdit.SetProperties set: SetProperties(set.Properties); break;
                case TableEdit.UnsetProperties unset: UnsetProperties(unset.Keys, unset.IfExists); break;
                case TableEdit.UpgradeFormatVersion upgrade: Upgrade(upgrade.FormatVersion); break;
                default:
                    if (ApplyRef(edit)) break; throw new ArgumentException($"No edit {edit.GetType().Name} is known.", nameof(edit));
            }
        }

        // ------------------------------------------------------------------ columns

        private void AddColumn(TableEdit.AddColumn add)
        {
            int dot = add.Path.LastIndexOf('.');
            string name = dot < 0 ? add.Path : add.Path[(dot + 1)..];
            CheckName(name, add.Path);
            List<Step> parent = dot < 0 ? [] : Resolve(add.Path[..dot]) ?? throw Error($"The table has no column '{add.Path[..dot]}' to add '{name}' to.");
            if (parent.Count > 0 && parent[^1].Kind == StepKind.Key) throw Error($"No field is added to a map's keys ('{add.Path}'): keys stay as they are.");
            if ((parent.Count == 0 ? _schema : TypeAt(parent)) is not IcebergStruct container)
                throw Error($"'{add.Path[..dot]}' is not a struct: a column is added to a struct (to a list's element struct as 'l.element.{name}', "
                            + $"to a map's value struct as 'm.value.{name}').");
            if (add.First && add.After is not null) throw new ArgumentException($"The column '{add.Path}' is to come first or after '{add.After}', not both.");
            CheckFree(container, name, add.Path, null);
            int at = container.Fields.Count;
            if (add.First) at = 0;
            else if (add.After is not null)
            {
                int after = Index(container, add.After);
                if (after < 0) throw Error($"There is no column '{add.After}' {Where(parent)} to add '{name}' after.");
                at = after + 1;
            }
            IcebergType type = IcebergGeo.WithDefaults(add.Type);
            string? value = add.Default is null ? null : DefaultJson(add.Default, type, add.Path);
            if (add.Required && value is null)
                throw Error($"The column '{add.Path}' is to be required, and has no default value for the rows written before to read: give it a default "
                            + "(it is then the value of every row the table has), or add it optional.");
            // Java's ids: the column's, then those inside its type (a struct's fields before their types).
            int id = ++_lastColumnId;
            var field = new IcebergField(id, name, add.Required, Fresh(type), add.Doc, value, value);
            List<IcebergField> fields = [.. container.Fields];
            fields.Insert(at, field);
            SetContainer(parent, new IcebergStruct(fields));
        }

        /// <summary>A type with fresh field ids (a struct's fields numbered before their types are entered), every nested field optional.</summary>
        private IcebergType Fresh(IcebergType type)
        {
            switch (type)
            {
                case IcebergStruct s:
                {
                    int[] ids = [.. s.Fields.Select(_ => ++_lastColumnId)];
                    return new IcebergStruct([.. s.Fields.Select((f, i) => new IcebergField(ids[i], f.Name, false, Fresh(f.Type), f.Doc))]);
                }
                case IcebergList l:
                {
                    int element = ++_lastColumnId;
                    return new IcebergList(element, false, Fresh(l.Element));
                }
                case IcebergMap map:
                {
                    int key = ++_lastColumnId, value = ++_lastColumnId;
                    return new IcebergMap(key, Fresh(map.Key), value, false, Fresh(map.Value));
                }
                default:
                    return type;
            }
        }

        private void RenameColumn(string path, string newName)
        {
            List<Step> steps = Field(path);
            if (steps[^1].Kind != StepKind.Field) throw Error($"'{path}' is a list's element or a map's key or value: those are not renamed.");
            NotInKey(steps, path);
            CheckName(newName, newName);
            IcebergStruct container = Container(steps);
            IcebergField field = container.Fields[steps[^1].Index];
            if (field.Name == newName) return;
            CheckFree(container, newName, Sibling(path, newName), field.Id);
            SetField(steps, field with { Name = newName });
        }

        private void DropColumn(string path, bool ifExists)
        {
            if (Resolve(path) is not { } steps)
            {
                if (ifExists) return;
                throw Error($"The table has no column '{path}' to drop.");
            }
            if (steps[^1].Kind != StepKind.Field) throw Error($"'{path}' is a list's element or a map's key or value: drop its list or map instead.");
            NotInKey(steps, path);
            IcebergField field = FieldAt(steps);
            HashSet<int> ids = [.. Ids(field)];
            if (_spec.FirstOrDefault(p => ids.Contains(p.SourceId)) is { } partition)
                throw Error($"The column '{path}' is the source of the partition field '{partition.Name}' ({partition.Transform.Text}) of the table: "
                            + $"drop the partition field first (DropPartitionField(\"{partition.Name}\")), then the column.");
            if (m.CurrentSchema.IdentifierFieldIds.Any(ids.Contains))
                throw Error($"The column '{path}' is (or holds) an identifier field of the table; identifier fields are not dropped.");
            if ((_sort ?? SortOrders.Default(m).Fields).FirstOrDefault(f => ids.Contains(f.SourceIds[0])) is { } sorted)
                throw Error($"The column '{path}' is sorted by in the table's sort order ({sorted.Transform.Text}); it is not dropped while the order "
                            + "names it: set another sort order first (SetSortOrder, or RemoveSortOrder), then drop the column.");
            SetField(steps, null);
        }

        private void ChangeType(string path, IcebergPrimitive type)
        {
            List<Step> steps = Field(path);
            if (steps[^1].Kind == StepKind.Key) throw Error($"'{path}' is a map's key: a key's type does not change.");
            NotInKey(steps, path);
            IcebergField field = FieldAt(steps);
            if (field.Type is not IcebergPrimitive from) throw Error($"The column '{path}' is a {Kind(field.Type)}: only a primitive column's type is widened.");
            if (from == type) return;
            if (!WriteEvolution.Widens(from, type))
                throw Error($"The column '{path}' cannot change from {from} to {type}: Iceberg widens int to long, float to double, and a "
                            + "decimal's precision (its scale kept); other changes need a new column.");
            // A float's default widened to double keeps its value (Java's library converts the literal).
            try
            {
                SetField(steps, from.Kind == PrimitiveKind.Float && type.Kind == PrimitiveKind.Double
                    ? field with { Type = type, InitialDefault = DefaultValues.FloatToDouble(field.InitialDefault, path), WriteDefault = DefaultValues.FloatToDouble(field.WriteDefault, path) }
                    : field with { Type = type });
            }
            catch (ArgumentException e) // a default in the metadata that is not a float (another writer's)
            {
                throw Error(e.Message);
            }
        }

        /// <summary>Refuses a change of a field inside a map's key, as Java refuses it ("Cannot alter map keys"): rows' keys would change.</summary>
        private void NotInKey(List<Step> steps, string path)
        {
            if (steps.Take(steps.Count - 1).Any(static s => s.Kind == StepKind.Key))
                throw Error($"'{path}' is a field of a map's key: a key and the fields inside it do not change (Java refuses it too); "
                            + "make a new map column instead.");
        }

        private void DropNotNull(string path)
        {
            List<Step> steps = Field(path);
            if (steps[^1].Kind == StepKind.Key) throw Error($"'{path}' is a map's key: keys are always required.");
            NotInKey(steps, path);
            IcebergField field = FieldAt(steps);
            if (!field.Required) return;
            SetField(steps, field with { Required = false });
        }

        private void SetComment(string path, string doc)
        {
            List<Step> steps = Field(path);
            if (steps[^1].Kind != StepKind.Field) throw Error($"'{path}' is a list's element or a map's key or value: those take no comment.");
            NotInKey(steps, path);
            IcebergField field = FieldAt(steps);
            if (field.Doc == doc) return;
            SetField(steps, field with { Doc = doc });
        }

        private void SetDefault(string path, object? value)
        {
            List<Step> steps = Field(path);
            if (steps[^1].Kind != StepKind.Field) throw Error($"'{path}' is a list's element or a map's key or value: those take no default value.");
            // As Java's UpdateSchema ("Cannot alter map keys").
            if (steps.Any(static s => s.Kind == StepKind.Key)) throw Error($"'{path}' is a field of a map's key: keys do not change, so it takes no default value.");
            IcebergField field = FieldAt(steps);
            string? json = value is null ? null : DefaultJson(value, field.Type, path);
            if (field.WriteDefault == json) return;
            SetField(steps, field with { WriteDefault = json });
        }

        private string DefaultJson(object value, IcebergType type, string path)
        {
            try
            {
                return DefaultValues.Json(value, type, path);
            }
            catch (ArgumentException e)
            {
                throw Error(e.Message);
            }
        }

        private void MoveColumn(string path, string? after)
        {
            List<Step> steps = Field(path);
            if (steps[^1].Kind != StepKind.Field) throw Error($"'{path}' is a list's element or a map's key or value: those are not moved.");
            NotInKey(steps, path);
            IcebergStruct container = Container(steps);
            List<IcebergField> fields = [.. container.Fields];
            IcebergField field = fields[steps[^1].Index];
            fields.RemoveAt(steps[^1].Index);
            int at = 0;
            if (after is not null)
            {
                if (after == field.Name) throw Error($"The column '{path}' is not moved after itself.");
                int sibling = fields.FindIndex(f => f.Name == after);
                if (sibling < 0) throw Error($"There is no column '{after}' {Where(steps[..^1])} to move '{field.Name}' after (a column moves within its struct).");
                at = sibling + 1;
            }
            fields.Insert(at, field);
            SetContainer(steps[..^1], new IcebergStruct(fields));
        }

        // ------------------------------------------------------------------ partitioning

        private void AddPartitionField(string column, Transform transform, string? name)
        {
            IcebergField source = NewTables.Find(new IcebergSchema(0, _schema, []), column)
                ?? throw Error($"The partition source column '{column}' is not a column of the table (nor a field of one of its structs).");
            if (transform.Kind is TransformKind.Unknown or TransformKind.Void)
                throw Error($"'{transform.Text}' is not a partition transform to add: use identity, bucket[N], truncate[W], year, month, day or hour.");
            if (source.Type is not IcebergPrimitive primitive || !NewTables.Applies(transform.Kind, primitive.Kind))
                throw Error($"The transform {transform.Text} does not apply to the column '{column}' of type {source.Type}.");
            if (_spec.FirstOrDefault(p => p.SourceId == source.Id && Same(p.Transform, transform)) is { } twin)
                throw Error($"The table is partitioned by {transform.Text} of '{column}' already (the partition field '{twin.Name}').");
            name ??= DefaultName(column, transform);
            if (string.IsNullOrWhiteSpace(name)) throw Error($"The partition field of '{column}' has no name.");
            if (_spec.Any(p => p.Name == name)) throw Error($"The table has a partition field '{name}' already; give the new one another name.");
            // A name may be a column's only for the identity of that column (readers would not tell them apart).
            if (NewTables.Find(new IcebergSchema(0, _schema, []), name) is { } named && !(named.Id == source.Id && transform.Kind == TransformKind.Identity))
                throw Error($"The partition field '{name}' would be named as a column of the table; give it another name.");
            // Java's recycling: a transform of the column some spec of the table had keeps that field's id.
            int id = m.Specs.SelectMany(static s => s.Fields).FirstOrDefault(p => p.SourceId == source.Id && Same(p.Transform, transform))?.FieldId
                     ?? ++_lastPartitionId;
            _spec.Add(new PartitionField([source.Id], id, name, transform));
        }

        private void DropPartitionField(string name)
        {
            int index = _spec.FindIndex(p => p.Name == name);
            if (index < 0)
                throw Error($"The table's partition spec has no field '{name}'"
                            + (_spec.Count == 0 ? " (the table is not partitioned)." : $"; its fields are {string.Join(", ", _spec.Select(static p => $"'{p.Name}'"))}."));
            _spec.RemoveAt(index);
        }

        /// <summary>The name Spark's <c>ALTER TABLE … ADD PARTITION FIELD</c> gives (<c>id_bucket_4</c>, <c>cat_trunc_2</c>, <c>ts_day</c>).</summary>
        internal static string DefaultName(string column, Transform t) => t.Kind switch
        {
            TransformKind.Identity => column,
            TransformKind.Bucket => $"{column}_bucket_{t.Parameter.ToString(CultureInfo.InvariantCulture)}",
            TransformKind.Truncate => $"{column}_trunc_{t.Parameter.ToString(CultureInfo.InvariantCulture)}",
            _ => $"{column}_{t.Kind.ToString().ToLowerInvariant()}",
        };

        private static bool Same(Transform a, Transform b) => a.Kind == b.Kind && (a.Kind is not (TransformKind.Bucket or TransformKind.Truncate) || a.Parameter == b.Parameter);

        // ------------------------------------------------------------------ properties

        private void SetProperties(IReadOnlyDictionary<string, string> properties)
        {
            foreach (var (key, value) in properties)
            {
                if (string.IsNullOrEmpty(key)) throw new ArgumentException("A table property has no name.", nameof(properties));
                ArgumentNullException.ThrowIfNull(value, key);
                if (key == "format-version")
                    throw Error("The table property 'format-version' is not set as a property: upgrade the table's format version with IcebergChange.UpgradeFormatVersion.");
                if (Reserved.Contains(key)) throw Error($"The table property '{key}' is reserved: Iceberg sets it from the table's metadata.");
                _properties[key] = value;
            }
        }

        private void UnsetProperties(IReadOnlyList<string> keys, bool ifExists)
        {
            foreach (string key in keys)
            {
                if (Reserved.Contains(key)) throw Error($"The table property '{key}' is reserved: it is not removed.");
                bool present = _properties.TryGetValue(key, out string? value) ? value is not null : m.Properties.ContainsKey(key);
                if (!present)
                {
                    if (ifExists) continue;
                    throw Error($"The table has no property '{key}' to remove (to pass over missing ones, give ifExists).");
                }
                _properties[key] = null;
            }
        }

        private void Upgrade(int version)
        {
            int now = _upgrade ?? m.FormatVersion;
            if (version is not (2 or 3))
                throw new ArgumentOutOfRangeException(nameof(version), version, "A table is upgraded to format version 2 or 3.");
            if (version < now) throw Error($"The table is of format version {now}: a format version is never lowered (to {version}).");
            if (version > now) _upgrade = version;
        }

        // ------------------------------------------------------------------ the change

        public TableChange? Change()
        {
            List<TableUpdate> updates = [];
            List<TableRequirement> requirements = [];
            // The upgrade first, as Java sends it (it needs no other requirement).
            if (_upgrade is int version) updates.Add(new TableUpdate.UpgradeFormatVersion(version));
            IcebergSchema current = m.CurrentSchema;
            if (!SameStruct(_schema, current.Struct))
            {
                FormatVersionTypes.Check(_schema, _upgrade ?? m.FormatVersion, table);
                FormatVersionTypes.CheckInitialDefaults(_schema, _upgrade ?? m.FormatVersion, table);
                requirements.Add(new CurrentSchemaRequirement(m.CurrentSchemaId));
                if (m.Schemas.FirstOrDefault(s => SameStruct(s.Struct, _schema) && s.IdentifierFieldIds.SequenceEqual(current.IdentifierFieldIds)) is { } earlier)
                    updates.Add(new TableUpdate.SetCurrentSchema(earlier.SchemaId));
                else
                {
                    requirements.Add(new LastColumnIdRequirement(m.LastColumnId));
                    int id = m.Schemas.Max(static s => s.SchemaId) + 1;
                    updates.Add(new TableUpdate.AddSchema(new IcebergSchema(id, _schema, current.IdentifierFieldIds), _lastColumnId));
                    updates.Add(new TableUpdate.SetCurrentSchema(TableUpdate.LastAdded));
                }
            }
            PartitionSpec spec = m.Spec(m.DefaultSpecId);
            if (!SameFields(_spec, spec.Fields))
            {
                requirements.Add(new DefaultSpecRequirement(m.DefaultSpecId));
                if (m.Specs.FirstOrDefault(s => SameFields(s.Fields, _spec)) is { } earlier)
                    updates.Add(new TableUpdate.SetDefaultSpec(earlier.SpecId));
                else
                {
                    requirements.Add(new LastPartitionIdRequirement(m.LastPartitionId));
                    updates.Add(new TableUpdate.AddSpec(new PartitionSpec(m.Specs.Max(static s => s.SpecId) + 1, [.. _spec])));
                    updates.Add(new TableUpdate.SetDefaultSpec(TableUpdate.LastAdded));
                }
            }
            if (_sort is not null && SortOrders.Updates(m, _sort) is { Count: > 0 } sorting)
            {
                requirements.Add(new DefaultSortOrderRequirement(m.DefaultSortOrderId));
                updates.AddRange(sorting);
            }
            Dictionary<string, string> set = new(StringComparer.Ordinal);
            List<string> removed = [];
            foreach (var (key, value) in _properties)
            {
                if (value is null) removed.Add(key);
                else if (!(m.Properties.TryGetValue(key, out string? was) && was == value)) set[key] = value;
            }
            if (set.Count > 0) updates.Add(new TableUpdate.SetProperties(set));
            if (removed.Count > 0) updates.Add(new TableUpdate.RemoveProperties(removed));
            RefUpdates(updates, requirements);
            return updates.Count == 0 ? null : new TableChange(updates, requirements);
        }

        private static bool SameFields(IReadOnlyList<PartitionField> a, IReadOnlyList<PartitionField> b) =>
            a.Count == b.Count && a.Zip(b).All(static p => p.First.FieldId == p.Second.FieldId && p.First.Name == p.Second.Name
                && p.First.SourceIds.SequenceEqual(p.Second.SourceIds) && p.First.Transform.Text == p.Second.Transform.Text);

        // ------------------------------------------------------------------ paths

        private enum StepKind { Field, Element, Key, Value }

        /// <summary>A step from a type into one inside it: a struct's field (by index), a list's element, a map's key or value.</summary>
        private readonly record struct Step(StepKind Kind, int Index = 0);

        /// <summary>The steps to the column at <paramref name="path"/>.</summary>
        /// <exception cref="IcebergException">No such column.</exception>
        private List<Step> Field(string path) => Resolve(path) ?? throw Error($"The table has no column '{path}'.");

        /// <summary>The steps to the column at a dotted path (a name with dots tried whole first, as Java does); null when none.</summary>
        private List<Step>? Resolve(string path)
        {
            if (string.IsNullOrEmpty(path)) return null;
            List<Step> steps = [];
            return Walk(_schema, path, steps) ? steps : null;

            static bool Walk(IcebergType type, string rest, List<Step> steps)
            {
                switch (type)
                {
                    case IcebergStruct s:
                    {
                        for (int end = rest.Length; end > 0; end = rest.LastIndexOf('.', end - 1))
                        {
                            string name = rest[..end];
                            int index = Index(s, name);
                            if (index < 0) continue;
                            steps.Add(new Step(StepKind.Field, index));
                            if (end == rest.Length || Walk(s.Fields[index].Type, rest[(end + 1)..], steps)) return true;
                            steps.RemoveAt(steps.Count - 1);
                        }
                        return false;
                    }
                    case IcebergList l:
                        return Into(rest, "element", StepKind.Element, l.Element, steps);
                    case IcebergMap m:
                        return Into(rest, "key", StepKind.Key, m.Key, steps) || Into(rest, "value", StepKind.Value, m.Value, steps);
                    default:
                        return false;
                }
            }

            static bool Into(string rest, string name, StepKind kind, IcebergType inner, List<Step> steps)
            {
                if (rest != name && !rest.StartsWith(name + ".", StringComparison.Ordinal)) return false;
                steps.Add(new Step(kind));
                if (rest == name || Walk(inner, rest[(name.Length + 1)..], steps)) return true;
                steps.RemoveAt(steps.Count - 1);
                return false;
            }
        }

        private static int Index(IcebergStruct s, string name)
        {
            for (int i = 0; i < s.Fields.Count; i++)
                if (s.Fields[i].Name == name) return i;
            return -1;
        }

        /// <summary>The field the steps lead to (a list's element, a map's key or value as fields named so).</summary>
        private IcebergField FieldAt(IReadOnlyList<Step> steps)
        {
            IcebergField? field = null;
            IcebergType type = _schema;
            foreach (Step step in steps)
            {
                field = (step.Kind, type) switch
                {
                    (StepKind.Field, IcebergStruct s) => s.Fields[step.Index],
                    (StepKind.Element, IcebergList l) => new IcebergField(l.ElementId, "element", l.ElementRequired, l.Element),
                    (StepKind.Key, IcebergMap map) => new IcebergField(map.KeyId, "key", true, map.Key),
                    (StepKind.Value, IcebergMap map) => new IcebergField(map.ValueId, "value", map.ValueRequired, map.Value),
                    _ => throw new InvalidOperationException("A step does not fit its type."),
                };
                type = field.Type;
            }
            return field ?? throw new InvalidOperationException("No step.");
        }

        private IcebergType TypeAt(IReadOnlyList<Step> steps) => FieldAt(steps).Type;

        /// <summary>The struct holding the field the steps lead to.</summary>
        private IcebergStruct Container(IReadOnlyList<Step> steps) =>
            steps.Count == 1 ? _schema : (IcebergStruct)TypeAt([.. steps.Take(steps.Count - 1)]);

        /// <summary>Replaces the field the steps lead to (null: removes it, a struct's field only).</summary>
        private void SetField(IReadOnlyList<Step> steps, IcebergField? field) => _schema = (IcebergStruct)Rebuild(_schema, steps, 0, field);

        /// <summary>Replaces the struct the steps lead to (none: the schema's).</summary>
        private void SetContainer(IReadOnlyList<Step> steps, IcebergStruct container) =>
            _schema = steps.Count == 0 ? container : (IcebergStruct)Rebuild(_schema, steps, 0, FieldAt(steps) with { Type = container });

        private static IcebergType Rebuild(IcebergType type, IReadOnlyList<Step> steps, int at, IcebergField? replacement)
        {
            Step step = steps[at];
            bool last = at == steps.Count - 1;
            switch (step.Kind, type)
            {
                case (StepKind.Field, IcebergStruct s):
                {
                    List<IcebergField> fields = [.. s.Fields];
                    if (last && replacement is null) fields.RemoveAt(step.Index);
                    else fields[step.Index] = last ? replacement! : fields[step.Index] with { Type = Rebuild(fields[step.Index].Type, steps, at + 1, replacement) };
                    return new IcebergStruct(fields);
                }
                case (StepKind.Element, IcebergList l):
                    return last
                        ? l with { ElementRequired = replacement!.Required, Element = replacement.Type }
                        : l with { Element = Rebuild(l.Element, steps, at + 1, replacement) };
                case (StepKind.Key, IcebergMap map):
                    return map with { Key = last ? replacement!.Type : Rebuild(map.Key, steps, at + 1, replacement) };
                case (StepKind.Value, IcebergMap map):
                    return last
                        ? map with { ValueRequired = replacement!.Required, Value = replacement.Type }
                        : map with { Value = Rebuild(map.Value, steps, at + 1, replacement) };
                default:
                    throw new InvalidOperationException("A step does not fit its type.");
            }
        }

        /// <summary>Where the steps lead, for a message ("in 's'" or "in the table").</summary>
        private string Where(IReadOnlyList<Step> steps)
        {
            if (steps.Count == 0) return "in the table";
            List<string> names = [];
            for (int i = 0; i < steps.Count; i++)
                names.Add(steps[i].Kind == StepKind.Field ? FieldAt([.. steps.Take(i + 1)]).Name : steps[i].Kind.ToString().ToLowerInvariant());
            return $"in '{string.Join('.', names)}'";
        }

        /// <summary>The ids of a field and every field inside it.</summary>
        private static IEnumerable<int> Ids(IcebergField field)
        {
            yield return field.Id;
            foreach (int id in Inner(field.Type)) yield return id;

            static IEnumerable<int> Inner(IcebergType type) => type switch
            {
                IcebergStruct s => s.Fields.SelectMany(Ids),
                IcebergList l => [l.ElementId, .. Inner(l.Element)],
                IcebergMap m => [m.KeyId, m.ValueId, .. Inner(m.Key), .. Inner(m.Value)],
                _ => [],
            };
        }

        // ------------------------------------------------------------------ checks

        /// <summary>A new column name: not empty, no dot (a dotted path names nested columns).</summary>
        private void CheckName(string name, string path)
        {
            if (string.IsNullOrEmpty(name)) throw new ArgumentException($"The column '{path}' has no name.");
            if (name.Contains('.')) throw Error($"The column name '{name}' holds a dot: dotted names address nested columns here; choose a name without one.");
        }

        /// <summary>
        /// No sibling of a struct is named <paramref name="name"/>, nor so with other case (Spark resolves names without regard
        /// to case: two such columns would be one to it), but the field <paramref name="self"/>.
        /// </summary>
        private void CheckFree(IcebergStruct container, string name, string path, int? self)
        {
            if (container.Fields.FirstOrDefault(f => f.Id != self && string.Equals(f.Name, name, StringComparison.OrdinalIgnoreCase)) is not { } other) return;
            throw Error(other.Name == name
                ? $"The table has a column '{path}' already."
                : $"The table has a column '{Sibling(path, other.Name)}', which differs from '{path}' only by case: readers that resolve names "
                  + "without regard to case (Spark) would take one for the other; choose another name.");
        }

        private static string Sibling(string path, string name) => path.LastIndexOf('.') is var dot and >= 0 ? $"{path[..(dot + 1)]}{name}" : name;

        private static string Kind(IcebergType type) => type switch { IcebergStruct => "struct", IcebergList => "list", IcebergMap => "map", _ => type.ToString() };

        private IcebergException Error(string message) => new($"The table {table} was not changed: {message}");
    }

    /// <summary>Whether two types are the same, field by field (ids, names, requiredness, docs and defaults too).</summary>
    internal static bool SameType(IcebergType a, IcebergType b) => (a, b) switch
    {
        (IcebergPrimitive x, IcebergPrimitive y) => x == y,
        (IcebergStruct x, IcebergStruct y) => SameStruct(x, y),
        (IcebergList x, IcebergList y) => x.ElementId == y.ElementId && x.ElementRequired == y.ElementRequired && SameType(x.Element, y.Element),
        (IcebergMap x, IcebergMap y) => x.KeyId == y.KeyId && x.ValueId == y.ValueId && x.ValueRequired == y.ValueRequired && SameType(x.Key, y.Key)
                                        && SameType(x.Value, y.Value),
        _ => false,
    };

    internal static bool SameStruct(IcebergStruct a, IcebergStruct b) =>
        a.Fields.Count == b.Fields.Count && a.Fields.Zip(b.Fields).All(static p => p.First.Id == p.Second.Id && p.First.Name == p.Second.Name
            && p.First.Required == p.Second.Required && p.First.Doc == p.Second.Doc && p.First.InitialDefault == p.Second.InitialDefault
            && p.First.WriteDefault == p.Second.WriteDefault && SameType(p.First.Type, p.Second.Type));
}
