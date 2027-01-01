using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Evolution;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Schema, partition spec and property changes in the kernel: the rules of Java's <c>UpdateSchema</c> and
/// <c>UpdatePartitionSpec</c> as Spark 4.1 + Iceberg 1.12 showed them (ids, names, refusals, reuse of an equal schema or
/// spec), the changes applied one after another, the evolution a write of another shape makes, and what a commit
/// writes (the metadata file's members, the REST updates and requirements).
/// </summary>
public sealed class IcebergEvolutionTests
{
    private static readonly IcebergPrimitive I = IcebergPrimitive.Int, L = IcebergPrimitive.Long, S = IcebergPrimitive.String;

    /// <summary>id long (1), s struct&lt;x int (5), y string (6)&gt; (2), l list&lt;struct&lt;p int (8)&gt;&gt; (3; element 7), m map&lt;string, struct&lt;q int (11)&gt;&gt; (4; key 9, value 10), part string (12, required).</summary>
    private static readonly IcebergStruct Columns = new([
        new(1, "id", false, L),
        new(2, "s", false, new IcebergStruct([new(5, "x", false, I), new(6, "y", false, S)])),
        new(3, "l", false, new IcebergList(7, false, new IcebergStruct([new(8, "p", false, I)]))),
        new(4, "m", false, new IcebergMap(9, S, 10, false, new IcebergStruct([new(11, "q", false, I)]))),
        new(12, "part", true, S),
    ]);

    private static PartitionField Field(int source, int id, string name, string transform) => new([source], id, name, MetadataParser.ParseTransform(transform));

    private static TableMetadata Table(IcebergSchema[]? schemas = null, int current = 0, PartitionSpec[]? specs = null, int defaultSpec = 0,
        Dictionary<string, string>? properties = null, int[]? identifiers = null) => new()
    {
        FormatVersion = 2, Location = "/t", LastUpdatedMs = 1, LastColumnId = 12,
        Schemas = schemas ?? [new IcebergSchema(0, Columns, identifiers ?? [])], CurrentSchemaId = current,
        Specs = specs ?? [new PartitionSpec(0, [Field(12, 1000, "part", "identity")])], DefaultSpecId = defaultSpec,
        LastPartitionId = (specs ?? [new PartitionSpec(0, [Field(12, 1000, "part", "identity")])]).SelectMany(static s => s.Fields).Select(static f => f.FieldId).DefaultIfEmpty(999).Max(),
        Properties = properties ?? new Dictionary<string, string> { ["a"] = "1" },
    };

    private static TableChange? Apply(TableMetadata m, params TableEdit[] edits) => TableEditor.Apply(m, edits, "at /t");

    private static IcebergSchema AddedSchema(TableChange change) => change.Updates.OfType<TableUpdate.AddSchema>().Single().Schema;

    private static string Json(Action<Utf8JsonWriter> write)
    {
        using var stream = new MemoryStream();
        using (var w = new Utf8JsonWriter(stream)) write(w);
        return Encoding.UTF8.GetString(stream.ToArray());
    }

    private static string Fields(IcebergSchema schema) => Json(w => MetadataJson.WriteSchema(w, schema));

    private static string Refused(TableMetadata m, params TableEdit[] edits)
    {
        string message = Assert.Throws<IcebergException>(() => Apply(m, edits)).Message;
        Assert.StartsWith("The table at /t was not changed: ", message);
        return message;
    }

    [Fact]
    public void Columns_are_added_with_new_ids_as_Java_numbers_them()
    {
        TableChange change = Apply(Table(),
            new TableEdit.AddColumn("c", S, "the c"),
            new TableEdit.AddColumn("n", new IcebergStruct([new(0, "u", true, I), new(0, "v", false, new IcebergList(0, true, I))])),
            new TableEdit.AddColumn("s.z", IcebergPrimitive.Double, After: "x"),
            new TableEdit.AddColumn("c0", I, First: true),
            new TableEdit.AddColumn("l.element.p2", S),
            new TableEdit.AddColumn("m.value.q2", L))!;

        IcebergSchema added = AddedSchema(change);
        // The column's id first, then those inside its type (a struct's fields before their types); nested ones optional.
        Assert.Equal((1, 21), (added.SchemaId, change.Updates.OfType<TableUpdate.AddSchema>().Single().LastColumnId));
        Assert.Equal(["c0", "id", "s", "l", "m", "part", "c", "n"], added.Fields.Select(static f => f.Name));
        Assert.Equal((13, "the c"), (added.Fields[6].Id, added.Fields[6].Doc));
        var n = (IcebergStruct)added.Fields[7].Type;
        Assert.Equal((14, 15, 16, 17), (added.Fields[7].Id, n.Fields[0].Id, n.Fields[1].Id, ((IcebergList)n.Fields[1].Type).ElementId));
        Assert.False(n.Fields[0].Required || ((IcebergList)n.Fields[1].Type).ElementRequired);
        Assert.Equal(["x", "z", "y"], ((IcebergStruct)added.Fields[2].Type).Fields.Select(static f => f.Name));
        Assert.Equal((18, 19), (((IcebergStruct)added.Fields[2].Type).Fields[1].Id, added.Fields[0].Id));
        Assert.Equal(["p", "p2"], ((IcebergStruct)((IcebergList)added.Fields[3].Type).Element).Fields.Select(static f => f.Name));
        Assert.Equal(["q", "q2"], ((IcebergStruct)((IcebergMap)added.Fields[4].Type).Value).Fields.Select(static f => f.Name));
        Assert.Equal([new TableUpdate.SetCurrentSchema(TableUpdate.LastAdded)], change.Updates.OfType<TableUpdate.SetCurrentSchema>());
        // Deeper: a struct's fields are all numbered before the types inside them (a, c, then b).
        IcebergSchema deep = AddedSchema(Apply(Table(), new TableEdit.AddColumn("d", new IcebergStruct([
            new(0, "a", false, new IcebergStruct([new(0, "b", false, I)])), new(0, "c", false, I)])))!);
        var d = (IcebergStruct)deep.Fields[^1].Type;
        Assert.Equal((13, 14, 15, 16), (deep.Fields[^1].Id, d.Fields[0].Id, d.Fields[1].Id, ((IcebergStruct)d.Fields[0].Type).Fields[0].Id));
        Assert.Equal<TableRequirement>([new CurrentSchemaRequirement(0), new LastColumnIdRequirement(12)], change.Requirements);
    }

    [Fact]
    public void A_column_is_not_added_where_its_name_is_taken_or_its_parent_is_no_struct()
    {
        TableMetadata m = Table();
        Assert.Contains("has a column 'id' already", Refused(m, new TableEdit.AddColumn("id", I)));
        Assert.Contains("column 'id', which differs from 'ID' only by case", Refused(m, new TableEdit.AddColumn("ID", I)));
        Assert.Contains("column 's.x', which differs from 's.X' only by case", Refused(m, new TableEdit.AddColumn("s.X", I)));
        Assert.Contains("'id' is not a struct", Refused(m, new TableEdit.AddColumn("id.sub", I)));
        Assert.Contains("no column 'nope'", Refused(m, new TableEdit.AddColumn("nope.sub", I)));
        Assert.Contains("map's keys", Refused(m, new TableEdit.AddColumn("m.key.k2", I)));
        Assert.Contains("no column 'nope' in the table to add 'c' after", Refused(m, new TableEdit.AddColumn("c", I, After: "nope")));
        Assert.Throws<ArgumentException>(() => Apply(m, new TableEdit.AddColumn("c", I, After: "id", First: true)));
        Assert.Contains("holds a dot", Refused(m, new TableEdit.RenameColumn("id", "a.b")));
    }

    [Fact]
    public void Changes_apply_one_after_another()
    {
        TableMetadata m = Table();
        // A swap through a third name; a name freed by a rename taken by a new column.
        IcebergSchema swapped = AddedSchema(Apply(m, new TableEdit.RenameColumn("id", "tmp"), new TableEdit.RenameColumn("part", "id"),
            new TableEdit.RenameColumn("tmp", "part"))!);
        Assert.Equal([(1, "part"), (12, "id")], swapped.Fields.Where(static f => f.Id is 1 or 12).Select(static f => (f.Id, f.Name)));
        IcebergSchema reused = AddedSchema(Apply(m, new TableEdit.RenameColumn("id", "key"), new TableEdit.AddColumn("id", S))!);
        Assert.Equal([(1, "key"), (13, "id")], reused.Fields.Where(static f => f.Id is 1 or 13).Select(static f => (f.Id, f.Name)));
        // A column renamed to its own name in other case: taken (only another column's name is refused).
        Assert.Equal("ID", AddedSchema(Apply(m, new TableEdit.RenameColumn("id", "ID"))!).Fields[0].Name);
        // A rename then a change by the new name; a column added then dropped: nothing left to commit.
        Assert.Equal(L, ((IcebergStruct)AddedSchema(Apply(m, new TableEdit.RenameColumn("s.x", "xx"), new TableEdit.ChangeColumnType("s.xx", L))!).Fields[1].Type).Fields[0].Type);
        Assert.Null(Apply(m, new TableEdit.AddColumn("z", I), new TableEdit.DropColumn("z")));
        // The spec changes before the column it named is dropped; the other way round the drop is refused.
        TableChange both = Apply(m, new TableEdit.DropPartitionField("part"), new TableEdit.DropColumn("part"))!;
        Assert.DoesNotContain(AddedSchema(both).Fields, static f => f.Name == "part");
        Assert.Empty(both.Updates.OfType<TableUpdate.AddSpec>().Single().Spec.Fields);
        Assert.Contains("source of the partition field 'part' (identity)", Refused(m, new TableEdit.DropColumn("part"), new TableEdit.DropPartitionField("part")));
    }

    [Fact]
    public void A_schema_equal_to_an_earlier_one_is_made_current_again()
    {
        IcebergStruct renamed = new([.. Columns.Fields.Take(4), Columns.Fields[4] with { Name = "region" }]);
        TableMetadata m = Table([new IcebergSchema(0, Columns, []), new IcebergSchema(1, renamed, [])], current: 1);
        TableChange back = Apply(m, new TableEdit.RenameColumn("region", "part"))!;
        Assert.Equal([new TableUpdate.SetCurrentSchema(0)], back.Updates);
        Assert.Equal<TableRequirement>([new CurrentSchemaRequirement(1)], back.Requirements);
        // A new schema takes the next id after the highest.
        Assert.Equal(2, AddedSchema(Apply(m, new TableEdit.SetComment("id", "key"))!).SchemaId);
    }

    [Fact]
    public void Columns_are_dropped_unless_partitioned_by_identifying_or_sorted_by()
    {
        TableMetadata m = Table();
        IcebergSchema dropped = AddedSchema(Apply(m, new TableEdit.DropColumn("s.y"), new TableEdit.DropColumn("s.x"), new TableEdit.DropColumn("l"))!);
        Assert.Equal(["id", "s", "m", "part"], dropped.Fields.Select(static f => f.Name));
        Assert.Empty(((IcebergStruct)dropped.Fields[1].Type).Fields); // a struct may be left empty
        Assert.Null(Apply(m, new TableEdit.DropColumn("nope", IfExists: true)));
        Assert.Contains("no column 'nope' to drop", Refused(m, new TableEdit.DropColumn("nope")));
        Assert.Contains("drop its list or map instead", Refused(m, new TableEdit.DropColumn("l.element")));
        // A struct holding a partition source, an identifier field, a sort column.
        TableMetadata partitioned = Table(specs: [new PartitionSpec(0, [Field(5, 1000, "x_bucket", "bucket[4]")])]);
        Assert.Contains("partition field 'x_bucket' (bucket[4])", Refused(partitioned, new TableEdit.DropColumn("s")));
        Assert.Contains("identifier field", Refused(Table(identifiers: [1]), new TableEdit.DropColumn("id")));
        TableMetadata sorted = Table() with { SortOrders = [new SortOrder(1, [new SortField([1], MetadataParser.ParseTransform("identity"), false, true)])], DefaultSortOrderId = 1 };
        Assert.Contains("sort order", Refused(sorted, new TableEdit.DropColumn("id")));
        // A field of an old spec only: dropped.
        TableMetadata old = Table(specs: [new PartitionSpec(0, [Field(1, 1000, "id", "identity")]), new PartitionSpec(1, [])], defaultSpec: 1);
        Assert.DoesNotContain(AddedSchema(Apply(old, new TableEdit.DropColumn("id"))!).Fields, static f => f.Name == "id");
    }

    [Fact]
    public void Types_widen_as_Iceberg_allows_and_requiredness_drops()
    {
        TableMetadata m = Table([new IcebergSchema(0, new IcebergStruct([..Columns.Fields, new(13, "d", true, new IcebergPrimitive(PrimitiveKind.Decimal, 10, 2)),
            new(14, "f", false, IcebergPrimitive.Float), new(15, "e", false, new IcebergList(16, true, I))]), [])]) with { LastColumnId = 16 };
        IcebergSchema widened = AddedSchema(Apply(m, new TableEdit.ChangeColumnType("s.x", L), new TableEdit.ChangeColumnType("d", new IcebergPrimitive(PrimitiveKind.Decimal, 12, 2)),
            new TableEdit.ChangeColumnType("f", IcebergPrimitive.Double), new TableEdit.ChangeColumnType("e.element", L), new TableEdit.DropNotNull("d"),
            new TableEdit.DropNotNull("e.element"), new TableEdit.DropNotNull("part"))!);
        Assert.Equal("decimal(12, 2)", widened.Fields[5].Type.ToString());
        Assert.Equal((false, false, false), (widened.Fields[5].Required, ((IcebergList)widened.Fields[7].Type).ElementRequired, widened.Fields[4].Required));
        Assert.Equal(L, ((IcebergList)widened.Fields[7].Type).Element);
        Assert.Null(Apply(m, new TableEdit.ChangeColumnType("id", L), new TableEdit.DropNotNull("id"))); // as they are
        Assert.Contains("cannot change from long to int", Refused(m, new TableEdit.ChangeColumnType("id", I)));
        Assert.Contains("cannot change from decimal(10, 2) to decimal(12, 3)", Refused(m, new TableEdit.ChangeColumnType("d", new IcebergPrimitive(PrimitiveKind.Decimal, 12, 3))));
        Assert.Contains("cannot change from string to int", Refused(m, new TableEdit.ChangeColumnType("part", I)));
        Assert.Contains("is a struct", Refused(m, new TableEdit.ChangeColumnType("s", L)));
        Assert.Contains("map's key", Refused(m, new TableEdit.ChangeColumnType("m.key", L)));
        Assert.Contains("keys are always required", Refused(m, new TableEdit.DropNotNull("m.key")));
    }

    [Fact]
    public void A_float_default_that_is_no_float_refuses_the_widening_by_name()
    {
        // Another writer's metadata: the float column's initial default is no float.
        IcebergStruct columns = new([.. Columns.Fields, new(13, "f", false, IcebergPrimitive.Float, InitialDefault: "\"abc\"")]);
        TableMetadata m = Table([new IcebergSchema(0, columns, [])]) with { LastColumnId = 13 };
        Assert.Contains("The default of the float column 'f' (\"abc\") is not a float.", Refused(m, new TableEdit.ChangeColumnType("f", IcebergPrimitive.Double)));
    }

    [Fact]
    public void Nothing_inside_a_map_key_changes()
    {
        // k map<struct<a int (14), b int (15)>, int> (13; key 16, value 17), as Java refuses ("Cannot alter map keys").
        IcebergStruct columns = new([.. Columns.Fields, new(13, "k", false, new IcebergMap(16, new IcebergStruct([new(14, "a", false, I), new(15, "b", true, I)]), 17, false, I))]);
        TableMetadata m = Table([new IcebergSchema(0, columns, [])]) with { LastColumnId = 17 };
        foreach (TableEdit edit in (TableEdit[])[new TableEdit.RenameColumn("k.key.a", "c"), new TableEdit.DropColumn("k.key.a"), new TableEdit.ChangeColumnType("k.key.a", L),
                     new TableEdit.DropNotNull("k.key.b"), new TableEdit.SetComment("k.key.a", "doc"), new TableEdit.MoveColumn("k.key.b", null)])
            Assert.Contains("is a field of a map's key", Refused(m, edit));
        Assert.NotNull(Apply(m, new TableEdit.ChangeColumnType("k.value", L))); // the value changes
    }

    [Fact]
    public void Columns_move_within_their_struct_and_take_comments()
    {
        TableMetadata m = Table();
        IcebergSchema moved = AddedSchema(Apply(m, new TableEdit.MoveColumn("part", null), new TableEdit.MoveColumn("id", "s"), new TableEdit.MoveColumn("s.y", null),
            new TableEdit.SetComment("s.x", "the x"))!);
        Assert.Equal(["part", "s", "id", "l", "m"], moved.Fields.Select(static f => f.Name));
        Assert.Equal([("y", null), ("x", "the x")], ((IcebergStruct)moved.Fields[1].Type).Fields.Select(static f => (f.Name, f.Doc)));
        Assert.Null(Apply(m, new TableEdit.MoveColumn("id", null))); // first already
        Assert.Contains("not moved after itself", Refused(m, new TableEdit.MoveColumn("id", "id")));
        Assert.Contains("a column moves within its struct", Refused(m, new TableEdit.MoveColumn("s.x", "id")));
    }

    [Fact]
    public void Partition_fields_are_added_named_and_numbered_as_Spark_adds_them()
    {
        TableMetadata m = Table([new IcebergSchema(0, new IcebergStruct([.. Columns.Fields, new(13, "ts", false, IcebergPrimitive.Timestamp)]), [])]) with { LastColumnId = 13 };
        TableChange change = Apply(m, new TableEdit.AddPartitionField("id", MetadataParser.ParseTransform("bucket[4]")),
            new TableEdit.AddPartitionField("ts", MetadataParser.ParseTransform("day"), "day"), new TableEdit.AddPartitionField("part", MetadataParser.ParseTransform("truncate[2]")),
            new TableEdit.AddPartitionField("ts", MetadataParser.ParseTransform("identity"), "ts"))!;
        PartitionSpec spec = change.Updates.OfType<TableUpdate.AddSpec>().Single().Spec;
        Assert.Equal([(1000, "part"), (1001, "id_bucket_4"), (1002, "day"), (1003, "part_trunc_2"), (1004, "ts")], spec.Fields.Select(static f => (f.FieldId, f.Name)));
        Assert.Equal(1, spec.SpecId);
        Assert.Equal<TableRequirement>([new DefaultSpecRequirement(0), new LastPartitionIdRequirement(1000)], change.Requirements);

        // A transform of a column an earlier spec had keeps its field id; a spec equal to an earlier one is made default again.
        TableMetadata evolved = Table(specs: [new PartitionSpec(0, [Field(12, 1000, "part", "identity")]),
            new PartitionSpec(1, [Field(12, 1000, "part", "identity"), Field(1, 1001, "id_bucket_4", "bucket[4]")]), new PartitionSpec(2, [])], defaultSpec: 2);
        Assert.Equal(1001, Apply(evolved, new TableEdit.AddPartitionField("id", MetadataParser.ParseTransform("bucket[4]")))!.Updates.OfType<TableUpdate.AddSpec>().Single().Spec.Fields[0].FieldId);
        Assert.Equal([new TableUpdate.SetDefaultSpec(0)], Apply(evolved, new TableEdit.AddPartitionField("part", MetadataParser.ParseTransform("identity")))!.Updates);
        Assert.Equal(1002, Apply(evolved, new TableEdit.AddPartitionField("id", MetadataParser.ParseTransform("bucket[8]")))!.Updates.OfType<TableUpdate.AddSpec>().Single().Spec.Fields[0].FieldId);
        // Replaced: dropped, then added (named as Spark names it unless named).
        Assert.Equal([(1001, "id_bucket_4")], Apply(m, new TableEdit.ReplacePartitionField("part", "id", MetadataParser.ParseTransform("bucket[4]")))!
            .Updates.OfType<TableUpdate.AddSpec>().Single().Spec.Fields.Select(static f => (f.FieldId, f.Name)));
    }

    [Fact]
    public void Partition_fields_are_refused_as_Spark_refuses_them()
    {
        TableMetadata m = Table();
        Assert.Contains("partitioned by identity of 'part' already (the partition field 'part')", Refused(m, new TableEdit.AddPartitionField("part", MetadataParser.ParseTransform("identity"))));
        Assert.Contains("has a partition field 'part' already", Refused(m, new TableEdit.AddPartitionField("id", MetadataParser.ParseTransform("bucket[2]"), "part")));
        Assert.Contains("named as a column of the table", Refused(m, new TableEdit.AddPartitionField("id", MetadataParser.ParseTransform("bucket[2]"), "s")));
        Assert.Contains("does not apply to the column 'part'", Refused(m, new TableEdit.AddPartitionField("part", MetadataParser.ParseTransform("day"))));
        Assert.Contains("not a column of the table", Refused(m, new TableEdit.AddPartitionField("nope", MetadataParser.ParseTransform("identity"))));
        Assert.Contains("is not a partition transform to add", Refused(m, new TableEdit.AddPartitionField("id", MetadataParser.ParseTransform("void"))));
        Assert.Contains("no field 'nope'; its fields are 'part'", Refused(m, new TableEdit.DropPartitionField("nope")));
    }

    [Fact]
    public void A_second_time_transform_of_a_column_is_added_by_a_later_change_only()
    {
        // As Java 1.12 does: two in one update conflict, one beside a field the table has does not.
        TableMetadata m = Table([new IcebergSchema(0, new IcebergStruct([new(1, "ts", false, IcebergPrimitive.Timestamp)]), [])], specs: [new PartitionSpec(0, [Field(1, 1000, "ts_day", "day")])]);
        TableEdit.AddPartitionField hour = new("ts", MetadataParser.ParseTransform("hour")), month = new("ts", MetadataParser.ParseTransform("month"));

        Assert.Equal(["ts_day", "ts_hour"], Apply(m, hour)!.Updates.OfType<TableUpdate.AddSpec>().Single().Spec.Fields.Select(static f => f.Name));
        Assert.Contains("partitioned by hour in the same change; a second time transform (month) of it is redundant", Refused(m, hour, month));
        // One dropped again is no second one.
        Assert.Equal(["ts_day", "ts_month"], Apply(m, hour, new TableEdit.DropPartitionField("ts_hour"), month)!.Updates.OfType<TableUpdate.AddSpec>().Single().Spec.Fields.Select(static f => f.Name));
    }

    [Fact]
    public void Properties_are_set_and_removed_but_reserved_ones()
    {
        TableMetadata m = Table();
        TableChange change = Apply(m, new TableEdit.SetProperties(new Dictionary<string, string> { ["a"] = "1", ["b"] = "2" }), new TableEdit.UnsetProperties(["a"]))!;
        Assert.Equal(["b"], change.Updates.OfType<TableUpdate.SetProperties>().Single().Updates.Keys);
        Assert.Equal(["a"], change.Updates.OfType<TableUpdate.RemoveProperties>().Single().Removals);
        Assert.Empty(change.Requirements); // the table's uuid only, as Java asserts it
        Assert.Null(Apply(m, new TableEdit.SetProperties(new Dictionary<string, string> { ["a"] = "1" }), new TableEdit.UnsetProperties(["nope"], IfExists: true)));
        Assert.Contains("no property 'nope'", Refused(m, new TableEdit.UnsetProperties(["nope"])));
        Assert.Contains("'format-version' is not set as a property: upgrade the table's format version with IcebergChange.UpgradeFormatVersion", Refused(m, new TableEdit.SetProperties(new Dictionary<string, string> { ["format-version"] = "3" })));
        Assert.Contains("reserved", Refused(m, new TableEdit.SetProperties(new Dictionary<string, string> { ["current-snapshot-id"] = "3" })));
        Assert.Contains("reserved", Refused(m, new TableEdit.UnsetProperties(["uuid"])));
    }

    [Fact]
    public void A_write_of_another_shape_adds_and_widens_columns()
    {
        IcebergSchema table = new(0, Columns, []);
        IcebergStruct data = new([
            new(0, "id", false, L), new(0, "s", false, new IcebergStruct([new(0, "x", false, L), new(0, "w", false, S)])),
            new(0, "l", false, new IcebergList(0, false, new IcebergStruct([new(0, "p", false, I), new(0, "p3", false, I)]))),
            new(0, "m", false, new IcebergMap(0, S, 0, false, new IcebergStruct([new(0, "q", false, L)]))),
            new(0, "new", false, S),
        ]);
        Assert.Equal([
            new TableEdit.ChangeColumnType("s.x", L), new TableEdit.AddColumn("s.w", S), new TableEdit.AddColumn("l.element.p3", I),
            new TableEdit.ChangeColumnType("m.value.q", L), new TableEdit.AddColumn("new", S),
        ], WriteEvolution.Edits(table, data, "at /t"), new EditComparer());
        // Narrower values (cast when written), other types (refused when written) and missing columns: no edit.
        Assert.Empty(WriteEvolution.Edits(new IcebergSchema(0, new IcebergStruct([new(1, "a", false, L), new(2, "b", false, I)]), []),
            new IcebergStruct([new(0, "a", false, I), new(0, "b", false, S)]), "at /t"));
        Assert.Contains("differs from the column 'id' of the table at /t only by case",
            Assert.Throws<IcebergException>(() => WriteEvolution.Edits(table, new IcebergStruct([new(0, "ID", false, L)]), "at /t")).Message);
        Assert.Contains("'s.X' differs from the column 's.x'",
            Assert.Throws<IcebergException>(() => WriteEvolution.Edits(table, new IcebergStruct([new(0, "s", false, new IcebergStruct([new(0, "X", false, I)]))]), "at /t")).Message);
        Assert.Contains("holds a dot", Assert.Throws<IcebergException>(() => WriteEvolution.Edits(table, new IcebergStruct([new(0, "a.b", false, I)]), "at /t")).Message);
    }

    private sealed class EditComparer : IEqualityComparer<TableEdit>
    {
        public bool Equals(TableEdit? x, TableEdit? y) => (x, y) switch
        {
            (TableEdit.AddColumn a, TableEdit.AddColumn b) => a.Path == b.Path && TableEditor.SameType(a.Type, b.Type) && a.After == b.After && a.First == b.First,
            _ => Equals((object?)x, y),
        };

        public int GetHashCode(TableEdit obj) => 0;
    }

    [Fact]
    public void A_commit_writes_the_schemas_specs_and_properties_it_changes()
    {
        IcebergSchema schema = new(0, Columns, []);
        using NativeBufferWriter created = MetadataJson.Create(new NewTableMetadata("u", "/t", schema, 12, new PartitionSpec(0, [Field(12, 1000, "part", "identity")]),
            new SortOrder(0, []), new Dictionary<string, string> { ["a"] = "1", ["b"] = "2" }, 1));
        TableMetadata m = MetadataParser.Parse(created.WrittenSpan);
        TableChange change = Apply(m, new TableEdit.AddColumn("c", S), new TableEdit.AddPartitionField("id", MetadataParser.ParseTransform("bucket[4]")),
            new TableEdit.SetProperties(new Dictionary<string, string> { ["b"] = "3", ["c"] = "4" }), new TableEdit.UnsetProperties(["a"]))!;

        using NativeBufferWriter json = MetadataJson.Commit(created.WrittenSpan, new MetadataCommit(change, "/t/metadata/v1.metadata.json", 1, 2), 10);
        TableMetadata after = MetadataParser.Parse(json.WrittenSpan);
        Assert.Equal((2, 1, 13), (after.Schemas.Count, after.CurrentSchemaId, after.LastColumnId));
        Assert.Equal((2, 1, 1001), (after.Specs.Count, after.DefaultSpecId, after.LastPartitionId));
        Assert.Equal(Fields(AddedSchema(change)), Fields(after.CurrentSchema));
        Assert.Equal([("b", "3"), ("c", "4")], after.Properties.Select(static p => (p.Key, p.Value)));
        Assert.Single(after.MetadataLog);
        // Made current again: the ids as named.
        TableChange back = new([new TableUpdate.SetCurrentSchema(0), new TableUpdate.SetDefaultSpec(0)], []);
        using NativeBufferWriter again = MetadataJson.Commit(json.WrittenSpan, new MetadataCommit(back, "/t/metadata/v2.metadata.json", 2, 3), 10);
        TableMetadata reverted = MetadataParser.Parse(again.WrittenSpan);
        Assert.Equal((0, 0, 13, 1001), (reverted.CurrentSchemaId, reverted.DefaultSpecId, reverted.LastColumnId, reverted.LastPartitionId));
    }

    [Fact]
    public void A_REST_commit_sends_the_updates_and_requirements_Java_sends()
    {
        TableMetadata m = Table([new IcebergSchema(0, new IcebergStruct([new(1, "id", false, L)]), [])]) with
        {
            LastColumnId = 1, Specs = [new PartitionSpec(0, [])], LastPartitionId = 999,
        };
        TableChange change = Apply(m, new TableEdit.AddColumn("c", S), new TableEdit.AddPartitionField("id", MetadataParser.ParseTransform("bucket[4]")),
            new TableEdit.SetProperties(new Dictionary<string, string> { ["k"] = "v" }), new TableEdit.UnsetProperties(["a"]))!;
        Assert.Equal("""
            [{"action":"add-schema","schema":{"type":"struct","schema-id":1,"fields":[{"id":1,"name":"id","required":false,"type":"long"},{"id":2,"name":"c","required":false,"type":"string"}]},"last-column-id":2},{"action":"set-current-schema","schema-id":-1},{"action":"add-spec","spec":{"spec-id":1,"fields":[{"name":"id_bucket_4","transform":"bucket[4]","source-id":1,"field-id":1000}]}},{"action":"set-default-spec","spec-id":-1},{"action":"set-properties","updates":{"k":"v"}},{"action":"remove-properties","removals":["a"]}]
            """, Json(w =>
        {
            w.WriteStartArray();
            RestUpdates.Write(w, change.Updates, m);
            w.WriteEndArray();
        }));
        Assert.Equal("""
            [{"type":"assert-current-schema-id","current-schema-id":0},{"type":"assert-last-assigned-field-id","last-assigned-field-id":1},{"type":"assert-default-spec-id","default-spec-id":0},{"type":"assert-last-assigned-partition-id","last-assigned-partition-id":999}]
            """, Json(w =>
        {
            w.WriteStartArray();
            foreach (TableRequirement r in change.Requirements) RestUpdates.Requirement(w, r);
            w.WriteEndArray();
        }));
    }
}
