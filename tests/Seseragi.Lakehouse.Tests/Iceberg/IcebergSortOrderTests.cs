using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Evolution;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Table sort orders in the kernel, as Spark 4.1 + Iceberg 1.12 showed them (<c>WRITE ORDERED BY</c>, <c>WRITE
/// UNORDERED</c>, Java's <c>replaceSortOrder</c> and create with an order): ids (the next after the highest, an equal
/// order reused, nothing for the current one), the unsorted order, refusals, columns of the order kept from being
/// dropped, what a commit writes (metadata, REST updates and requirements), and the files compaction rewrites in a
/// sorted table.
/// </summary>
public sealed class IcebergSortOrderTests
{
    private static readonly IcebergPrimitive I = IcebergPrimitive.Int, L = IcebergPrimitive.Long, S = IcebergPrimitive.String;

    /// <summary>As the probe's table: id long (1), x int (2), s string (3), ts timestamptz (4), d date (5), st struct&lt;y int (8)&gt; (6), l list&lt;int&gt; (7; element 9).</summary>
    private static readonly IcebergStruct Columns = new([
        new(1, "id", false, L), new(2, "x", false, I), new(3, "s", false, S), new(4, "ts", false, IcebergPrimitive.TimestampTz),
        new(5, "d", false, IcebergPrimitive.Date), new(6, "st", false, new IcebergStruct([new(8, "y", false, I)])), new(7, "l", false, new IcebergList(9, false, I)),
    ]);

    private static SortField Asc(int source, string transform = "identity", bool nullsFirst = true) => new([source], MetadataParser.ParseTransform(transform), false, nullsFirst);

    private static SortField Desc(int source, string transform = "identity", bool nullsFirst = false) => new([source], MetadataParser.ParseTransform(transform), true, nullsFirst);

    private static TableMetadata Table(SortOrder[]? orders = null, int defaultOrder = 0) => new()
    {
        FormatVersion = 2, Location = "/t", LastUpdatedMs = 1, LastColumnId = 9, Schemas = [new IcebergSchema(0, Columns, [])], CurrentSchemaId = 0,
        Specs = [new PartitionSpec(0, [])], DefaultSpecId = 0, LastPartitionId = 999, Properties = new Dictionary<string, string>(),
        SortOrders = orders ?? [new SortOrder(0, [])], DefaultSortOrderId = defaultOrder,
    };

    private static NewSortField F(string column, string transform = "identity", bool descending = false, bool? nullsFirst = null) =>
        new(column, transform, descending, nullsFirst ?? !descending);

    private static TableChange? Order(TableMetadata m, params NewSortField[] fields) => TableEditor.Apply(m, [new TableEdit.SetSortOrder(fields)], "at /t");

    private static string Json(Action<Utf8JsonWriter> write)
    {
        using var stream = new MemoryStream();
        using (var w = new Utf8JsonWriter(stream)) write(w);
        return Encoding.UTF8.GetString(stream.ToArray());
    }

    private static string Updates(TableChange change, TableMetadata m) => Json(w =>
    {
        w.WriteStartArray();
        RestUpdates.Write(w, change.Updates, m);
        w.WriteEndArray();
    });

    private static string Requirements(TableChange change) => Json(w =>
    {
        w.WriteStartArray();
        foreach (TableRequirement r in change.Requirements) RestUpdates.Requirement(w, r);
        w.WriteEndArray();
    });

    private static string Refused(TableMetadata m, params TableEdit[] edits)
    {
        string message = Assert.Throws<IcebergException>(() => TableEditor.Apply(m, edits, "at /t")).Message;
        Assert.StartsWith("The table at /t was not changed: ", message);
        return message;
    }

    [Fact]
    public void A_first_order_is_order_1_and_the_REST_commit_is_the_one_Java_sends()
    {
        TableMetadata m = Table();
        TableChange change = Order(m, F("x", descending: true), F("s", "truncate[2]"))!;
        // Spark's WRITE ORDERED BY x DESC NULLS LAST, truncate(2, s) through the REST catalog (probe_rest), its distribution-mode property aside.
        Assert.Equal("""
            [{"action":"add-sort-order","sort-order":{"order-id":1,"fields":[{"transform":"identity","source-id":2,"direction":"desc","null-order":"nulls-last"},{"transform":"truncate[2]","source-id":3,"direction":"asc","null-order":"nulls-first"}]}},{"action":"set-default-sort-order","sort-order-id":-1}]
            """, Updates(change, m));
        Assert.Equal("""[{"type":"assert-default-sort-order-id","default-sort-order-id":0}]""", Requirements(change));
    }

    [Fact]
    public void A_new_order_gets_the_next_id_an_equal_one_is_made_default_again_and_the_default_one_changes_nothing()
    {
        SortOrder[] orders = [new(0, []), new(1, [Desc(2), Asc(3, "truncate[2]")]), new(2, [Asc(1)])];
        TableMetadata m = Table(orders, 2);
        // The probe's third and fourth statements: back to order 1, then order 2 again.
        TableChange back = Order(m, F("x", descending: true), F("s", "truncate[2]"))!;
        Assert.Equal("""[{"action":"set-default-sort-order","sort-order-id":1}]""", Updates(back, m));
        Assert.Equal("""[{"type":"assert-default-sort-order-id","default-sort-order-id":2}]""", Requirements(back));
        // WRITE ORDERED BY id while it is the order: no commit (Spark wrote no metadata; nulls first is ascending's default).
        Assert.Null(Order(m, F("id")));
        Assert.Null(Order(m, F("id", nullsFirst: true)));
        // Another null order is another order: the next id after the highest.
        TableChange other = Order(m, F("id", nullsFirst: false))!;
        SortOrder third = ((TableUpdate.AddSortOrder)other.Updates[0]).Order;
        Assert.Equal((3, false, false), (third.OrderId, third.Fields[0].Descending, third.Fields[0].NullsFirst));
        // Another direction is another order (Spark: x ASC NULLS FIRST is 1, x DESC NULLS FIRST a new one).
        TableMetadata ascending = Table([new(0, []), new(1, [Asc(2)])], 1);
        Assert.Equal(2, ((TableUpdate.AddSortOrder)Order(ascending, F("x", descending: true, nullsFirst: true))!.Updates[0]).Order.OrderId);
        // Ids after a gap: the highest decides (Java's reuseOrCreateNewSortOrderId).
        TableChange gap = Order(Table([new(0, []), new(5, [Asc(1)])], 5), F("x"))!;
        Assert.Equal(6, ((TableUpdate.AddSortOrder)gap.Updates[0]).Order.OrderId);
    }

    [Fact]
    public void Unsorted_is_order_0_added_when_a_table_made_with_an_order_lacks_it()
    {
        // Spark's WRITE UNORDERED on a table that has 0: only made default.
        TableMetadata spark = Table([new(0, []), new(1, [Asc(2)])], 1);
        TableChange unordered = Order(spark)!;
        Assert.Equal("""[{"action":"set-default-sort-order","sort-order-id":0}]""", Updates(unordered, spark));
        Assert.Null(Order(Table()));
        // Java's replaceSortOrder().commit() on a table created with an order (probe_rest): order 0 added.
        TableMetadata java = Table([new(1, [Desc(2)])], 1);
        TableChange added = Order(java)!;
        Assert.Equal("""[{"action":"add-sort-order","sort-order":{"order-id":0,"fields":[]}},{"action":"set-default-sort-order","sort-order-id":-1}]""",
            Updates(added, java));
        Assert.Equal("""[{"type":"assert-default-sort-order-id","default-sort-order-id":1}]""", Requirements(added));
    }

    [Fact]
    public void A_new_table_lists_its_order_only_as_Java_makes_one()
    {
        IcebergSchema schema = new(0, Columns, []);
        SortOrder order = new(1, SortOrders.Fields(schema, [F("x", descending: true), F("s", nullsFirst: false)], ""));
        using NativeBufferWriter created = MetadataJson.Create(new NewTableMetadata("u", "/t", schema, 9, new PartitionSpec(0, []), order,
            new Dictionary<string, string>(), 1));
        TableMetadata m = MetadataParser.Parse(created.WrittenSpan);
        // Java's create withSortOrder: sort-orders [order 1], default 1 (probe B).
        Assert.Equal(1, m.DefaultSortOrderId);
        SortOrder only = Assert.Single(m.SortOrders);
        Assert.Equal((1, true, false, false, false), (only.OrderId, only.Fields[0].Descending, only.Fields[0].NullsFirst, only.Fields[1].Descending, only.Fields[1].NullsFirst));
        using NativeBufferWriter unsorted = MetadataJson.Create(new NewTableMetadata("u", "/t", schema, 9, new PartitionSpec(0, []), new SortOrder(0, []),
            new Dictionary<string, string>(), 1));
        TableMetadata plain = MetadataParser.Parse(unsorted.WrittenSpan);
        Assert.Equal((0, 0), (plain.DefaultSortOrderId, Assert.Single(plain.SortOrders).OrderId));
    }

    [Fact]
    public void Orders_of_transforms_and_nested_fields_are_made_as_Spark_makes_them()
    {
        TableMetadata m = Table();
        SortOrder Added(params NewSortField[] fields) => ((TableUpdate.AddSortOrder)Order(m, fields)!.Updates[0]).Order;
        Assert.Equal(["year", "month", "day", "hour"], Added(F("ts", "year"), F("ts", "month"), F("ts", "day"), F("ts", "hour")).Fields.Select(static f => f.Transform.Text));
        Assert.Equal(["truncate[2]", "truncate[10]", "identity", "day"],
            Added(F("s", "truncate[2]"), F("id", "truncate[10]"), F("d"), F("d", "day")).Fields.Select(static f => f.Transform.Text));
        // A struct's field (st.y: source 8); the same column twice (Spark keeps both).
        Assert.Equal([8], Added(F("st.y")).Fields.Select(static f => f.SourceIds[0]));
        Assert.Equal([2, 2], Added(F("x"), F("x", descending: true)).Fields.Select(static f => f.SourceIds[0]));
    }

    [Fact]
    public void Orders_that_cannot_be_are_refused_with_the_reason()
    {
        TableMetadata m = Table();
        Assert.Contains("the column 'st' is a struct: a table is sorted by primitive columns", Refused(m, new TableEdit.SetSortOrder([F("st")])));
        Assert.Contains("the column 'l' is a list", Refused(m, new TableEdit.SetSortOrder([F("l")])));
        Assert.Contains("the sort column 'nope' is not a column of the table", Refused(m, new TableEdit.SetSortOrder([F("nope")])));
        // Names are exact: Spark's SQL resolves X to x, the kernel (like Java's API) does not.
        Assert.Contains("the sort column 'X' is not a column", Refused(m, new TableEdit.SetSortOrder([F("X")])));
        Assert.Contains("the transform hour does not apply to the column 'd' of type date", Refused(m, new TableEdit.SetSortOrder([F("d", "hour")])));
        Assert.Contains("the transform truncate[2] does not apply to the column 'ts'", Refused(m, new TableEdit.SetSortOrder([F("ts", "truncate[2]")])));
        Assert.Contains("'bucket[0]' is not a sort transform: use identity, bucket[N]", Refused(m, new TableEdit.SetSortOrder([F("id", "bucket[0]")])));
        Assert.Contains("'void' is not a sort transform", Refused(m, new TableEdit.SetSortOrder([F("id", "void")])));
        Assert.Contains("'zorder' is not a sort transform", Refused(m, new TableEdit.SetSortOrder([F("id", "zorder")])));
    }

    [Fact]
    public void A_column_of_the_default_order_is_not_dropped_others_are()
    {
        // Spark: DROP COLUMN s2 refused while order 11 (id, s) is default; once x's order is default, id (in orders 6, 11) drops.
        TableMetadata m = Table([new(0, []), new(1, [Asc(2)]), new(2, [Asc(1), Asc(3)])], 2);
        Assert.Contains("The column 's' is sorted by in the table's sort order (identity)",
            Refused(m, new TableEdit.DropColumn("s")));
        Assert.NotNull(TableEditor.Apply(m with { DefaultSortOrderId = 1 }, [new TableEdit.DropColumn("id")], "at /t"));
        // A nested source keeps its struct.
        Assert.Contains("The column 'st' is sorted by", Refused(Table([new(0, []), new(1, [Asc(8)])], 1), new TableEdit.DropColumn("st")));
        // In one change: the order set first holds; another order set first frees the column; a column added is sorted by.
        Assert.Contains("The column 'x' is sorted by", Refused(Table(), new TableEdit.SetSortOrder([F("x")]), new TableEdit.DropColumn("x")));
        TableChange freed = TableEditor.Apply(m, [new TableEdit.SetSortOrder([F("x")]), new TableEdit.DropColumn("s")], "at /t")!;
        Assert.Contains(freed.Updates, static u => u is TableUpdate.SetDefaultSortOrder { OrderId: 1 });
        TableChange added = TableEditor.Apply(Table(), [new TableEdit.AddColumn("z", L), new TableEdit.SetSortOrder([F("z", descending: true)])], "at /t")!;
        Assert.Equal(10, ((TableUpdate.AddSortOrder)added.Updates.Single(static u => u is TableUpdate.AddSortOrder)).Order.Fields[0].SourceIds[0]);
        // A rename keeps the order (by field id): nothing about it is committed.
        TableChange renamed = TableEditor.Apply(m, [new TableEdit.RenameColumn("s", "s2")], "at /t")!;
        Assert.DoesNotContain(renamed.Updates, static u => u is TableUpdate.AddSortOrder or TableUpdate.SetDefaultSortOrder);
    }

    [Fact]
    public void A_commit_writes_the_orders_it_adds_and_the_default_it_sets()
    {
        IcebergSchema schema = new(0, Columns, []);
        using NativeBufferWriter created = MetadataJson.Create(new NewTableMetadata("u", "/t", schema, 9, new PartitionSpec(0, []), new SortOrder(0, []),
            new Dictionary<string, string>(), 1));
        TableMetadata m = MetadataParser.Parse(created.WrittenSpan);
        TableChange change = Order(m, F("x", descending: true))!;
        using NativeBufferWriter json = MetadataJson.Commit(created.WrittenSpan, new MetadataCommit(change, "/t/metadata/v1.metadata.json", 1, 2), 10);
        TableMetadata after = MetadataParser.Parse(json.WrittenSpan);
        Assert.Equal((1, 2), (after.DefaultSortOrderId, after.SortOrders.Count));
        Assert.Equal([(2, "identity", true, false)], SortOrders.Default(after).Fields.Select(static f => (f.SourceIds[0], f.Transform.Text, f.Descending, f.NullsFirst)));
        // Made default again by id only.
        TableChange back = Order(after)!;
        using NativeBufferWriter again = MetadataJson.Commit(json.WrittenSpan, new MetadataCommit(back, "/t/metadata/v2.metadata.json", 2, 3), 10);
        TableMetadata reverted = MetadataParser.Parse(again.WrittenSpan);
        Assert.Equal((0, 2), (reverted.DefaultSortOrderId, reverted.SortOrders.Count));
        // Metadata without the members (older writers): both written.
        ReadOnlySpan<byte> bare = """{"format-version":2,"table-uuid":"u","location":"/t","last-sequence-number":0,"last-updated-ms":1,"last-column-id":1,"current-schema-id":0,"schemas":[{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}],"default-spec-id":0,"partition-specs":[{"spec-id":0,"fields":[]}],"last-partition-id":999,"properties":{},"current-snapshot-id":-1,"refs":{},"snapshots":[],"snapshot-log":[],"metadata-log":[]}"""u8;
        TableMetadata old = MetadataParser.Parse(bare);
        TableChange first = Order(old, F("id"))!;
        using NativeBufferWriter filled = MetadataJson.Commit(bare, new MetadataCommit(first, "/t/metadata/v1.metadata.json", 1, 2), 10);
        TableMetadata now = MetadataParser.Parse(filled.WrittenSpan);
        Assert.Equal((1, 1), (now.DefaultSortOrderId, Assert.Single(now.SortOrders).OrderId));
        // Unsorted, on metadata that lists no order: order 0 is written (its default id names none yet).
        Assert.Empty(old.SortOrders);
        TableChange unsorted = Order(old)!;
        using NativeBufferWriter listed = MetadataJson.Commit(bare, new MetadataCommit(unsorted, "/t/metadata/v1.metadata.json", 1, 2), 10);
        TableMetadata zero = MetadataParser.Parse(listed.WrittenSpan);
        Assert.Equal((0, 0), (zero.DefaultSortOrderId, Assert.Single(zero.SortOrders).OrderId));
    }

    [Fact]
    public void Writers_apply_orders_of_identity_bucket_truncate_and_time_transforms_only()
    {
        IcebergSchema schema = new(0, Columns, []);
        Assert.True(SortOrders.Applies(new SortOrder(1, [Desc(2), Asc(3, "truncate[2]"), Asc(4, "hour"), Asc(5, "day"), Asc(8)]), schema));
        Assert.False(SortOrders.Applies(new SortOrder(0, []), schema));
        Assert.True(SortOrders.Applies(new SortOrder(1, [Asc(2), Asc(1, "bucket[4]"), Desc(3, "bucket[16]")]), schema));
        Assert.False(SortOrders.Applies(new SortOrder(1, [Asc(1, "zorder")]), schema));
        // A source gone, inside a list, or not primitive.
        Assert.False(SortOrders.Applies(new SortOrder(1, [Asc(42)]), schema));
        Assert.False(SortOrders.Applies(new SortOrder(1, [Asc(9)]), schema));
        Assert.False(SortOrders.Applies(new SortOrder(1, [Asc(6)]), schema));
    }

    // ------------------------------------------------------------------ compaction of a sorted table

    private const long Target = 1_000_000;

    private static ContentFile Data(string name, long size, int? sortOrderId) => new()
    {
        Status = EntryStatus.Existing, DataSequenceNumber = 1, FileSequenceNumber = 1, Content = FileContent.Data, FilePath = $"/t/data/{name}",
        FileFormat = "PARQUET", SpecId = 0, Partition = [], RecordCount = 10, FileSizeInBytes = size, SortOrderId = sortOrderId,
    };

    private static string[][] Groups(TableMetadata m, params ContentFile[] files) =>
        [.. RewriteDataFiles.Plan(m, [.. files.Select(static f => new ScanTask(f, [], null, []))], Target)
            .Select(static g => g.Tasks.Select(static t => Path.GetFileName(t.File.FilePath)).ToArray())];

    [Fact]
    public void Compaction_of_a_sorted_table_rewrites_the_files_not_written_in_its_order()
    {
        TableMetadata sorted = Table([new(0, []), new(1, [Asc(2)]), new(2, [Desc(2)])], 2);
        // Good sizes: rewritten only when not in the table's order (another's, unsorted, none), each alone if need be.
        Assert.Equal([["other", "unsorted", "none"]], Groups(sorted, Data("ok", Target, 2), Data("other", Target, 1), Data("unsorted", Target, 0),
            Data("none", Target, null)));
        Assert.Equal([["lone"]], Groups(sorted, Data("ok", Target, 2), Data("lone", Target, 0)));
        Assert.Empty(Groups(sorted, Data("ok", Target, 2), Data("ok2", Target * 3 / 2, 2)));
        // Small files of the order: Spark's rules (five, or more than the target).
        Assert.Empty(Groups(sorted, Data("a", 100, 2), Data("b", 100, 2)));
        // Unsorted tables, and orders writers do not apply (an unknown transform): sizes alone.
        Assert.Empty(Groups(Table(), Data("a", Target, 0), Data("b", Target, null)));
        Assert.Empty(Groups(Table([new(0, []), new(1, [Asc(1, "zorder")])], 1), Data("a", Target, 0)));
        // A bucket order is applied: a file not written in it is rewritten.
        Assert.Equal([["a"]], Groups(Table([new(0, []), new(1, [Asc(1, "bucket[4]")])], 1), Data("a", Target, 0)));
    }
}
