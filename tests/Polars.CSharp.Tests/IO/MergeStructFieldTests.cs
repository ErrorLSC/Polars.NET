using System.Text;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// Merges (Iceberg and Delta) whose source structs have the table's struct fields in another order, lack some or have
/// more: reordered by name; refused without schema evolution (as Spark refuses them: CANNOT_FIND_DATA,
/// DELTA_UPDATE_SCHEMA_MISMATCH_EXPRESSION); with <c>canEvolve</c> and whole rows, as Delta's <c>MERGE WITH SCHEMA
/// EVOLUTION</c>: an updated row keeps its value of a field the source lacks, an inserted row gets its write default
/// (Iceberg) or null; a source's extra field is added. Structs inside lists and maps alike, but there a field the source
/// lacks gets its write default (Iceberg) or null in updated rows too. (Against Spark: the integration tests.)
/// </summary>
public class MergeStructFieldTests
{
    private sealed record Inner(int a, string b);

    private sealed record Row(long id, Inner st);

    private sealed record OnlyA(int a);

    private sealed record SourceA(long id, OnlyA st);

    private sealed record Reordered(string b, int a);

    private sealed record SourceReordered(long id, Reordered st);

    private sealed record WithC(int a, string c);

    private sealed record SourceC(long id, WithC st);

    private sealed record Wider(int a, string b, string c);

    private sealed record SourceWider(long id, Wider st);

    private sealed record Element(int p, int q);

    private sealed record WithList(long id, List<Element> l);

    private sealed record ElementP(int p);

    private sealed record SourceList(long id, List<ElementP> l);

    private sealed record ElementQP(int q, int p);

    private sealed record ElementPQR(int p, int q, int r);

    private sealed record SourceListReordered(long id, List<ElementQP> l);

    private sealed record SourceListWider(long id, List<ElementPQR> l);

    private sealed record WithMap(long id, Dictionary<string, Element> m);

    private sealed record SourceMapReordered(long id, Dictionary<string, ElementQP> m);

    private sealed record SourceMap(long id, Dictionary<string, ElementP> m);

    private sealed record SourceMapWider(long id, Dictionary<string, ElementPQR> m);

    private sealed record Outer(int a, string b, List<Element> l);

    private sealed record WithOuter(long id, Outer st);

    private sealed record OuterLacking(int a, List<ElementP> l);

    private sealed record SourceOuter(long id, OuterLacking st);

    private sealed record Key(int x, int y);

    private sealed record KeyYX(int y, int x);

    private sealed record KeyX(int x);

    private sealed record Entry<K>(K key, int value);

    private sealed record WithEntries<K>(long id, List<Entry<K>> e);

    /// <summary>A format's table at a path: made with (1, {1, x}), merged into, read.</summary>
    public abstract class Format
    {
        public abstract string Make(string dir);
        public void Create<T>(string table, IEnumerable<T> rows)
        {
            using DataFrame frame = DataFrame.From(rows);
            Create(table, frame);
        }

        public abstract void Create(string table, DataFrame frame);

        /// <summary>Sets a field's write default (Iceberg; Delta has none).</summary>
        public abstract void SetDefault(string table, string field, object value);

        public void Merge<T>(string table, IEnumerable<T> rows, bool canEvolve, bool assign = false, string column = "st")
        {
            using DataFrame source = DataFrame.From(rows);
            Merge(table, source, canEvolve, assign, column);
        }

        public abstract void Merge(string table, DataFrame source, bool canEvolve, bool assign = false, string column = "st");

        /// <summary>A merge of the given clauses' assignments: matched rows updated, others inserted, target rows no source row matches updated.</summary>
        public abstract void MergeSets(string table, DataFrame source, bool canEvolve, Action<MergeSetterBuilder> update = null, Action<MergeSetterBuilder> insert = null,
            Action<MergeSetterBuilder> bySource = null);

        /// <summary>A merge that only deletes the matched rows.</summary>
        public abstract void MergeDelete(string table, DataFrame source, bool canEvolve);

        public string[] Columns(string table)
        {
            using DataFrame read = Read(table);
            return [.. read.Columns];
        }
        public abstract Type Refusal { get; }
        public abstract string InsertedB { get; }

        /// <summary>A field the source's structs inside a list or map lack, with evolution: its write default 7 (Iceberg), else null.</summary>
        public abstract string MissingQ { get; }

        public string[] Rows(string table)
        {
            using DataFrame read = Read(table);
            using DataFrame sorted = read.Sort(Col("id"));
            return Lines(sorted);
        }

        /// <summary>The rows of a table of a map column <c>m</c>, as its entries (JSON objects cannot hold maps of struct keys).</summary>
        public string[] EntryRows(string table)
        {
            using DataFrame read = Read(table);
            using DataFrame sorted = read.Sort(Col("id"));
            using DataFrame entries = sorted.Select(Col("id"), Col("m").MapOps.Entries().Alias("m"));
            return Lines(entries);
        }

        private static string[] Lines(DataFrame frame) =>
            Encoding.UTF8.GetString(frame.WriteJsonMemory(JsonFormat.JsonLines)).Split('\n', StringSplitOptions.RemoveEmptyEntries);

        protected abstract DataFrame Read(string table);
    }

    private sealed class IcebergFormat : Format
    {
        public override string Make(string dir)
        {
            string table = Path.Combine(dir, "t");
            using DataFrame rows = DataFrame.From<Row>([new(1, new(1, "x"))]);
            rows.WriteIceberg(table, properties: new Dictionary<string, string> { ["format-version"] = "3" });
            Iceberg.SetColumnDefault(table, "st.b", "dd");
            return table;
        }

        public override void Create(string table, DataFrame frame) =>
            frame.WriteIceberg(table, properties: new Dictionary<string, string> { ["format-version"] = "3" });

        public override void SetDefault(string table, string field, object value) => Iceberg.SetColumnDefault(table, field, value);

        public override void Merge(string table, DataFrame source, bool canEvolve, bool assign = false, string column = "st")
        {
            var merge = source.MergeIceberg(table, ["id"], canEvolve: canEvolve);
            (assign ? merge.WhenMatchedUpdate(set: s => s.Set(column, m => m.Source(column))) : merge.WhenMatchedUpdate().WhenNotMatchedInsert()).Execute();
        }

        public override void MergeSets(string table, DataFrame source, bool canEvolve, Action<MergeSetterBuilder> update = null, Action<MergeSetterBuilder> insert = null,
            Action<MergeSetterBuilder> bySource = null)
        {
            var merge = source.MergeIceberg(table, ["id"], canEvolve: canEvolve);
            if (update is not null) merge = merge.WhenMatchedUpdate(set: update);
            if (insert is not null) merge = merge.WhenNotMatchedInsert(set: insert);
            if (bySource is not null) merge = merge.WhenNotMatchedBySourceUpdate(bySource);
            merge.Execute();
        }

        public override void MergeDelete(string table, DataFrame source, bool canEvolve) =>
            source.MergeIceberg(table, ["id"], canEvolve: canEvolve).WhenMatchedDelete().Execute();

        public override Type Refusal => typeof(IcebergException);
        public override string InsertedB => "\"dd\"";
        public override string MissingQ => "7";
        protected override DataFrame Read(string table) => DataFrame.ReadIceberg(table);
        public override string ToString() => "iceberg";
    }

    private sealed class DeltaFormat : Format
    {
        public override string Make(string dir)
        {
            string table = Path.Combine(dir, "t");
            using DataFrame rows = DataFrame.From<Row>([new(1, new(1, "x"))]);
            rows.WriteDelta(table);
            return table;
        }

        public override void Create(string table, DataFrame frame) => frame.WriteDelta(table);

        public override void SetDefault(string table, string field, object value)
        {
        }

        public override void Merge(string table, DataFrame source, bool canEvolve, bool assign = false, string column = "st")
        {
            var merge = source.MergeDeltaOrdered(table, ["id"], canEvolve: canEvolve);
            (assign ? merge.WhenMatchedUpdate(set: s => s.Set(column, m => m.Source(column))) : merge.WhenMatchedUpdate().WhenNotMatchedInsert()).Execute();
        }

        public override void MergeSets(string table, DataFrame source, bool canEvolve, Action<MergeSetterBuilder> update = null, Action<MergeSetterBuilder> insert = null,
            Action<MergeSetterBuilder> bySource = null)
        {
            var merge = source.MergeDeltaOrdered(table, ["id"], canEvolve: canEvolve);
            if (update is not null) merge = merge.WhenMatchedUpdate(set: update);
            if (insert is not null) merge = merge.WhenNotMatchedInsert(set: insert);
            if (bySource is not null) merge = merge.WhenNotMatchedBySourceUpdate(bySource);
            merge.Execute();
        }

        public override void MergeDelete(string table, DataFrame source, bool canEvolve) =>
            source.MergeDeltaOrdered(table, ["id"], canEvolve: canEvolve).WhenMatchedDelete().Execute();

        public override Type Refusal => typeof(DeltaException);
        public override string InsertedB => "null";
        public override string MissingQ => "null";
        protected override DataFrame Read(string table) => DataFrame.ReadDelta(table);
        public override string ToString() => "delta";
    }

    public static TheoryData<Format> Formats => new() { new IcebergFormat(), new DeltaFormat() };

    [Theory]
    [MemberData(nameof(Formats))]
    public void Struct_fields_in_another_order_are_taken_by_name(Format format)
    {
        using var dir = new TempDirectory("merge-struct-");
        string table = format.Make(dir.Path);
        format.Merge(table, [new SourceReordered(1, new("y", 10)), new SourceReordered(2, new("z", 20))], canEvolve: false);
        Assert.Equal(["""{"id":1,"st":{"a":10,"b":"y"}}""", """{"id":2,"st":{"a":20,"b":"z"}}"""], format.Rows(table));
    }

    [Theory]
    [MemberData(nameof(Formats))]
    public void A_source_struct_lacking_a_field_or_having_more_is_refused_without_evolution(Format format)
    {
        using var dir = new TempDirectory("merge-struct-");
        string table = format.Make(dir.Path);
        Exception lacking = Assert.Throws(format.Refusal, () => format.Merge(table, [new SourceA(1, new(10))], canEvolve: false));
        Assert.Equal("The merge's source column for the column 'st' lacks the struct field 'st.b' of the table: give the field (null where it has no value), "
                     + "or merge with canEvolve, which keeps an updated row's value of the field and writes an inserted row's default (or null).", lacking.Message);
        Exception assigned = Assert.Throws(format.Refusal, () => format.Merge(table, [new SourceA(1, new(10))], canEvolve: false, assign: true));
        Assert.Equal("The merge's assignment for the column 'st' lacks the struct field 'st.b' of the table: give the field (null where it has no value), "
                     + "or merge with canEvolve, which writes the field's default (or null).", assigned.Message);
        Exception wider = Assert.Throws(format.Refusal, () => format.Merge(table, [new SourceWider(1, new(10, "y", "w"))], canEvolve: false));
        // Delta refuses it by its schema check (as its writes do), naming the field too.
        Assert.Equal(format is DeltaFormat
                ? "Schema mismatch: the source has columns the table does not: st.c. Allow schema evolution to add them."
                : "The merge's source column for the column 'st' has the struct field 'st.c', which the table lacks: merge with canEvolve to add it, or leave the field out.",
            wider.Message);
        Assert.Equal(["""{"id":1,"st":{"a":1,"b":"x"}}"""], format.Rows(table));
    }

    [Theory]
    [MemberData(nameof(Formats))]
    public void With_evolution_an_updated_row_keeps_the_field_the_source_lacks_and_an_inserted_row_gets_its_default(Format format)
    {
        using var dir = new TempDirectory("merge-struct-");
        string table = format.Make(dir.Path);
        format.Merge(table, [new SourceA(1, new(10)), new SourceA(2, new(20)), new SourceA(3, null)], canEvolve: true);
        Assert.Equal(["""{"id":1,"st":{"a":10,"b":"x"}}""", $$$"""{"id":2,"st":{"a":20,"b":{{{format.InsertedB}}}}}""", """{"id":3,"st":null}"""], format.Rows(table));
        // A field the source adds is added to the table; the one it lacks kept or defaulted alike.
        format.Merge(table, [new SourceC(1, new(11, "c1")), new SourceC(4, new(40, "c4"))], canEvolve: true);
        Assert.Equal(
        [
            """{"id":1,"st":{"a":11,"b":"x","c":"c1"}}""", $$$"""{"id":2,"st":{"a":20,"b":{{{format.InsertedB}}},"c":null}}""", """{"id":3,"st":null}""",
            $$$"""{"id":4,"st":{"a":40,"b":{{{format.InsertedB}}},"c":"c4"}}""",
        ], format.Rows(table));
    }

    [Theory]
    [MemberData(nameof(Formats))]
    public void Structs_inside_lists_and_maps_in_another_order_are_taken_by_name(Format format)
    {
        using var dir = new TempDirectory("merge-struct-");
        string list = Path.Combine(dir.Path, "l"), map = Path.Combine(dir.Path, "m");
        format.Create<WithList>(list, [new(1, [new(1, 2), new(3, 4)]), new(5, [new(5, 6)])]);
        format.Merge<SourceListReordered>(list,
            [new(1, [new(20, 10), null]), new(2, [new(40, 30)]), new(3, null), new(4, []), new(5, null)], canEvolve: false, column: "l");
        Assert.Equal(
        [
            """{"id":1,"l":[{"p":10,"q":20},null]}""", """{"id":2,"l":[{"p":30,"q":40}]}""", """{"id":3,"l":null}""", """{"id":4,"l":[]}""",
            """{"id":5,"l":null}""",
        ], format.Rows(list));
        // Explicit assignments alike.
        format.Merge<SourceListReordered>(list, [new(4, [new(80, 70)])], canEvolve: false, assign: true, column: "l");
        Assert.Equal("""{"id":4,"l":[{"p":70,"q":80}]}""", format.Rows(list)[3]);

        format.Create<WithMap>(map, [new(1, new() { ["k"] = new(1, 2) })]);
        format.Merge<SourceMapReordered>(map, [new(1, new() { ["k"] = new(20, 10), ["j"] = null }), new(2, null), new(3, [])], canEvolve: false, column: "m");
        Assert.Equal(["""{"id":1,"m":{"k":{"p":10,"q":20},"j":null}}""", """{"id":2,"m":null}""", """{"id":3,"m":{}}"""], format.Rows(map));
    }

    [Theory]
    [MemberData(nameof(Formats))]
    public void Structs_inside_lists_and_maps_lacking_a_field_or_having_more_are_refused_without_evolution(Format format)
    {
        using var dir = new TempDirectory("merge-struct-");
        string list = Path.Combine(dir.Path, "l"), map = Path.Combine(dir.Path, "m");
        format.Create<WithList>(list, [new(1, [new(1, 2)])]);
        format.Create<WithMap>(map, [new(1, new() { ["k"] = new(1, 2) })]);
        Exception lacking = Assert.Throws(format.Refusal, () => format.Merge<SourceList>(list, [new(1, [new(5)])], canEvolve: false, column: "l"));
        Assert.Equal("The merge's source column for the column 'l' lacks the struct field 'l[].q' of the table: give the field (null where it has no value), "
                     + "or merge with canEvolve, which writes the field's default (or null) inside lists and maps, in updated rows too.", lacking.Message);
        Exception inMap = Assert.Throws(format.Refusal, () => format.Merge<SourceMap>(map, [new(1, new() { ["k"] = new(5) })], canEvolve: false, column: "m"));
        Assert.Equal("The merge's source column for the column 'm' lacks the struct field 'm.value.q' of the table: give the field (null where it has no value), "
                     + "or merge with canEvolve, which writes the field's default (or null) inside lists and maps, in updated rows too.", inMap.Message);
        Exception assigned = Assert.Throws(format.Refusal, () => format.Merge<SourceList>(list, [new(1, [new(5)])], canEvolve: false, assign: true, column: "l"));
        Assert.Equal("The merge's assignment for the column 'l' lacks the struct field 'l[].q' of the table: give the field (null where it has no value), "
                     + "or merge with canEvolve, which writes the field's default (or null) inside lists and maps, in updated rows too.", assigned.Message);
        Exception wider = Assert.Throws(format.Refusal, () => format.Merge<SourceListWider>(list, [new(1, [new(5, 6, 7)])], canEvolve: false, column: "l"));
        Assert.Equal(format is DeltaFormat
                ? "Schema mismatch: the source has columns the table does not: l.element.r. Allow schema evolution to add them."
                : "The merge's source column for the column 'l' has the struct field 'l[].r', which the table lacks: merge with canEvolve to add it, or leave the field out.",
            wider.Message);
        Assert.Equal(["""{"id":1,"l":[{"p":1,"q":2}]}"""], format.Rows(list));
    }

    [Theory]
    [MemberData(nameof(Formats))]
    public void With_evolution_structs_inside_lists_get_the_default_of_a_field_they_lack_and_add_the_fields_they_have_more(Format format)
    {
        using var dir = new TempDirectory("merge-struct-");
        string list = Path.Combine(dir.Path, "l");
        format.Create<WithList>(list, [new(1, [new(1, 2)]), new(2, [new(3, 4)])]);
        format.SetDefault(list, "l.element.q", 7);
        // No element of the table row corresponds to the source's: an updated row's elements get the default too.
        format.Merge<SourceList>(list, [new(1, [new(10), null]), new(3, [new(30)]), new(4, null)], canEvolve: true, column: "l");
        string q = format.MissingQ;
        Assert.Equal(
        [
            $$$"""{"id":1,"l":[{"p":10,"q":{{{q}}}},null]}""", """{"id":2,"l":[{"p":3,"q":4}]}""", $$$"""{"id":3,"l":[{"p":30,"q":{{{q}}}}]}""",
            """{"id":4,"l":null}""",
        ], format.Rows(list));
        // A field the elements have more is added: the table's other elements get null.
        format.Merge<SourceListWider>(list, [new(2, [new(5, 6, 7)]), new(5, [new(50, 51, 52)])], canEvolve: true, column: "l");
        Assert.Equal(
        [
            $$$"""{"id":1,"l":[{"p":10,"q":{{{q}}},"r":null},null]}""", """{"id":2,"l":[{"p":5,"q":6,"r":7}]}""",
            $$$"""{"id":3,"l":[{"p":30,"q":{{{q}}},"r":null}]}""", """{"id":4,"l":null}""", """{"id":5,"l":[{"p":50,"q":51,"r":52}]}""",
        ], format.Rows(list));
    }

    [Theory]
    [MemberData(nameof(Formats))]
    public void With_evolution_structs_inside_maps_get_the_default_of_a_field_they_lack_and_add_the_fields_they_have_more(Format format)
    {
        using var dir = new TempDirectory("merge-struct-");
        string map = Path.Combine(dir.Path, "m");
        format.Create<WithMap>(map, [new(1, new() { ["k"] = new(1, 2) }), new(2, new() { ["k"] = new(3, 4) })]);
        format.SetDefault(map, "m.value.q", 7);
        format.Merge<SourceMap>(map, [new(1, new() { ["k"] = new(10), ["j"] = null }), new(3, null)], canEvolve: true, column: "m");
        string q = format.MissingQ;
        Assert.Equal(
            [$$$"""{"id":1,"m":{"k":{"p":10,"q":{{{q}}}},"j":null}}""", """{"id":2,"m":{"k":{"p":3,"q":4}}}""", """{"id":3,"m":null}"""],
            format.Rows(map));
        format.Merge<SourceMapWider>(map, [new(2, new() { ["k"] = new(5, 6, 7) })], canEvolve: true, column: "m");
        Assert.Equal(
            [$$$"""{"id":1,"m":{"k":{"p":10,"q":{{{q}}},"r":null},"j":null}}""", """{"id":2,"m":{"k":{"p":5,"q":6,"r":7}}}""", """{"id":3,"m":null}"""],
            format.Rows(map));
    }

    [Theory]
    [MemberData(nameof(Formats))]
    public void With_evolution_a_struct_keeps_the_updated_rows_field_but_a_list_inside_it_gets_the_default(Format format)
    {
        // As Delta's Spark: per level, the struct's own field kept, its list's elements' field the default (or null).
        using var dir = new TempDirectory("merge-struct-");
        string table = Path.Combine(dir.Path, "t");
        format.Create<WithOuter>(table, [new(1, new(1, "x", [new(1, 2)]))]);
        format.SetDefault(table, "st.b", "dd");
        format.SetDefault(table, "st.l.element.q", 7);
        format.Merge<SourceOuter>(table, [new(1, new(10, [new(5)])), new(2, new(20, [new(6)]))], canEvolve: true);
        string q = format.MissingQ;
        Assert.Equal(
        [
            $$$"""{"id":1,"st":{"a":10,"b":"x","l":[{"p":5,"q":{{{q}}}}]}}""",
            $$$"""{"id":2,"st":{"a":20,"b":{{{format.InsertedB}}},"l":[{"p":6,"q":{{{q}}}}]}}""",
        ], format.Rows(table));
    }

    [Theory]
    [MemberData(nameof(Formats))]
    public void A_fixed_size_list_of_structs_in_another_order_is_taken_by_name(Format format)
    {
        using var dir = new TempDirectory("merge-struct-");
        string list = Path.Combine(dir.Path, "l");
        format.Create<WithList>(list, [new(1, [new(1, 2)])]);
        using DataFrame rows = DataFrame.From<SourceListReordered>([new(1, [new(20, 10)]), new(2, [new(40, 30)])]);
        using DataFrame source = rows.WithColumns(Col("l").List.ToArray(1).Alias("l"));
        format.Merge(list, source, canEvolve: false, column: "l");
        Assert.Equal(["""{"id":1,"l":[{"p":10,"q":20}]}""", """{"id":2,"l":[{"p":30,"q":40}]}"""], format.Rows(list));
    }

    /// <summary>A frame of maps with struct keys, from lists of entries.</summary>
    private static DataFrame Maps<K>(IEnumerable<WithEntries<K>> rows)
    {
        using DataFrame entries = DataFrame.From(rows);
        return entries.Select(Col("id"), Col("e").List.ToMap().Alias("m"));
    }

    [Theory]
    [MemberData(nameof(Formats))]
    public void Struct_keys_of_maps_are_taken_by_name_and_with_evolution_a_field_they_lack_is_null(Format format)
    {
        using var dir = new TempDirectory("merge-struct-");
        string map = Path.Combine(dir.Path, "m");
        using (DataFrame table = Maps<Key>([new(1, [new(new(1, 2), 5)]), new(3, [new(new(5, 6), 9)])])) format.Create(map, table);
        using (DataFrame source = Maps<KeyYX>([new(1, [new(new(20, 10), 6)]), new(2, [new(new(40, 30), 7)])])) format.Merge(map, source, canEvolve: false, column: "m");
        string[] reordered = format.EntryRows(map);
        // A map key's fields take no default (Java's UpdateSchema: "Cannot alter map keys"): a field a key lacks is null.
        if (format is IcebergFormat)
            Assert.EndsWith("'m.key.y' is a field of a map's key: keys do not change, so it takes no default value.",
                Assert.Throws<IcebergException>(() => format.SetDefault(map, "m.key.y", 8)).Message);
        using (DataFrame source = Maps<KeyX>([new(3, [new(new(50), 10)])])) format.Merge(map, source, canEvolve: true, column: "m");
        string[] lacking = format.EntryRows(map);
        Assert.Equal(["""{"id":1,"m":[{"key":{"x":10,"y":20},"value":6}]}""", """{"id":2,"m":[{"key":{"x":30,"y":40},"value":7}]}""",
                      """{"id":3,"m":[{"key":{"x":5,"y":6},"value":9}]}"""], reordered);
        Assert.Equal("""{"id":3,"m":[{"key":{"x":50,"y":null},"value":10}]}""", lacking[2]);
    }

    private sealed record SourceRow(long id, Inner st, Wider other, long x, string z);

    [Theory]
    [MemberData(nameof(Formats))]
    public void With_evolution_an_assigned_struct_lacking_a_field_gets_its_default_in_every_clause(Format format)
    {
        // As Delta Spark's MERGE WITH SCHEMA EVOLUTION: an assignment gives the whole struct, so an updated row keeps nothing of its own.
        using var dir = new TempDirectory("merge-struct-");
        string table = Path.Combine(dir.Path, "t");
        format.Create<Row>(table, [new(1, new(1, "x")), new(3, new(3, "w"))]);
        format.SetDefault(table, "st.b", "dd");
        using DataFrame source = DataFrame.From<SourceA>([new(1, new(10)), new(2, new(20))]);
        format.MergeSets(table, source, canEvolve: true,
            update: static s => s.Set("st", m => m.Source("st")),
            insert: static s => s.Set("id", m => m.Source("id")).Set("st", m => m.Source("st")),
            bySource: static s => s.Set("st", Struct(Lit(99).Alias("a"))));
        string b = format.InsertedB;
        Assert.Equal(
            [$$$"""{"id":1,"st":{"a":10,"b":{{{b}}}}}""", $$$"""{"id":2,"st":{"a":20,"b":{{{b}}}}}""", $$$"""{"id":3,"st":{"a":99,"b":{{{b}}}}}"""],
            format.Rows(table));
    }

    [Theory]
    [MemberData(nameof(Formats))]
    public void With_evolution_the_source_columns_assignments_name_evolve_the_schema_and_no_others(Format format)
    {
        // As Delta Spark's MERGE WITH SCHEMA EVOLUTION: without a clause of whole rows only the source columns an update's or
        // an insert's assignments name are added (or their struct fields merged).
        using var dir = new TempDirectory("merge-struct-");
        string table = format.Make(dir.Path);
        using DataFrame source = DataFrame.From<SourceRow>([new(1, new(10, "S"), new(11, "O", "c1"), 100, "z1"), new(2, new(20, "T"), new(21, "P", "c2"), 200, "z2")]);
        format.MergeSets(table, source, canEvolve: true, update: static s => s.Set("st", m => m.Source("st")));
        Assert.Equal(["id", "st"], format.Columns(table));

        format.MergeSets(table, source, canEvolve: true, update: static s => s.Set("z", m => m.Source("z")));
        Assert.Equal(["id", "st", "z"], format.Columns(table));
        Assert.Equal(["""{"id":1,"st":{"a":10,"b":"S"},"z":"z1"}"""], format.Rows(table));

        // A value of another column is cast to the type of the source's column of the column's name.
        format.MergeSets(table, source, canEvolve: true, update: static s => s.Set("z", m => m.Source("x")));
        Assert.Equal(["""{"id":1,"st":{"a":10,"b":"S"},"z":"100"}"""], format.Rows(table));

        // Rows no source row matches add no column; a struct of another source column adds none of its fields.
        Exception bySource = Assert.Throws(format.Refusal, () => format.MergeSets(table, source, canEvolve: true, bySource: static s => s.Set("x", Lit(5L))));
        Assert.Contains("has no column 'x' to set", bySource.Message);
        Exception other = Assert.Throws(format.Refusal, () => format.MergeSets(table, source, canEvolve: true, update: static s => s.Set("st", m => m.Source("other"))));
        Assert.Equal("The merge's assignment for the column 'st' has the struct field 'st.c', which the table lacks: a merge adds struct fields from the source's "
                     + "column 'st' only; leave the field out.", other.Message);

        // The source's column of the column's name: its fields are added (null in the other rows).
        using DataFrame wider = DataFrame.From<SourceWider>([new(1, new(12, "U", "c3")), new(2, new(22, "V", "c4"))]);
        format.MergeSets(table, wider, canEvolve: true, insert: static s => s.Set("id", m => m.Source("id")).Set("st", m => m.Source("st")));
        Assert.Equal(["""{"id":1,"st":{"a":10,"b":"S","c":null},"z":"100"}""", """{"id":2,"st":{"a":22,"b":"V","c":"c4"},"z":null}"""], format.Rows(table));
    }

    private sealed record SourceWiderZ(long id, Wider st, string z);

    [Theory]
    [MemberData(nameof(Formats))]
    public void With_evolution_a_merge_that_only_deletes_adds_no_column(Format format)
    {
        // As Spark's MERGE WITH SCHEMA EVOLUTION: only clauses of whole rows and assignments evolve the schema.
        using var dir = new TempDirectory("merge-struct-");
        string table = format.Make(dir.Path);
        using DataFrame source = DataFrame.From<SourceWiderZ>([new(1, new(13, "Q", "c0"), "z0")]);
        format.MergeDelete(table, source, canEvolve: true);
        Assert.Equal(["id", "st"], format.Columns(table));
        Assert.Empty(format.Rows(table));
    }

    [Theory]
    [MemberData(nameof(Formats))]
    public void With_evolution_a_source_column_no_clause_takes_does_not_evolve_even_when_its_struct_has_more_fields(Format format)
    {
        using var dir = new TempDirectory("merge-struct-");
        string table = format.Make(dir.Path);
        using DataFrame source = DataFrame.From<SourceWiderZ>([new(1, new(13, "Q", "c0"), "z0")]);
        format.MergeSets(table, source, canEvolve: true, update: static s => s.Set("z", m => m.Source("z")));
        Assert.Equal(["""{"id":1,"st":{"a":1,"b":"x"},"z":"z0"}"""], format.Rows(table));
    }

    private sealed record RowV(long id, Inner st, int v);

    private sealed record SourceWiderX(long id, Wider st, int x);

    [Theory]
    [MemberData(nameof(Formats))]
    public void Without_evolution_a_source_struct_no_clause_takes_may_have_fields_the_table_lacks(Format format)
    {
        // As Spark: a source column no clause takes is not looked at.
        using var dir = new TempDirectory("merge-struct-");
        string table = Path.Combine(dir.Path, "t");
        format.Create<RowV>(table, [new(1, new(1, "x"), 7), new(3, new(3, "w"), 9)]);
        using DataFrame source = DataFrame.From<SourceWiderX>([new(1, new(10, "S", "c1"), 100), new(2, new(20, "T", "c2"), 200)]);
        format.MergeSets(table, source, canEvolve: false, update: static s => s.Set("v", m => m.Source("x")));
        format.MergeSets(table, source, canEvolve: false, insert: static s => s.Set("id", m => m.Source("id")).Set("v", m => m.Source("x")));
        format.MergeSets(table, source, canEvolve: false, bySource: static s => s.Set("v", Lit(0)));
        // A column assigned other values than the source's of its name: that source column is not looked at either.
        format.MergeSets(table, source, canEvolve: false, update: static s => s.Set("st", m => m.Target("st")));
        format.MergeSets(table, source, canEvolve: false, insert: static s => s.Set("id", m => m.Source("id")).Set("st", Struct(Lit(5).Alias("a"), Lit("q").Alias("b"))));
        Assert.Equal(["""{"id":1,"st":{"a":1,"b":"x"},"v":100}""", """{"id":2,"st":null,"v":200}""", """{"id":3,"st":{"a":3,"b":"w"},"v":0}"""],
            format.Rows(table));
        format.MergeDelete(table, source, canEvolve: false);
        Assert.Equal(["""{"id":3,"st":{"a":3,"b":"w"},"v":0}"""], format.Rows(table));
        Assert.Equal(["id", "st", "v"], format.Columns(table));
    }

    /// <summary>An Iceberg table at <c>dir/name</c> (format version 2, no rows) of the columns <c>id</c> (long) and <paramref name="column"/> (field id 2).</summary>
    private static string IcebergTable(TempDirectory dir, string name, string column, int lastColumnId)
    {
        string table = Path.Combine(dir.Path, name);
        Directory.CreateDirectory(Path.Combine(table, "metadata"));
        File.WriteAllText(Path.Combine(table, "metadata", "v1.metadata.json"), $$"""
            {"format-version": 2, "table-uuid": "4f1d7a52-7f1e-4d0e-9a51-6b8e3d1f2c10", "location": "{{table}}", "last-sequence-number": 0,
             "last-updated-ms": 1, "last-column-id": {{lastColumnId}}, "current-schema-id": 0,
             "schemas": [{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "id", "required": false, "type": "long"}, {{column}}]}],
             "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}], "last-partition-id": 999,
             "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}], "properties": {},
             "current-snapshot-id": -1, "refs": {}, "snapshots": [], "snapshot-log": [], "metadata-log": []}
            """);
        File.WriteAllText(Path.Combine(table, "metadata", "version-hint.text"), "1");
        return table;
    }

    [Fact]
    public void With_evolution_structs_inside_lists_and_map_keys_lacking_a_field_the_table_requires_are_refused()
    {
        using var dir = new TempDirectory("merge-struct-");
        string list = IcebergTable(dir, "l", """
            {"id": 2, "name": "l", "required": false, "type": {"type": "list", "element-id": 3, "element-required": false, "element": {"type": "struct", "fields": [
              {"id": 4, "name": "p", "required": false, "type": "int"}, {"id": 5, "name": "q", "required": true, "type": "int"}]}}}
            """, lastColumnId: 5);
        using (DataFrame rows = DataFrame.From<WithList>([new(1, [new(1, 2)])])) rows.WriteIceberg(list);
        using (DataFrame source = DataFrame.From<SourceList>([new(1, [new(10)]), new(2, [new(20)])]))
        {
            Exception refused = Assert.Throws<IcebergException>(() => source.MergeIceberg(list, ["id"], canEvolve: true).WhenMatchedUpdate().WhenNotMatchedInsert().Execute());
            Assert.Equal("The merge's source for the column 'l' lacks the struct field 'l[].q', which the table requires and has no write default to fill in: "
                         + "give the field.", refused.Message);
        }
        Assert.Equal(["""{"id":1,"l":[{"p":1,"q":2}]}"""], new IcebergFormat().Rows(list));

        string map = IcebergTable(dir, "m", """
            {"id": 2, "name": "m", "required": false, "type": {"type": "map", "key-id": 3, "key": {"type": "struct", "fields": [
              {"id": 5, "name": "x", "required": false, "type": "int"}, {"id": 6, "name": "y", "required": true, "type": "int"}]},
              "value-id": 4, "value-required": false, "value": "int"}}
            """, lastColumnId: 6);
        using (DataFrame rows = Maps<Key>([new(1, [new(new(1, 2), 5)])])) rows.WriteIceberg(map);
        using (DataFrame source = Maps<KeyX>([new(2, [new(new(50), 10)])]))
        {
            Exception refused = Assert.Throws<IcebergException>(() => source.MergeIceberg(map, ["id"], canEvolve: true).WhenMatchedUpdate().WhenNotMatchedInsert().Execute());
            Assert.Equal("The merge's source for the column 'm' lacks the struct field 'm.key.y', which the table requires and has no write default to fill in: "
                         + "give the field.", refused.Message);
        }
    }
}
