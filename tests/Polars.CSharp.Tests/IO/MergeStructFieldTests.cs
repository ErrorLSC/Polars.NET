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
/// (Iceberg) or null; a source's extra field is added. (Against Spark: the integration tests.)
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

    /// <summary>A format's table at a path: made with (1, {1, x}), merged into, read.</summary>
    public abstract class Format
    {
        public abstract string Make(string dir);
        public abstract void Merge<T>(string table, IEnumerable<T> rows, bool canEvolve, bool assign = false);
        public abstract Type Refusal { get; }
        public abstract string InsertedB { get; }

        public string[] Rows(string table)
        {
            using DataFrame read = Read(table);
            using DataFrame sorted = read.Sort(Col("id"));
            return Encoding.UTF8.GetString(sorted.WriteJsonMemory(JsonFormat.JsonLines)).Split('\n', StringSplitOptions.RemoveEmptyEntries);
        }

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

        public override void Merge<T>(string table, IEnumerable<T> rows, bool canEvolve, bool assign = false)
        {
            using DataFrame source = DataFrame.From(rows);
            var merge = source.MergeIceberg(table, ["id"], canEvolve: canEvolve);
            (assign ? merge.WhenMatchedUpdate(set: static s => s.Set("st", m => m.Source("st"))) : merge.WhenMatchedUpdate().WhenNotMatchedInsert()).Execute();
        }

        public override Type Refusal => typeof(IcebergException);
        public override string InsertedB => "\"dd\"";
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

        public override void Merge<T>(string table, IEnumerable<T> rows, bool canEvolve, bool assign = false)
        {
            using DataFrame source = DataFrame.From(rows);
            var merge = source.MergeDeltaOrdered(table, ["id"], canEvolve: canEvolve);
            (assign ? merge.WhenMatchedUpdate(set: static s => s.Set("st", m => m.Source("st"))) : merge.WhenMatchedUpdate().WhenNotMatchedInsert()).Execute();
        }

        public override Type Refusal => typeof(DeltaException);
        public override string InsertedB => "null";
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
        Exception assigned = Assert.Throws(format.Refusal, () => format.Merge(table, [new SourceA(1, new(10))], canEvolve: true, assign: true));
        Assert.Equal("The merge's assignment for the column 'st' lacks the struct field 'st.b' of the table: give the field (null where it has no value).", assigned.Message);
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
    public void Structs_inside_lists_are_taken_only_as_the_table_has_them(Format format)
    {
        using var dir = new TempDirectory("merge-struct-");
        string table = Path.Combine(dir.Path, "l");
        using (DataFrame rows = DataFrame.From<WithList>([new(1, [new(1, 2)])]))
        {
            if (format is IcebergFormat) rows.WriteIceberg(table);
            else rows.WriteDelta(table);
        }
        Exception refused = Assert.Throws(format.Refusal, () => format.Merge(table, [new SourceList(1, [new(5)])], canEvolve: true));
        Assert.Equal("The merge's source column for the column 'l' holds structs inside a list or map whose fields differ from the table's ('l[].q'): "
                     + "a merge takes such structs only with the table's fields, in its order.", refused.Message);
    }
}
