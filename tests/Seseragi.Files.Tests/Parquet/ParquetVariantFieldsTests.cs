using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Variant;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// <see cref="ParquetReadOptions.VariantFields"/>: values taken out at read time equal <see cref="VariantGet"/> over
/// the whole column put together, for every path into the corpus' and Spark's values and several types, while only
/// the leaves the path needs are read.
/// </summary>
public sealed class ParquetVariantFieldsTests
{
    private static string Corpus(string file) => ParquetFixtures.FullPath(Path.Combine("apache", "shredded_variant", file));

    private static string Fixture(string name) => ParquetFixtures.FullPath(Path.Combine("variant", name));

    private static readonly IArrowType?[] Types = [null, StringType.Default, Int64Type.Default, DoubleType.Default, BooleanType.Default];

    /// <summary>Every path into the values of a column (three steps deep), with some that go nowhere.</summary>
    private static List<string> Paths(StructArray column)
    {
        HashSet<string> paths = ["$", "$.nowhere", "$[0]", "$[5].x"];
        for (int row = 0; row < column.Length; row++)
        {
            if (column.IsNull(row)) continue;
            byte[] m = Bytes(column.Fields[0], row), v = Bytes(column.Fields[1], row);
            Walk(new VariantValue(new VariantMetadata(m), v), "$", 0, paths);
        }
        return [.. paths.Order(StringComparer.Ordinal)];

        static void Walk(VariantValue v, string prefix, int depth, HashSet<string> paths)
        {
            paths.Add(prefix);
            if (depth == 3) return;
            if (v.Kind == VariantKind.Object)
            {
                for (int i = 0; i < v.Count; i++) Walk(v.FieldValue(i), $"{prefix}['{Encoding.UTF8.GetString(v.FieldName(i))}']", depth + 1, paths);
                paths.Add(prefix + ".nowhere");
            }
            else if (v.Kind == VariantKind.Array)
            {
                for (int i = 0; i < v.Count; i++) Walk(v[i], $"{prefix}[{i}]", depth + 1, paths);
                paths.Add($"{prefix}[{v.Count}]");
            }
        }
    }

    private static byte[] Bytes(IArrowArray a, int i) => a switch
    {
        BinaryViewArray v => v.GetBytes(i).ToArray(),
        BinaryArray b => b.GetBytes(i).ToArray(),
        _ => throw new InvalidOperationException(),
    };

    /// <summary>A result row as text: a variant as JSON, other values by their Arrow text; null as "null".</summary>
    private static string Render(IArrowArray a, int i) => a.IsNull(i) ? "null" : a switch
    {
        StructArray s => "V:" + VariantJson.ToJson(Bytes(s.Fields[0], i), Bytes(s.Fields[1], i)),
        StringArray s => "S:" + s.GetString(i),
        StringViewArray s => "S:" + s.GetString(i),
        Int64Array n => "L:" + n.Values[i],
        DoubleArray d => "D:" + BitConverter.DoubleToInt64Bits(d.Values[i]),
        BooleanArray b => "B:" + b.GetValue(i),
        _ => throw new InvalidOperationException(a.GetType().Name),
    };

    public static TheoryData<string, string> Files => new()
    {
        { Corpus("case-083.parquet"), "var" },
        { Corpus("case-045.parquet"), "var" },
        { Corpus("case-126.parquet"), "var" },
        { Corpus("case-134.parquet"), "var" },
        { Corpus("case-136.parquet"), "var" },
        { Corpus("case-006.parquet"), "var" },
        { Corpus("case-131-INVALID.parquet"), "var" }, // no value column (a valid case despite its name)
        { Fixture("spark_shredded.parquet"), "o" },
        { Fixture("spark_shredded.parquet"), "v" },
        { Fixture("spark_nested.parquet"), "v" },
    };

    [Theory]
    [MemberData(nameof(Files))]
    public void ValuesTakenOut_AreThoseOfTheWholeColumn(string path, string column)
    {
        foreach (bool views in (bool[])[true, false])
        {
            using var file = ParquetFile.Open(path);
            List<IArrowArray> whole = [];
            using (var reader = file.OpenReader(new ParquetReadOptions { Columns = [column], ViewTypes = views }))
            {
                foreach (RecordBatch batch in reader.ReadBatches()) whole.Add(batch.Column(0));
            }
            List<string> paths = [.. whole.SelectMany(w => Paths((StructArray)w)).Distinct()];
            VariantField[] fields = [.. paths.SelectMany((p, i) => Types.Select((t, j) => new VariantField($"f{i}_{j}", column, p, t)))];
            using var taken = file.OpenReader(new ParquetReadOptions { Columns = [], VariantFields = fields, ViewTypes = views });
            Assert.Equal(fields.Select(static f => f.Name), taken.Schema.FieldsList.Select(static f => f.Name));
            int b = 0, checkedRows = 0;
            foreach (RecordBatch batch in taken.ReadBatches())
            {
                using (batch)
                {
                    var all = (StructArray)whole[b++];
                    for (int k = 0; k < fields.Length; k++)
                    {
                        VariantPath parsed = VariantPath.Parse(fields[k].Path);
                        using IArrowArray expected = fields[k].Type is { } t ? VariantGet.As(all, parsed, t) : VariantGet.Variants(all, parsed, views);
                        Assert.Equal(fields[k].Type ?? expected.Data.DataType, batch.Column(k).Data.DataType, ArrowTypeComparer.Instance);
                        for (int i = 0; i < batch.Length; i++)
                        {
                            Assert.True(Render(expected, i) == Render(batch.Column(k), i), $"{fields[k].Path} as {fields[k].Type?.Name ?? "variant"}, row {i}: {Render(expected, i)} vs {Render(batch.Column(k), i)}");
                            checkedRows++;
                        }
                    }
                }
            }
            Assert.True(checkedRows > 0);
            foreach (IArrowArray w in whole) w.Dispose();
        }
    }

    private sealed class ArrowTypeComparer : IEqualityComparer<IArrowType>
    {
        public static readonly ArrowTypeComparer Instance = new();

        public bool Equals(IArrowType? x, IArrowType? y) => x?.ToString() == y?.ToString();

        public int GetHashCode(IArrowType obj) => obj.ToString()!.GetHashCode(StringComparison.Ordinal);
    }

    /// <summary>The leaves a reader of one value reads, by dotted path.</summary>
    private static string[] Leaves(string file, string column, string path, IArrowType? type)
    {
        using var parquet = ParquetFile.Open(file.StartsWith("case-", StringComparison.Ordinal) ? Corpus(file) : Fixture(file));
        using var reader = parquet.OpenReader(new ParquetReadOptions { Columns = [], VariantFields = [new VariantField("x", column, path, type)] });
        return [.. reader.ColumnSelection.Projected.Leaves.Select(static l => string.Join('.', l.Leaf!.Path))];
    }

    [Fact]
    public void OnlyTheLeavesThePathNeeds_AreRead()
    {
        // spark_shredded.o: metadata, value, typed_value { a { value, typed_value: int64 }, b { … string }, t { … string } }.
        Assert.Equal(["o.metadata", "o.typed_value.a.value", "o.typed_value.a.typed_value"], Leaves("spark_shredded.parquet", "o", "$.a", Int64Type.Default));
        // Only in the residual object: the value, and one shredded field's value column to tell whether the object's typed
        // value is null (then a value that is an object breaks the specification and is refused).
        Assert.Equal(["o.metadata", "o.value", "o.typed_value.a.value"], Leaves("spark_shredded.parquet", "o", "$.notShredded", null));
        Assert.Equal(["o.metadata", "o.typed_value.b.value"], Leaves("spark_shredded.parquet", "o", "$.b.deeper", null)); // past a string: its value bytes only
        Assert.Equal(["o.metadata", "o.value", "o.typed_value.a.value"], Leaves("spark_shredded.parquet", "o", "$[0]", null)); // an object shredded: elements only in value
        Assert.Equal(8, Leaves("spark_shredded.parquet", "o", "$", null).Length); // the whole group: metadata, value, a, b, t
        Assert.Equal(["v.metadata", "v.value"], Leaves("spark_shredded.parquet", "v", "$.a", null)); // not shredded
        // case-045.var: typed_value a list of { value, typed_value: string }: an element through the list alone.
        Assert.Equal(["var.metadata", "var.typed_value.list.element.value", "var.typed_value.list.element.typed_value"], Leaves("case-045.parquet", "var", "$[1]", null));
        Assert.Equal(["var.metadata", "var.value"], Leaves("case-045.parquet", "var", "$.a", null)); // a field of an array: only in value
    }

    [Fact]
    public void BadFields_AreRefused()
    {
        using var file = ParquetFile.Open(Fixture("spark_shredded.parquet"));
        void Refused(string message, VariantField field, IReadOnlyList<string>? columns = null) =>
            Assert.Contains(message, Assert.Throws<ArgumentException>(() => file.OpenReader(new ParquetReadOptions { Columns = columns, VariantFields = [field] })).Message);
        Refused("has no top-level column 'nope'", new VariantField("x", "nope", "$"));
        Refused("'id' is not a VARIANT column", new VariantField("x", "id", "$"));
        Refused("the name 'id' is taken", new VariantField("id", "o", "$"));
        Refused("is not a variant path", new VariantField("x", "o", "a.b"));
        Refused("do not convert to", new VariantField("x", "o", "$", new Time32Type(TimeUnit.Millisecond)));

        var store = new MemoryFileStore();
        store.Add("d/a.parquet", File.ReadAllBytes(Fixture("spark_shredded.parquet")));
        using ParquetDataset dataset = ParquetDataset.Open("d/", new ParquetDatasetOptions { Store = store });
        Assert.Contains("not from datasets", Assert.Throws<ArgumentException>(() => dataset.OpenReader(new ParquetReadOptions { VariantFields = [new VariantField("x", "o", "$")] })).Message);
    }

    [Fact]
    public void ValuesTakenOut_FollowTheSelectedColumns()
    {
        using var file = ParquetFile.Open(Fixture("spark_shredded.parquet"));
        using var reader = file.OpenReader(new ParquetReadOptions
        {
            Columns = ["id", "o"],
            VariantFields = [new VariantField("a", "o", "$.a", Int64Type.Default), new VariantField("b", "o", "$.b")],
        });
        Assert.Equal(["id", "o", "a", "b"], reader.Schema.FieldsList.Select(static f => f.Name));
        Assert.Equal("arrow.parquet.variant", reader.Schema.GetFieldByName("b").Metadata["ARROW:extension:name"]);
        long rows = 0;
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                var ids = (Int64Array)batch.Column("id");
                var a = (Int64Array)batch.Column("a");
                for (int i = 0; i < batch.Length; i++) Assert.Equal(ids.Values[i], a.Values[i]); // {"a": id, …}
                rows += batch.Length;
            }
        }
        Assert.Equal(1000, rows);
    }
}
