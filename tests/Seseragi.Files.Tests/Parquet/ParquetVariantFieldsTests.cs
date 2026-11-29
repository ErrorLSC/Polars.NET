using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Variants;
using Kaminari.Seseragi.Files;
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
        void RefusedOnDataset(string message, ParquetReadOptions options) =>
            Assert.Contains(message, Assert.Throws<ArgumentException>(() => dataset.OpenReader(options)).Message);
        RefusedOnDataset("the dataset has no column 'nope' from files", new ParquetReadOptions { VariantFields = [new VariantField("x", "nope", "$")] });
        RefusedOnDataset("'id' is not a VARIANT column", new ParquetReadOptions { VariantFields = [new VariantField("x", "id", "$")] });
        RefusedOnDataset("has the name of another column read", new ParquetReadOptions { VariantFields = [new VariantField("id", "o", "$")] });
        RefusedOnDataset("has the name of another column read", new ParquetReadOptions { Columns = [], VariantFields = [new VariantField("x", "o", "$"), new VariantField("x", "v", "$")] });
        RefusedOnDataset("is not a variant path", new ParquetReadOptions { VariantFields = [new VariantField("x", "o", "a.b")] });
        RefusedOnDataset("do not convert to", new ParquetReadOptions { VariantFields = [new VariantField("x", "o", "$", new Time32Type(TimeUnit.Millisecond))] });
        RefusedOnDataset("the filter reads 'x', which is taken out of a variant", new ParquetReadOptions
        {
            VariantFields = [new VariantField("x", "o", "$.a", Int64Type.Default)],
            Filter = ScalarExpr.NewBinary(BinaryOp.Gt, ScalarExpr.NewColumn("x"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(1))),
        });
    }

    [Theory]
    [InlineData(1)]
    [InlineData(8)]
    public void DatasetFields_FilteredPartitionedAndNumbered_SitAfterTheColumns(int threads)
    {
        // d/p=1: spark_shredded (o shredded); d/p=2: a file of its id column only (o missing: its variants null).
        byte[] shredded = File.ReadAllBytes(Fixture("spark_shredded.parquet"));
        Apache.Arrow.Schema fileSchema;
        using (var f = ParquetFile.Open(shredded)) fileSchema = f.Schema;
        Field id = fileSchema.GetFieldByName("id");
        var store = new MemoryFileStore();
        store.Add("d/p=1/a.parquet", shredded);
        var only = new Apache.Arrow.Schema([id], null);
        using (var stream = new MemoryStream())
        {
            using (var writer = ParquetWriter.Create(stream, only))
            {
                using var source = ParquetFile.Open(shredded);
                using var ids = source.OpenReader(new ParquetReadOptions { Columns = ["id"], ViewTypes = false });
                foreach (RecordBatch batch in ids.ReadBatches())
                {
                    using (batch) writer.Write(new RecordBatch(only, [batch.Column(0)], batch.Length));
                }
            }
            store.Add("d/p=2/b.parquet", stream.ToArray());
        }
        // id > 500 of a numeric id, read again after converting where the file cannot filter exactly.
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.Gt, ScalarExpr.NewColumn("id"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(500)));
        VariantField[] fields = [new VariantField("whole", "o", "$"), new VariantField("a", "o", "$.a", Int64Type.Default)];
        var options = new ParquetReadOptions
        {
            Columns = ["id", "p"], VariantFields = fields, Filter = filter, FilterRows = true, RowIndexColumn = "row", ViewTypes = false,
            MaxDegreeOfParallelism = threads,
        };
        using ParquetDataset dataset = ParquetDataset.Open("d/", new ParquetDatasetOptions
        {
            Store = store, SchemaMode = DatasetSchemaMode.UnionByName, FilePathColumn = "file", Partitioning = HivePartitioning.On,
        });
        using var reader = dataset.OpenReader(options);
        Assert.Equal(["row", "id", "p", "whole", "a", "file"], reader.Schema.FieldsList.Select(static f => f.Name));
        List<string> rows = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                for (int i = 0; i < batch.Length; i++)
                    rows.Add($"{Render(batch.Column("whole"), i)} | {Render(batch.Column("a"), i)} | {((StringArray)batch.Column("file")).GetString(i)}");
            }
        }
        // The first file's rows as that file alone gives them, filtered alike; the second's variants null.
        List<string> expected = [];
        using (var file = ParquetFile.Open(shredded))
        using (var alone = file.OpenReader(new ParquetReadOptions { Columns = [], VariantFields = fields, Filter = filter, FilterRows = true, ViewTypes = false }))
        {
            foreach (RecordBatch batch in alone.ReadBatches())
            {
                using (batch)
                {
                    for (int i = 0; i < batch.Length; i++) expected.Add($"{Render(batch.Column(0), i)} | {Render(batch.Column(1), i)} | d/p=1/a.parquet");
                }
            }
        }
        int second = rows.Count - expected.Count;
        Assert.True(expected.Count > 0 && second > 0);
        Assert.Equal(expected, rows.Take(expected.Count));
        Assert.All(rows.Skip(expected.Count), static r => Assert.Equal("null | null | d/p=2/b.parquet", r));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(8)]
    public void ValuesTakenOut_OfADataset_AreThoseOfEachFile(int threads)
    {
        // Files shredding "var" each its own way, read as one dataset: each file's values as that file alone gives them.
        string[] files = ["case-083.parquet", "case-045.parquet", "case-126.parquet", "case-134.parquet", "case-136.parquet", "case-006.parquet", "case-131-INVALID.parquet"];
        var store = new MemoryFileStore();
        for (int i = 0; i < files.Length; i++) store.Add($"d/{i:D2}.parquet", File.ReadAllBytes(Corpus(files[i])));
        string[] paths = ["$", "$.a", "$.b", "$['c']", "$[0]", "$[1]", "$.nowhere"];
        VariantField[] fields = [.. paths.SelectMany((p, i) => Types.Select((t, j) => new VariantField($"f{i}_{j}", "var", p, t)))];
        foreach (bool views in (bool[])[true, false])
        {
            var options = new ParquetReadOptions { Columns = [], VariantFields = fields, ViewTypes = views, MaxDegreeOfParallelism = threads };
            List<string> expected = [];
            foreach (string f in files)
            {
                using var file = ParquetFile.Open(Corpus(f));
                using var reader = file.OpenReader(options);
                foreach (RecordBatch batch in reader.ReadBatches())
                {
                    using (batch) expected.AddRange(Rows(batch));
                }
            }
            using ParquetDataset dataset = ParquetDataset.Open("d/", new ParquetDatasetOptions { Store = store, SchemaMode = DatasetSchemaMode.UnionByName });
            using var taken = dataset.OpenReader(options);
            Assert.Equal(fields.Select(static f => f.Name), taken.Schema.FieldsList.Select(static f => f.Name));
            List<string> actual = [];
            foreach (RecordBatch batch in taken.ReadBatches())
            {
                using (batch) actual.AddRange(Rows(batch));
            }
            Assert.NotEmpty(expected);
            Assert.Equal(expected, actual);
        }

        static IEnumerable<string> Rows(RecordBatch batch) =>
            Enumerable.Range(0, batch.Length).Select(i => string.Join(" | ", Enumerable.Range(0, batch.ColumnCount).Select(c => Render(batch.Column(c), i))));
    }

    [Fact]
    public void ADatasetFileWithoutTheVariant_HoldsNulls_OrIsRefused()
    {
        // spark_shredded.o is an object shredding a: int64; the second file holds another column only.
        var store = new MemoryFileStore();
        store.Add("d/a.parquet", File.ReadAllBytes(Fixture("spark_shredded.parquet")));
        var other = new Apache.Arrow.Schema([new Field("w", Int32Type.Default, true)], null);
        using (var stream = new MemoryStream())
        {
            using (var writer = ParquetWriter.Create(stream, other))
            {
                writer.Write(new RecordBatch(other, [new Int32Array.Builder().Append(1).Append(2).Build(PooledArrowAllocator.Instance)], 2));
            }
            store.Add("d/b.parquet", stream.ToArray());
        }
        var options = new ParquetReadOptions { Columns = [], VariantFields = [new VariantField("a", "o", "$.a", Int64Type.Default)] };
        long rows;
        List<long?> first = [];
        using (var file = ParquetFile.Open(Fixture("spark_shredded.parquet")))
        using (var reader = file.OpenReader(options))
        {
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                using (batch) first.AddRange((Int64Array)batch.Column(0));
            }
            rows = first.Count;
        }
        using (ParquetDataset union = ParquetDataset.Open("d/", new ParquetDatasetOptions { Store = store, SchemaMode = DatasetSchemaMode.UnionByName }))
        using (var reader = union.OpenReader(options))
        {
            List<long?> all = [];
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                using (batch) all.AddRange((Int64Array)batch.Column(0));
            }
            Assert.Equal([.. first, null, null], all);
            Assert.Contains(first, static v => v is not null);
        }
        using ParquetDataset strict = ParquetDataset.Open("d/", new ParquetDatasetOptions { Store = store });
        using var refusing = strict.OpenReader(options);
        var refused = Assert.Throws<ParquetFormatException>(() => refusing.ReadBatches().ToList());
        Assert.Contains("b.parquet: the file has no column 'o', which the dataset reads", refused.Message);
        Assert.True(rows > 0);

        // A file holding 'o' as a plain group (no VARIANT annotation): its problem, named.
        var plainType = new StructType([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, true)]);
        var plain = new Apache.Arrow.Schema([new Field("o", plainType, true)], null);
        var mixed = new MemoryFileStore();
        mixed.Add("d/a.parquet", File.ReadAllBytes(Fixture("spark_shredded.parquet")));
        using (var stream = new MemoryStream())
        {
            using (var writer = ParquetWriter.Create(stream, plain))
            {
                BinaryArray Binaries() => new BinaryArray.Builder().Append((byte[])[0x01, 0, 0]).Build(PooledArrowAllocator.Instance);
                BinaryArray values = new BinaryArray.Builder().Append((byte[])[0x0C, 1]).Build(PooledArrowAllocator.Instance);
                writer.Write(new RecordBatch(plain, [new StructArray(plainType, 1, [Binaries(), values], ArrowBuffer.Empty)], 1));
            }
            mixed.Add("d/b.parquet", stream.ToArray());
        }
        using ParquetDataset both = ParquetDataset.Open("d/", new ParquetDatasetOptions { Store = mixed });
        using var stored = both.OpenReader(options);
        Assert.Contains("b.parquet: VariantFields: 'o' is not a VARIANT column", Assert.Throws<ParquetFormatException>(() => stored.ReadBatches().ToList()).Message);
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
