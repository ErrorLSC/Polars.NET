using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Polars.CSharp.Linq.Tests.Sql;
using Kaminari.Sazanami.Arrow.Compute;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using Polars.TestSupport;

using static Inazuma.Tests.WindowTests;
using static Inazuma.Tests.PlanTests;

namespace Inazuma.Tests;

/// <summary>
/// Columns of lists, maps and structs carried by the engine: whatever a plan does with the rows (keeps some, sorts them,
/// joins them, unites them, numbers them), each row comes out with the nested values it went in with. As keys and under
/// functions they are refused by name.
/// </summary>
[RunsLong]
public sealed class NestedCarryTests
{
    /// <summary>A table of rows numbered by <c>id</c>, with a key <c>k</c> (null at times), a number <c>sel</c> below 100 and a column of each nested type.</summary>
    internal sealed class Table : IDisposable
    {
        public readonly List<RecordBatch> Batches = [];
        public readonly List<(long Id, int? K, int Sel)> Rows = [];
        public readonly Dictionary<long, string[]> Nested = [];
        public readonly Dictionary<long, object?[]> Models = []; // the same as plain objects (NestedArrays.Model)
        public readonly MemoryBatchSource Source;
        public readonly string[] Names = [.. NestedArrays.Types.Select(static (_, i) => $"n{i}")];

        /// <param name="sorted">The rows come in the order of <c>k</c> (never null then), and the table says so.</param>
        /// <param name="unique">Each row has a key of its own, counted from 0.</param>
        public Table(Random random, int rows, long firstId, bool sorted = false, bool unique = false)
        {
            Schema schema = new([new Field("id", Int64Type.Default, true), new Field("k", Int32Type.Default, true), new Field("sel", Int32Type.Default, true),
                .. NestedArrays.Types.Select(static (t, i) => new Field($"n{i}", t, true))], null);
            for (int start = 0; start < rows || Batches.Count == 0;)
            {
                int count = Math.Min(rows - start, random.Next(1, 700)), before = random.Next(3) == 0 ? random.Next(1, 70) : 0, length = before + count;
                var id = new Int64Array.Builder();
                var k = new Int32Array.Builder();
                var sel = new Int32Array.Builder();
                for (int i = 0; i < length; i++)
                {
                    id.Append(i < before ? -1 : firstId + start + i - before);
                    _ = unique ? k.Append(i < before ? -1 : start + i - before) : sorted ? k.Append(i < before ? -1 : (int)((long)(start + i - before) * 8 / rows)) : random.Next(8) == 0 ? k.AppendNull() : k.Append(random.Next(8));
                    sel.Append(random.Next(100));
                }
                IArrowArray[] columns = [id.Build(), k.Build(), sel.Build(), .. NestedArrays.Types.Select(t => NestedArrays.Make(random, t, length))];
                using RecordBatch whole = new(schema, columns, length);
                RecordBatch batch = ArrowBatches.SliceShared(schema, columns, before, count);
                Batches.Add(batch);
                for (int i = 0; i < count; i++)
                {
                    long row = ((Int64Array)batch.Column(0)).GetValue(i)!.Value;
                    Rows.Add((row, ((Int32Array)batch.Column(1)).GetValue(i), ((Int32Array)batch.Column(2)).GetValue(i)!.Value));
                    Nested.Add(row, [.. Names.Select((_, c) => NestedArrays.Render(batch.Column(3 + c), i))]);
                    Models.Add(row, [.. Names.Select((_, c) => NestedArrays.Model(batch.Column(3 + c), i))]);
                }
                start += count;
            }
            Source = sorted ? new("rows", schema, Batches, [("k", new Kaminari.Sazanami.Ordering.SortKey())], DeclaredOrder.Check) : new("rows", schema, Batches);
        }

        public LogicalPlan Scan(int slot = 0) => LogicalPlan.NewScan(LogicalPlanSource.NewSlot(slot), Source.Schema);

        public void Dispose()
        {
            foreach (RecordBatch batch in Batches) batch.Dispose();
        }
    }

    internal static readonly EngineOptions[] Ways =
    [
        new(Threads: 1),
        new(Threads: 4, BlockRows: 64, MorselRows: 256, BatchRows: 300, PassRows: 64, MorselItems: 40),
        new(Threads: 3, BlockRows: 2048, MorselRows: 2048, BatchRows: 1000, CompactBelow: 0, CompactNestedBelow: 0, MorselItems: 2),
        new(Threads: 2, BlockRows: 128, MorselRows: 512, CompactBelow: 1, CompactNestedBelow: 1),
    ];

    /// <summary>
    /// Runs the plan every way; each row of the result must be one of <paramref name="expected"/> (the values of its id columns,
    /// null for no row), in that order when <paramref name="ordered"/>, and hold beside each id the nested values of that row
    /// (nulls beside no row). The columns are the ids (<paramref name="ids"/>) and, for each, those of <paramref name="tables"/> in turn.
    /// </summary>
    internal static void Check(LogicalPlan plan, Table[] tables, string[] ids, List<long?[]> expected, bool ordered, Table[]? sources = null, EngineOptions[]? ways = null)
    {
        foreach (EngineOptions way in ways ?? Ways)
        {
            CompiledQuery query = CompiledQuery.Create(plan, [.. (sources ?? tables).Select(static t => SourceBinding.NewTable(t.Source))], way);
            List<long?[]> got = [];
            using (IBatchStream stream = query.Execute())
            {
                while (stream.ReadNextRecordBatch() is { } batch)
                {
                    using (batch)
                    {
                        // The columns of each table, looked up once a batch.
                        IArrowArray Of(string name) => batch.Column(batch.Schema.GetFieldIndex(name));
                        (Int64Array Ids, IArrowArray[] Nested)[] columns = [.. ids.Select((id, t) => ((Int64Array)Of(id), (IArrowArray[])[.. tables[t].Names.Select(n => Of(n + id["id".Length..]))]))];
                        foreach (var (t, (_, nested)) in columns.Index())
                        {
                            for (int c = 0; c < nested.Length; c++)
                                Assert.True(Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypes.SameType(NestedArrays.Types[c], nested[c].Data.DataType), $"{tables[t].Names[c]} came as {nested[c].Data.DataType.Name}");
                        }
                        for (int i = 0; i < batch.Length; i++)
                        {
                            long?[] row = new long?[ids.Length];
                            for (int t = 0; t < ids.Length; t++)
                            {
                                row[t] = columns[t].Ids.GetValue(i);
                                for (int c = 0; c < columns[t].Nested.Length; c++)
                                {
                                    string wanted = row[t] is { } id ? tables[t].Nested[id][c] : "null", has = NestedArrays.Render(columns[t].Nested[c], i);
                                    if (wanted != has) Assert.Fail($"{way}: row {ids[t]} = {row[t]}, column {tables[t].Names[c]}: {has}, not {wanted}");
                                }
                            }
                            got.Add(row);
                        }
                    }
                }
            }
            static string Text(long?[] row) => string.Join(",", row.Select(static v => v?.ToString() ?? "-"));
            List<string> wantedRows = [.. expected.Select(Text)], gotRows = [.. got.Select(Text)];
            if (!ordered)
            {
                wantedRows.Sort(StringComparer.Ordinal);
                gotRows.Sort(StringComparer.Ordinal);
            }
            Assert.Equal(wantedRows, gotRows);
        }
    }

    internal static List<long?[]> Ids(IEnumerable<long> ids) => [.. ids.Select(static id => (long?[])[id])];

    internal static ScalarExpr Below(int sel) => Bin(BinaryOp.Lt, Col("sel"), Int(sel));

    [Fact]
    public void RowsKept_ComeWithTheirNestedValues()
    {
        var random = new Random(20261226);
        using Table table = new(random, 5000, 0);
        Check(table.Scan(), [table], ["id"], Ids(table.Rows.Select(static r => r.Id)), ordered: true);
        foreach (int sel in (int[])[0, 3, 50, 97, 100])
        {
            List<long?[]> kept = Ids(table.Rows.Where(r => r.Sel < sel).Select(static r => r.Id));
            // Straight into the result, behind a step that computes a value, and behind a second filter.
            Check(LogicalPlan.NewFilter(table.Scan(), Below(sel)), [table], ["id"], kept, ordered: true);
            Check(WithColumns(LogicalPlan.NewFilter(table.Scan(), Below(sel)), ("x", Bin(BinaryOp.Add, Col("sel"), Col("sel")))), [table], ["id"], kept, ordered: true);
            Check(LogicalPlan.NewFilter(LogicalPlan.NewFilter(table.Scan(), Below(sel)), Bin(BinaryOp.GtEq, Col("sel"), Int(2))), [table], ["id"],
                Ids(table.Rows.Where(r => r.Sel < sel && r.Sel >= 2).Select(static r => r.Id)), ordered: true);
        }
        Check(LogicalPlan.NewLimit(table.Scan(), 700, 1234), [table], ["id"], Ids(table.Rows.Skip(700).Take(1234).Select(static r => r.Id)), ordered: true);
        // Some of the columns, in another order, one of them twice.
        LogicalPlan some = Project(table.Scan(), ("n3", Col("n3")), ("id", Col("id")), ("n0", Col("n0")), ("again", Col("n0")));
        using IBatchStream stream = CompiledQuery.Create(some, [SourceBinding.NewTable(table.Source)], Ways[1]).Execute();
        while (stream.ReadNextRecordBatch() is { } batch)
        {
            using (batch)
            {
                for (int i = 0; i < batch.Length; i++)
                {
                    string[] row = table.Nested[((Int64Array)batch.Column(1)).GetValue(i)!.Value];
                    Assert.Equal((string[])[row[3], row[0], row[0]], (string[])[NestedArrays.Render(batch.Column(0), i), NestedArrays.Render(batch.Column(2), i), NestedArrays.Render(batch.Column(3), i)]);
                }
            }
        }
    }

    [Fact]
    public void RowsSorted_ComeWithTheirNestedValues()
    {
        var random = new Random(3);
        using Table table = new(random, 4000, 0);
        LogicalPlan Sorted(LogicalPlan input, params (string Key, bool Descending)[] keys) =>
            LogicalPlan.NewSort(input, ListModule.OfSeq(keys.Select(static k => new SortOrder(Col(k.Key), k.Descending, false))));
        Check(Sorted(table.Scan(), ("id", true)), [table], ["id"], Ids(table.Rows.Select(static r => r.Id).OrderDescending()), ordered: true);
        Check(Sorted(LogicalPlan.NewFilter(table.Scan(), Below(40)), ("sel", false), ("id", true)), [table], ["id"],
            Ids(table.Rows.Where(static r => r.Sel < 40).OrderBy(static r => r.Sel).ThenByDescending(static r => r.Id).Select(static r => r.Id)), ordered: true);
        // The first rows of an order alone.
        Check(LogicalPlan.NewLimit(Sorted(table.Scan(), ("sel", true), ("id", false)), 0, 77), [table], ["id"],
            Ids(table.Rows.OrderByDescending(static r => r.Sel).ThenBy(static r => r.Id).Take(77).Select(static r => r.Id)), ordered: true);
        Check(LogicalPlan.NewLimit(Sorted(table.Scan(), ("sel", true), ("id", false)), 10, 3000), [table], ["id"],
            Ids(table.Rows.OrderByDescending(static r => r.Sel).ThenBy(static r => r.Id).Skip(10).Take(3000).Select(static r => r.Id)), ordered: true);
    }

    [Fact]
    public void RowsJoined_ComeWithTheNestedValuesOfBothSides()
    {
        var random = new Random(5);
        using Table left = new(random, 1500, 0), right = new(random, 40, 100_000), none = new(random, 0, 200_000);
        LogicalPlan Joined(Table other, JoinKind kind) => LogicalPlan.NewJoin(left.Scan(0), other.Scan(1), ListModule.OfArray([Col("k")]), ListModule.OfArray([Col("k")]), kind,
            FSharpOption<string>.Some("_r"), JoinKeyCoalescing.KeepBoth, false, true);
        foreach (Table other in (Table[])[right, none])
        {
            List<long?[]> inner = [.. left.Rows.SelectMany(l => other.Rows.Where(r => l.K is not null && r.K == l.K).Select(r => (long?[])[l.Id, r.Id]))];
            List<long?[]> outer = [.. left.Rows.SelectMany(l => other.Rows.Where(r => l.K is not null && r.K == l.K).Select(r => (long?[])[l.Id, r.Id]).DefaultIfEmpty([l.Id, null]))];
            Check(Joined(other, JoinKind.Inner), [left, other], ["id", "id_r"], inner, ordered: false);
            Check(Joined(other, JoinKind.Left), [left, other], ["id", "id_r"], outer, ordered: false);
            Check(Joined(other, JoinKind.Semi), [left], ["id"], Ids(left.Rows.Where(l => other.Rows.Any(r => l.K is not null && r.K == l.K)).Select(static l => l.Id)), ordered: false, [left, other]);
            Check(Joined(other, JoinKind.Anti), [left], ["id"], Ids(left.Rows.Where(l => !other.Rows.Any(r => l.K is not null && r.K == l.K)).Select(static l => l.Id)), ordered: false, [left, other]);
        }
        // A side whose keys are each one row's (a row has one match at most), and rows of either side without a match.
        using Table one = new(random, 6, 300_000, unique: true);
        List<long?[]> matched = [.. left.Rows.SelectMany(l => one.Rows.Where(r => r.K == l.K).Select(r => (long?[])[l.Id, r.Id]))];
        List<long?[]> alone = [.. left.Rows.Where(l => !one.Rows.Any(r => r.K == l.K)).Select(static l => (long?[])[l.Id, null])];
        Check(Joined(one, JoinKind.Inner), [left, one], ["id", "id_r"], matched, ordered: false);
        Check(Joined(one, JoinKind.Left), [left, one], ["id", "id_r"], [.. matched, .. alone], ordered: false);
        Check(Joined(right, JoinKind.Full), [left, right], ["id", "id_r"],
            [.. left.Rows.SelectMany(l => right.Rows.Where(r => l.K is not null && r.K == l.K).Select(r => (long?[])[l.Id, r.Id]).DefaultIfEmpty([l.Id, null])),
                .. right.Rows.Where(r => !left.Rows.Any(l => l.K is not null && l.K == r.K)).Select(static r => (long?[])[null, r.Id])], ordered: false);
        // The other way round: many rows of the side that is built.
        LogicalPlan swapped = LogicalPlan.NewJoin(right.Scan(0), left.Scan(1), ListModule.OfArray([Col("k")]), ListModule.OfArray([Col("k")]), JoinKind.Left,
            FSharpOption<string>.Some("_r"), JoinKeyCoalescing.KeepBoth, false, true);
        Check(swapped, [right, left], ["id", "id_r"],
            [.. right.Rows.SelectMany(r => left.Rows.Where(l => r.K is not null && l.K == r.K).Select(l => (long?[])[r.Id, l.Id]).DefaultIfEmpty([r.Id, null]))], ordered: false);
    }

    /// <summary>Joined by merging two sides that come in the order of their key: the rows of a key as left rows times right rows.</summary>
    [Fact]
    public void RowsMerged_ComeWithTheNestedValuesOfBothSides()
    {
        var random = new Random(11);
        using Table left = new(random, 900, 0, sorted: true), right = new(random, 60, 100_000, sorted: true);
        EngineOptions[] merging = [.. Ways.Select(static w => w with { Merge = true })];
        foreach (JoinKind kind in (JoinKind[])[JoinKind.Inner, JoinKind.Left])
        {
            LogicalPlan plan = LogicalPlan.NewJoin(left.Scan(0), right.Scan(1), ListModule.OfArray([Col("k")]), ListModule.OfArray([Col("k")]), kind,
                FSharpOption<string>.Some("_r"), JoinKeyCoalescing.KeepBoth, false, true);
            Assert.True(CompiledQuery.Create(plan, [SourceBinding.NewTable(left.Source), SourceBinding.NewTable(right.Source)], merging[0]).Merged > 0);
            Check(plan, [left, right], ["id", "id_r"], [.. left.Rows.SelectMany(l => right.Rows.Where(r => r.K == l.K).Select(r => (long?[])[l.Id, r.Id]))], ordered: false, ways: merging);
        }
    }

    [Fact]
    public void RowsUnitedAndNumbered_ComeWithTheirNestedValues()
    {
        var random = new Random(9);
        using Table table = new(random, 3000, 0);
        Check(LogicalPlan.NewUnion(table.Scan(), LogicalPlan.NewFilter(table.Scan(), Below(30)), true), [table], ["id"],
            Ids(table.Rows.Select(static r => r.Id).Concat(table.Rows.Where(static r => r.Sel < 30).Select(static r => r.Id))), ordered: false);
        // A window beside them: the rows pass a sink that gathers partitions.
        ScalarExpr sum = Over(ScalarExpr.NewAggregation(AggKind.Sum, FSharpOption<ScalarExpr>.Some(Col("sel")), false), [Col("k")]);
        Check(WithColumns(table.Scan(), ("s", sum)), [table], ["id"], Ids(table.Rows.Select(static r => r.Id)), ordered: false);
        // The first row of each key: nested values beside a key are no part of it.
        Check(LogicalPlan.NewDistinct(table.Scan(), FSharpOption<FSharpList<string>>.Some(ListModule.OfArray(["k"])), DistinctKeep.First, true), [table], ["id"],
            Ids(table.Rows.GroupBy(static r => r.K).Select(static g => g.First().Id)), ordered: true);
        Check(LogicalPlan.NewWithRowIndex(LogicalPlan.NewFilter(table.Scan(), Below(60)), "#", FSharpOption<uint>.None), [table], ["id"],
            Ids(table.Rows.Where(static r => r.Sel < 60).Select(static r => r.Id)), ordered: true);
    }

    /// <summary>A value of a column as JSON, as DuckDB's <c>to_json</c> writes it (whole numbers, strings, booleans, lists, maps of strings, structs).</summary>
    internal static string Json(IArrowArray array, int i)
    {
        if (array.IsNull(i)) return "null";
        return array switch
        {
            MapArray m => "{" + string.Join(",", Enumerable.Range(m.ValueOffsets[i], m.GetValueLength(i)).Select(j => $"{Json(m.Keys, j)}:{Json(m.Values, j)}")) + "}",
            ListArray l => "[" + string.Join(",", Enumerable.Range(l.ValueOffsets[i], l.GetValueLength(i)).Select(j => Json(l.Values, j))) + "]",
            StructArray s => "{" + string.Join(",", ((StructType)s.Data.DataType).Fields.Select((f, at) => $"\"{f.Name}\":{Json(s.Fields[at], i)}")) + "}",
            StringArray t => $"\"{t.GetString(i)}\"",
            StringViewArray t => $"\"{t.GetString(i)}\"",
            Int32Array x => x.GetValue(i)!.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
            Int64Array x => x.GetValue(i)!.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
            BooleanArray b => b.GetValue(i)!.Value ? "true" : "false",
            _ => throw new NotSupportedException(array.Data.DataType.Name),
        };
    }

    /// <summary>Maps, lists and structs of a Parquet file DuckDB wrote, read and carried by the engine through SQL: the rows DuckDB gives.</summary>
    [Fact]
    public void NestedColumnsOfAFile_ComeAsDuckDBGivesThem()
    {
        string directory = Directory.CreateTempSubdirectory("inazuma-nested").FullName;
        try
        {
            using (var connection = new DuckDB.NET.Data.DuckDBConnection("Data Source=:memory:"))
            {
                connection.Open();
                using var command = connection.CreateCommand();
                command.CommandText = $$"""
                    COPY (SELECT i AS id,
                        CASE i % 4 WHEN 0 THEN NULL WHEN 1 THEN MAP {}::MAP(VARCHAR, INTEGER) WHEN 2 THEN MAP {'a': i::INTEGER, 'b': NULL} ELSE MAP {'k' || i: (i * 2)::INTEGER} END AS m,
                        CASE i % 5 WHEN 0 THEN NULL WHEN 1 THEN []::BIGINT[] ELSE [i, NULL, i + 1] END AS l,
                        CASE WHEN i % 11 = 0 THEN NULL ELSE {'a': i::INTEGER, 'b': CASE WHEN i % 3 = 0 THEN NULL ELSE 'v' || i END, 'c': [i, i + 1], 'd': i % 2 = 0} END AS s,
                        [{'x': i, 'y': 'a text of more than twelve bytes ' || i}, {'x': NULL, 'y': NULL}] AS ls
                        FROM range(3000) t(i)) TO '{{directory}}/w.parquet' (FORMAT parquet, ROW_GROUP_SIZE 700);
                    """;
                command.ExecuteNonQuery();
            }
            SqlCatalog catalog = new();
            catalog.Register("w", Kaminari.Inazuma.Files.ParquetBatchSource.Open(Path.Combine(directory, "w.parquet")));
            foreach (string rest in (string[])["FROM w", "FROM w WHERE id % 3 <> 1 ORDER BY id DESC", "FROM w WHERE id < 40 OR id > 2900", "FROM w ORDER BY id % 7, id LIMIT 500"])
            {
                List<object?[]> expected = SqlOracle.DuckDbRows(directory, $"SELECT id, to_json(m)::VARCHAR, to_json(l)::VARCHAR, to_json(s)::VARCHAR, to_json(ls)::VARCHAR {rest}");
                var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, new MemoryBatchSourceTests.Backend(), $"SELECT id, m, l, s, ls {rest}");
                foreach (EngineOptions way in Ways)
                {
                    List<string> actual = [];
                    using IBatchStream stream = CompiledQuery.Create(plan, sources, way, inOrder).Execute();
                    while (stream.ReadNextRecordBatch() is { } batch)
                    {
                        using (batch)
                        {
                            for (int i = 0; i < batch.Length; i++) actual.Add(string.Join(" | ", Enumerable.Range(0, batch.ColumnCount).Select(c => Json(batch.Column(c), i))));
                        }
                    }
                    Assert.Equal([.. expected.Select(static row => string.Join(" | ", row.Select(static v => v?.ToString() ?? "null")))], actual);
                }
            }
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    /// <summary>
    /// Behind a filter, every way: a nested value is its own equal (null where it is null), is null or not as the row says, and a
    /// list has the items, a map the entries, the array has; a filter by a null test keeps the rows it says.
    /// </summary>
    [Fact]
    public void NestedValues_AreComparedTestedAndCounted()
    {
        using Table table = new(new Random(11), 3000, 0);
        Dictionary<long, int?[]> lengths = [];
        foreach (RecordBatch batch in table.Batches)
        {
            for (int i = 0; i < batch.Length; i++)
            {
                lengths.Add(((Int64Array)batch.Column(0)).GetValue(i)!.Value, [.. table.Names.Select((_, c) => batch.Column(3 + c) switch
                {
                    var a when a.IsNull(i) => null,
                    ListArray a => a.GetValueLength(i),
                    LargeListArray a => (int)a.GetValueLength(i),
                    FixedSizeListArray a => ((FixedSizeListType)a.Data.DataType).ListSize,
                    _ => (int?)null,
                })]);
            }
        }
        for (int c = 0; c < table.Names.Length; c++)
        {
            ScalarExpr n = Col(table.Names[c]);
            bool counted = NestedArrays.Types[c] is ListType or LargeListType or FixedSizeListType or MapType;
            ScalarExpr length = counted ? Fn(NestedArrays.Types[c] is MapType ? ScalarFunction.MapLen : ScalarFunction.ListLen, n) : Int(0);
            LogicalPlan plan = Project(LogicalPlan.NewFilter(table.Scan(), Below(40 + 5 * c)),
                ("id", Col("id")), ("same", Bin(BinaryOp.Eq, n, n)), ("differs", Bin(BinaryOp.NotEq, n, n)), ("none", ScalarExpr.NewUnary(UnaryOp.IsNull, n)), ("some", ScalarExpr.NewUnary(UnaryOp.IsNotNull, n)), ("length", length));
            LogicalPlan kept = Project(LogicalPlan.NewFilter(table.Scan(), ScalarExpr.NewUnary(c % 2 == 0 ? UnaryOp.IsNull : UnaryOp.IsNotNull, n)), ("id", Col("id")));
            foreach (EngineOptions way in Ways)
            {
                HashSet<long> seen = [];
                using (IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(table.Source)], way).Execute())
                {
                    while (stream.ReadNextRecordBatch() is { } batch)
                    {
                        using (batch)
                        {
                            for (int i = 0; i < batch.Length; i++)
                            {
                                long id = ((Int64Array)batch.Column(0)).GetValue(i)!.Value;
                                bool isNull = table.Nested[id][c] == "null";
                                Assert.True(seen.Add(id));
                                Assert.Equal(isNull ? null : true, ((BooleanArray)batch.Column(1)).GetValue(i));
                                Assert.Equal(isNull ? null : false, ((BooleanArray)batch.Column(2)).GetValue(i));
                                Assert.Equal(isNull, ((BooleanArray)batch.Column(3)).GetValue(i));
                                Assert.Equal(!isNull, ((BooleanArray)batch.Column(4)).GetValue(i));
                                if (counted) Assert.Equal((uint?)lengths[id][c], ((UInt32Array)batch.Column(5)).GetValue(i));
                            }
                        }
                    }
                }
                Assert.Equal([.. table.Rows.Where(r => r.Sel < 40 + 5 * c).Select(static r => r.Id).Order()], seen.Order());
                using IBatchStream rows = CompiledQuery.Create(kept, [SourceBinding.NewTable(table.Source)], way).Execute();
                Assert.Equal([.. table.Rows.Where(r => table.Nested[r.Id][c] == "null" == (c % 2 == 0)).Select(static r => r.Id).Order()], Tables.Rows(rows).Select(static r => (long)r[0]!).Order());
            }
        }
    }

    /// <summary>
    /// Behind a filter, every way: a map's value of a key and whether it has one, a list's item at a number of the row and at a
    /// literal one, a map as one of wider values, and a map made of a literal key and a column's are what the arrays hold.
    /// </summary>
    [Fact]
    public void MapsAndLists_AreLookedInto()
    {
        using Table table = new(new Random(12), 3000, 0);
        const int Maps = 4, Lists = 0, Large = 9;
        Assert.True(NestedArrays.Types[Maps] is MapType { KeyField.DataType: StringType, ValueField.DataType: Int32Type } && NestedArrays.Types[Lists] is ListType { ValueDataType: Int64Type } && NestedArrays.Types[Large] is LargeListType { ValueDataType: Int32Type });
        static ScalarExpr Text(string text) => Lit(LiteralValue.NewString(text));
        var wider = new MapType(StringViewType.Default, Int64Type.Default);
        ScalarExpr made = ScalarExpr.NewFunction(ScalarFunction.MapOf, ListModule.OfArray([Text("a"), Col("sel"), Text("t7"), Col("k"), Lit(LiteralValue.NewBool(true))]), LogicalType.NewArrow(new MapType(StringViewType.Default, Int32Type.Default)));
        LogicalPlan plan = Project(LogicalPlan.NewFilter(table.Scan(), Below(55)),
            ("id", Col("id")),
            ("value", Fn(ScalarFunction.MapGet, Col("n4"), Text("t7"))),
            ("has", Fn(ScalarFunction.MapContainsKey, Col("n4"), Text("eight or 3"))),
            ("item", Fn(ScalarFunction.ListGet, Col("n0"), Col("k"))),
            ("second", Fn(ScalarFunction.ListGet, Col("n9"), Int(1))),
            ("wide", Fn(ScalarFunction.MapGet, ScalarExpr.NewCast(Col("n4"), LogicalType.NewArrow(wider), true), Text("t7"))),
            ("made", Fn(ScalarFunction.MapGet, made, Text("t7"))),
            ("entries", Fn(ScalarFunction.MapLen, made)));
        Dictionary<long, object?[]> expected = [];
        foreach (RecordBatch batch in table.Batches)
        {
            var maps = (MapArray)batch.Column(3 + Maps);
            var lists = (ListArray)batch.Column(3 + Lists);
            var large = (LargeListArray)batch.Column(3 + Large);
            for (int i = 0; i < batch.Length; i++)
            {
                int? k = ((Int32Array)batch.Column(1)).GetValue(i);
                int sel = ((Int32Array)batch.Column(2)).GetValue(i)!.Value;
                if (sel >= 55) continue;
                int Entry(string key) => maps.IsNull(i) ? -1 : Enumerable.Range(maps.ValueOffsets[i], maps.GetValueLength(i)).Where(j => ((StringArray)maps.Keys).GetString(j) == key).DefaultIfEmpty(-1).First();
                int? value = Entry("t7") is >= 0 and var at ? ((Int32Array)maps.Values).GetValue(at) : null;
                expected.Add(((Int64Array)batch.Column(0)).GetValue(i)!.Value,
                [
                    value,
                    maps.IsNull(i) ? null : Entry("eight or 3") >= 0,
                    lists.IsNull(i) || k is null || k >= lists.GetValueLength(i) ? null : ((Int64Array)lists.Values).GetValue(lists.ValueOffsets[i] + k.Value),
                    large.IsNull(i) || large.GetValueLength(i) < 2 ? null : ((Int32Array)large.Values).GetValue((int)large.ValueOffsets[i] + 1),
                    (long?)value,
                    k,
                    2u,
                ]);
            }
        }
        Assert.Contains(expected.Values, static row => row[0] is not null);
        Assert.Contains(expected.Values, static row => row[1] is true);
        foreach (EngineOptions way in Ways)
        {
            using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(table.Source)], way).Execute();
            List<object?[]> rows = Tables.Rows(stream);
            Assert.Equal(expected.Count, rows.Count);
            foreach (object?[] row in rows) Assert.Equal(expected[(long)row[0]!], row[1..]);
        }
    }

    /// <summary>
    /// Behind a filter, every way: a struct made of a column, a literal, a list, a struct and a null is never null and holds
    /// them under their names; a field read gives the field, and null where the struct is null; a struct that a test makes
    /// null is null there alone (not where the test is null), with its fields; a null of a struct type is a struct column.
    /// </summary>
    [Fact]
    public void Structs_AreMadeReadAndMadeNullByATest()
    {
        using Table table = new(new Random(14), 300, 0);
        const int Lists = 0, Structs = 5;
        Assert.True(NestedArrays.Types[Lists] is ListType && NestedArrays.Types[Structs] is StructType { Fields: [{ Name: "p" }, { Name: "q" }, { Name: "r", DataType: Int16Type }] });
        const string Long = "a text longer than what a view holds";
        static ScalarExpr Text(string text) => Lit(LiteralValue.NewString(text));
        static ScalarExpr Field(ScalarExpr structs, string name) => Fn(ScalarFunction.StructFieldByName, structs, Text(name));
        ScalarExpr none = Lit(LiteralValue.NewNull(LogicalTypes.Null));
        ScalarExpr made = Fn(ScalarFunction.AsStruct, ScalarExpr.NewAlias(Col("k"), "a"), ScalarExpr.NewAlias(Text(Long), "b"), Col("n0"), ScalarExpr.NewAlias(Col("n5"), "inner"), ScalarExpr.NewAlias(none, "z"));
        // Null for a null key: the struct is then the other branch's.
        ScalarExpr small = Bin(BinaryOp.Lt, Col("k"), Int(4));
        ScalarExpr missing = ScalarExpr.NewConditional(small, none, made), present = ScalarExpr.NewConditional(small, Col("n5"), none);
        LogicalPlan plan = Project(LogicalPlan.NewFilter(table.Scan(), Below(70)),
            ("id", Col("id")),
            ("s", made),
            ("a", Field(made, "a")),
            ("items", Fn(ScalarFunction.ListLen, Field(made, "n0"))),
            ("q", Field(Col("n5"), "q")),
            ("r", Fn(ScalarFunction.StructFieldByIndex, Col("n5"), Int(2))),
            ("inner_r", Field(Field(made, "inner"), "r")),
            ("next", Bin(BinaryOp.Add, ScalarExpr.NewCast(Field(Col("n5"), "r"), LogicalTypes.Int64, false), Lit(LiteralValue.NewInt64(1)))),
            ("m", missing),
            ("ma", Field(missing, "a")),
            ("mb", Field(missing, "b")),
            ("gone", ScalarExpr.NewUnary(UnaryOp.IsNull, missing)),
            ("p", present),
            ("same", Bin(BinaryOp.Eq, missing, made)),
            // What the struct is made of fails on the rows of the other branch, which never compute it.
            ("safe", Field(ScalarExpr.NewConditional(Bin(BinaryOp.GtEq, Col("id"), Lit(LiteralValue.NewInt64(100))), none, Fn(ScalarFunction.AsStruct, ScalarExpr.NewAlias(ScalarExpr.NewCast(Col("id"), LogicalTypes.Int8, true), "t"))), "t")),
            ("never", Lit(LiteralValue.NewNull(LogicalType.NewArrow(NestedArrays.Types[Structs])))),
            ("never_q", Field(Lit(LiteralValue.NewNull(LogicalType.NewArrow(NestedArrays.Types[Structs]))), "q")));
        Dictionary<long, string[]> expected = [];
        foreach (RecordBatch batch in table.Batches)
        {
            var lists = (ListArray)batch.Column(3 + Lists);
            var structs = (StructArray)batch.Column(3 + Structs);
            for (int i = 0; i < batch.Length; i++)
            {
                int? k = ((Int32Array)batch.Column(1)).GetValue(i);
                if (((Int32Array)batch.Column(2)).GetValue(i)!.Value >= 70) continue;
                string key = k?.ToString() ?? "null", list = NestedArrays.Render(lists, i), inner = NestedArrays.Render(structs, i);
                string s = $"{{{key},{Long},{list},{inner},null}}";
                string Of(int field) => structs.IsNull(i) ? "null" : NestedArrays.Render(structs.Fields[field], i);
                bool isSmall = k < 4;
                long id = ((Int64Array)batch.Column(0)).GetValue(i)!.Value;
                expected.Add(id,
                [
                    s, key, lists.IsNull(i) ? "null" : lists.GetValueLength(i).ToString(), Of(1), Of(2), Of(2), Of(2) == "null" ? "null" : (int.Parse(Of(2)) + 1).ToString(),
                    isSmall ? "null" : s, isSmall ? "null" : key, isSmall ? "null" : Long, isSmall.ToString(), isSmall ? inner : "null", isSmall ? "null" : "True", id >= 100 ? "null" : id.ToString(), "null", "null",
                ]);
            }
        }
        Assert.Contains(expected.Values, static row => row[7] == "null" && row[11] != "null");
        Assert.Contains(expected.Values, static row => row[1] == "null" && row[7] != "null");
        Assert.Contains(expected.Values, static row => row[3] != "null");
        static string Shown(IArrowArray column, int i) => column is UInt32Array counts ? counts.GetValue(i)?.ToString() ?? "null" : NestedArrays.Render(column, i);
        foreach (EngineOptions way in Ways)
        {
            using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(table.Source)], way).Execute();
            int rows = 0;
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                using (batch)
                {
                    Assert.Equal(["a", "b", "n0", "inner", "z"], ((StructType)batch.Schema.GetFieldByName("s").DataType).Fields.Select(static f => f.Name));
                    Assert.True(Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypes.SameType(NestedArrays.Types[Structs], batch.Schema.GetFieldByName("never").DataType));
                    for (int i = 0; i < batch.Length; i++, rows++)
                    {
                        long id = ((Int64Array)batch.Column(0)).GetValue(i)!.Value;
                        string[] got = [.. Enumerable.Range(1, batch.ColumnCount - 1).Select(c => Shown(batch.Column(c), i))];
                        if (!(expected[id].SequenceEqual(got))) Assert.Fail($"{way}: row {id}:\n{string.Join(" | ", got)}\nnot\n{string.Join(" | ", expected[id])}");
                    }
                }
            }
            Assert.Equal(expected.Count, rows);
        }

        // Rows grouped by a struct made of their columns: a group for each value, and the key comes back with its fields.
        LogicalPlan grouped = LogicalPlan.NewGroupBy(table.Scan(), ListModule.OfArray([ScalarExpr.NewAlias(Fn(ScalarFunction.AsStruct, ScalarExpr.NewAlias(Col("k"), "a"), ScalarExpr.NewAlias(Bin(BinaryOp.Lt, Col("sel"), Int(50)), "low"), ScalarExpr.NewAlias(Lit(LiteralValue.NewNull(LogicalType.NewArrow(NestedArrays.Types[Structs]))), "none")), "key")]),
            ListModule.OfArray([Tuple.Create("rows", ScalarExpr.NewAggregation(AggKind.Len, FSharpOption<ScalarExpr>.None, false))]), FSharpOption<ScalarExpr>.None, false);
        List<string> counted = [.. table.Rows.GroupBy(static r => (r.K, r.Sel < 50)).Select(static g => $"{{{g.Key.K?.ToString() ?? "null"},{g.Key.Item2},null}}: {g.Count()}").Order(StringComparer.Ordinal)];
        foreach (EngineOptions way in Ways)
        {
            using IBatchStream stream = CompiledQuery.Create(grouped, [SourceBinding.NewTable(table.Source)], way).Execute();
            List<string> got = [];
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                using (batch)
                {
                    for (int i = 0; i < batch.Length; i++) got.Add($"{NestedArrays.Render(batch.Column(0), i)}: {Shown(batch.Column(1), i)}");
                }
            }
            got.Sort(StringComparer.Ordinal);
            Assert.Equal(counted, got);
        }
    }

    /// <summary>
    /// Behind a filter, every way: the sum, the mean, the least and the greatest item of a list (null items passed over, an
    /// empty list's sum 0 and its others null, a null list's null), whether it holds a value (a null one by the flag), its
    /// strings joined (a null item as none), and a list made of the row's values, are what the arrays hold.
    /// </summary>
    [Fact]
    public void Lists_AreSummedSearchedJoinedAndMade()
    {
        using Table table = new(new Random(15), 300, 0);
        const int Longs = 0, Texts = 1, Views = 2, Flags = 3, Ints = 9;
        Assert.True(NestedArrays.Types[Longs] is ListType { ValueDataType: Int64Type } && NestedArrays.Types[Texts] is ListType { ValueDataType: StringType } && NestedArrays.Types[Views] is ListType { ValueDataType: StringViewType }
            && NestedArrays.Types[Flags] is ListType { ValueDataType: BooleanType } && NestedArrays.Types[Ints] is LargeListType { ValueDataType: Int32Type });
        static ScalarExpr Holds(string list, ScalarExpr value, bool nullsEqual) => Fn(ScalarFunction.NewListContains(nullsEqual), Col(list), value);
        ScalarExpr made = Fn(ScalarFunction.ListOf, Col("k"), Col("sel"), Int(7));
        // A value the list holds (its greatest, null where it has none), or one it seldom does.
        ScalarExpr value = ScalarExpr.NewConditional(Below(30), Fn(ScalarFunction.ListMax, Col("n9")), Bin(BinaryOp.Multiply, Col("k"), Int(100)));
        LogicalPlan plan = Project(LogicalPlan.NewFilter(table.Scan(), Below(60)),
            ("id", Col("id")),
            ("sum", Fn(ScalarFunction.ListSum, Col("n0"))),
            ("ints", Fn(ScalarFunction.ListSum, Col("n9"))),
            ("mean", Fn(ScalarFunction.ListMean, Col("n9"))),
            ("least", Fn(ScalarFunction.ListMin, Col("n0"))),
            ("greatest", Fn(ScalarFunction.ListMax, Col("n9"))),
            ("first", Fn(ScalarFunction.ListMin, Col("n1"))),
            ("last", Fn(ScalarFunction.ListMax, Col("n2"))),
            ("any", Fn(ScalarFunction.ListMax, Col("n3"))),
            ("all", Fn(ScalarFunction.ListMin, Col("n3"))),
            ("holds", Holds("n9", value, true)),
            ("holds_sql", Holds("n9", value, false)),
            ("holds_text", Holds("n1", ScalarExpr.NewConditional(Below(30), Fn(ScalarFunction.ListMin, Col("n1")), Lit(LiteralValue.NewString("t7"))), false)),
            ("joined", Fn(ScalarFunction.NewListJoin(false), Col("n2"), Lit(LiteralValue.NewString("+")))),
            ("made", made),
            ("made_sum", Fn(ScalarFunction.ListSum, made)));
        // A sum of decimals that has more than 38 digits where id is 100 or more: on the other branch of a test it fails no row, read it fails the query.
        var wide = LogicalType.NewArrow(new Decimal128Type(38, 0));
        ScalarExpr most = ScalarExpr.NewCast(Lit(LiteralValue.NewDecimal(decimal.MaxValue)), wide, true), billions = ScalarExpr.NewBinary(BinaryOp.Multiply, most, ScalarExpr.NewCast(Lit(LiteralValue.NewInt64(1_000_000_000)), wide, true));
        ScalarExpr large = Lit(LiteralValue.NewInt64(100));
        ScalarExpr item = ScalarExpr.NewConditional(Bin(BinaryOp.GtEq, Col("id"), large), billions, ScalarExpr.NewCast(Col("id"), wide, true));
        ScalarExpr total = Fn(ScalarFunction.ListSum, Fn(ScalarFunction.ListOf, item, item));
        LogicalPlan guarded = Project(table.Scan(), ("id", Col("id")), ("t", ScalarExpr.NewConditional(Bin(BinaryOp.GtEq, Col("id"), large), ScalarExpr.NewCast(Lit(LiteralValue.NewInt64(-1)), wide, true), total)));
        foreach (EngineOptions way in Ways)
        {
            using IBatchStream stream = CompiledQuery.Create(guarded, [SourceBinding.NewTable(table.Source)], way).Execute();
            Assert.All(Tables.Rows(stream), static row => Assert.Equal((long)row[0]! >= 100 ? -1m : 2 * (long)row[0]!, row[1]));
            using IBatchStream failing = CompiledQuery.Create(Project(table.Scan(), ("t", total)), [SourceBinding.NewTable(table.Source)], way).Execute();
            Assert.Contains("38 digits", Assert.Throws<OverflowException>(() => Tables.Rows(failing)).Message);
        }
        static string Show(object? value) => value switch { null => "null", double d => d.ToString("R"), _ => value.ToString()! };
        Dictionary<long, string[]> expected = [];
        foreach (RecordBatch batch in table.Batches)
        {
            for (int i = 0; i < batch.Length; i++)
            {
                int? k = ((Int32Array)batch.Column(1)).GetValue(i);
                int sel = ((Int32Array)batch.Column(2)).GetValue(i)!.Value;
                if (sel >= 60) continue;
                // The items of a row's list as objects (strings as text); null for a null list.
                object?[]? Items(int column) => NestedArrays.Model(batch.Column(3 + column), i) is object?[] items ? [.. items.Select(static v => v is byte[] text ? System.Text.Encoding.UTF8.GetString(text) : v)] : null;
                object?[]? longs = Items(Longs), texts = Items(Texts), views = Items(Views), flags = Items(Flags), ints = Items(Ints);
                static IEnumerable<T> Some<T>(object?[] items) => items.Where(static v => v is not null).Select(static v => (T)v!);
                int? looked = sel >= 30 ? k * 100 : ints is null || !Some<int>(ints).Any() ? null : Some<int>(ints).Max();
                expected.Add(((Int64Array)batch.Column(0)).GetValue(i)!.Value,
                [
                    Show(longs is null ? null : Some<long>(longs).Sum()),
                    Show(ints is null ? null : Some<int>(ints).Aggregate(0, static (a, b) => unchecked(a + b))),
                    Show(ints is null || !Some<int>(ints).Any() ? null : Some<int>(ints).Average()),
                    Show(longs is null || !Some<long>(longs).Any() ? null : Some<long>(longs).Min()),
                    Show(ints is null || !Some<int>(ints).Any() ? null : Some<int>(ints).Max()),
                    Show(texts is null ? null : Some<string>(texts).Min(StringComparer.Ordinal)),
                    Show(views is null ? null : Some<string>(views).Max(StringComparer.Ordinal)),
                    Show(flags is null || !Some<bool>(flags).Any() ? null : Some<bool>(flags).Max()),
                    Show(flags is null || !Some<bool>(flags).Any() ? null : Some<bool>(flags).Min()),
                    Show(ints is null ? null : ints.Contains(looked)),
                    Show(ints is null || looked is null ? null : ints.Contains(looked)),
                    Show(texts is null || sel < 30 && !Some<string>(texts).Any() ? null : texts.Contains(sel < 30 ? Some<string>(texts).Min(StringComparer.Ordinal) : "t7")),
                    Show(views is null ? null : string.Join("+", views)),
                    $"[{Show(k)},{sel},7]",
                    Show((k ?? 0) + sel + 7),
                ]);
            }
        }
        // (A column that is one value for every row checks nothing.)
        for (int c = 0; c < 13; c++) Assert.True(expected.Values.Select(row => row[c]).Distinct().Count() > 2, $"column {c}");
        foreach (EngineOptions way in Ways)
        {
            using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(table.Source)], way).Execute();
            int rows = 0;
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                using (batch)
                {
                    for (int i = 0; i < batch.Length; i++, rows++)
                    {
                        long id = ((Int64Array)batch.Column(0)).GetValue(i)!.Value;
                        string[] got = [.. Enumerable.Range(1, batch.ColumnCount - 1).Select(c => batch.Column(c) is ListArray or LargeListArray ? NestedArrays.Render(batch.Column(c), i) : Show(Tables.Value(batch.Column(c), i)))];
                        if (!(expected[id].SequenceEqual(got))) Assert.Fail($"{way}: row {id}:\n{string.Join(" | ", got)}\nnot\n{string.Join(" | ", expected[id])}");
                    }
                }
            }
            Assert.Equal(expected.Count, rows);
        }
    }

    /// <summary>
    /// Behind a filter, every way: the first and the last items of a list, those from an offset on (a count below 0 none, a
    /// null one a null list), its items the other way around, in the order of the rule (a null first, equal ones as they
    /// were) and each once in the order of its first place, and the items two lists share, have together or one has
    /// alone, are what the tests' own comparer makes of the arrays.
    /// </summary>
    [Fact]
    public void Lists_AreCutTurnedOrderedAndPutTogether()
    {
        using Table table = new(new Random(16), 300, 0);
        const int Longs = 0, Texts = 1, Flags = 3, Ints = 9;
        static ScalarExpr Long(long value) => Lit(LiteralValue.NewInt64(value));
        ScalarExpr less = Bin(BinaryOp.Subtract, Col("k"), Int(2)), head = Fn(ScalarFunction.ListHead, Col("n9"), Int(3)), tail = Fn(ScalarFunction.ListTail, Col("n9"), Int(3));
        LogicalPlan plan = Project(LogicalPlan.NewFilter(table.Scan(), Below(60)),
            ("id", Col("id")),
            ("head", Fn(ScalarFunction.ListHead, Col("n0"), Int(2))),
            ("tail", Fn(ScalarFunction.ListTail, Col("n1"), less)),
            ("slice", Fn(ScalarFunction.ListSlice, Col("n9"), Int(1), less)),
            ("skip", Fn(ScalarFunction.ListSlice, Col("n0"), less, Long(long.MaxValue))),
            ("turned", Fn(ScalarFunction.ListReverse, Col("n1"))),
            ("ordered", Fn(ScalarFunction.ListSort, Col("n1"), Lit(LiteralValue.NewBool(false)))),
            ("down", Fn(ScalarFunction.ListSort, Col("n9"), Lit(LiteralValue.NewBool(true)))),
            ("once", Fn(ScalarFunction.ListUnique, Col("n3"))),
            ("texts", Fn(ScalarFunction.ListUnique, Col("n1"))),
            ("both", Fn(ScalarFunction.ListIntersection, head, tail)),
            ("either", Fn(ScalarFunction.ListUnion, head, tail)),
            ("alone", Fn(ScalarFunction.ListDifference, Col("n9"), tail)),
            // Strings of two columns, long ones among them: the items of both in one list.
            ("strings", Fn(ScalarFunction.ListUnion, Col("n1"), Col("n2"))),
            ("shared", Fn(ScalarFunction.ListIntersection, Col("n2"), Col("n1"))),
            // A list made of a list's items is a value as another: compared, and tested for null.
            ("same", Bin(BinaryOp.Eq, Fn(ScalarFunction.ListSort, Col("n9"), Lit(LiteralValue.NewBool(false))), Fn(ScalarFunction.ListReverse, Fn(ScalarFunction.ListSort, Col("n9"), Lit(LiteralValue.NewBool(true)))))),
            ("none", ScalarExpr.NewUnary(UnaryOp.IsNull, Fn(ScalarFunction.ListReverse, Col("n0")))));
        static string Show(IEnumerable<object?>? items) =>
            items is null ? "null" : "[" + string.Join(",", items.Select(static v => v switch { null => "null", byte[] text => System.Text.Encoding.UTF8.GetString(text), _ => v.ToString() })) + "]";
        static List<object?> Once(IEnumerable<object?> items)
        {
            List<object?> kept = [];
            foreach (object? item in items)
            {
                if (!kept.Any(k => NestedArrays.Compare(k, item) == 0)) kept.Add(item);
            }
            return kept;
        }
        static bool In(IEnumerable<object?> items, object? item) => items.Any(v => NestedArrays.Compare(v, item) == 0);
        var rule = Comparer<object?>.Create(NestedArrays.Compare);
        Dictionary<long, string[]> expected = [];
        foreach (RecordBatch batch in table.Batches)
        {
            for (int i = 0; i < batch.Length; i++)
            {
                int? k = ((Int32Array)batch.Column(1)).GetValue(i);
                if (((Int32Array)batch.Column(2)).GetValue(i)!.Value >= 60) continue;
                object?[]? Items(int column) => NestedArrays.Model(batch.Column(3 + column), i) as object?[];
                object?[]? longs = Items(Longs), texts = Items(Texts), flags = Items(Flags), ints = Items(Ints), views = Items(2);
                int? count = k - 2;
                object?[]? first = ints?.Take(3).ToArray(), last = ints?.TakeLast(3).ToArray();
                expected.Add(((Int64Array)batch.Column(0)).GetValue(i)!.Value,
                [
                    Show(longs?.Take(2)),
                    Show(texts is null || count is null ? null : texts.TakeLast(Math.Max(0, count.Value))),
                    Show(ints is null || count is null ? null : ints.Skip(1).Take(Math.Max(0, count.Value))),
                    Show(longs is null || count is null ? null : longs.Skip(Math.Max(0, count.Value))),
                    Show(texts?.Reverse()),
                    Show(texts?.OrderBy(static v => v, rule)),
                    Show(ints?.OrderByDescending(static v => v, rule)),
                    Show(flags is null ? null : Once(flags)),
                    Show(texts is null ? null : Once(texts)),
                    Show(ints is null ? null : Once(first!).Where(v => In(last!, v))),
                    Show(ints is null ? null : Once([.. first!, .. last!])),
                    Show(ints is null ? null : Once(ints).Where(v => !In(last!, v))),
                    Show(texts is null || views is null ? null : Once([.. texts, .. views])),
                    Show(texts is null || views is null ? null : Once(views).Where(v => In(texts, v))),
                    // (Sorted down and turned is sorted up but for equal items, which are the same either way.)
                    ints is null ? "null" : "True",
                    (longs is null).ToString(),
                ]);
            }
        }
        for (int c = 0; c < 12; c++) Assert.True(expected.Values.Select(row => row[c]).Distinct().Count() > 10, $"column {c}");
        // Equal items among a list's, lists the two parts of which share items, and a count below 0, are among them.
        Assert.Contains(expected.Values, static row => row[8].Split(',').Length < row[4].Split(',').Length);
        Assert.Contains(expected.Values, static row => row[9].Length > 2 && row[11].Length > 2);
        foreach (EngineOptions way in Ways)
        {
            using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(table.Source)], way).Execute();
            int rows = 0;
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                using (batch)
                {
                    for (int i = 0; i < batch.Length; i++, rows++)
                    {
                        long id = ((Int64Array)batch.Column(0)).GetValue(i)!.Value;
                        string[] got = [.. Enumerable.Range(1, batch.ColumnCount - 1).Select(c => NestedArrays.Render(batch.Column(c), i))];
                        if (!(expected[id].SequenceEqual(got))) Assert.Fail($"{way}: row {id}:\n{string.Join(" | ", got)}\nnot\n{string.Join(" | ", expected[id])}");
                    }
                }
            }
            Assert.Equal(expected.Count, rows);
        }
    }

    /// <summary>
    /// A batch of the result, and of the rows a thread makes, ends before the items of a column of lists would pass what a
    /// batch may hold of them: the rows come all the same, in more batches, none with more items than that.
    /// </summary>
    [Fact]
    public void BatchesEndBeforeTheItemsOfTheirListsPassWhatTheyHold()
    {
        const int Most = 8192; // a morsel of 64 rows has 256 items of at most 16 bytes, and 1024 of 4 inside those: any goes into a batch alone
        using Table table = new(new Random(20261227), 1200, 0);
        EngineOptions[] ways = [.. ((int[])[1, 4]).Select(static threads => new EngineOptions(Threads: threads, BlockRows: 64, MorselRows: 64, BatchRows: 1 << 21, PassRows: 1 << 20) { ItemBytes = Most })];
        (LogicalPlan Plan, List<long?[]> Rows)[] plans =
        [
            (LogicalPlan.NewFilter(table.Scan(), Below(50)), Ids(table.Rows.Where(static r => r.Sel < 50).Select(static r => r.Id))),
            (LogicalPlan.NewSort(table.Scan(), ListModule.OfArray([new SortOrder(Col("id"), true, false)])), Ids(table.Rows.Select(static r => r.Id).OrderDescending())),
        ];
        foreach (var (plan, rows) in plans)
        {
            Check(plan, [table], ["id"], rows, ordered: true, ways: ways);
            foreach (EngineOptions way in ways)
            {
                int batches = 0;
                using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(table.Source)], way).Execute();
                while (stream.ReadNextRecordBatch() is { } batch)
                {
                    using (batch)
                    {
                        batches++;
                        if (!(((ListArray)batch.Column(batch.Schema.GetFieldIndex("n0"))).Values.Length * sizeof(long) <= Most)) Assert.Fail($"{way}: a batch of {batch.Length} rows");
                    }
                }
                if (!(batches > 1)) Assert.Fail($"{way}: {batches} batches"); // (a batch takes any number of rows here: more than one says the items cut it)
            }
        }
    }

    /// <summary>The pieces a thread gathers end where the items of their lists would not fit; pieces put together are counted first, and fail by name where one batch would not hold their items.</summary>
    [Fact]
    public void PiecesAreCutByItems_AndCountedBeforeTheyAreOne()
    {
        using Table table = new(new Random(5), 500, 0);
        Schema schema = table.Batches[0].Schema;
        List<string> expected = [.. table.Batches.SelectMany(b => Enumerable.Range(0, b.Length).Select(i => NestedArrays.Render(b.Column(3), i)))];

        long made = 0;
        using (Kaminari.Inazuma.Execution.PieceGatherer gatherer = new(schema, 1 << 20, rows => made += rows, itemBytes: 4096))
        using (Kaminari.Sazanami.Blocks.ArrowBlocks blocks = new())
        using (Kaminari.Sazanami.Blocks.BlockScratch scratch = new())
        {
            foreach (RecordBatch batch in table.Batches)
            {
                blocks.Open([.. Enumerable.Range(0, batch.ColumnCount).Select(batch.Column)], views: true);
                for (int start = 0; start < batch.Length; start += 50)
                {
                    scratch.Reset();
                    int length = Math.Min(50, batch.Length - start);
                    Kaminari.Sazanami.Blocks.ColumnBlock[] columns = [.. Enumerable.Range(0, batch.ColumnCount).Select(c => blocks.Block(c, start, length, scratch))];
                    gatherer.Append(columns, length, scratch);
                }
                blocks.Close();
            }
            List<RecordBatch> pieces = gatherer.Take();
            try
            {
                Assert.True(pieces.Count > 2, $"{pieces.Count} pieces");
                Assert.Equal(pieces.SkipLast(1).Sum(static p => (long)p.Length), made);
                Assert.Equal(expected, [.. pieces.SelectMany(b => Enumerable.Range(0, b.Length).Select(i => NestedArrays.Render(b.Column(3), i)))]);
            }
            finally
            {
                foreach (RecordBatch piece in pieces) piece.Dispose();
            }
        }

        // The table's batches are slices: the items of each are counted from where its rows start.
        using (RecordBatch whole = Kaminari.Inazuma.Execution.RowGatherer.Together(table.Batches, threads: 2))
        {
            Assert.Equal(expected, [.. Enumerable.Range(0, whole.Length).Select(i => NestedArrays.Render(whole.Column(3), i))]);
        }
        // (As the offsets say: a null row may have items too.)
        long items = table.Batches.Sum(static b => b.Length == 0 ? 0L : ((ListArray)b.Column(3)).ValueOffsets[b.Length] - ((ListArray)b.Column(3)).ValueOffsets[0]);
        using (RecordBatch whole = Kaminari.Inazuma.Execution.RowGatherer.Together(table.Batches, threads: 1, itemBytes: items * sizeof(long) + 100_000)) Assert.Equal(expected.Count, whole.Length);
        // n0's items alone pass it; so do those of a list inside a struct, with room for all the lists beside it.
        string message = Assert.Throws<NotSupportedException>(() => Kaminari.Inazuma.Execution.RowGatherer.Together(table.Batches, threads: 1, itemBytes: items * sizeof(long) - 1)).Message;
        Assert.Contains($"{items} items of lists at once, of 8 bytes each", message);
        Assert.Contains("2 GB", message);
        Schema inside = new([schema.GetFieldByName("n8")], null);
        List<RecordBatch> columns8 = [.. table.Batches.Select(b => new RecordBatch(inside, [b.Column(schema.GetFieldIndex("n8"))], b.Length))]; // not disposed: the columns are the table's
        Assert.Contains("items of lists at once", Assert.Throws<NotSupportedException>(() => Kaminari.Inazuma.Execution.RowGatherer.Together(columns8, threads: 1, itemBytes: 64)).Message);
    }

    /// <summary>
    /// Rows sorted by a column of lists, maps or structs come in the order of the rule (a null inside a value the smallest;
    /// whole nulls where the sort says, the direction its own), those tied in the order of the next key; the first of them alone too.
    /// </summary>
    [Fact]
    public void RowsSortedByNestedValues_ComeInTheOrderOfTheRule()
    {
        using Table table = new(new Random(20261228), 300, 0);
        for (int c = 0; c < table.Names.Length; c++)
        {
            foreach (var (descending, nullsLast) in ((bool, bool)[])[(c % 2 == 0, false), (c % 2 == 1, true)])
            {
                int at = c;
                List<(long Id, object? Value)> rows = [.. table.Rows.Select(r => (r.Id, table.Models[r.Id][at]))];
                rows.Sort((a, b) =>
                {
                    if (a.Value is null || b.Value is null)
                    {
                        int nulls = (a.Value is null ? 0 : 1) - (b.Value is null ? 0 : 1);
                        if (nulls != 0) return nullsLast ? -nulls : nulls;
                    }
                    int values = NestedArrays.Compare(a.Value, b.Value);
                    return values != 0 ? (descending ? -values : values) : a.Id.CompareTo(b.Id);
                });
                LogicalPlan sorted = LogicalPlan.NewSort(table.Scan(), ListModule.OfArray([new SortOrder(Col(table.Names[c]), descending, nullsLast), new SortOrder(Col("id"), false, false)]));
                Check(sorted, [table], ["id"], Ids(rows.Select(static r => r.Id)), ordered: true);
                Check(LogicalPlan.NewLimit(sorted, 0, 40), [table], ["id"], Ids(rows.Take(40).Select(static r => r.Id)), ordered: true);
            }
        }
    }

    /// <summary>Rows grouped by a column of lists, maps or structs: a group for each value (a null among them), whatever the threads and however the tables are put together; the keys come back as the values.</summary>
    [Fact]
    public void RowsGroupedByNestedValues_AreCountedByValue()
    {
        using Table table = new(new Random(20261229), 300, 0);
        // The same rows again: every value has rows in two batches at least.
        using Table again = new(new Random(20261229), 300, 0);
        EngineOptions[] ways = [.. Ways, new(Threads: 4, BlockRows: 64, MorselRows: 256, RowsApart: 64, MostApart: 256)];
        ScalarExpr count = ScalarExpr.NewAggregation(AggKind.Len, FSharpOption<ScalarExpr>.None, false), sum = ScalarExpr.NewAggregation(AggKind.Sum, FSharpOption<ScalarExpr>.Some(Col("id")), false);
        for (int c = 0; c < table.Names.Length; c++)
        {
            int at = c;
            Dictionary<string, (long Count, long Sum)> expected = table.Rows.GroupBy(r => table.Nested[r.Id][at]).ToDictionary(static g => g.Key, static g => (2L * g.Count(), 2 * g.Sum(static r => r.Id)));
            LogicalPlan both = LogicalPlan.NewUnion(table.Scan(0), again.Scan(1), true);
            LogicalPlan plan = LogicalPlan.NewGroupBy(both, ListModule.OfArray([Col(table.Names[c])]), ListModule.OfArray([Tuple.Create("c", count), Tuple.Create("t", sum)]), FSharpOption<ScalarExpr>.None, false);
            foreach (EngineOptions way in ways)
            {
                Dictionary<string, (long Count, long Sum)> got = [];
                using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(table.Source), SourceBinding.NewTable(again.Source)], way).Execute();
                while (stream.ReadNextRecordBatch() is { } batch)
                {
                    using (batch)
                    {
                        Assert.True(Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypes.SameType(NestedArrays.Types[c], batch.Column(0).Data.DataType), $"{table.Names[c]} came as {batch.Column(0).Data.DataType.Name}");
                        for (int i = 0; i < batch.Length; i++)
                            if (!(got.TryAdd(NestedArrays.Render(batch.Column(0), i), (Number(batch.Column(1), i), Number(batch.Column(2), i))))) Assert.Fail($"{way}: {table.Names[c]}: a value in two groups");
                    }
                }
                Assert.Equal(expected.OrderBy(static g => g.Key, StringComparer.Ordinal), got.OrderBy(static g => g.Key, StringComparer.Ordinal));
            }
        }
    }

    /// <summary>Rows joined by a column of lists, maps or structs match where the values are the same, nulls inside them too; a row whose value is null matches none.</summary>
    [Fact]
    public void RowsJoinedByNestedValues_MatchByValue()
    {
        // The same values on both sides, row by row; more of them on the left.
        using Table left = new(new Random(77), 120, 0), right = new(new Random(77), 60, 100_000);
        for (int c = 0; c < left.Names.Length; c++)
        {
            int at = c;
            string name = left.Names[c];
            LogicalPlan Joined(JoinKind kind) => LogicalPlan.NewJoin(left.Scan(0), right.Scan(1), ListModule.OfArray([Col(name)]), ListModule.OfArray([Col(name)]), kind,
                FSharpOption<string>.Some("_r"), JoinKeyCoalescing.KeepBoth, false, true);
            ILookup<string, long> byValue = right.Rows.Where(r => right.Models[r.Id][at] is not null).ToLookup(r => right.Nested[r.Id][at], static r => r.Id);
            IEnumerable<long> Matches(long id) => left.Models[id][at] is null ? [] : byValue[left.Nested[id][at]];
            List<long?[]> inner = [.. left.Rows.SelectMany(l => Matches(l.Id).Select(r => (long?[])[l.Id, r]))];
            Assert.True(inner.Count > 0, $"{name}: {inner.Count} pairs");
            Check(Joined(JoinKind.Inner), [left, right], ["id", "id_r"], inner, ordered: false);
            Check(Joined(JoinKind.Left), [left, right], ["id", "id_r"], [.. left.Rows.SelectMany(l => Matches(l.Id).Select(r => (long?[])[l.Id, r]).DefaultIfEmpty([l.Id, null]))], ordered: false);
            Check(Joined(JoinKind.Semi), [left], ["id"], Ids(left.Rows.Where(l => Matches(l.Id).Any()).Select(static l => l.Id)), ordered: false, [left, right]);
            Check(Joined(JoinKind.Anti), [left], ["id"], Ids(left.Rows.Where(l => !Matches(l.Id).Any()).Select(static l => l.Id)), ordered: false, [left, right]);
            HashSet<long> matched = [.. inner.Select(static p => p[1]!.Value)];
            Check(Joined(JoinKind.Full), [left, right], ["id", "id_r"],
                [.. left.Rows.SelectMany(l => Matches(l.Id).Select(r => (long?[])[l.Id, r]).DefaultIfEmpty([l.Id, null])), .. right.Rows.Where(r => !matched.Contains(r.Id)).Select(static r => (long?[])[null, r.Id])], ordered: false);
        }
        // Rows that are distinct by all their columns, nested ones among them, are each there once.
        Check(LogicalPlan.NewUnion(left.Scan(), left.Scan(), false), [left], ["id"], Ids(left.Rows.Select(static r => r.Id)), ordered: false);
        // A window over the rows of each value.
        ScalarExpr sum = Over(ScalarExpr.NewAggregation(AggKind.Sum, FSharpOption<ScalarExpr>.Some(Col("sel")), false), [Col("n3")]);
        Check(WithColumns(left.Scan(), ("s", sum)), [left], ["id"], Ids(left.Rows.Select(static r => r.Id)), ordered: false);
    }

    internal static long Number(IArrowArray column, int i) => column switch
    {
        Int64Array x => x.GetValue(i)!.Value,
        DurationArray x => x.GetValue(i)!.Value,
        UInt32Array x => x.GetValue(i)!.Value,
        UInt64Array x => checked((long)x.GetValue(i)!.Value),
        Int32Array x => x.GetValue(i)!.Value,
        _ => throw new NotSupportedException(column.Data.DataType.Name),
    };

    /// <summary>
    /// Through SQL over a file DuckDB wrote: rows grouped, made distinct, joined and partitioned by maps, lists and structs
    /// (nulls inside them, values that repeat) are DuckDB's rows; so are rows sorted by lists without a null item (where a
    /// null item sorts DuckDB differs: SEMANTICS.md). (SQL compares maps alone with <c>=</c> yet: joins by lists and structs are in
    /// <see cref="RowsJoinedByNestedValues_MatchByValue"/>.)
    /// </summary>
    [Fact]
    public void NestedKeysOfAFile_GroupMatchAndSortAsDuckDBDoes()
    {
        string directory = Directory.CreateTempSubdirectory("inazuma-nested-keys").FullName;
        try
        {
            using (var connection = new DuckDB.NET.Data.DuckDBConnection("Data Source=:memory:"))
            {
                connection.Open();
                using var command = connection.CreateCommand();
                command.CommandText = $$"""
                    COPY (SELECT i AS id,
                        CASE WHEN i % 13 = 0 THEN NULL WHEN i % 13 = 1 THEN MAP {}::MAP(VARCHAR, INTEGER)
                            ELSE MAP {'a': (i % 5)::INTEGER, 'k' || (i % 3): CASE WHEN i % 4 = 0 THEN NULL ELSE (i % 2)::INTEGER END} END AS m,
                        CASE WHEN i % 11 = 0 THEN NULL WHEN i % 11 = 1 THEN []::BIGINT[] ELSE [i % 4, NULL, i % 3] END AS l,
                        CASE WHEN i % 17 = 0 THEN NULL ELSE {'a': (i % 3)::INTEGER, 'b': CASE WHEN i % 5 = 0 THEN NULL ELSE 'a text of more than twelve bytes ' || (i % 4) END, 'c': [i % 2, i % 3]} END AS s,
                        CASE WHEN i % 19 = 0 THEN NULL WHEN i % 4 = 0 THEN []::BIGINT[] WHEN i % 4 = 1 THEN [(i % 7) - 3] WHEN i % 4 = 2 THEN [(i % 7) - 3, i % 5] ELSE [(i % 7) - 3, i % 5, -(i % 3)] END AS o,
                        CASE WHEN i % 7 = 0 THEN NULL WHEN i % 11 = 1 THEN []::BIGINT[] ELSE [i % 2, NULL, i % 3] END AS l2,
                        CASE WHEN i % 6 = 0 THEN NULL ELSE {'a': (i % 2)::INTEGER, 'b': CASE WHEN i % 5 = 0 THEN NULL ELSE 'a text of more than twelve bytes ' || (i % 4) END, 'c': [i % 2, i % 3]} END AS s2,
                        {'b': 'x', 'a': (i % 3)::INTEGER, 'c': [i % 2, i % 3]} AS r,
                        [(i % 4)::INTEGER] AS li
                        FROM range(500) t(i)) TO '{{directory}}/w.parquet' (FORMAT parquet, ROW_GROUP_SIZE 120);
                    """;
                command.ExecuteNonQuery();
            }
            SqlCatalog catalog = new();
            catalog.Register("w", Kaminari.Inazuma.Files.ParquetBatchSource.Open(Path.Combine(directory, "w.parquet")));
            // <x>: a nested column of the result, which DuckDB gives as JSON (under another name: a sort by the column is none by its text).
            (string Sql, bool Ordered)[] queries =
            [
                ("SELECT <m>, CAST(count(*) AS BIGINT) AS c, CAST(sum(id) AS BIGINT) AS t FROM w GROUP BY m", false),
                ("SELECT <l>, CAST(count(*) AS BIGINT) AS c, CAST(min(id) AS BIGINT) AS t FROM w GROUP BY l", false),
                ("SELECT <s>, CAST(count(*) AS BIGINT) AS c FROM w GROUP BY s", false),
                ("SELECT <o>, CAST(count(*) AS BIGINT) AS c FROM w GROUP BY o", false),
                ("SELECT <m>, <l>, CAST(count(*) AS BIGINT) AS c FROM w GROUP BY m, l", false),
                ("SELECT id % 3 AS k, <s>, CAST(max(id) AS BIGINT) AS c FROM w GROUP BY id % 3, s", false),
                ("SELECT DISTINCT <s> FROM w", false),
                ("SELECT DISTINCT <l>, <o> FROM w", false),
                ("SELECT a.id AS x, b.id AS y FROM w a JOIN w b ON a.m = b.m WHERE a.id < 60 AND b.id < 200", false),
                ("SELECT a.id AS x, b.id AS y FROM (SELECT * FROM w WHERE id < 50) a LEFT JOIN (SELECT * FROM w WHERE id BETWEEN 100 AND 180) b ON a.m = b.m", false),
                ("SELECT a.id AS x, b.id AS y FROM w a JOIN w b ON a.m = b.m AND a.id % 5 = b.id % 5 WHERE a.id < 100 AND b.id > 400", false),
                // Lists and structs of one type compared: a null inside equals a null, a whole null gives null.
                ("SELECT id FROM w WHERE l = l2", false),
                ("SELECT id FROM w WHERE l <> l2", false),
                ("SELECT id FROM w WHERE (l = l2) IS NULL", false),
                ("SELECT id FROM w WHERE s = s2", false),
                ("SELECT id FROM w WHERE s <> s2", false),
                ("SELECT a.id AS x, b.id AS y FROM w a JOIN w b ON a.l = b.l2 WHERE a.id < 60 AND b.id < 200", false),
                ("SELECT a.id AS x, b.id AS y FROM w a JOIN w b ON a.s = b.s2 WHERE a.id < 60 AND b.id < 150", false),
                ("SELECT id, CAST(count(*) OVER (PARTITION BY m) AS BIGINT) AS c FROM w", false),
                ("SELECT id, CAST(row_number() OVER (PARTITION BY l ORDER BY id) AS BIGINT) AS r FROM w", false),
                ("SELECT id, CAST(rank() OVER (PARTITION BY id % 2 ORDER BY o) AS BIGINT) AS r FROM w", false),
                // Picked by each group's number, however the rows are shared out and the tables merged; counted, and each once.
                ("SELECT id % 7 AS g, <m>, <l>, <s>, <o> FROM (SELECT id % 7 AS id, arg_min(m, id) AS m, max_by(l, id) AS l, any_value(s ORDER BY id) AS s, any_value(o ORDER BY id DESC) AS o FROM w GROUP BY id % 7) x", false),
                ("SELECT id, <m>, <l>, <s>, <o> FROM (SELECT id - id % 3 AS id, max_by(m, id) AS m, any_value(l ORDER BY id DESC) AS l, arg_min(s, id) AS s, arg_max(o, id) AS o FROM w GROUP BY id - id % 3) x", false),
                ("SELECT <m>, <l>, <s>, <o> FROM (SELECT any_value(m ORDER BY id DESC) AS m, arg_max(l, id) AS l, arg_max(s, id) AS s, arg_min(o, id) AS o FROM w) x", false),
                ("SELECT id % 7 AS g, CAST(count(m) AS BIGINT) AS a, CAST(count(DISTINCT m) AS BIGINT) AS b, CAST(count(DISTINCT s) AS BIGINT) AS c, CAST(len(array_agg(DISTINCT l)) AS BIGINT) AS d, CAST(len(array_agg(DISTINCT s)) AS BIGINT) AS e FROM w GROUP BY id % 7", false),
                ("SELECT id, <m>, <l>, <s>, <o> FROM (SELECT id, lag(m) OVER (ORDER BY id) AS m, first_value(l) OVER (PARTITION BY id % 9 ORDER BY id) AS l, any_value(s ORDER BY id) OVER (PARTITION BY id % 9) AS s, lead(o, 2) OVER (PARTITION BY id % 4 ORDER BY id) AS o FROM w) x", false),
                ("SELECT id FROM w WHERE l NOT IN (SELECT l2 FROM w WHERE id < 3 AND l2 IS NOT NULL)", false),
                // Above rows that come sorted by the key: none of it leans on that order.
                ("SELECT <m>, CAST(count(*) AS BIGINT) AS c FROM (SELECT * FROM w ORDER BY m) x GROUP BY m", false),
                ("SELECT <o>, CAST(count(*) AS BIGINT) AS c FROM (SELECT * FROM w ORDER BY o) x GROUP BY o", false),
                ("SELECT DISTINCT <o> FROM (SELECT * FROM w ORDER BY o DESC) x", false),
                ("SELECT a.id AS x, b.id AS y FROM (SELECT * FROM w WHERE id < 60 ORDER BY m) a JOIN (SELECT * FROM w WHERE id < 200 ORDER BY m) b ON a.m = b.m", false),
                ("SELECT id, CAST(count(*) OVER (PARTITION BY o) AS BIGINT) AS c FROM (SELECT * FROM w ORDER BY o) x", false),
                ("SELECT id FROM (SELECT * FROM w ORDER BY o, id) x ORDER BY o, id", true),
                ("SELECT id FROM w ORDER BY o, id", true),
                ("SELECT id FROM w ORDER BY o DESC NULLS LAST, id", true),
                ("SELECT id, <o> FROM w ORDER BY o DESC NULLS FIRST, id DESC LIMIT 60", true),
                ("SELECT <o>, o_count FROM (SELECT o, CAST(count(*) AS BIGINT) AS o_count FROM w GROUP BY o) g ORDER BY o", true),
            ];
            foreach (var (sql, ordered) in queries)
            {
                string ours = sql, theirs = sql;
                foreach (string column in (string[])["m", "l", "s", "o"]) (ours, theirs) = (ours.Replace($"<{column}>", column), theirs.Replace($"<{column}>", $"to_json({column})::VARCHAR AS j_{column}"));
                List<string> expected = [.. SqlOracle.DuckDbRows(directory, theirs).Select(static row => string.Join(" | ", row.Select(static v => v?.ToString() ?? "null")))];
                var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, new MemoryBatchSourceTests.Backend(), ours);
                if (!ordered) expected.Sort(StringComparer.Ordinal);
                foreach (EngineOptions way in Ways)
                {
                    List<string> actual = [];
                    using IBatchStream stream = CompiledQuery.Create(plan, sources, way, inOrder).Execute();
                    while (stream.ReadNextRecordBatch() is { } batch)
                    {
                        using (batch)
                        {
                            for (int i = 0; i < batch.Length; i++) actual.Add(string.Join(" | ", Enumerable.Range(0, batch.ColumnCount).Select(c => Json(batch.Column(c), i))));
                        }
                    }
                    if (!ordered) actual.Sort(StringComparer.Ordinal);
                    Assert.True(expected.SequenceEqual(actual), $"{sql}, {way}: {actual.Count} rows for {expected.Count}; first that differs: {expected.Zip(actual).Select(static (p, i) => (i, p.First, p.Second)).FirstOrDefault(static p => p.First != p.Second)}");
                }
            }
            // Structs with their fields in another order and lists whose items do not meet are not compared: refused, naming both types.
            SqlException order = Assert.Throws<SqlException>(() => SqlFrontend.Plan(catalog, new MemoryBatchSourceTests.Backend(), "SELECT id FROM w WHERE s = r"));
            Assert.Contains("Cannot compare", order.Reason);
            Assert.Contains("in the same order. CAST(", order.Suggestion.Value);
            // What SQL's types let through and the engine does not do yet is refused by the engine, by name.
            foreach (string sql in (string[])["SELECT id FROM w WHERE l < l2"])
            {
                var (refusedPlan, refusedSources, _) = SqlFrontend.Plan(catalog, new MemoryBatchSourceTests.Backend(), sql);
                Assert.NotEmpty(Assert.Throws<UnsupportedPlanException>(() => CompiledQuery.Create(refusedPlan, refusedSources)).Parts);
            }
            SqlException items = Assert.Throws<SqlException>(() => SqlFrontend.Plan(catalog, new MemoryBatchSourceTests.Backend(), "SELECT id FROM w WHERE l <> [true]"));
            Assert.Contains("Cannot compare", items.Reason);
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    /// <summary>
    /// A group's values of the rows a condition holds for, as a list (in the order of the rows, however the threads took them and the
    /// tables were merged; none of them: a list without items) and under aggregates that pass nulls over; the same without keys.
    /// </summary>
    [Fact]
    public void AGroupsValues_OfTheRowsAConditionHoldsFor()
    {
        using Table table = new(new Random(63), 300, 0);
        EngineOptions[] ways = [.. Ways, new(Threads: 4, BlockRows: 64, MorselRows: 64, RowsApart: 4, MostApart: 8), new(Threads: 4, BlockRows: 64, MorselRows: 128, RowsApart: 2)];
        static ScalarExpr Of(AggKind kind, ScalarExpr value) => ScalarExpr.NewAggregation(kind, FSharpOption<ScalarExpr>.Some(value), false);
        foreach (int below in (int[])[40, 0, 1000])
        {
            ScalarExpr Kept(string name) => Fn(ScalarFunction.Filter, Col(name), Below(below));
            (string, ScalarExpr)[] aggregates = [("ids", Fn(ScalarFunction.Implode, Kept("id"), Flag(true))), ("ks", Of(AggKind.List, Kept("k"))), ("sum", Of(AggKind.Sum, ScalarExpr.NewCast(Kept("sel"), LogicalTypes.Int64, false))),
                ("count", Of(AggKind.Count, Kept("k"))), ("least", Of(AggKind.Min, Kept("id"))), ("all", Of(AggKind.List, Col("id"))),
                // A conversion that fails on the rows left out alone (below zero there): they are not converted.
                ("narrow", Fn(ScalarFunction.Implode, ScalarExpr.NewCast(Bin(BinaryOp.Subtract, Int(below - 1), Kept("sel")), LogicalTypes.UInt32, true), Flag(true)))];
            FSharpList<Tuple<string, ScalarExpr>> results = ListModule.OfSeq(aggregates.Select(static a => Tuple.Create(a.Item1, a.Item2)));
            foreach (bool keyed in (bool[])[true, false])
            {
                LogicalPlan plan = LogicalPlan.NewGroupBy(table.Scan(), keyed ? ListModule.OfArray([Col("k")]) : ListModule.Empty<ScalarExpr>(), results, FSharpOption<ScalarExpr>.None, true);
                List<(int? Key, List<(long Id, int? K, int Sel)> Rows)> expected = keyed ? [.. table.Rows.GroupBy(static r => r.K).Select(static g => (g.Key, g.ToList()))] : [(null, [.. table.Rows])];
                foreach (EngineOptions way in ways)
                {
                    int groups = 0;
                    using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(table.Source)], way).Execute();
                    while (stream.ReadNextRecordBatch() is { } batch)
                    {
                        using (batch)
                        {
                            int at = keyed ? 1 : 0;
                            var ids = (ListArray)batch.Column(at);
                            var ks = (ListArray)batch.Column(at + 1);
                            var all = (ListArray)batch.Column(at + 5);
                            var narrow = (ListArray)batch.Column(at + 6);
                            Assert.Equal(0, ids.NullCount + ks.NullCount);
                            for (int i = 0; i < batch.Length; i++, groups++)
                            {
                                int? key = keyed ? ((Int32Array)batch.Column(0)).GetValue(i) : null;
                                var group = expected.Single(g => g.Key == key).Rows;
                                List<(long Id, int? K, int Sel)> kept = [.. group.Where(r => r.Sel < below)];
                                string where = $"{way}, below {below}, group {key}";
                                Assert.True(kept.Select(static r => (long?)r.Id).SequenceEqual(Enumerable.Range(ids.ValueOffsets[i], ids.ValueOffsets[i + 1] - ids.ValueOffsets[i]).Select(j => ((Int64Array)ids.Values).GetValue(j))), $"{where}: other rows, or in another order");
                                Assert.True(kept.Select(static r => r.K).SequenceEqual(Enumerable.Range(ks.ValueOffsets[i], ks.ValueOffsets[i + 1] - ks.ValueOffsets[i]).Select(j => ((Int32Array)ks.Values).GetValue(j))), $"{where}: other values");
                                Assert.Equal(kept.Sum(static r => (long)r.Sel), Number(batch.Column(at + 2), i));
                                Assert.Equal(kept.Count(static r => r.K is not null), Number(batch.Column(at + 3), i));
                                Assert.Equal(kept.Count == 0, batch.Column(at + 4).IsNull(i));
                                if (kept.Count > 0) Assert.Equal(kept.Min(static r => r.Id), Number(batch.Column(at + 4), i));
                                Assert.True(kept.Select(r => (uint?)(below - 1 - r.Sel)).SequenceEqual(Enumerable.Range(narrow.ValueOffsets[i], narrow.ValueOffsets[i + 1] - narrow.ValueOffsets[i]).Select(j => ((UInt32Array)narrow.Values).GetValue(j))), $"{where}: other converted values");
                                // The list of every row beside it is whole.
                                Assert.Equal(group.Count, all.ValueOffsets[i + 1] - all.ValueOffsets[i]);
                            }
                        }
                    }
                    Assert.Equal(expected.Count, groups);
                }
            }
        }
    }

    /// <summary>
    /// A group's values as a list in an order of its own (`Implode` over `SortBy`): by the keys as a sort of rows puts them (a null
    /// key first or last as told, downwards, several keys), rows that tie in the order they came, however the threads took them and
    /// the tables were merged; of the rows a condition holds for (a key that would fail on the others is not computed there); each
    /// value once, before the order and after it; some by their number, the last ones; two lists of one value in two orders beside
    /// each other and beside the list in the order of the rows. The same without keys.
    /// </summary>
    [Fact]
    public void AGroupsValues_InAnOrderOfTheirOwn()
    {
        using Table table = new(new Random(64), 300, 0);
        using Table sorted = new(new Random(65), 300, 0, sorted: true);
        EngineOptions[] ways = [.. Ways, new(Threads: 4, BlockRows: 64, MorselRows: 64, RowsApart: 4, MostApart: 8), new(Threads: 4, BlockRows: 64, MorselRows: 128, RowsApart: 2)];
        static ScalarExpr By(ScalarExpr value, params (ScalarExpr Key, bool Descending, bool NullsLast)[] keys) =>
            ScalarExpr.NewSortBy(value, ListModule.OfSeq(keys.Select(static k => new SortOrder(k.Key, k.Descending, k.NullsLast))));
        static ScalarExpr Listed(ScalarExpr rows) => Fn(ScalarFunction.Implode, rows, Flag(true));
        static ScalarExpr Once(ScalarExpr rows) => Fn(ScalarFunction.Filter, rows, Fn(ScalarFunction.IsFirstDistinct, rows));
        const int Kept = 60;
        ScalarExpr Where(ScalarExpr value) => Fn(ScalarFunction.Filter, value, Below(Kept));
        ScalarExpr some = Bin(BinaryOp.GtEq, Col("sel"), Int(20));
        (string Name, ScalarExpr List, Func<List<(long Id, int? K, int Sel)>, IEnumerable<long?>> Expected)[] lists =
        [
            ("by sel", Listed(By(Col("id"), (Col("sel"), false, false))), static g => g.OrderBy(static r => r.Sel).Select(static r => (long?)r.Id)),
            ("by sel downwards", Listed(By(Col("id"), (Col("sel"), true, false))), static g => g.OrderByDescending(static r => r.Sel).Select(static r => (long?)r.Id)),
            ("in the order of the rows", Listed(Col("id")), static g => g.Select(static r => (long?)r.Id)),
            ("by two keys", Listed(By(Col("id"), (Below(50), true, false), (Col("sel"), false, false))), static g => g.OrderByDescending(static r => r.Sel < 50).ThenBy(static r => r.Sel).Select(static r => (long?)r.Id)),
            ("by k, nulls last", Listed(By(Col("id"), (Col("k"), false, true))), static g => g.OrderBy(static r => r.K is null).ThenBy(static r => r.K).Select(static r => (long?)r.Id)),
            ("by k downwards, nulls first", ScalarExpr.NewAggregation(AggKind.List, FSharpOption<ScalarExpr>.Some(By(Col("id"), (Col("k"), true, false))), false), static g => g.OrderBy(static r => r.K is not null).ThenByDescending(static r => r.K).Select(static r => (long?)r.Id)),
            ("by a sort over a sort", Listed(By(By(Col("id"), (Col("sel"), true, false)), (By(Col("k"), (Col("sel"), true, false)), false, false))), static g => g.OrderByDescending(static r => r.Sel).OrderBy(static r => r.K).Select(static r => (long?)r.Id)),
            ("where, by sel downwards", Listed(By(Where(Col("id")), (Where(Col("sel")), true, false))), static g => g.Where(static r => r.Sel < Kept).OrderByDescending(static r => r.Sel).Select(static r => (long?)r.Id)),
            // (The key is below zero on the rows left out, and no UInt32 there.)
            ("where, by a key of those rows alone", Listed(By(Where(Col("id")), (Where(ScalarExpr.NewCast(Bin(BinaryOp.Subtract, Int(Kept - 1), Col("sel")), LogicalTypes.UInt32, true)), false, false))),
                static g => g.Where(static r => r.Sel < Kept).OrderByDescending(static r => r.Sel).Select(static r => (long?)r.Id)),
            // (The second condition is no UInt32 on the rows the first leaves out.)
            ("where both", Listed(Fn(ScalarFunction.Filter, Where(Col("id")), Where(Bin(BinaryOp.LtEq, ScalarExpr.NewCast(Bin(BinaryOp.Subtract, Int(Kept - 1), Col("sel")), LogicalTypes.UInt32, true), Lit(LiteralValue.NewUInt32(Kept - 21)))))),
                static g => g.Where(static r => r.Sel is < Kept and >= 20).Select(static r => (long?)r.Id)),
            // (Behind an order the conditions are steps of their own: the second is still no UInt32 on the rows the first leaves out, and is not computed there.)
            ("in order, where both", Listed(Fn(ScalarFunction.Filter, Fn(ScalarFunction.Filter, By(Col("id"), (Col("sel"), false, false)), By(Below(Kept), (Col("sel"), false, false))),
                    Fn(ScalarFunction.Filter, By(Bin(BinaryOp.LtEq, ScalarExpr.NewCast(Bin(BinaryOp.Subtract, Int(Kept - 1), Col("sel")), LogicalTypes.UInt32, true), Lit(LiteralValue.NewUInt32(Kept - 21))), (Col("sel"), false, false)), By(Below(Kept), (Col("sel"), false, false))))),
                static g => g.OrderBy(static r => r.Sel).Where(static r => r.Sel is < Kept and >= 20).Select(static r => (long?)r.Id)),
            ("a list of values computed from those of some rows", ScalarExpr.NewAggregation(AggKind.List, FSharpOption<ScalarExpr>.Some(ScalarExpr.NewCast(Where(Col("id")), LogicalTypes.Int64, false)), false), static g => g.Where(static r => r.Sel < Kept).Select(static r => (long?)r.Id)),
            ("each once, in order", Listed(By(Once(Col("sel")), (Once(Col("sel")), false, false))), static g => g.Select(static r => r.Sel).Distinct().Order().Select(static v => (long?)v)),
            ("in order, each once", Listed(Once(By(Col("sel"), (Col("id"), true, false)))), static g => g.OrderByDescending(static r => r.Id).Select(static r => r.Sel).Distinct().Select(static v => (long?)v)),
            ("where, each once", Listed(Once(Where(Col("sel")))), static g => g.Where(static r => r.Sel < Kept).Select(static r => r.Sel).Distinct().Select(static v => (long?)v)),
            // (A value that may fail, taken once by itself: it is computed on every row for that, and fails behind it on none.)
            ("each checked value once", Listed(Once(ScalarExpr.NewCast(Col("sel"), LogicalTypes.UInt32, true))), static g => g.Select(static r => r.Sel).Distinct().Select(static v => (long?)v)),
            ("some by their number", Listed(ScalarExpr.NewSlice(By(Col("id"), (Col("sel"), false, false)), 1, 3)), static g => g.OrderBy(static r => r.Sel).Skip(1).Take(3).Select(static r => (long?)r.Id)),
            ("the last", Listed(ScalarExpr.NewSlice(By(Col("id"), (Col("sel"), false, false)), -2, 2)), static g => g.OrderBy(static r => r.Sel).TakeLast(2).Select(static r => (long?)r.Id)),
            ("backwards", Listed(Fn(ScalarFunction.ReverseRows, By(Col("id"), (Col("sel"), false, false)))), static g => g.OrderBy(static r => r.Sel).Reverse().Select(static r => (long?)r.Id)),
        ];
        (string, ScalarExpr)[] others =
        [
            // The rows two conditions hold for, under a sum; the least and the greatest of the distinct values of the rows one holds for.
            ("sum", ScalarExpr.NewAggregation(AggKind.Sum, FSharpOption<ScalarExpr>.Some(ScalarExpr.NewCast(Fn(ScalarFunction.Filter, Where(Col("sel")), Where(some)), LogicalTypes.Int64, false)), false)),
            ("least", ScalarExpr.NewAggregation(AggKind.Min, FSharpOption<ScalarExpr>.Some(Where(Col("id"))), true)),
            ("greatest", ScalarExpr.NewAggregation(AggKind.Max, FSharpOption<ScalarExpr>.Some(Fn(ScalarFunction.Unique, Where(Col("sel")))), false)),
        ];
        FSharpList<Tuple<string, ScalarExpr>> results = ListModule.OfSeq(lists.Select(static l => Tuple.Create(l.Name, l.List)).Concat(others.Select(static o => Tuple.Create(o.Item1, o.Item2))));
        // By k: few groups of many rows. By the id's remainder: nearly as many groups as rows, each of rows far apart, which tables put aside
        // keep ungrouped and hand on with the place of each (PartitionedRows). Of a table in the order of k: grouped as the rows come.
        foreach (var (from, keyed) in ((Table, int)[])[(table, 1), (table, 0), (table, 2), (sorted, 1)])
        {
            ScalarExpr apart = Bin(BinaryOp.Modulo, Col("id"), Lit(LiteralValue.NewInt64(150)));
            LogicalPlan plan = LogicalPlan.NewGroupBy(from.Scan(), keyed == 1 ? ListModule.OfArray([Col("k")]) : keyed == 2 ? ListModule.OfArray([ScalarExpr.NewAlias(apart, "a")]) : ListModule.Empty<ScalarExpr>(), results, FSharpOption<ScalarExpr>.None, true);
            List<(long? Key, List<(long Id, int? K, int Sel)> Rows)> expected = keyed == 1 ? [.. from.Rows.GroupBy(static r => r.K).Select(static g => ((long?)g.Key, g.ToList()))]
                : keyed == 2 ? [.. from.Rows.GroupBy(static r => r.Id % 150).Select(static g => ((long?)g.Key, g.ToList()))] : [(null, [.. from.Rows])];
            foreach (EngineOptions way in ways)
            {
                int groups = 0;
                using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(from.Source)], way).Execute();
                while (stream.ReadNextRecordBatch() is { } batch)
                {
                    using (batch)
                    {
                        int at = keyed == 0 ? 0 : 1;
                        for (int i = 0; i < batch.Length; i++, groups++)
                        {
                            long? key = keyed == 0 || batch.Column(0).IsNull(i) ? null : Number(batch.Column(0), i);
                            var group = expected.Single(g => g.Key == key).Rows;
                            for (int l = 0; l < lists.Length; l++)
                            {
                                var list = (ListArray)batch.Column(at + l);
                                Assert.False(list.IsNull(i));
                                IEnumerable<long?> items = Enumerable.Range(list.ValueOffsets[i], list.ValueOffsets[i + 1] - list.ValueOffsets[i]).Select(j => list.Values.IsNull(j) ? (long?)null : Number(list.Values, j));
                                if (!(lists[l].Expected(group).SequenceEqual(items))) Assert.Fail($"{way}, group {key}, {lists[l].Name}: [{string.Join(",", items)}], not [{string.Join(",", lists[l].Expected(group))}]");
                            }
                            List<(long Id, int? K, int Sel)> kept = [.. group.Where(static r => r.Sel < Kept)];
                            Assert.Equal(kept.Where(static r => r.Sel >= 20).Sum(static r => (long)r.Sel), Number(batch.Column(at + lists.Length), i));
                            Assert.Equal(kept.Count == 0, batch.Column(at + lists.Length + 1).IsNull(i));
                            if (kept.Count > 0) Assert.Equal((kept.Min(static r => r.Id), (long)kept.Max(static r => r.Sel)), (Number(batch.Column(at + lists.Length + 1), i), Number(batch.Column(at + lists.Length + 2), i)));
                        }
                    }
                }
                Assert.Equal(expected.Count, groups);
            }
        }
    }

    /// <summary>
    /// A group's list over steps in any order, each over the rows the steps before it left, as they left them: a condition, the
    /// first row of each value, an order, some rows by their number (from the start or from the end), backwards; a condition, a key
    /// and the values taken once written under the steps before theirs. Programs made at random, against LINQ to Objects, however
    /// the threads took the rows and the tables were merged, by few groups, by none and by groups of rows far apart. Beside each, an
    /// aggregate of the same rows.
    /// </summary>
    [Fact]
    public void AGroupsRows_UnderStepsInAnyOrder()
    {
        using Table table = new(new Random(71), 300, 0);
        using Table sorted = new(new Random(73), 300, 0, sorted: true);
        EngineOptions[] ways = [.. Ways, new(Threads: 4, BlockRows: 64, MorselRows: 64, RowsApart: 4, MostApart: 8), new(Threads: 4, BlockRows: 64, MorselRows: 128, RowsApart: 2)];
        Random random = new(72);
        List<(string Name, ScalarExpr List, Func<IEnumerable<(long Id, int? K, int Sel)>, IEnumerable<long?>> Expected)> lists = [];
        // An aggregate of the values under each program, as if the rows it leaves were the group: a NaN in the place of every fifth value for some.
        List<(string Name, ScalarExpr Value, Func<IEnumerable<(long Id, int? K, int Sel)>, double?> Expected)> folds = [];
        (string Name, ScalarExpr Of, Func<(long Id, int? K, int Sel), long?> Read)[] values =
        [
            ("id", Col("id"), static r => r.Id), ("sel", Col("sel"), static r => r.Sel), ("k", Col("k"), static r => r.K),
            ("sel % 7", Bin(BinaryOp.Modulo, Col("sel"), Int(7)), static r => r.Sel % 7), ("sel % 3", Bin(BinaryOp.Modulo, Col("sel"), Int(3)), static r => r.Sel % 3),
        ];
        for (int program = 0; program < 64; program++)
        {
            var (name, value, read) = values[random.Next(3)];
            Func<IEnumerable<(long Id, int? K, int Sel)>, IEnumerable<(long Id, int? K, int Sel)>> rows = static g => g;
            List<Func<ScalarExpr, ScalarExpr>> steps = [];
            ScalarExpr Under(ScalarExpr of) => steps.Aggregate(of, static (under, step) => step(under));
            for (int s = random.Next(1, 6); s > 0; s--)
            {
                var before = rows;
                switch (random.Next(5))
                {
                    case 0:
                    {
                        int limit = random.Next(20, 90), which = random.Next(3);
                        ScalarExpr holds = Under(which == 0 ? Below(limit) : which == 1 ? Bin(BinaryOp.Gt, Col("k"), Int(limit % 6)) : Bin(BinaryOp.NotEq, Bin(BinaryOp.Modulo, Col("id"), Lit(LiteralValue.NewInt64(3))), Lit(LiteralValue.NewInt64(0))));
                        steps.Add(x => Fn(ScalarFunction.Filter, x, holds));
                        rows = which == 0 ? g => before(g).Where(r => r.Sel < limit) : which == 1 ? g => before(g).Where(r => r.K > limit % 6) : g => before(g).Where(static r => r.Id % 3 != 0);
                        name += which == 0 ? $", sel < {limit}" : which == 1 ? $", k > {limit % 6}" : ", id % 3 != 0";
                        break;
                    }
                    case 1:
                    {
                        var (shown, of, by) = values[random.Next(1, values.Length)];
                        ScalarExpr first = Fn(ScalarFunction.IsFirstDistinct, Under(of));
                        steps.Add(x => Fn(ScalarFunction.Filter, x, first));
                        rows = g => before(g).DistinctBy(by);
                        name += $", once by {shown}";
                        break;
                    }
                    case 2:
                    {
                        (string Name, ScalarExpr Of, Func<(long Id, int? K, int Sel), long?> Read, bool Descending, bool NullsLast)[] keys =
                            [.. Enumerable.Range(0, random.Next(1, 3)).Select(_ => values[random.Next(1, values.Length)]).Select(v => (v.Name, v.Of, v.Read, random.Next(2) == 0, random.Next(2) == 0))];
                        FSharpList<SortOrder> by = ListModule.OfSeq(keys.Select(k => new SortOrder(Under(k.Of), k.Descending, k.NullsLast)));
                        steps.Add(x => ScalarExpr.NewSortBy(x, by));
                        rows = g =>
                        {
                            IOrderedEnumerable<(long Id, int? K, int Sel)> ordered = before(g).OrderBy(static _ => 0);
                            foreach (var key in keys)
                            {
                                ordered = ordered.ThenBy(r => key.Read(r) is null == key.NullsLast);
                                ordered = key.Descending ? ordered.ThenByDescending(key.Read) : ordered.ThenBy(key.Read);
                            }
                            return ordered;
                        };
                        name += $", by {string.Join(" then ", keys.Select(static k => $"{k.Name}{(k.Descending ? " down" : "")}{(k.NullsLast ? " nulls last" : "")}"))}";
                        break;
                    }
                    case 3:
                    {
                        int offset = random.Next(-6, 7), length = random.Next(0, 7);
                        steps.Add(x => ScalarExpr.NewSlice(x, offset, (uint)length));
                        rows = g =>
                        {
                            List<(long Id, int? K, int Sel)> all = [.. before(g)];
                            int from = Math.Clamp(offset < 0 ? offset + all.Count : offset, 0, all.Count), to = Math.Clamp((offset < 0 ? offset + all.Count : offset) + length, 0, all.Count);
                            return all.Skip(from).Take(to - from);
                        };
                        name += $", [{offset}:{length}]";
                        break;
                    }
                    default:
                        steps.Add(static x => Fn(ScalarFunction.ReverseRows, x));
                        rows = g => before(g).Reverse();
                        name += ", backwards";
                        break;
                }
            }
            var left = rows;
            ScalarExpr under = Under(value);
            var (shownFold, fold, folded) = Fold(program % 28, value, Under);
            folds.Add(($"{shownFold} of {name}", fold, g => folded([.. left(g).Select(read)])));
            ScalarExpr list = program % 2 == 0 ? Fn(ScalarFunction.Implode, under, Flag(true)) : ScalarExpr.NewAggregation(AggKind.List, FSharpOption<ScalarExpr>.Some(under), false);
            // (Some of its items, by a condition worked out for each: beside the aggregate, not of the group's rows.)
            bool some = program % 8 < 2;
            lists.Add((name, some ? Fn(ScalarFunction.ListFilter, list, ScalarExpr.NewUnary(UnaryOp.IsNotNull, Col(""))) : list, g => left(g).Select(read).Where(x => !some || x is not null)));
        }
        FSharpList<Tuple<string, ScalarExpr>> results = ListModule.OfSeq([.. lists.Select(static (l, i) => Tuple.Create($"l{i}", l.List)), .. folds.Select(static (f, i) => Tuple.Create($"f{i}", f.Value))]);
        foreach (var (from, keyed) in ((Table, int)[])[(table, 1), (table, 0), (table, 2), (sorted, 1)])
        {
            ScalarExpr apart = Bin(BinaryOp.Modulo, Col("id"), Lit(LiteralValue.NewInt64(150)));
            LogicalPlan plan = LogicalPlan.NewGroupBy(from.Scan(), keyed == 1 ? ListModule.OfArray([Col("k")]) : keyed == 2 ? ListModule.OfArray([ScalarExpr.NewAlias(apart, "a")]) : ListModule.Empty<ScalarExpr>(), results, FSharpOption<ScalarExpr>.None, true);
            List<(long? Key, List<(long Id, int? K, int Sel)> Rows)> expected = keyed == 1 ? [.. from.Rows.GroupBy(static r => r.K).Select(static g => ((long?)g.Key, g.ToList()))]
                : keyed == 2 ? [.. from.Rows.GroupBy(static r => r.Id % 150).Select(static g => ((long?)g.Key, g.ToList()))] : [(null, [.. from.Rows])];
            foreach (EngineOptions way in ways)
            {
                int groups = 0;
                using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(from.Source)], way).Execute();
                while (stream.ReadNextRecordBatch() is { } batch)
                {
                    using (batch)
                    {
                        int at = keyed == 0 ? 0 : 1;
                        for (int i = 0; i < batch.Length; i++, groups++)
                        {
                            long? key = keyed == 0 || batch.Column(0).IsNull(i) ? null : Number(batch.Column(0), i);
                            var group = expected.Single(g => g.Key == key).Rows;
                            for (int l = 0; l < lists.Count; l++)
                            {
                                var list = (ListArray)batch.Column(at + l);
                                Assert.False(list.IsNull(i));
                                IEnumerable<long?> items = Enumerable.Range(list.ValueOffsets[i], list.ValueOffsets[i + 1] - list.ValueOffsets[i]).Select(j => list.Values.IsNull(j) ? (long?)null : Number(list.Values, j));
                                if (!(lists[l].Expected(group).SequenceEqual(items))) Assert.Fail($"{way}, group {key}, {lists[l].Name}: [{string.Join(",", items)}], not [{string.Join(",", lists[l].Expected(group))}]");
                            }
                            for (int f = 0; f < folds.Count; f++)
                            {
                                IArrowArray column = batch.Column(at + lists.Count + f);
                                double? value = column.IsNull(i) ? null : column is DoubleArray doubles ? doubles.GetValue(i) : Number(column, i);
                                if (!(Same(folds[f].Expected(group), value))) Assert.Fail($"{way}, group {key}, {folds[f].Name}: {value}, not {folds[f].Expected(group)}");
                            }
                        }
                    }
                }
                Assert.Equal(expected.Count, groups);
            }
        }

        // (The last bits of a variance are not told.)
        static bool Same(double? expected, double? value) => expected.Equals(value) || expected is { } a && value is { } b && Math.Abs(a - b) <= 1e-12 * Math.Abs(a);

        static (string, ScalarExpr, Func<List<long?>, double?>) Fold(int which, ScalarExpr value, Func<ScalarExpr, ScalarExpr> under)
        {
            ScalarExpr rows = under(value), wide = ScalarExpr.NewCast(value, LogicalTypes.Int64, true), real = ScalarExpr.NewCast(value, LogicalTypes.Float64, false);
            ScalarExpr gaps = ScalarExpr.NewConditional(Bin(BinaryOp.Eq, Bin(BinaryOp.Modulo, wide, Lit(LiteralValue.NewInt64(5))), Lit(LiteralValue.NewInt64(0))), Lit(LiteralValue.NewFloat64(double.NaN)), real);
            ScalarExpr odd = Bin(BinaryOp.NotEq, Bin(BinaryOp.Modulo, wide, Lit(LiteralValue.NewInt64(2))), Lit(LiteralValue.NewInt64(0)));
            ScalarExpr duration = ScalarExpr.NewCast(wide, LogicalType.NewArrow(DurationType.Microsecond), false);
            return which switch
            {
                0 => ("sum", Of(AggKind.Sum, rows), static v => v.Sum()),
                1 => ("sum of longs", Of(AggKind.Sum, ScalarExpr.NewCast(rows, LogicalTypes.Int64, true)), static v => v.Sum()), // a value computed from those under the steps
                2 => ("sum of doubles", Of(AggKind.Sum, under(real)), static v => v.Sum()),
                3 => ("sum or null", Of(AggKind.SumOrNull, rows), static v => v.Any(static x => x is not null) ? v.Sum() : null),
                4 => ("mean", Of(AggKind.Mean, rows), static v => v.Average()),
                5 => ("count", Of(AggKind.Count, rows), static v => v.Count(static x => x is not null)),
                6 => ("rows", Of(AggKind.Len, rows), static v => v.Count),
                7 => ("distinct count", Of(AggKind.Count, rows, distinct: true), static v => v.Distinct().Count()),
                8 => ("distinct sum", Of(AggKind.Sum, rows, distinct: true), static v => v.Distinct().Sum()),
                9 => ("least", Of(AggKind.Min, rows), static v => v.Min()),
                10 => ("greatest", Of(AggKind.Max, rows), static v => v.Max()),
                11 => ("greatest by the total order", Of(AggKind.MaxNanLargest, rows), static v => v.Max()),
                12 => ("least with NaN", Of(AggKind.Min, under(gaps)), static v => Gaps(v).Min()),
                13 => ("greatest with NaN", Of(AggKind.Max, under(gaps)), static v => Gaps(v).Max()),
                14 => ("least, NaN the largest", Of(AggKind.MinNanLargest, under(gaps)), static v => Gaps(v).OrderBy(static x => double.IsNaN(x!.Value)).ThenBy(static x => x).FirstOrDefault()),
                15 => ("greatest, NaN the largest", Of(AggKind.MaxNanLargest, under(gaps)), static v => Gaps(v).OrderByDescending(static x => double.IsNaN(x!.Value)).ThenByDescending(static x => x).FirstOrDefault()),
                16 => ("deviation", Of(AggKind.NewStd(1), rows), static v => Variance(v, 1) is { } variance ? Math.Sqrt(variance) : null),
                17 => ("variance", Of(AggKind.NewVar(0), rows), static v => Variance(v, 0)),
                18 => ("distinct variance", Of(AggKind.NewVar(2), rows, distinct: true), static v => Variance([.. v.Distinct()], 2)),
                19 => ("variance with NaN", Of(AggKind.NewVar(1), under(gaps)), static v => Gaps(v).Any(static x => double.IsNaN(x!.Value)) && Gaps(v).Count() > 1 ? double.NaN : Variance(v, 1)),
                20 => ("median", Of(AggKind.Median, rows), static v => Between(InOrder(v), 0.5)),
                21 => ("distinct median", Of(AggKind.Median, rows, distinct: true), static v => Between(InOrder([.. v.Distinct()]), 0.5)),
                22 => ("three quarters of the way, with NaN", Of(AggKind.NewQuantile(0.75, QuantileMethod.Linear), under(gaps)), static v => Between([.. Gaps(v).Select(static x => x!.Value).OrderBy(double.IsNaN).ThenBy(static x => x)], 0.75)),
                23 => ("the one at 0.3", Of(AggKind.NewQuantile(0.3, QuantileMethod.Equiprobable), rows), static v => InOrder(v) is { Length: > 0 } o ? o[Math.Max(0, (3 * o.Length + 9) / 10 - 1)] : null),
                25 => ("sum of booleans", Of(AggKind.Sum, under(odd)), static v => v.Count(static x => x % 2 != 0 && x is not null)),
                26 => ("distinct sum of booleans or null", Of(AggKind.SumOrNull, under(odd), distinct: true), static v => v.Any(static x => x is not null) ? v.Any(static x => x is not null && x % 2 != 0) ? 1 : 0 : null),
                27 => ("sum of durations", Of(AggKind.Sum, under(duration)), static v => v.Sum()),
                _ => ("the one at 0.9 with NaN", Of(AggKind.NewQuantile(0.9, QuantileMethod.Equiprobable), under(gaps)), static v => Gaps(v).Select(static x => x!.Value).OrderBy(double.IsNaN).ThenBy(static x => x).ToArray() is { Length: > 0 } o ? o[(9 * o.Length + 9) / 10 - 1] : null),
            };

            static double[] InOrder(List<long?> values) => [.. values.Where(static x => x is not null).Select(static x => (double)x!.Value).Order()];
            static double? Variance(List<long?> values, int ddof)
            {
                double[] there = InOrder(values);
                if (there.Length <= ddof) return null;
                // Whole numbers: the sums are exact.
                double sum = there.Sum(), squares = there.Sum(static x => x * x);
                return (there.Length * squares - sum * sum) / there.Length / (there.Length - ddof);
            }
            static double? Between(double[] there, double fraction)
            {
                if (there.Length == 0) return null;
                double place = fraction * (there.Length - 1);
                int low = (int)place;
                return place == low || there[low] == there[low + 1] ? there[low] : there[low] * (1 - (place - low)) + there[low + 1] * (place - low);
            }

            static ScalarExpr Of(AggKind kind, ScalarExpr of, bool distinct = false) => ScalarExpr.NewAggregation(kind, FSharpOption<ScalarExpr>.Some(of), distinct);
            static IEnumerable<double?> Gaps(List<long?> values) => values.Where(static x => x is not null).Select(static x => (double?)(x % 5 == 0 ? double.NaN : x));
        }
    }

    /// <summary>
    /// The value of one row of a group: the first or the last of the rows a condition holds for (a null of its own is the value; of
    /// those with a value where they alone count), of the rows in the order of keys, of some of them by their number; the row whose
    /// key is the least or the greatest, the first of those (rows without a key passed over); how many distinct values the rows a
    /// condition holds for have, a null one of them. However the threads took the rows and the tables were merged.
    /// </summary>
    [Fact]
    public void AGroupsRow_PickedByACondition_OrByStepsOverItsRows()
    {
        using Table table = new(new Random(81), 300, 0);
        using Table sorted = new(new Random(83), 300, 0, sorted: true);
        EngineOptions[] ways = [.. Ways, new(Threads: 4, BlockRows: 64, MorselRows: 64, RowsApart: 4, MostApart: 8), new(Threads: 4, BlockRows: 64, MorselRows: 128, RowsApart: 2)];
        static ScalarExpr By(ScalarExpr value, params (ScalarExpr Key, bool Descending, bool NullsLast)[] keys) =>
            ScalarExpr.NewSortBy(value, ListModule.OfSeq(keys.Select(static k => new SortOrder(k.Key, k.Descending, k.NullsLast))));
        static ScalarExpr Of(AggKind kind, ScalarExpr rows) => ScalarExpr.NewAggregation(kind, FSharpOption<ScalarExpr>.Some(rows), false);
        const int Kept = 30;
        ScalarExpr Where(ScalarExpr value) => Fn(ScalarFunction.Filter, value, Below(Kept));
        (string Name, ScalarExpr Value, Func<List<(long Id, int? K, int Sel)>, long?> Expected)[] picks =
        [
            ("the first by sel", Of(AggKind.First, By(Col("id"), (Col("sel"), false, false))), static g => g.OrderBy(static r => r.Sel).First().Id),
            ("the last by sel", Of(AggKind.Last, By(Col("id"), (Col("sel"), false, false))), static g => g.OrderBy(static r => r.Sel).Last().Id),
            ("the first by k downwards, nulls last, then by sel", Of(AggKind.First, By(Col("id"), (Col("k"), true, true), (Col("sel"), false, false))), static g => g.OrderBy(static r => r.K is null).ThenByDescending(static r => r.K).ThenBy(static r => r.Sel).First().Id),
            // (Keys of few values: many rows tie, and the first of them by its place is taken, the last for the last one; a null key last going up, first going down.)
            ("the first by sel % 3", Of(AggKind.First, By(Col("id"), (Bin(BinaryOp.Modulo, Col("sel"), Int(3)), false, false))), static g => g.OrderBy(static r => r.Sel % 3).First().Id),
            ("the last by sel % 3", Of(AggKind.Last, By(Col("id"), (Bin(BinaryOp.Modulo, Col("sel"), Int(3)), false, false))), static g => g.OrderBy(static r => r.Sel % 3).Last().Id),
            ("the last by sel % 3 downwards", Of(AggKind.Last, By(Col("id"), (Bin(BinaryOp.Modulo, Col("sel"), Int(3)), true, false))), static g => g.OrderByDescending(static r => r.Sel % 3).Last().Id),
            ("the first by k, nulls last", Of(AggKind.First, By(Col("id"), (Col("k"), false, true))), static g => g.OrderBy(static r => r.K is null).ThenBy(static r => r.K).First().Id),
            ("the last by k, nulls first", Of(AggKind.Last, By(Col("id"), (Col("k"), false, false))), static g => g.OrderBy(static r => r.K is not null).ThenBy(static r => r.K).Last().Id),
            ("the first by k downwards, nulls first", Of(AggKind.First, By(Col("id"), (Col("k"), true, false))), static g => g.OrderBy(static r => r.K is not null).ThenByDescending(static r => r.K).First().Id),
            ("the first by sel % 3 downwards, then by k", Of(AggKind.First, By(Col("sel"), (Bin(BinaryOp.Modulo, Col("sel"), Int(3)), true, false), (Col("k"), false, true))),
                static g => g.OrderByDescending(static r => r.Sel % 3).ThenBy(static r => r.K is null).ThenBy(static r => r.K).First().Sel),
            ("the first k there is by sel % 3", Of(AggKind.FirstNonNull, By(Col("k"), (Bin(BinaryOp.Modulo, Col("sel"), Int(3)), false, false))), static g => g.OrderBy(static r => r.Sel % 3).Where(static r => r.K is not null).Select(static r => (long?)r.K).FirstOrDefault()),
            ("the first by a text", Of(AggKind.First, By(Col("id"), (ScalarExpr.NewCast(Bin(BinaryOp.Modulo, Col("sel"), Int(13)), LogicalTypes.String, false), true, false))),
                static g => g.OrderByDescending(static r => (r.Sel % 13).ToString(System.Globalization.CultureInfo.InvariantCulture), StringComparer.Ordinal).First().Id),
            ("the first by a condition, then by a long text downwards", Of(AggKind.First, By(Col("id"), (Below(50), false, false), (Bin(BinaryOp.StringConcat, Lit(LiteralValue.NewString("a text of more than twelve bytes, ")), ScalarExpr.NewCast(Bin(BinaryOp.Modulo, Col("sel"), Int(13)), LogicalTypes.String, false)), true, false))),
                static g => g.OrderBy(static r => r.Sel < 50).ThenByDescending(static r => (r.Sel % 13).ToString(System.Globalization.CultureInfo.InvariantCulture), StringComparer.Ordinal).First().Id),
            ("the first by a double", Of(AggKind.First, By(Col("id"), (ScalarExpr.NewCast(Bin(BinaryOp.Modulo, Col("sel"), Int(7)), LogicalTypes.Float64, false), false, false))), static g => g.OrderBy(static r => r.Sel % 7).First().Id),
            ("the first where", Of(AggKind.First, Where(Col("id"))), static g => g.Where(static r => r.Sel < Kept).Select(static r => (long?)r.Id).FirstOrDefault()),
            ("the last where", Of(AggKind.Last, Where(Col("id"))), static g => g.Where(static r => r.Sel < Kept).Select(static r => (long?)r.Id).LastOrDefault()),
            // (A null of the row's own is the value.)
            ("the first k where", Of(AggKind.First, Where(Col("k"))), static g => g.Where(static r => r.Sel < Kept).Select(static r => (long?)r.K).FirstOrDefault()),
            ("the last k where", Of(AggKind.Last, Where(Col("k"))), static g => g.Where(static r => r.Sel < Kept).Select(static r => (long?)r.K).LastOrDefault()),
            ("the first k there is where", Of(AggKind.FirstNonNull, Where(Col("k"))), static g => g.Where(static r => r.Sel < Kept && r.K is not null).Select(static r => (long?)r.K).FirstOrDefault()),
            ("the last k there is where", Of(AggKind.LastNonNull, Where(Col("k"))), static g => g.Where(static r => r.Sel < Kept && r.K is not null).Select(static r => (long?)r.K).LastOrDefault()),
            ("the last k there is by sel", Of(AggKind.LastNonNull, By(Col("k"), (Col("sel"), false, false))), static g => g.OrderBy(static r => r.Sel).Where(static r => r.K is not null).Select(static r => (long?)r.K).LastOrDefault()),
            // (The value is no UInt32 on the rows left out, and is not computed there.)
            ("the first where, of a value of those rows alone", Of(AggKind.First, Where(ScalarExpr.NewCast(Bin(BinaryOp.Subtract, Int(Kept - 1), Col("sel")), LogicalTypes.UInt32, true))), static g => g.Where(static r => r.Sel < Kept).Select(static r => (long?)(Kept - 1 - r.Sel)).FirstOrDefault()),
            ("the second by sel", Of(AggKind.First, ScalarExpr.NewSlice(By(Col("id"), (Col("sel"), false, false)), 1, 5)), static g => g.OrderBy(static r => r.Sel).Skip(1).Select(static r => (long?)r.Id).FirstOrDefault()),
            ("the first where, by sel downwards", Of(AggKind.First, By(Where(Col("id")), (Where(Col("sel")), true, false))), static g => g.Where(static r => r.Sel < Kept).OrderByDescending(static r => r.Sel).Select(static r => (long?)r.Id).FirstOrDefault()),
            ("of the least k", Fn(ScalarFunction.MinBy, Col("id"), Col("k")), static g => g.Where(static r => r.K is not null).OrderBy(static r => r.K).Select(static r => (long?)r.Id).FirstOrDefault()),
            // (The key is no UInt32 on the rows left out, and is not computed there.)
            ("of the least key where, a key of those rows alone", Fn(ScalarFunction.MinBy, Where(Col("id")), Where(ScalarExpr.NewCast(Bin(BinaryOp.Subtract, Int(Kept - 1), Col("sel")), LogicalTypes.UInt32, true))),
                static g => g.Where(static r => r.Sel < Kept).OrderByDescending(static r => r.Sel).Select(static r => (long?)r.Id).FirstOrDefault()),
            ("the first by sel, of a checked value", Of(AggKind.First, By(ScalarExpr.NewCast(Col("sel"), LogicalTypes.UInt32, true), (Col("sel"), false, false))), static g => g.OrderBy(static r => r.Sel).First().Sel),
            ("of the greatest sel", Fn(ScalarFunction.MaxBy, Col("id"), Col("sel")), static g => g.OrderByDescending(static r => r.Sel).First().Id),
            ("distinct ks where", ScalarExpr.NewAggregation(AggKind.Count, FSharpOption<ScalarExpr>.Some(Where(Col("k"))), true), static g => g.Where(static r => r.Sel < Kept).Select(static r => r.K).Distinct().Count()),
            ("distinct ks", ScalarExpr.NewAggregation(AggKind.Count, FSharpOption<ScalarExpr>.Some(Col("k")), true), static g => g.Select(static r => r.K).Distinct().Count()),
        ];
        FSharpList<Tuple<string, ScalarExpr>> results = ListModule.OfSeq(picks.Select(static (p, i) => Tuple.Create($"p{i}", p.Value)));
        foreach (var (from, keyed) in ((Table, int)[])[(table, 1), (table, 0), (table, 2), (sorted, 1)])
        {
            ScalarExpr apart = Bin(BinaryOp.Modulo, Col("id"), Lit(LiteralValue.NewInt64(150)));
            LogicalPlan plan = LogicalPlan.NewGroupBy(from.Scan(), keyed == 1 ? ListModule.OfArray([Col("k")]) : keyed == 2 ? ListModule.OfArray([ScalarExpr.NewAlias(apart, "a")]) : ListModule.Empty<ScalarExpr>(), results, FSharpOption<ScalarExpr>.None, true);
            List<(long? Key, List<(long Id, int? K, int Sel)> Rows)> expected = keyed == 1 ? [.. from.Rows.GroupBy(static r => r.K).Select(static g => ((long?)g.Key, g.ToList()))]
                : keyed == 2 ? [.. from.Rows.GroupBy(static r => r.Id % 150).Select(static g => ((long?)g.Key, g.ToList()))] : [(null, [.. from.Rows])];
            foreach (EngineOptions way in ways)
            {
                int groups = 0;
                using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(from.Source)], way).Execute();
                while (stream.ReadNextRecordBatch() is { } batch)
                {
                    using (batch)
                    {
                        int at = keyed == 0 ? 0 : 1;
                        for (int i = 0; i < batch.Length; i++, groups++)
                        {
                            long? key = keyed == 0 || batch.Column(0).IsNull(i) ? null : Number(batch.Column(0), i);
                            var group = expected.Single(g => g.Key == key).Rows;
                            for (int p = 0; p < picks.Length; p++)
                            {
                                long? value = batch.Column(at + p).IsNull(i) ? null : Number(batch.Column(at + p), i);
                                if (!(picks[p].Expected(group) == value)) Assert.Fail($"{way}, group {key}, {picks[p].Name}: {value}, not {picks[p].Expected(group)}");
                            }
                        }
                    }
                }
                Assert.Equal(expected.Count, groups);
            }
        }
    }

    /// <summary>The row of the least or the greatest key of ALL rows, without a grouping: one row, as of one group.</summary>
    [Fact]
    public void TheRowOfTheLeastKey_OfAllRows()
    {
        using Table table = new(new Random(87), 300, 0);
        LogicalPlan plan = Project(table.Scan(), ("least", Fn(ScalarFunction.MinBy, Col("id"), Col("sel"))), ("greatest", Fn(ScalarFunction.MaxBy, Col("id"), Col("k"))), ("n", ScalarExpr.NewAggregation(AggKind.Len, FSharpOption<ScalarExpr>.None, false)));
        foreach (EngineOptions way in Ways)
        {
            using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(table.Source)], way).Execute();
            using RecordBatch batch = stream.ReadNextRecordBatch()!;
            Assert.Equal(1, batch.Length);
            Assert.Equal(table.Rows.OrderBy(static r => r.Sel).First().Id, Number(batch.Column(0), 0));
            Assert.Equal(table.Rows.Where(static r => r.K is not null).OrderByDescending(static r => r.K).First().Id, Number(batch.Column(1), 0));
            Assert.Equal(table.Rows.Count, Number(batch.Column(2), 0));
            Assert.Null(stream.ReadNextRecordBatch());
        }
    }

    [Fact]
    public void AGroupsRowPickedInAnOrder_MayHoldANestedValue()
    {
        using Table table = new(new Random(85), 300, 0);
        FSharpList<SortOrder> by = ListModule.OfArray([new SortOrder(Col("sel"), true, false), new SortOrder(Col("id"), false, false)]);
        FSharpList<Tuple<string, ScalarExpr>> results = ListModule.OfSeq(table.Names.SelectMany(name => (Tuple<string, ScalarExpr>[])
        [
            Tuple.Create(name, ScalarExpr.NewAggregation(AggKind.First, FSharpOption<ScalarExpr>.Some(ScalarExpr.NewSortBy(Col(name), by)), false)),
            Tuple.Create(name + " where", ScalarExpr.NewAggregation(AggKind.Last, FSharpOption<ScalarExpr>.Some(Fn(ScalarFunction.Filter, Col(name), Below(30))), false)),
        ]));
        LogicalPlan plan = LogicalPlan.NewGroupBy(table.Scan(), ListModule.OfArray([Col("k")]), results, FSharpOption<ScalarExpr>.None, true);
        foreach (EngineOptions way in Ways)
        {
            int groups = 0;
            using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(table.Source)], way).Execute();
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                using (batch)
                {
                    for (int i = 0; i < batch.Length; i++, groups++)
                    {
                        int? key = batch.Column(0).IsNull(i) ? null : (int)Number(batch.Column(0), i);
                        List<(long Id, int? K, int Sel)> group = [.. table.Rows.Where(r => r.K == key)];
                        long first = group.OrderByDescending(static r => r.Sel).ThenBy(static r => r.Id).First().Id;
                        long? last = group.Where(static r => r.Sel < 30).Select(static r => (long?)r.Id).LastOrDefault();
                        for (int c = 0; c < table.Names.Length; c++)
                        {
                            Assert.Equal(table.Nested[first][c], NestedArrays.Render(batch.Column(1 + 2 * c), i));
                            if (last is { } id) Assert.Equal(table.Nested[id][c], NestedArrays.Render(batch.Column(2 + 2 * c), i));
                            else Assert.True(batch.Column(2 + 2 * c).IsNull(i), $"{way}, group {key}, {table.Names[c]}: a value of no row");
                        }
                    }
                }
            }
            Assert.Equal(table.Rows.Select(static r => r.K).Distinct().Count(), groups);
        }
    }

    /// <summary>
    /// A group's values as a list: every row's value, nulls among them, in the order of the rows, however the threads took them and
    /// the tables were merged; a group's list is never null, and that of no rows has no items.
    /// </summary>
    [Fact]
    public void AGroupsValues_AreAListInTheOrderOfItsRows()
    {
        using Table table = new(new Random(61), 300, 0);
        using Table sorted = new(new Random(62), 300, 0, sorted: true);
        // Tables put aside after a few groups and merged by partitions; rows of a group in many morsels.
        EngineOptions[] ways = [.. Ways, new(Threads: 4, BlockRows: 64, MorselRows: 64, RowsApart: 4, MostApart: 8), new(Threads: 4, BlockRows: 64, MorselRows: 128, RowsApart: 2)];
        static ScalarExpr List(ScalarExpr value) => ScalarExpr.NewAggregation(AggKind.List, FSharpOption<ScalarExpr>.Some(value), false);
        (string, ScalarExpr)[] lists = [("ids", List(Col("id"))), ("sels", Fn(ScalarFunction.Implode, Col("sel"), Flag(true))), ("ks", Fn(ScalarFunction.Implode, Col("k"))),
            ("twice", List(Bin(BinaryOp.Add, Col("sel"), Col("sel")))), ("n", Fn(ScalarFunction.ListLen, List(Col("id")))), .. table.Names.Select(static name => ($"l_{name}", List(Col(name))))];
        FSharpList<Tuple<string, ScalarExpr>> results = ListModule.OfSeq(lists.Select(static l => Tuple.Create(l.Item1, l.Item2)));

        void Run(Table rows, int below, bool keyed, bool inOrder, EngineOptions[] ways)
        {
            LogicalPlan plan = LogicalPlan.NewGroupBy(LogicalPlan.NewFilter(rows.Scan(), Below(below)), keyed ? ListModule.OfArray([Col("k")]) : ListModule.Empty<ScalarExpr>(), results, FSharpOption<ScalarExpr>.None, inOrder);
            List<(long Id, int? K, int Sel)> kept = [.. rows.Rows.Where(r => r.Sel < below)];
            List<(int? Key, List<(long Id, int? K, int Sel)> Rows)> expected = keyed ? [.. kept.GroupBy(static r => r.K).Select(static g => (g.Key, g.ToList()))] : [(null, kept)];
            foreach (EngineOptions way in ways)
            {
                List<int?> keys = [];
                using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(rows.Source)], way).Execute();
                while (stream.ReadNextRecordBatch() is { } batch)
                {
                    using (batch)
                    {
                        ListArray Lists(string name)
                        {
                            var lists = (ListArray)batch.Column(batch.Schema.GetFieldIndex(name));
                            Assert.Equal(0, lists.NullCount);
                            return lists;
                        }
                        ListArray ids = Lists("ids"), sels = Lists("sels"), ks = Lists("ks"), twice = Lists("twice");
                        for (int i = 0; i < batch.Length; i++)
                        {
                            int? key = keyed ? ((Int32Array)batch.Column(0)).GetValue(i) : null;
                            keys.Add(key);
                            var group = expected.Single(g => g.Key == key).Rows;
                            int first = ids.ValueOffsets[i], count = ids.ValueOffsets[i + 1] - first;
                            if (!(group.Select(static r => (long?)r.Id).SequenceEqual(Enumerable.Range(first, count).Select(j => ((Int64Array)ids.Values).GetValue(j))))) Assert.Fail($"{way}: the rows of group {key} in another order");
                            Assert.Equal(count, Number(batch.Column(batch.Schema.GetFieldIndex("n")), i));
                            foreach (ListArray other in (ListArray[])[sels, ks, twice]) Assert.Equal(count, other.ValueOffsets[i + 1] - other.ValueOffsets[i]);
                            for (int j = 0; j < count; j++)
                            {
                                Assert.Equal(group[j].Sel, ((Int32Array)sels.Values).GetValue(sels.ValueOffsets[i] + j));
                                Assert.Equal(group[j].K, ((Int32Array)ks.Values).GetValue(ks.ValueOffsets[i] + j));
                                Assert.Equal(2 * group[j].Sel, ((Int32Array)twice.Values).GetValue(twice.ValueOffsets[i] + j));
                            }
                            for (int c = 0; c < rows.Names.Length; c++)
                            {
                                ListArray nested = Lists($"l_{rows.Names[c]}");
                                Assert.True(Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypes.SameType(NestedArrays.Types[c], nested.Values.Data.DataType), $"{rows.Names[c]} came as lists of {nested.Values.Data.DataType.Name}");
                                Assert.Equal(count, nested.ValueOffsets[i + 1] - nested.ValueOffsets[i]);
                                for (int j = 0; j < count; j++)
                                {
                                    string wanted = rows.Nested[group[j].Id][c], has = NestedArrays.Render(nested.Values, nested.ValueOffsets[i] + j);
                                    if (!(wanted == has)) Assert.Fail($"{way}: group {key}, row {group[j].Id}, column {rows.Names[c]}: {has}, not {wanted}");
                                }
                            }
                        }
                    }
                }
                if (inOrder) Assert.Equal(expected.Select(static g => g.Key), keys);
                else Assert.Equal(expected.Select(static g => g.Key).Order(), keys.Order());
            }
        }

        Run(table, 70, keyed: true, inOrder: false, ways);
        Run(table, 70, keyed: true, inOrder: true, ways);
        // By two sets of keys at once, the groups of the one made from those of the other: each value's rows, and all of them.
        LogicalPlan sets = GroupingSets(LogicalPlan.NewFilter(table.Scan(), Below(6)), [("g", Col("sel"))], [("ids", List(Col("id"))), ("l", List(Col("n7")))], [([0], []), ([], [])], inOrder: false);
        foreach (EngineOptions way in ways)
        {
            Dictionary<int, string> got = [];
            using IBatchStream stream = CompiledQuery.Create(sets, [SourceBinding.NewTable(table.Source)], way).Execute();
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                using (batch)
                {
                    var ids = (ListArray)batch.Column(1);
                    var values = (ListArray)batch.Column(2);
                    for (int i = 0; i < batch.Length; i++)
                    {
                        long?[] rows = [.. Enumerable.Range(ids.ValueOffsets[i], ids.ValueOffsets[i + 1] - ids.ValueOffsets[i]).Select(j => ((Int64Array)ids.Values).GetValue(j))];
                        Assert.Equal(rows.Select(id => table.Nested[id!.Value][7]), ItemsOf(values, i));
                        got.Add(((Int32Array)batch.Column(0)).GetValue(i) ?? -1, string.Join(",", rows));
                    }
                }
            }
            Dictionary<int, string> expected = table.Rows.Where(static r => r.Sel < 6).GroupBy(static r => r.Sel).ToDictionary(static g => g.Key, static g => string.Join(",", g.Select(static r => r.Id)));
            expected.Add(-1, string.Join(",", table.Rows.Where(static r => r.Sel < 6).Select(static r => r.Id)));
            Assert.Equal(expected.OrderBy(static g => g.Key), got.OrderBy(static g => g.Key));
        }
        Run(table, 100, keyed: false, inOrder: false, ways);
        // No rows: without keys one group, whose lists have no items.
        Run(table, 0, keyed: false, inOrder: false, ways);
        Run(table, 0, keyed: true, inOrder: false, ways);
        // Rows that come group after group: the groups are made as they come.
        Run(sorted, 80, keyed: true, inOrder: false, [.. ways, new(Threads: 2, BlockRows: 64, MorselRows: 64, GroupRows: 64, Group: true)]);
    }

    // The items of row i of a column of lists as text; null: a null list.
    internal static string[]? ItemsOf(IArrowArray lists, int i)
    {
        if (lists.IsNull(i)) return null;
        var (values, first, end) = lists switch
        {
            ListArray x => (x.Values, x.ValueOffsets[i], x.ValueOffsets[i + 1]),
            LargeListArray x => (x.Values, checked((int)x.ValueOffsets[i]), checked((int)x.ValueOffsets[i + 1])),
            FixedSizeListArray { Data.DataType: FixedSizeListType { ListSize: var size } } x => (x.Values, (x.Offset + i) * size, (x.Offset + i + 1) * size),
            _ => throw new NotSupportedException(lists.Data.DataType.Name),
        };
        return [.. Enumerable.Range(first, end - first).Select(j => NestedArrays.Render(values, j))];
    }

    /// <summary>
    /// A row for each item of a row's list, in the order of the rows and of the items, the row's other columns beside each; a list
    /// without items and a null list give a row without an item, or none, as the plan says. Lists of every kind of item, behind a
    /// filter, longer than a block, and under a limit, numbers of the rows, and a grouping that makes the lists again.
    /// </summary>
    [Fact]
    public void RowsAreMadeOfTheItemsOfLists_InTheirOrder()
    {
        using Table table = new(new Random(63), 300, 0);
        Dictionary<long, (RecordBatch Batch, int Row)> at = [];
        foreach (RecordBatch batch in table.Batches)
        {
            for (int i = 0; i < batch.Length; i++) at.Add(((Int64Array)batch.Column(0)).GetValue(i)!.Value, (batch, i));
        }
        int[] listed = [.. NestedArrays.Types.Index().Where(static t => t.Item is ListType or LargeListType or FixedSizeListType).Select(static t => t.Index)];
        Assert.Equal(12, listed.Length);

        // What the rows kept explode into: the row and its item (null: none), in order.
        List<(long Id, string? Item)> Exploded(int column, int below, bool emptyAsNull, bool keepNulls)
        {
            List<(long, string?)> rows = [];
            foreach (var row in table.Rows.Where(r => r.Sel < below))
            {
                string[]? items = ItemsOf(at[row.Id].Batch.Column(3 + column), at[row.Id].Row);
                if (items is null ? keepNulls : items.Length == 0 && emptyAsNull) rows.Add((row.Id, null));
                foreach (string item in items ?? []) rows.Add((row.Id, item));
            }
            return rows;
        }

        List<(long Id, string? Item, string Carried, long? Number)> Run(LogicalPlan plan, EngineOptions way, IArrowType items)
        {
            List<(long, string?, string, long?)> got = [];
            using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(table.Source)], way).Execute();
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                using (batch)
                {
                    IArrowArray x = batch.Column(batch.Schema.GetFieldIndex("x"));
                    Assert.True(Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypes.SameType(items, x.Data.DataType), $"The items came as {x.Data.DataType.Name}");
                    int number = batch.Schema.GetFieldIndex("number");
                    for (int i = 0; i < batch.Length; i++)
                    {
                        got.Add((((Int64Array)batch.Column(batch.Schema.GetFieldIndex("id"))).GetValue(i)!.Value, x.IsNull(i) ? null : NestedArrays.Render(x, i),
                            NestedArrays.Render(batch.Column(batch.Schema.GetFieldIndex("s")), i), number < 0 ? null : Number(batch.Column(number), i)));
                    }
                }
            }
            return got;
        }

        foreach (int c in listed)
        {
            IArrowType items = ((NestedType)NestedArrays.Types[c]).Fields[0].DataType;
            if (items is StringType) items = StringViewType.Default; // a column of strings comes out as views, whatever it was inside the lists
            LogicalPlan rows = Project(LogicalPlan.NewFilter(table.Scan(), Below(60)), ("id", Col("id")), ("x", Col(table.Names[c])), ("s", Col("n5")));
            foreach (var (emptyAsNull, keepNulls) in ((bool, bool)[])[(false, false), (true, false), (false, true), (true, true)])
            {
                List<(long Id, string? Item)> expected = Exploded(c, 60, emptyAsNull, keepNulls);
                // A null item is a row as another: told from a row without an item by nothing, as the plan has it.
                Assert.Contains(expected, static r => r.Item is not null);
                LogicalPlan plan = LogicalPlan.NewExplode(rows, ListModule.OfArray(["x"]), emptyAsNull, keepNulls);
                foreach (EngineOptions way in Ways)
                {
                    var got = Run(plan, way, items);
                    if (!(expected.Select(static r => (r.Id, r.Item ?? "null")).SequenceEqual(got.Select(static r => (r.Id, r.Item ?? "null"))))) Assert.Fail($"{way}: column {table.Names[c]}, {emptyAsNull}, {keepNulls}: other rows");
                    Assert.All(got, r => Assert.Equal(table.Nested[r.Id][5], r.Carried));
                    // Some of them, and numbered: the first rows are the first.
                    LogicalPlan some = LogicalPlan.NewLimit(LogicalPlan.NewWithRowIndex(plan, "number", FSharpOption<uint>.None), 5, 40);
                    var first = Run(some, way, items);
                    if (!(expected.Skip(5).Take(40).Select(static (r, i) => (r.Id, r.Item ?? "null", (long?)(5 + i))).SequenceEqual(first.Select(static r => (r.Id, r.Item ?? "null", r.Number))))) Assert.Fail($"{way}: column {table.Names[c]}: other first rows");
                }
            }
            // The items of each row as a list again: the list it was.
            LogicalPlan again = LogicalPlan.NewGroupBy(LogicalPlan.NewExplode(rows, ListModule.OfArray(["x"]), false, false), ListModule.OfArray([Col("id")]),
                ListModule.OfArray([Tuple.Create("x", ScalarExpr.NewAggregation(AggKind.List, FSharpOption<ScalarExpr>.Some(Col("x")), false)), Tuple.Create("s", ScalarExpr.NewAggregation(AggKind.Len, FSharpOption<ScalarExpr>.None, false))]),
                FSharpOption<ScalarExpr>.None, false);
            Dictionary<long, string> whole = table.Rows.Where(static r => r.Sel < 60).Select(r => (r.Id, Items: ItemsOf(at[r.Id].Batch.Column(3 + c), at[r.Id].Row)))
                .Where(static r => r.Items is { Length: > 0 }).ToDictionary(static r => r.Id, static r => string.Join("|", r.Items!));
            foreach (EngineOptions way in Ways)
            {
                Dictionary<long, string> got = [];
                using IBatchStream stream = CompiledQuery.Create(again, [SourceBinding.NewTable(table.Source)], way).Execute();
                while (stream.ReadNextRecordBatch() is { } batch)
                {
                    using (batch)
                    {
                        for (int i = 0; i < batch.Length; i++) got.Add(((Int64Array)batch.Column(0)).GetValue(i)!.Value, string.Join("|", ItemsOf(batch.Column(1), i)!));
                    }
                }
                Assert.Equal(whole.OrderBy(static r => r.Key), got.OrderBy(static r => r.Key));
            }
        }
    }

    /// <summary>Lists longer than a block go on over several, each row's columns beside every item; rows under a limit stop the lists where it ends.</summary>
    [Fact]
    public void ListsLongerThanABlock_GiveTheirItemsOverSeveral()
    {
        int[] lengths = [0, -1, 300, 1, 130, 0, 64, -1, 5, 63, 65, 128, 2];
        var ids = new Int64Array.Builder();
        var xs = new ListArray.Builder(Int64Type.Default);
        var values = (Int64Array.Builder)xs.ValueBuilder;
        List<(long Id, long? Item)> expected = [];
        for (int i = 0; i < lengths.Length; i++)
        {
            ids.Append(i);
            if (lengths[i] < 0)
            {
                xs.AppendNull();
                expected.Add((i, null));
                continue;
            }
            xs.Append();
            for (int j = 0; j < lengths[i]; j++)
            {
                long? item = j % 7 == 3 ? null : i * 1000 + j;
                _ = item is { } value ? values.Append(value) : values.AppendNull();
                expected.Add((i, item));
            }
        }
        Schema schema = new([new Field("id", Int64Type.Default, true), new Field("xs", new ListType(Int64Type.Default), true)], null);
        using RecordBatch batch = new(schema, [ids.Build(), xs.Build()], lengths.Length);
        MemoryBatchSource source = new("rows", schema, [batch]);
        LogicalPlan plan = LogicalPlan.NewExplode(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), source.Schema), ListModule.OfArray(["xs"]), false, true);
        foreach (EngineOptions way in (EngineOptions[])[new(Threads: 1, BlockRows: 64), new(Threads: 3, BlockRows: 64, MorselRows: 64), new(Threads: 2)])
        {
            foreach (int take in (int[])[int.MaxValue, 70, 0, 365])
            {
                List<(long, long?)> got = [];
                using IBatchStream stream = CompiledQuery.Create(take == int.MaxValue ? plan : LogicalPlan.NewLimit(plan, 0, (uint)take), [SourceBinding.NewTable(source)], way).Execute();
                while (stream.ReadNextRecordBatch() is { } rows)
                {
                    using (rows)
                    {
                        for (int i = 0; i < rows.Length; i++) got.Add((((Int64Array)rows.Column(0)).GetValue(i)!.Value, ((Int64Array)rows.Column(1)).GetValue(i)));
                    }
                }
                Assert.Equal(expected.Take(take), got);
            }
        }
    }

    /// <summary>A null list read as one without items (what a subquery's list over no rows is), and a list without items written out: never null, the other lists as they were.</summary>
    [Fact]
    public void ANullList_IsReadAsOneWithoutItems()
    {
        using Table table = new(new Random(64), 300, 0);
        int[] listed = [.. NestedArrays.Types.Index().Where(static t => t.Item is ListType or LargeListType or FixedSizeListType).Select(static t => t.Index)];
        static ScalarExpr None(IArrowType items) => Lit(LiteralValue.NewEmptyList(LogicalType.NewArrow(items)));
        static IArrowType Items(IArrowType lists) => ((NestedType)lists).Fields[0].DataType;
        LogicalPlan plan = Project(LogicalPlan.NewFilter(table.Scan(), Below(70)),
            [("id", Col("id")), ("none", None(Int64Type.Default)), ("items", Fn(ScalarFunction.ListLen, None(StringType.Default))),
                .. listed.Select(c => ($"x{c}", Fn(ScalarFunction.FillNull, Col(table.Names[c]), None(Items(NestedArrays.Types[c]))))),
                .. listed.Select(c => ($"c{c}", Fn(ScalarFunction.ListLen, ScalarExpr.NewCoalesce(ListModule.OfArray([Col(table.Names[c]), None(Items(NestedArrays.Types[c]))])))))]);
        Dictionary<long, (RecordBatch Batch, int Row)> at = [];
        foreach (RecordBatch batch in table.Batches)
        {
            for (int i = 0; i < batch.Length; i++) at.Add(((Int64Array)batch.Column(0)).GetValue(i)!.Value, (batch, i));
        }
        foreach (EngineOptions way in Ways)
        {
            int rows = 0, nulls = 0;
            using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(table.Source)], way).Execute();
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                using (batch)
                {
                    IArrowArray Column(string name) => batch.Column(batch.Schema.GetFieldIndex(name));
                    for (int i = 0; i < batch.Length; i++, rows++)
                    {
                        long id = ((Int64Array)Column("id")).GetValue(i)!.Value;
                        Assert.Empty(ItemsOf(Column("none"), i)!);
                        Assert.Equal(0, Number(Column("items"), i));
                        foreach (int c in listed)
                        {
                            string[]? was = ItemsOf(at[id].Batch.Column(3 + c), at[id].Row);
                            nulls += was is null ? 1 : 0;
                            Assert.True(Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypes.SameType(NestedArrays.Types[c] is FixedSizeListType even ? new ListType(even.ValueField) : NestedArrays.Types[c], Column($"x{c}").Data.DataType), $"{table.Names[c]} came as {Column($"x{c}").Data.DataType.Name}");
                            Assert.Equal(was ?? [], ItemsOf(Column($"x{c}"), i));
                            Assert.Equal((was ?? []).Length, Number(Column($"c{c}"), i));
                        }
                    }
                }
            }
            Assert.Equal(table.Rows.Count(static r => r.Sel < 70), rows);
            Assert.True(nulls > 20, "Few null lists: the test reads none as empty.");
        }
    }

    /// <summary>What the engine does not do with nested values yet is refused when the query is made, by name: never a fault while it runs.</summary>
    [Fact]
    public void NestedValuesUnderFunctionsNotDoneYet_AreRefusedByName()
    {
        using Table table = new(new Random(1), 10, 0);
        ScalarExpr n = Col("n0"), greatest = ScalarExpr.NewAggregation(AggKind.Max, FSharpOption<ScalarExpr>.Some(n), false);
        (string Part, LogicalPlan Plan)[] refused =
        [
            ("GroupBy: ", LogicalPlan.NewGroupBy(table.Scan(), ListModule.OfArray([Col("k")]), ListModule.OfArray([Tuple.Create("f", greatest)]), FSharpOption<ScalarExpr>.None, false)),
            // Values of two types are not chosen among.
            ("Project: ", Project(table.Scan(), ("c", ScalarExpr.NewConditional(Below(5), n, Col("n3"))))),
            ("Filter: ", LogicalPlan.NewFilter(table.Scan(), Bin(BinaryOp.Lt, n, n))),
            ("Filter: ", LogicalPlan.NewFilter(table.Scan(), Bin(BinaryOp.Eq, n, Col("n3")))),
            ("Project: ", Project(table.Scan(), ("c", Fn(ScalarFunction.MapLen, n)))),
            ("Project: ", Project(table.Scan(), ("c", Fn(ScalarFunction.ListGet, n, Col("n3"))))),
            ("Project: ", Project(table.Scan(), ("c", ScalarExpr.NewCast(n, LogicalTypes.String, false)))),
            ("Project: ", Project(table.Scan(), ("c", ScalarExpr.NewCast(Col("sel"), LogicalType.NewArrow(NestedArrays.Types[0]), false)))),
            ("Project: ", Project(table.Scan(), ("c", ScalarExpr.NewCast(n, LogicalType.NewArrow(NestedArrays.Types[3]), false)))),
            // A condition of the items that is none; keys of maps that a cast changes; a column of the row beside the item.
            ("Project: ", Project(table.Scan(), ("c", Fn(ScalarFunction.ListAny, n, Bin(BinaryOp.Add, Col(""), Col("")))))),
            ("Project: ", Project(table.Scan(), ("c", ScalarExpr.NewCast(Col("n4"), LogicalType.NewArrow(new MapType(Int32Type.Default, Int32Type.Default)), true)))),
            ("Project: there is no column 'missing'", Project(table.Scan(), ("c", Fn(ScalarFunction.ListEval, n, Bin(BinaryOp.Add, Col(""), Col("missing")))))),
            // What has no sum, no mean or no strings to join; a value of another type than the items; items of two types.
            ("Project: ", Project(table.Scan(), ("c", Fn(ScalarFunction.ListSum, Col("n1"))))),
            ("Project: ", Project(table.Scan(), ("c", Fn(ScalarFunction.ListMean, Col("n3"))))),
            ("Project: ", Project(table.Scan(), ("c", Fn(ScalarFunction.ListSum, Fn(ScalarFunction.ListOf, ScalarExpr.NewCast(Col("sel"), LogicalTypes.Date, false)))))),
            ("Project: ", Project(table.Scan(), ("c", Fn(ScalarFunction.ListMean, Fn(ScalarFunction.ListOf, ScalarExpr.NewCast(Col("sel"), LogicalTypes.Date, false)))))),
            ("Project: ", Project(table.Scan(), ("c", Fn(ScalarFunction.ListMin, Col("n6"))))),
            ("Project: ", Project(table.Scan(), ("c", Fn(ScalarFunction.NewListJoin(false), Col("n3"), Lit(LiteralValue.NewString(",")))))),
            ("Project: ", Project(table.Scan(), ("c", Fn(ScalarFunction.NewListContains(true), n, Col("sel"))))),
            ("Project: ", Project(table.Scan(), ("c", Fn(ScalarFunction.ListOf, Col("id"), Col("sel"))))),
            // Two lists of other items are not put together.
            ("Project: ", Project(table.Scan(), ("c", Fn(ScalarFunction.ListUnion, n, Col("n9"))))),
            ("Project: ", Project(table.Scan(), ("c", Fn(ScalarFunction.ListHead, n, Lit(LiteralValue.NewString("2")))))),
            // Structs of the same fields in another order are other types; a field a struct has not is no field.
            ("Project: ", Project(table.Scan(), ("c", Bin(BinaryOp.Eq, Fn(ScalarFunction.AsStruct, Col("k"), Col("sel")), Fn(ScalarFunction.AsStruct, Col("sel"), Col("k")))))),
            ("Project: ", Project(table.Scan(), ("c", Fn(ScalarFunction.StructFieldByName, Col("n5"), Lit(LiteralValue.NewString("none")))))),
            ("Project: ", Project(table.Scan(), ("c", Fn(ScalarFunction.StructFieldByIndex, Col("n5"), Int(3))))),
            ("Project: ", Project(table.Scan(), ("c", Fn(ScalarFunction.AsStruct, ScalarExpr.NewAlias(Col("k"), "a"), ScalarExpr.NewAlias(Col("sel"), "a"))))),
            // A group's list of some of its rows, or of each value once; of the rows of a window; rows made of the items of two columns, of what is no list.
            // A condition or a key that may fail, behind rows taken by their number or the first of each value: which rows those leave is known of no row alone.
            ("GroupBy: implode(", LogicalPlan.NewGroupBy(table.Scan(), ListModule.OfArray([Col("k")]), ListModule.OfArray([Tuple.Create("c", Fn(ScalarFunction.Implode, Fn(ScalarFunction.Filter, ScalarExpr.NewSlice(Col("id"), 0, 3), ScalarExpr.NewSlice(Bin(BinaryOp.Lt, ScalarExpr.NewCast(Col("sel"), LogicalTypes.UInt32, true), Lit(LiteralValue.NewUInt32(3))), 0, 3)), Flag(true)))]), FSharpOption<ScalarExpr>.None, false)),
            ("GroupBy: implode(", LogicalPlan.NewGroupBy(table.Scan(), ListModule.OfArray([Col("k")]), ListModule.OfArray([Tuple.Create("c", Fn(ScalarFunction.Implode, ScalarExpr.NewSortBy(Fn(ScalarFunction.Filter, Col("sel"), Fn(ScalarFunction.IsFirstDistinct, Col("sel"))), ListModule.OfArray([new SortOrder(Fn(ScalarFunction.Filter, ScalarExpr.NewCast(Col("id"), LogicalTypes.UInt32, true), Fn(ScalarFunction.IsFirstDistinct, Col("sel"))), false, false)])), Flag(true)))]), FSharpOption<ScalarExpr>.None, false)),
            // A key written under none of the steps, after the rows were put in an order: it would be read in the order they had.
            ("GroupBy: implode(", LogicalPlan.NewGroupBy(table.Scan(), ListModule.OfArray([Col("k")]), ListModule.OfArray([Tuple.Create("c", Fn(ScalarFunction.Implode, ScalarExpr.NewSortBy(ScalarExpr.NewSortBy(Col("id"), ListModule.OfArray([new SortOrder(Col("sel"), true, false)])), ListModule.OfArray([new SortOrder(Col("k"), false, false)])), Flag(true)))]), FSharpOption<ScalarExpr>.None, false)),
            ("GroupBy: ", LogicalPlan.NewGroupBy(table.Scan(), ListModule.OfArray([Col("k")]), ListModule.OfArray([Tuple.Create("c", ScalarExpr.NewAggregation(AggKind.List, FSharpOption<ScalarExpr>.Some(Col("id")), true))]), FSharpOption<ScalarExpr>.None, false)),
            ("", WithColumns(table.Scan(), ("c", Over(ScalarExpr.NewAggregation(AggKind.List, FSharpOption<ScalarExpr>.Some(Col("id")), false), [Col("k")], [(Col("id"), false, false)])))),
            ("Explode: of 2 columns", LogicalPlan.NewExplode(table.Scan(), ListModule.OfArray(["n0", "n1"]), false, false)),
            ("Explode: column 'n4'", LogicalPlan.NewExplode(table.Scan(), ListModule.OfArray(["n4"]), false, false)),
            ("Explode: column 'sel'", LogicalPlan.NewExplode(table.Scan(), ListModule.OfArray(["sel"]), false, false)),
            // Lists of other items, maps of other values: other types, however alike their names.
            ("Union: column 'x'", LogicalPlan.NewUnion(Project(table.Scan(), ("x", n)), Project(table.Scan(), ("x", Col("n3"))), true)),
            ("Union: column 'x'", LogicalPlan.NewUnion(Project(table.Scan(), ("x", Col("n9"))), Project(table.Scan(), ("x", n)), true)),
        ];
        foreach (var (part, plan) in refused)
        {
            string[] parts;
            try
            {
                CompiledQuery.Create(plan, [SourceBinding.NewTable(table.Source)]);
                parts = [];
            }
            catch (UnsupportedPlanException e)
            {
                parts = [.. e.Parts];
            }
            Assert.True(parts.Any(p => p.Contains(part)), $"Not refused for '{part}' ({string.Join("; ", parts)}):\n{IrOps.Format(plan)}");
        }
    }
}
