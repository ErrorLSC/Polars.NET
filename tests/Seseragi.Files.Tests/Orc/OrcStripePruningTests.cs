using System.Buffers.Binary;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Files.Pruning;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// Stripes ruled out by their statistics (<see cref="OrcReader"/> with a filter): every bound taken holds every value
/// of its stripe, in the type the column is decoded as, over the writers of the test corpora (ORC Java of several
/// versions, ORC C++ through pyarrow, Iceberg's Java writer) — a wrong bound would lose rows; a filter on what no
/// bound is taken for rules nothing out; a selective filter reads only the stripes that may hold its rows.
/// </summary>
public sealed class OrcStripePruningTests
{
    private static readonly string Data = Path.Combine(AppContext.BaseDirectory, "TestData", "orc");

    // A NaN: a value (not a null), never compared with the bounds.
    internal static readonly byte[] NaN = [0xFF];

    /// <summary>The ORC files of the test corpora (and of the full corpus, when <c>SESERAGI_ORC_CORPUS</c> names it).</summary>
    internal static IEnumerable<string> Files()
    {
        foreach (string dir in (string[])["pyarrow", "apache", "datasets", "java"])
        {
            foreach (string file in Directory.EnumerateFiles(Path.Combine(Data, dir), "*.orc").Order(StringComparer.Ordinal)) yield return file;
        }
        // The Iceberg ORC corpus (Iceberg 1.12's Java writer: TIMESTAMP_INSTANT, uuid, nested), in the sources.
        string? root = AppContext.BaseDirectory;
        while (root is not null && !File.Exists(Path.Combine(root, "Polars.NET.slnx"))) root = Path.GetDirectoryName(root);
        if (root is not null && Path.Combine(root, "tests", "Seseragi.Lakehouse.Tests", "TestData", "iceberg", "orc", "warehouse") is var iceberg && Directory.Exists(iceberg))
        {
            foreach (string file in Directory.EnumerateFiles(iceberg, "*.orc", SearchOption.AllDirectories).Order(StringComparer.Ordinal)) yield return file;
        }
        if (Environment.GetEnvironmentVariable("SESERAGI_ORC_CORPUS") is { Length: > 0 } corpus && Directory.Exists(corpus))
        {
            foreach (string file in Directory.EnumerateFiles(corpus, "*.orc", SearchOption.AllDirectories).Order(StringComparer.Ordinal)) yield return file;
        }
    }

    [Fact]
    public async Task EveryBoundTakenHoldsEveryValueOfItsStripe()
    {
        Dictionary<string, int> checkedPairs = new(StringComparer.Ordinal);
        List<string> failures = [];
        foreach (string path in Files())
        {
            OrcFile file;
            try
            {
                file = OrcFile.Open(path);
            }
            catch (OrcFormatException)
            {
                continue; // damaged or encrypted on purpose
            }
            using (file)
            {
                OrcColumnStatistics[][] stripes;
                OrcReader reader;
                try
                {
                    stripes = await file.ReadStripeStatisticsAsync(false, default);
                    reader = file.OpenReader();
                }
                catch (Exception e) when (e is OrcFormatException or ArgumentException)
                {
                    continue;
                }
                using (reader)
                {
                    (Field, Field, int)[] fields = [.. file.Schema.FieldsList.Select((f, i) => (f, f, file.OrcSchema.Columns[i]))];
                    if (fields.Length == 0 || stripes.Length != file.StripeCount) continue;
                    // Any filter that compiles: the leaves are made of the columns, whatever the filter reads.
                    OrcStripePruning? pruning = fields.Select(f => OrcStripePruning.Create(file, fields,
                        ScalarExpr.NewUnary(UnaryOp.IsNotNull, ScalarExpr.NewColumn(f.Item1.Name)))).FirstOrDefault(p => p is not null);
                    if (pruning is null) continue;
                    var leaves = pruning.Leaves.ToArray();
                    for (int s = 0; s < file.StripeCount; s++)
                    {
                        RecordBatch? batch;
                        try
                        {
                            batch = await reader.ReadStripeAsync(s, long.MaxValue, false, default);
                        }
                        catch (OrcFormatException)
                        {
                            break; // a value its type cannot hold: not this test's
                        }
                        if (batch is null) continue;
                        using (batch)
                        {
                            for (int l = 0; l < leaves.Length; l++)
                            {
                                if (!pruning.TryGetLeaf(l, stripes[s], file.StripeRows(s), out LeafStatistics stats)) continue;
                                string kind = Kind(leaves[l].Type, file.OrcSchema.Types[leaves[l].Column].Kind);
                                checkedPairs[kind] = checkedPairs.GetValueOrDefault(kind) + 1;
                                if (Check(batch, leaves[l].Path, leaves[l].Type, stats) is { } failure)
                                    failures.Add($"{Path.GetFileName(path)} stripe {s} {string.Join('.', leaves[l].Path)} ({kind}): {failure}");
                            }
                        }
                    }
                }
            }
        }
        Assert.True(failures.Count == 0, string.Join('\n', failures.Take(20)));
        // Each kind of bound was checked somewhere (the test cannot pass having checked nothing).
        foreach (string kind in (string[])["integer", "floating", "string", "date", "timestamp", "timestamp instant"])
            Assert.True(checkedPairs.GetValueOrDefault(kind) > 0, $"no {kind} bound checked: {string.Join(", ", checkedPairs.Select(p => $"{p.Key} {p.Value}"))}");
    }

    private static ScalarExpr Col(string name) => ScalarExpr.NewColumn(name);

    private static ScalarExpr Field(string column, string field) =>
        ScalarExpr.NewFunction(ScalarFunction.StructFieldByName, Microsoft.FSharp.Collections.ListModule.OfSeq<ScalarExpr>([Col(column), Lit(LiteralValue.NewString(field))]),
            Kaminari.Samidare.IR.LogicalType.Unknown);

    private static ScalarExpr Lit(LiteralValue value) => ScalarExpr.NewLiteral(value);

    private static ScalarExpr B(BinaryOp op, ScalarExpr left, ScalarExpr right) => ScalarExpr.NewBinary(op, left, right);

    /// <summary>The ids a read of wide_a.orc (5 stripes of 100 rows, ids 0–499) delivers, and the stripes it did not read.</summary>
    private static (List<long> Ids, int Pruned) ReadWideA(ScalarExpr filter)
    {
        using OrcFile file = OrcFile.Open(Path.Combine(Data, "datasets", "wide_a.orc"));
        using OrcReader reader = file.OpenReader(new OrcReadOptions { Columns = ["id"], Filter = filter, FilterRows = true });
        Assert.Equal(5, file.StripeCount);
        List<long> ids = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                var column = (Int64Array)batch.Column(0);
                for (int r = 0; r < batch.Length; r++) ids.Add(column.GetValue(r)!.Value);
            }
        }
        int skipped = Enumerable.Range(0, file.StripeCount).Count(s => !reader.Reads(s));
        Assert.Equal(reader.StripesPruned, skipped);
        return (ids, skipped);
    }

    [Fact]
    public void A_selective_filter_reads_only_the_stripes_that_may_hold_its_rows()
    {
        // Ids by stripe (100 each): the integer column's bounds rule four out.
        var range = ReadWideA(B(BinaryOp.And, B(BinaryOp.GtEq, Col("id"), Lit(LiteralValue.NewInt64(250))), B(BinaryOp.Lt, Col("id"), Lit(LiteralValue.NewInt64(260)))));
        Assert.Equal(Enumerable.Range(250, 10).Select(i => (long)i), range.Ids);
        Assert.Equal(4, range.Pruned);
        // A string ("s" + id + its x's, every fifth null), compared as bytes: stripe 0 holds "s11xxx" to "s9x", which
        // "s123xxx" lies between, and stripe 1 "s101x" to "s199xxx" (the three others ruled out). A struct's field
        // (st.a, nulls in it and above it).
        var text = ReadWideA(B(BinaryOp.Eq, Col("s"), Lit(LiteralValue.NewString("s123xxx"))));
        Assert.Equal([123L], text.Ids);
        Assert.Equal(3, text.Pruned);
        var nested = ReadWideA(B(BinaryOp.Eq, Field("st", "a"), Lit(LiteralValue.NewInt64(334))));
        Assert.Equal([334L], nested.Ids);
        Assert.Equal(4, nested.Pruned);
        // None: the file's statistics rule every stripe out (the stripes' are not read).
        var none = ReadWideA(B(BinaryOp.Lt, Col("id"), Lit(LiteralValue.NewInt64(0))));
        Assert.Empty(none.Ids);
        Assert.Equal(5, none.Pruned);
        // A filter every stripe may pass reads them all.
        var all = ReadWideA(B(BinaryOp.Eq, B(BinaryOp.Modulo, Col("id"), Lit(LiteralValue.NewInt64(100))), Lit(LiteralValue.NewInt64(7))));
        Assert.Equal([7L, 107L, 207L, 307L, 407L], all.Ids);
        Assert.Equal(0, all.Pruned);
    }

    [Fact]
    public void A_struct_decoded_with_its_fields_in_another_order_is_ruled_on_by_name()
    {
        // The dataset's st is struct<b, a> (the file's struct<a, b>): st.a's bounds are the file's st.a's.
        string path = Path.Combine(Data, "datasets", "wide_a.orc");
        Schema held;
        using (OrcFile file = OrcFile.Open(path)) held = file.Schema;
        var st = (StructType)held.GetFieldByName("st").DataType;
        Schema swapped = new([.. held.FieldsList.Select(f => f.Name == "st" ? new Field("st", new StructType([st.Fields[1], st.Fields[0]]), true) : f)], null);
        using OrcDataset dataset = OrcDataset.Open([path], new OrcDatasetOptions { Schema = swapped });
        using OrcDatasetReader reader = dataset.OpenReader(new OrcReadOptions
        {
            Columns = ["id"], Filter = B(BinaryOp.Eq, Field("st", "a"), Lit(LiteralValue.NewInt64(334))), FilterRows = true,
        });
        List<long> ids = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                for (int r = 0; r < batch.Length; r++) ids.Add(((Int64Array)batch.Column(0)).GetValue(r)!.Value);
            }
        }
        Assert.Equal([334L], ids);
        Assert.Equal(1, reader.StripesRead);
        // Rows not filtered: the stripes are still ruled out (the filter is the caller's to apply).
        using OrcDatasetReader unfiltered = dataset.OpenReader(new OrcReadOptions
        {
            Columns = ["id"], Filter = B(BinaryOp.Eq, Field("st", "a"), Lit(LiteralValue.NewInt64(334))),
        });
        Assert.Equal(100, unfiltered.ReadBatches().Sum(b => { using (b) return b.Length; }));
        Assert.Equal(1, unfiltered.StripesRead);
    }

    /// <summary>
    /// A dataset whose schema evolved from its files' (Int32 to Int64, float to double, timestamps in microseconds, a
    /// column the files lack, a struct's fields in another order): the stripes a filter rules out hold none of the rows
    /// it keeps. The reference read rules nothing out (the filter OR a predicate on booleans that is never true), both
    /// with rows filtered; without, the rows delivered include them.
    /// </summary>
    [Fact]
    public void A_dataset_rules_out_only_stripes_without_the_rows_its_filter_keeps()
    {
        string[] files = [.. ((string[])["wide_a", "wide_b", "wide_c"]).Select(n => Path.Combine(Data, "datasets", n + ".orc"))];
        Schema held;
        using (OrcFile file = OrcFile.Open(files[0])) held = file.Schema;
        Field Evolved(Field f) => f.Name switch
        {
            "i" => new Field("i", Int64Type.Default, true),
            "f" => new Field("f", DoubleType.Default, true),
            "ts" => new Field("ts", new TimestampType(Apache.Arrow.Types.TimeUnit.Microsecond, (string?)null), true),
            "tstz" => new Field("tstz", new TimestampType(Apache.Arrow.Types.TimeUnit.Microsecond, "UTC"), true),
            "st" => new Field("st", new StructType([((StructType)f.DataType).Fields[1], ((StructType)f.DataType).Fields[0]]), true),
            _ => f,
        };
        Schema schema = new([.. held.FieldsList.Select(Evolved), new Field("z", Int64Type.Default, true)], null);
        using OrcDataset dataset = OrcDataset.Open(files, new OrcDatasetOptions { Schema = schema, AllowMissingColumns = true });
        ScalarExpr Int(string column, BinaryOp op, long value) => B(op, Col(column), Lit(LiteralValue.NewInt64(value)));
        ScalarExpr[] filters =
        [
            Int("id", BinaryOp.GtEq, 520),
            B(BinaryOp.And, Int("id", BinaryOp.GtEq, 250), Int("id", BinaryOp.Lt, 260)),
            Int("i", BinaryOp.Lt, -2_000_000_000),
            Int("i", BinaryOp.Gt, 2_100_000_000),
            B(BinaryOp.Lt, Col("f"), Lit(LiteralValue.NewFloat64(-990_000))),
            B(BinaryOp.Lt, Col("d"), Lit(LiteralValue.NewFloat64(-2.5e9))),
            B(BinaryOp.Eq, Col("s"), Lit(LiteralValue.NewString("s777xx"))),
            B(BinaryOp.GtEq, Col("s"), Lit(LiteralValue.NewString("s8"))),
            B(BinaryOp.Lt, Col("date"), Lit(LiteralValue.NewDate(new DateOnly(1890, 1, 1)))),
            B(BinaryOp.Lt, Col("ts"), Lit(LiteralValue.NewDateTime(new DateTime(1908, 1, 1)))),
            B(BinaryOp.Gt, Col("ts"), Lit(LiteralValue.NewDateTime(new DateTime(2030, 1, 1)))),
            B(BinaryOp.Gt, Col("tstz"), Lit(LiteralValue.NewDateTimeOffset(new DateTimeOffset(2032, 1, 1, 0, 0, 0, TimeSpan.Zero)))),
            Int("z", BinaryOp.Eq, 1),
            ScalarExpr.NewUnary(UnaryOp.IsNull, Col("z")),
            B(BinaryOp.Eq, Field("st", "a"), Lit(LiteralValue.NewInt64(612))),
            B(BinaryOp.Eq, Field("st", "b"), Lit(LiteralValue.NewString("b799"))),
            ScalarExpr.NewUnary(UnaryOp.IsNull, Col("id")),
            ScalarExpr.NewUnary(UnaryOp.IsNotNull, Col("i")),
        ];
        // Never true, on booleans (whose statistics are not taken): OR-ed with a filter, nothing is ruled out.
        ScalarExpr never = B(BinaryOp.And, B(BinaryOp.Eq, Col("b"), Lit(LiteralValue.NewBool(true))), B(BinaryOp.Eq, Col("b"), Lit(LiteralValue.NewBool(false))));
        int pruned = 0;
        foreach (ScalarExpr filter in filters)
        {
            (long[] reference, int all) = Ids(B(BinaryOp.Or, filter, never), filterRows: true);
            (long[] kept, int read) = Ids(filter, filterRows: true);
            Assert.True(reference.SequenceEqual(kept), $"{filter}: {kept.Length} rows kept, {reference.Length} expected");
            (long[] delivered, int readUnfiltered) = Ids(filter, filterRows: false);
            Assert.Empty(reference.Except(delivered));
            Assert.Equal(read, readUnfiltered);
            pruned += all - read;
        }
        Assert.True(pruned > 20, $"{pruned} stripes ruled out"); // the test rules on stripes, not only on rows

        (long[] Ids, int Stripes) Ids(ScalarExpr filter, bool filterRows)
        {
            using OrcDatasetReader reader = dataset.OpenReader(new OrcReadOptions { Columns = ["id"], Filter = filter, FilterRows = filterRows });
            List<long> ids = [];
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                using (batch)
                {
                    var column = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("id"));
                    for (int r = 0; r < batch.Length; r++) ids.Add(column.GetValue(r)!.Value);
                }
            }
            return ([.. ids.Order()], reader.StripesRead);
        }
    }

    /// <summary>ORC Java's writers before HIVE-8732 compared strings otherwise; ORC C++'s are bytes; another writer's are not taken.</summary>
    [Theory]
    [InlineData(null, null, false)] // ORC Java, no version: the original writer
    [InlineData(null, 0u, false)]
    [InlineData(0u, 0u, false)]
    [InlineData(null, 1u, true)] // HIVE-8732
    [InlineData(0u, 6u, true)]
    [InlineData(1u, null, true)] // ORC C++
    [InlineData(1u, 6u, true)]
    [InlineData(2u, 6u, false)] // Presto
    [InlineData(4u, 6u, false)] // Trino
    [InlineData(99u, 6u, false)]
    public void String_bounds_are_taken_from_the_writers_that_compare_bytes(uint? writer, uint? version, bool taken) =>
        Assert.Equal(taken, OrcStripePruning.TrustsStrings(writer, version));

    /// <summary>
    /// A string column is compared only when its writer's bounds are bytes (<see cref="OrcStripePruning.TrustsStrings"/>),
    /// as a string either way; columns decoded into other types are compared as what they are decoded into.
    /// </summary>
    [Fact]
    public void Columns_are_compared_as_they_are_decoded_strings_only_from_writers_trusted()
    {
        Assert.Null(OrcStripePruning.Compared(OrcTypeKind.String, StringType.Default, strings: false));
        Assert.Null(OrcStripePruning.Compared(OrcTypeKind.Varchar, StringViewType.Default, strings: false));
        Assert.Equal(new LeafColumn(StringType.Default, StoredBounds.Bytes), OrcStripePruning.Compared(OrcTypeKind.Varchar, StringViewType.Default, strings: true));
        Assert.Equal(StoredBounds.Int32, OrcStripePruning.Compared(OrcTypeKind.Byte, Int8Type.Default, strings: false)!.Stored);
        Assert.IsType<Date32Type>(OrcStripePruning.Compared(OrcTypeKind.Date, Date32Type.Default, strings: false)!.Type);
        Assert.Null(OrcStripePruning.Compared(OrcTypeKind.Long, Int32Type.Default, strings: false)); // narrowed: values may not fit
        Assert.Null(OrcStripePruning.Compared(OrcTypeKind.Timestamp, new TimestampType(TimeUnit.Second, (string?)null), strings: false));
        Assert.Equal("UTC", ((TimestampType)OrcStripePruning.Compared(OrcTypeKind.TimestampInstant, new TimestampType(TimeUnit.Microsecond, "Europe/Paris"), strings: false)!.Type).Timezone);
    }

    /// <summary>
    /// Bounds turned into the decoded column's values (wide_a's columns, its statistics made up): timestamps from their
    /// UTC milliseconds and nanoseconds (stored plus one; ORC C++ cuts before 1970 toward zero, its nanoseconds negative;
    /// none stored: a millisecond either side), floored and ceiled to microseconds; the wall clock (TIMESTAMP) a day
    /// wider; floating-point bounds that are NaN not taken; no nulls only for a top-level column that has none.
    /// </summary>
    [Fact]
    public void Statistics_become_the_bounds_of_the_values_as_decoded()
    {
        using OrcFile file = OrcFile.Open(Path.Combine(Data, "datasets", "wide_a.orc"));
        int Column(string name) => file.OrcSchema.Columns[file.Schema.GetFieldIndex(name)];
        Field Us(string name, string? zone) => new(name, new TimestampType(Apache.Arrow.Types.TimeUnit.Microsecond, zone), true);
        Field Of(string name) => file.Schema.GetFieldByName(name);
        OrcStripePruning pruning = OrcStripePruning.Create(file,
        [
            (Of("tstz"), Us("tstz", "UTC"), Column("tstz")),
            (Of("ts"), Us("ts", null), Column("ts")),
            (Of("date"), Of("date"), Column("date")),
            (Of("f"), Of("f"), Column("f")),
            (Of("id"), Of("id"), Column("id")),
            (Of("st"), Of("st"), Column("st")),
        ], ScalarExpr.NewUnary(UnaryOp.IsNotNull, Col("id")))!;
        var leaves = pruning.Leaves.ToArray();

        LeafStatistics Of2(string path, OrcColumnStatistics stats)
        {
            int leaf = System.Array.FindIndex(leaves, l => string.Join('.', l.Path) == path);
            var all = new OrcColumnStatistics[file.OrcSchema.Types.Length];
            all[leaves[leaf].Column] = stats;
            Assert.True(pruning.TryGetLeaf(leaf, all, 100, out LeafStatistics result), path);
            return result;
        }
        static long L(byte[]? b) => BinaryPrimitives.ReadInt64LittleEndian(b);
        const long Day = 86_400_000_000L; // microseconds

        // ORC C++ before 1970: -2 ms and -500 ns (stored -499) is -2000.5 µs: at least -2001. None stored above 5 ms: below 6 ms.
        var cpp = new OrcColumnStatistics { Values = 100, HasNull = false, TimestampMinUtc = -2, TimestampMinNanos = -499, TimestampMaxUtc = 5 };
        LeafStatistics instant = Of2("tstz", cpp);
        Assert.Equal((-2001L, 6000L), (L(instant.Min), L(instant.Max)));
        Assert.Equal(0L, instant.NullCount);
        // ORC Java before 1970: the millisecond below (-3) and 500000 ns above it (stored 500001): -2500 µs. None stored
        // at -3 ms: as low as -3.999999 ms.
        Assert.Equal(-2500L, L(Of2("tstz", new OrcColumnStatistics { TimestampMinUtc = -3, TimestampMinNanos = 500_001, TimestampMaxUtc = 0, TimestampMaxNanos = 1 }).Min));
        Assert.Equal(-4000L, L(Of2("tstz", new OrcColumnStatistics { TimestampMinUtc = -3, TimestampMaxUtc = 0, TimestampMaxNanos = 1 }).Min));
        // The wall clock: a day wider each side.
        LeafStatistics wall = Of2("ts", cpp);
        Assert.Equal((-2001L - Day, 6000L + Day), (L(wall.Min), L(wall.Max)));

        Assert.Equal(-7, BinaryPrimitives.ReadInt32LittleEndian(Of2("date", new OrcColumnStatistics { DateMin = -7, DateMax = 3 }).Min));
        // NaN bounds: none taken (hasNull unknown: nothing told).
        Assert.False(pruning.TryGetLeaf(System.Array.FindIndex(leaves, l => l.Path[0] == "f"),
            Stats(Column("f"), new OrcColumnStatistics { DoubleMin = double.NaN, DoubleMax = 1 }), 100, out _));
        Assert.Equal(-1.5f, BinaryPrimitives.ReadSingleLittleEndian(Of2("f", new OrcColumnStatistics { DoubleMin = -1.5, DoubleMax = 2 }).Min));
        // No nulls: told by a top-level column's hasNull, not by a struct field's (its struct may be null), nor by a count of values.
        Assert.Equal(0L, Of2("id", new OrcColumnStatistics { HasNull = false, IntMin = 0, IntMax = 1 }).NullCount);
        Assert.Null(Of2("id", new OrcColumnStatistics { Values = 100, HasNull = true, IntMin = 0, IntMax = 1 }).NullCount);
        Assert.Null(Of2("id", new OrcColumnStatistics { Values = 0, IntMin = 0, IntMax = 1 }).NullCount);
        Assert.Null(Of2("st.b", new OrcColumnStatistics { HasNull = false, StringMin = "b"u8.ToArray(), StringMax = "c"u8.ToArray() }).NullCount);

        OrcColumnStatistics[] Stats(int column, OrcColumnStatistics stats)
        {
            var all = new OrcColumnStatistics[file.OrcSchema.Types.Length];
            all[column] = stats;
            return all;
        }
    }

    [Fact]
    public async Task A_filter_on_what_no_bound_is_taken_for_rules_nothing_out()
    {
        using OrcFile file = OrcFile.Open(Path.Combine(Data, "datasets", "wide_a.orc"));
        // Filters on columns whose statistics are not taken (booleans, binaries, decimals, lists, the row index), most of
        // them false for every row: none rules a stripe out.
        ScalarExpr[] filters =
        [
            B(BinaryOp.And, B(BinaryOp.Eq, Col("b"), Lit(LiteralValue.NewBool(true))), B(BinaryOp.Eq, Col("b"), Lit(LiteralValue.NewBool(false)))),
            B(BinaryOp.Eq, Col("dec"), Lit(LiteralValue.NewDecimal(123456789.123m))),
            B(BinaryOp.Lt, Col("dec38"), Lit(LiteralValue.NewDecimal(-1e27m))),
            ScalarExpr.NewUnary(UnaryOp.IsNull, Col("bin")),
            ScalarExpr.NewUnary(UnaryOp.IsNull, Col("l")),
            B(BinaryOp.Lt, Col("n"), Lit(LiteralValue.NewInt64(0))),
        ];
        foreach (ScalarExpr filter in filters)
        {
            using OrcReader reader = file.OpenReader(new OrcReadOptions { RowIndexColumn = "n", Filter = filter });
            Assert.Equal(0, await reader.PruneAsync(useAsync: false, default));
        }
    }

    internal static string Kind(IArrowType type, OrcTypeKind orc) => type switch
    {
        FloatType or DoubleType => "floating",
        StringType or StringViewType => "string",
        Date32Type => "date",
        TimestampType => orc == OrcTypeKind.TimestampInstant ? "timestamp instant" : "timestamp",
        _ => "integer",
    };

    /// <summary>Null when the statistics hold the stripe's values at the leaf (its nulls counted, its values within the bounds), else what is wrong.</summary>
    internal static string? Check(RecordBatch batch, string[] path, IArrowType type, LeafStatistics stats, int start = 0, int count = -1)
    {
        IArrowArray? array = batch.Schema.GetFieldIndex(path[0]) is int i and >= 0 ? batch.Column(i) : null;
        if (array is null) return null; // not read
        long nulls = 0;
        for (int row = start; row < (count < 0 ? batch.Length : start + count); row++)
        {
            if (Value(array, path, row) is not { } value)
            {
                nulls++;
                continue;
            }
            if (ReferenceEquals(value, NaN)) continue;
            if (stats.Min is { } min && Compare(value, min, type) < 0) return $"row {row}: {Show(value, type)} below {Show(min, type)}";
            if (stats.Max is { } max && Compare(value, max, type) > 0) return $"row {row}: {Show(value, type)} above {Show(max, type)}";
        }
        return stats.NullCount is long n && n != nulls ? $"{n} nulls told, {nulls} found" : null;
    }

    /// <summary>The value at a leaf of a row in Parquet's plain encoding (null: the leaf or a struct above it is null).</summary>
    internal static byte[]? Value(IArrowArray array, string[] path, int row)
    {
        int at = row;
        for (int depth = 1; depth < path.Length; depth++)
        {
            var st = (StructArray)array;
            if (st.IsNull(at)) return null;
            array = st.Fields[((StructType)st.Data.DataType).GetFieldIndex(path[depth])];
        }
        if (array.IsNull(at)) return null;
        return array switch
        {
            Int8Array a => Le4(a.GetValue(at)!.Value),
            Int16Array a => Le4(a.GetValue(at)!.Value),
            Int32Array a => Le4(a.GetValue(at)!.Value),
            Int64Array a => Le8(a.GetValue(at)!.Value),
            FloatArray a => float.IsNaN(a.GetValue(at)!.Value) ? NaN : BitConverter.GetBytes(a.GetValue(at)!.Value),
            DoubleArray a => double.IsNaN(a.GetValue(at)!.Value) ? NaN : BitConverter.GetBytes(a.GetValue(at)!.Value),
            StringArray a => a.GetBytes(at).ToArray(),
            StringViewArray a => a.GetBytes(at).ToArray(),
            Date32Array a => Le4(a.GetValue(at)!.Value),
            TimestampArray a => Le8(a.GetValue(at)!.Value),
            _ => throw new InvalidOperationException($"no value of {array.Data.DataType.Name}"),
        };

        static byte[] Le4(int v) => BitConverter.GetBytes(v);
        static byte[] Le8(long v) => BitConverter.GetBytes(v);
    }

    private static int Compare(byte[] value, byte[] bound, IArrowType type) => type switch
    {
        Int8Type or Int16Type or Int32Type or Date32Type => BinaryPrimitives.ReadInt32LittleEndian(value).CompareTo(BinaryPrimitives.ReadInt32LittleEndian(bound)),
        Int64Type or TimestampType => BinaryPrimitives.ReadInt64LittleEndian(value).CompareTo(BinaryPrimitives.ReadInt64LittleEndian(bound)),
        FloatType => BinaryPrimitives.ReadSingleLittleEndian(value).CompareTo(BinaryPrimitives.ReadSingleLittleEndian(bound)),
        DoubleType => BinaryPrimitives.ReadDoubleLittleEndian(value).CompareTo(BinaryPrimitives.ReadDoubleLittleEndian(bound)),
        _ => value.AsSpan().SequenceCompareTo(bound),
    };

    private static string Show(byte[] value, IArrowType type) => type switch
    {
        Int8Type or Int16Type or Int32Type or Date32Type => BinaryPrimitives.ReadInt32LittleEndian(value).ToString(System.Globalization.CultureInfo.InvariantCulture),
        Int64Type or TimestampType => BinaryPrimitives.ReadInt64LittleEndian(value).ToString(System.Globalization.CultureInfo.InvariantCulture),
        FloatType => BinaryPrimitives.ReadSingleLittleEndian(value).ToString("R", System.Globalization.CultureInfo.InvariantCulture),
        DoubleType => BinaryPrimitives.ReadDoubleLittleEndian(value).ToString("R", System.Globalization.CultureInfo.InvariantCulture),
        _ => Convert.ToHexString(value),
    };
}
