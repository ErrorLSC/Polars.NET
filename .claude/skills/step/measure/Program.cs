using System.Diagnostics;
using Apache.Arrow;
using Kaminari.Inazuma; using Kaminari.Samidare; using Kaminari.Samidare.IR; using Kaminari.Samidare.Sql; using Kaminari.Seseragi.Files.Ipc; using Kaminari.Seseragi.Files.Parquet; using Microsoft.FSharp.Collections; using Microsoft.FSharp.Core;
string data = args[0];
double seconds = double.Parse(Environment.GetEnvironmentVariable("SECS") ?? "1.2"); // how long a case is timed (prof: 6)
ScalarExpr C(string n) => ScalarExpr.NewColumn(n);
ScalarExpr L(LiteralValue v) => ScalarExpr.NewLiteral(v);
ScalarExpr B(BinaryOp op, ScalarExpr l, ScalarExpr r) => ScalarExpr.NewBinary(op, l, r);
ScalarExpr Day(int y, int m = 1, int d = 1) => L(LiteralValue.NewDate(new DateOnly(y, m, d)));
ScalarExpr M(decimal v) => L(LiteralValue.NewDecimal(v));
ScalarExpr Dec(ScalarExpr e, int s) => ScalarExpr.NewCast(e, LogicalType.NewArrow(new Apache.Arrow.Types.Decimal128Type(38, s)), true);
ScalarExpr Dbl(string c) => ScalarExpr.NewFunction(ScalarFunction.DecimalToFloating, ListModule.OfArray([C(c)]), LogicalTypes.Float64);
ScalarExpr A(AggKind k, ScalarExpr e) => ScalarExpr.NewAggregation(k, e is null ? FSharpOption<ScalarExpr>.None : FSharpOption<ScalarExpr>.Some(e), false);
LogicalPlan F(LogicalPlan p, BinaryOp op, string c, ScalarExpr v) => LogicalPlan.NewFilter(p, B(op, C(c), v));
LogicalPlan G(LogicalPlan p, ScalarExpr[] keys, params (string, ScalarExpr)[] a) => LogicalPlan.NewGroupBy(p, ListModule.OfArray(keys), ListModule.OfSeq(a.Select(x => Tuple.Create(x.Item1, x.Item2))), FSharpOption<ScalarExpr>.None, false);
LogicalPlan S(LogicalPlan p, params string[] c) => LogicalPlan.NewSort(p, ListModule.OfSeq(c.Select(x => new SortOrder(C(x), false, true))));
LogicalPlan P(LogicalPlan p, params (string, ScalarExpr)[] c) => LogicalPlan.NewProject(p, ListModule.OfSeq(c.Select(x => Tuple.Create(x.Item1, x.Item2))));
List<RecordBatch> Load(string f)
{
    using IpcFile file = IpcFile.Open(Path.Combine(data, f));
    using IpcReader r = file.OpenReader(new IpcReadOptions { MemoryMap = IpcMemoryMap.Off, MaxDegreeOfParallelism = 1 });
    return [.. r.ReadBatches()];
}
string Show(CompiledQuery q)
{
    System.Text.StringBuilder t = new(); using var s = q.Execute(); int n = 0;
    while (s.ReadNextRecordBatch() is { } b) using (b) for (int i = 0; i < b.Length && n < 6; i++, n++) t.AppendJoin(" ", Enumerable.Range(0, b.ColumnCount).Select(c => b.Column(c) switch { StringViewArray a => a.GetString(i), Decimal128Array a => a.GetString(i), DoubleArray a => a.GetValue(i)?.ToString("G10"), UInt32Array a => a.GetValue(i).ToString(), Int32Array a => a.GetValue(i).ToString(), Int64Array a => a.GetValue(i).ToString(), var a => a.Data.DataType.Name })).Append("\n      ");
    return t.ToString();
}
void Run(CompiledQuery q) { using var s = q.Execute(); while (s.ReadNextRecordBatch() is { } b) b.Dispose(); }
void Case(string name, LogicalPlan p, MemoryBatchSource src, long rows, bool show = false) => CaseOf(name, p, [src], rows, show);
void CaseOf(string name, LogicalPlan p, MemoryBatchSource[] sources, long rows, bool show = false)
{
    if (args.Length > 2 && !name.Contains(args[2])) return;
    foreach (string o in (Environment.GetEnvironmentVariable("T") ?? "1,2,4,8,16").Split(','))
    {
    int E(string v, int d) => int.TryParse(Environment.GetEnvironmentVariable(v), out int x) ? x : d;
    var q = CompiledQuery.Create(p, [.. sources.Select(SourceBinding.NewTable)], new(BlockRows: E("B", EngineOptions.Default.BlockRows), Threads: int.Parse(o), MorselRows: E("M", EngineOptions.Default.MorselRows), RowsApart: E("A", EngineOptions.Default.RowsApart)));
    if (show) Console.WriteLine("      " + Show(q));
    var w = Stopwatch.StartNew(); while (w.Elapsed.TotalSeconds < 1.2) Run(q);
    List<double> ts = []; w.Restart(); while (w.Elapsed.TotalSeconds < seconds || ts.Count < 5) { long t = Stopwatch.GetTimestamp(); Run(q); ts.Add(Stopwatch.GetElapsedTime(t).TotalMilliseconds); }
    ts.Sort(); double m = ts[ts.Count / 2]; Console.WriteLine($"{name,-40} T{o,-3} {m,8:F2} ms {m * 1e6 / rows,7:F2} ns/row"); show = false;
    }
}
if (args[1] is "tpch")
{
    // Every query's text of a folder over a folder of Parquet tables held in memory. TPCH_OUT: the rows of each into a file, to be compared.
    string tables = Environment.GetEnvironmentVariable("TPCH_DATA"), texts = Path.Combine(data, "..", "tpch-sql"), outTo = Environment.GetEnvironmentVariable("TPCH_OUT");
    SqlCatalog catalog = new();
    foreach (string f in Directory.GetFiles(tables, "*.parquet").Order())
    {
        // FILES=1: read from the files by each run, their pages in the system's cache.
        if (Environment.GetEnvironmentVariable("FILES") is not null) { catalog.Register(Path.GetFileNameWithoutExtension(f), Kaminari.Inazuma.Files.ParquetBatchSource.Open(f)); continue; }
        using ParquetFile file = ParquetFile.Open(f);
        using ParquetReader reader = file.OpenReader();
        List<RecordBatch> batches = [.. reader.ReadBatches()];
        catalog.Register(Path.GetFileNameWithoutExtension(f), new MemoryBatchSource(Path.GetFileNameWithoutExtension(f), batches[0].Schema, batches));
    }
    double sum = 0, logs = 0; int ran = 0;
    foreach (string f in Directory.GetFiles(texts, "q*.sql").Order(StringComparer.Ordinal))
    {
        string q = Path.GetFileNameWithoutExtension(f);
        if (args.Length > 2 && q != args[2]) continue;
        try
        {
            long c = Stopwatch.GetTimestamp();
            var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, Backend.Instance, File.ReadAllText(f));
            double planned = Stopwatch.GetElapsedTime(c).TotalMilliseconds;
            if (args.Contains("plan")) Console.WriteLine(IrOps.Format(plan));
            List<string> line = [];
            foreach (string o in (Environment.GetEnvironmentVariable("T") ?? "1,16").Split(','))
            {
                var query = CompiledQuery.Create(plan, sources, new(Threads: int.Parse(o)), inOrder);
                if (outTo is not null) { Directory.CreateDirectory(outTo); File.WriteAllLines(Path.Combine(outTo, q + ".tsv"), Lines(query)); continue; }
                long rows = Count(query);
                if (Environment.GetEnvironmentVariable("AB") is { } ab)
                {
                    // One process, two ways in turn (a b b a), the medians of each: runs one after another drift with the machine. AB names the
                    // way compared with the default: keytests (no join tells a source of its keys).
                    var other = CompiledQuery.Create(plan, sources, ab switch { "keytests" => new(Threads: int.Parse(o), KeyTestRows: long.MaxValue), _ => throw new ArgumentException($"AB={ab}: keytests.") }, inOrder);
                    CompiledQuery[] ways = [other, query];
                    List<double>[] of = [[], []];
                    foreach (CompiledQuery way in ways) { Run(way); Run(way); }
                    for (var w = Stopwatch.StartNew(); w.Elapsed.TotalSeconds < double.Parse(Environment.GetEnvironmentVariable("SECS") ?? "1") || of[0].Count < 6;)
                    {
                        foreach (int which in (int[])[0, 1, 1, 0]) { long t = Stopwatch.GetTimestamp(); Run(ways[which]); of[which].Add(Stopwatch.GetElapsedTime(t).TotalMilliseconds); }
                    }
                    double a = of[0].Order().ElementAt(of[0].Count / 2), b = of[1].Order().ElementAt(of[1].Count / 2);
                    line.Add($"T{o} {a,8:F1} ms -> {b,8:F1} ms  x{b / a:F3}"); if (line.Count == 1) line.Insert(0, $"{rows,6} rows");
                    continue;
                }
                List<double> ts = [];
                for (var w = Stopwatch.StartNew(); w.Elapsed.TotalSeconds < double.Parse(Environment.GetEnvironmentVariable("SECS") ?? "1") || ts.Count < 5;) { long t = Stopwatch.GetTimestamp(); Run(query); ts.Add(Stopwatch.GetElapsedTime(t).TotalMilliseconds); }
                double m = ts.Skip(ts.Count / 3).Order().ElementAt((ts.Count - ts.Count / 3) / 2);
                line.Add($"T{o} {m,8:F1} ms"); if (line.Count == 1) line.Insert(0, $"{rows,6} rows");
                if (o == (Environment.GetEnvironmentVariable("T") ?? "1,16").Split(',')[^1]) { sum += m; logs += Math.Log(m); ran++; }
            }
            Console.WriteLine($"{q}  {string.Join("  ", line)}   (planned in {planned:F0} ms)");
        }
        catch (UnsupportedPlanException e) { Console.WriteLine($"{q}  refused: {string.Join("; ", e.Parts.Select(static p => p.Length > 110 ? p[..110] : p).Distinct().Take(4)).ReplaceLineEndings(" ")}"); }
    }
    if (ran > 0) Console.WriteLine($"{ran} queries, sum {sum:F0} ms, geometric mean {Math.Exp(logs / ran):F1} ms (the last number of threads)");
}
else if (args[1] is "ord")
{
    // A table whose file says the order of its rows: lineitem as TPCH_DATA has it (by l_orderkey), written again with that order declared,
    // the writer checking it. Each plan with its Sort (the optimizer not told of the order) and without (the source read with the order checked, or trusted),
    // from the file and from memory; then what the check alone costs a read, the key among the columns read or not.
    string sorted = Path.Combine(data, "lineitem-sorted.parquet");
    List<RecordBatch> bs;
    using (ParquetFile file = ParquetFile.Open(Path.Combine(Environment.GetEnvironmentVariable("TPCH_DATA"), "lineitem.parquet")))
    using (ParquetReader reader = file.OpenReader()) bs = [.. reader.ReadBatches()];
    if (!File.Exists(sorted)) ParquetWriter.Write(sorted, bs[0].Schema, bs, new ParquetWriteOptions { SortingColumns = [new ParquetSortingColumn("l_orderkey"), new ParquetSortingColumn("l_linenumber")], VerifySortingColumns = true });
    long n = bs.Sum(static b => (long)b.Length);
    var files = Kaminari.Inazuma.Files.ParquetBatchSource.Open(sorted, declaredOrder: DeclaredOrder.Check);
    var trusting = Kaminari.Inazuma.Files.ParquetBatchSource.Open(sorted); // as a table is unless said otherwise
    MemoryBatchSource silent = new("lineitem", bs[0].Schema, bs), saying = new("lineitem", bs[0].Schema, bs, [("l_orderkey", new Kaminari.Sazanami.Ordering.SortKey())], DeclaredOrder.Check);
    Console.WriteLine($"the file says: {string.Join(", ", files.RowOrder.Select(static o => o.Column))}");
    var scan = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), files.Schema);
    string[] four = ["l_orderkey", "l_partkey", "l_extendedprice", "l_shipdate"], others = ["l_partkey", "l_extendedprice"];
    LogicalPlan Of(LogicalPlan p, string[] columns) => P(p, [.. columns.Select(c => (c, C(c)))]);
    void Timed(string name, IBatchSource source, LogicalPlan plan, bool leaning, int[] check = null)
    {
        if (args.Length > 2 && !name.Contains(args[2])) return;
        SourceBinding[] sources = [SourceBinding.NewTable(source)];
        var (optimized, leaned) = leaning ? LogicalOptimizer.optimizeCompleteInOrder(false, false, sources, plan) : Tuple.Create(LogicalOptimizer.optimizeComplete(false, false, sources, plan), FSharpList<int>.Empty);
        if (args.Contains("plan")) Console.WriteLine($"{IrOps.Format(optimized)}\n  read in order: {string.Join(",", leaned)}");
        foreach (string o in (Environment.GetEnvironmentVariable("T") ?? "1,16").Split(','))
        {
            var q = CompiledQuery.Create(optimized, sources, new(Threads: int.Parse(o)), check ?? [.. leaned]);
            var w = Stopwatch.StartNew(); while (w.Elapsed.TotalSeconds < 1.2) Run(q);
            List<double> ts = []; w.Restart(); while (w.Elapsed.TotalSeconds < seconds || ts.Count < 5) { long t = Stopwatch.GetTimestamp(); Run(q); ts.Add(Stopwatch.GetElapsedTime(t).TotalMilliseconds); }
            ts.Sort(); double m = ts[ts.Count / 2]; Console.WriteLine($"{name,-58} T{o,-3} {m,8:F2} ms {m * 1e6 / n,7:F2} ns/row");
        }
    }
    foreach (var (where, quiet, said) in ((string, IBatchSource, IBatchSource)[])[("file", files, files), ("memory", silent, saying)])
    {
        foreach (var (what, plan) in ((string, LogicalPlan)[])[("4 columns", Of(S(scan, "l_orderkey"), four)), ("2 other columns", Of(S(scan, "l_orderkey"), others)), ("first 10 of 4 columns", LogicalPlan.NewLimit(Of(S(scan, "l_orderkey"), four), 0, 10))])
        {
            Timed($"ord {where}: sort by l_orderkey, {what}", quiet, plan, false);
            Timed($"ord {where}: in order of l_orderkey, {what}", said, plan, true);
            if (where == "file") Timed($"ord file: trusted order of l_orderkey, {what}", trusting, plan, true);
        }
    }
    foreach (var (what, columns) in ((string, string[])[])[("4 columns", four), ("2 other columns", others)])
    {
        Timed($"ord file: rows, {what}", files, Of(scan, columns), false);
        Timed($"ord file: rows, {what}, order checked", files, Of(scan, columns), false, [0]);
    }
}
else if (args[1] is "li")
{
    var bs = Load("li.arrow"); long n = bs.Sum(static b => (long)b.Length); MemoryBatchSource src = new("li", bs[0].Schema, bs);
    var scan = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), src.Schema);
    var disc = B(BinaryOp.Multiply, Dec(C("l_extendedprice"), 4), B(BinaryOp.Subtract, M(1), C("l_discount")));
    var charge = B(BinaryOp.Multiply, disc, Dec(B(BinaryOp.Add, M(1), C("l_tax")), 6));
    ScalarExpr[] keys = [C("l_returnflag"), C("l_linestatus")];
    var q1f = F(scan, BinaryOp.LtEq, "l_shipdate", Day(1998, 9, 2));
    (string, ScalarExpr) cnt = ("count_order", ScalarExpr.NewCast(A(AggKind.Len, null), LogicalTypes.Int32, true));
    Case("Q1", S(G(q1f, keys, ("sum_qty", A(AggKind.Sum, C("l_quantity"))), ("sum_base", A(AggKind.Sum, C("l_extendedprice"))), ("sum_disc_price", A(AggKind.Sum, disc)), ("sum_charge", A(AggKind.Sum, charge)),
        ("avg_qty", A(AggKind.Mean, Dbl("l_quantity"))), ("avg_price", A(AggKind.Mean, Dbl("l_extendedprice"))), ("avg_disc", A(AggKind.Mean, Dbl("l_discount"))), cnt), "l_returnflag", "l_linestatus"), src, n, true);
    var f = F(F(F(F(F(scan, BinaryOp.GtEq, "l_shipdate", Day(1994)), BinaryOp.Lt, "l_shipdate", Day(1995)), BinaryOp.GtEq, "l_discount", M(0.05m)), BinaryOp.LtEq, "l_discount", M(0.07m)), BinaryOp.Lt, "l_quantity", M(24m));
    var rev = A(AggKind.Sum, B(BinaryOp.Multiply, Dec(C("l_extendedprice"), 4), C("l_discount")));
    Case("Q6 grouped by 1 (LINQ)", G(f, [ScalarExpr.NewAlias(L(LiteralValue.NewInt32(1)), "k")], ("r", rev)), src, n, true);
    Case("Q6 ungrouped (SQL)", P(f, ("r", rev)), src, n, true);
    Case("filter and group alone: count", G(q1f, keys, cnt), src, n);
    Case("+ two sums of columns", G(q1f, keys, cnt, ("a", A(AggKind.Sum, C("l_quantity"))), ("b", A(AggKind.Sum, C("l_extendedprice")))), src, n);
    Case("+ sum of disc_price", G(q1f, keys, cnt, ("a", A(AggKind.Sum, C("l_quantity"))), ("b", A(AggKind.Sum, C("l_extendedprice"))), ("c", A(AggKind.Sum, disc))), src, n);
    Case("+ sum of charge", G(q1f, keys, cnt, ("a", A(AggKind.Sum, C("l_quantity"))), ("b", A(AggKind.Sum, C("l_extendedprice"))), ("c", A(AggKind.Sum, disc)), ("d", A(AggKind.Sum, charge))), src, n);
    Case("count of all", P(scan, ("n", A(AggKind.Len, null))), src, n);
    Case("sum of a decimal", P(scan, ("n", A(AggKind.Sum, C("l_quantity")))), src, n);
    Case("fn: round l_extendedprice to 0", P(scan, ("x", ScalarExpr.NewFunction(ScalarFunction.NewRound(RoundMode.HalfAwayFromZero), ListModule.OfArray([C("l_extendedprice"), L(LiteralValue.NewInt32(0))]), LogicalType.Unknown))), src, n);
}
else
{
    var bs = Load("t.arrow"); long n = bs.Sum(static b => (long)b.Length); MemoryBatchSource src = new("t", bs[0].Schema, bs);
    var scan = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), src.Schema);
    (string, ScalarExpr)[] a = [("n", A(AggKind.Len, null)), ("s", A(AggKind.Sum, C("i0"))), ("m", A(AggKind.Mean, C("d1"))), ("x", A(AggKind.Max, C("d2")))];
    foreach (int most in (int[])[98, 49, 9, 0]) // "sel" is 0 to 99
    {
        LogicalPlan kept = LogicalPlan.NewFilter(scan, B(BinaryOp.LtEq, C("sel"), L(LiteralValue.NewInt64(most))));
        Case($"rows {most + 1} %: 12 columns", kept, src, n);
        Case($"rows {most + 1} %: 9 numbers", P(kept, [.. src.Schema.Fields.Where(f => f.Name[0] != 's' || f.Name == "sel").Select(f => (f.Name, C(f.Name)))]), src, n);
        foreach (string k in (string[])["s0", "s2"]) Case($"rows {most + 1} %: {k}", P(kept, (k, C(k))), src, n);
    }
    foreach (string k in (string[])["sel", "n0", "i0", "s0"]) Case($"group by {k}: len, sum, mean, max", G(scan, [C(k)], a), src, n);
    ScalarExpr std = A(AggKind.NewStd(1), C("d1")), stdOfInt = A(AggKind.NewStd(1), ScalarExpr.NewCast(C("n1"), LogicalTypes.Float64, false));
    foreach (string k in (string[])["sel", "n0", "i0"]) Case($"std by {k}: d1", G(scan, [C(k)], ("x", std)), src, n);
    Case("std by n0: d1, n1, mean", G(scan, [C("n0")], ("x", std), ("y", stdOfInt), ("m", A(AggKind.Mean, C("d1")))), src, n);
    Case("std of all: d1", P(scan, ("x", std)), src, n);
    ScalarExpr Call(ScalarFunction f, LogicalType type, params ScalarExpr[] of) => ScalarExpr.NewFunction(f, ListModule.OfArray(of), type);
    foreach (string k in (string[])["s0", "s2"]) Case($"fn: upper {k}", P(scan, ("x", Call(ScalarFunction.ToUpper, LogicalTypes.String, C(k)))), src, n);
    foreach (string k in (string[])["s0", "s2"]) Case($"fn: concat store, {k}", P(scan, ("x", Call(ScalarFunction.ConcatString, LogicalTypes.String, L(LiteralValue.NewString("")), L(LiteralValue.NewString("store")), C(k)))), src, n);
    Case("fn: concat s0, s1", P(scan, ("x", Call(ScalarFunction.ConcatString, LogicalTypes.String, L(LiteralValue.NewString("")), C("s0"), C("s1")))), src, n);
    ScalarExpr Text(string between, params ScalarExpr[] of) => Call(ScalarFunction.ConcatString, LogicalTypes.String, [L(LiteralValue.NewString(between)), .. of]);
    ScalarExpr half = ScalarExpr.NewConditional(B(BinaryOp.Lt, C("sel"), L(LiteralValue.NewInt64(50))), C("s2"), L(LiteralValue.NewNull(LogicalTypes.String)));
    Case("fn: concat s2, store", P(scan, ("x", Text("", C("s2"), L(LiteralValue.NewString("store"))))), src, n);
    Case("fn: concat s2, s2", P(scan, ("x", Text("", C("s2"), C("s2")))), src, n);
    Case("fn: concat s0 - s1", P(scan, ("x", Text("-", C("s0"), C("s1")))), src, n);
    Case("fn: concat s2 - s0 - s1", P(scan, ("x", Text("-", C("s2"), C("s0"), C("s1")))), src, n);
    Case("fn: concat store, half of s2", P(scan, ("x", Text("", L(LiteralValue.NewString("store")), half))), src, n);
    Case("fn: round d1 to 2", P(scan, ("x", Call(ScalarFunction.NewRound(RoundMode.HalfAwayFromZero), LogicalTypes.Float64, C("d1"), L(LiteralValue.NewInt32(2))))), src, n);
    foreach (string k in (string[])["n0", "i0", "s0"]) Case($"in order by {k}: len, sum, mean, max", LogicalPlan.NewGroupBy(scan, ListModule.OfArray([C(k)]), ListModule.OfSeq(a.Select(x => Tuple.Create(x.Item1, x.Item2))), FSharpOption<ScalarExpr>.None, true), src, n);
    Case("ungrouped: len, sum, mean, max", P(scan, a), src, n);
    // By several sets of keys at once.
    foreach (var (name, keys, sets) in ((string, string[], int[][])[])
    [
        ("rollup n0, sel", ["n0", "sel"], [[0, 1], [0], []]), ("rollup sel, n0", ["sel", "n0"], [[0, 1], [0], []]), ("rollup s0, sel", ["s0", "sel"], [[0, 1], [0], []]),
        ("cube sel, n0", ["sel", "n0"], [[0, 1], [0], [1], []]), ("sets n0 and sel", ["n0", "sel"], [[0], [1]]), ("sets i0 and s0", ["i0", "s0"], [[0], [1]]),
    ])
    {
        foreach (bool inOrder in name is "rollup n0, sel" ? (bool[])[false, true] : [false])
            Case($"{name}{(inOrder ? " in order" : "")}: len, sum, mean, max", LogicalPlan.NewGroupingSets(scan, new(ListModule.OfSeq(keys.Select(k => Tuple.Create(k, C(k)))), ListModule.OfSeq(a.Select(x => Tuple.Create(x.Item1, x.Item2))),
                ListModule.OfSeq(sets.Select(s => Tuple.Create(ListModule.OfArray(s), MapModule.Empty<string, ScalarExpr>()))), ListModule.OfSeq([.. keys, .. a.Select(x => x.Item1)]), inOrder, FSharpOption<FSharpList<Tuple<string, ScalarExpr>>>.None)), src, n);
    }
    // Values of one row of each group, and the extremes of strings.
    foreach (string k in (string[])["sel", "n0", "i0"])
    {
        Case($"first by {k}: i1, d1", G(scan, [C(k)], ("f", A(AggKind.First, C("i1"))), ("g", A(AggKind.First, C("d1")))), src, n);
        Case($"last by {k}: i1, d1", G(scan, [C(k)], ("f", A(AggKind.Last, C("i1"))), ("g", A(AggKind.Last, C("d1")))), src, n);
        Case($"first and last by {k}: s2", G(scan, [C(k)], ("f", A(AggKind.First, C("s2"))), ("g", A(AggKind.Last, C("s2")))), src, n);
        Case($"last by {k}: not null d1", G(scan, [C(k)], ("f", A(AggKind.LastNonNull, C("d1")))), src, n);
        Case($"min and max by {k}: s2", G(scan, [C(k)], ("f", A(AggKind.Min, C("s2"))), ("g", A(AggKind.Max, C("s2")))), src, n);
    }
    Case("min and max of all: s2", P(scan, ("f", A(AggKind.Min, C("s2"))), ("g", A(AggKind.Max, C("s2")))), src, n);
    Case("min and max of all: s0", P(scan, ("f", A(AggKind.Min, C("s0"))), ("g", A(AggKind.Max, C("s0")))), src, n);
    Case("first and last of all: i1, s2", P(scan, ("f", A(AggKind.First, C("i1"))), ("g", A(AggKind.Last, C("s2")))), src, n);
    // Windows: one column of them alone.
    ScalarExpr W(ScalarExpr e, string[] by, string order = null, bool running = false) => ScalarExpr.NewWindow(e, ListModule.OfArray([.. by.Select(C)]), ListModule.OfArray<SortOrder>(order is null ? [] : [new SortOrder(C(order), false, true)]),
        running ? WindowFrame.NewBetween(FrameUnit.Rows, FSharpOption<long>.None, FSharpOption<long>.Some(0)) : WindowFrame.Partition);
    ScalarExpr Fn(ScalarFunction f, params ScalarExpr[] of) => ScalarExpr.NewFunction(f, ListModule.OfArray(of), LogicalType.Unknown);
    ScalarExpr sum = A(AggKind.Sum, C("i1")), number = Fn(ScalarFunction.CumCount, L(LiteralValue.NewBool(true)), L(LiteralValue.NewBool(false))), rank = Fn(ScalarFunction.NewRank(RankMethod.Min, null));
    void Window(string name, params ScalarExpr[] of) => Case($"window: {name}", P(scan, [.. of.Select((e, i) => ($"w{i}", e))]), src, n);
    Window("sum of all", W(sum, []));
    foreach (string k in (string[])["sel", "n0", "i0", "s0"]) Window($"sum over {k}", W(sum, [k]));
    Window("sum over n0, sel", W(sum, ["n0", "sel"]));
    foreach (string k in (string[])["n0", "i0"]) Window($"std over {k}", W(std, [k]));
    Window("sum, mean, max over n0", W(sum, ["n0"]), W(A(AggKind.Mean, C("d1")), ["n0"]), W(A(AggKind.Max, C("d2")), ["n0"]));
    Window("sum, mean, max over i0", W(sum, ["i0"]), W(A(AggKind.Mean, C("d1")), ["i0"]), W(A(AggKind.Max, C("d2")), ["i0"]));
    foreach (string k in (string[])["n0", "i0"]) Window($"row number over {k}", W(number, [k]));
    foreach (string k in (string[])["n0", "s0"]) Window($"running sum over {k} by i0", W(sum, [k], "i0", true));
    Window("running sum by i0", W(sum, [], "i0", true));
    Window("running sum over n0 by d1", W(sum, ["n0"], "d1", true));
    Window("rank over n0 by i0", W(rank, ["n0"], "i0"));
    Window("lag over n0 by i0", W(Fn(ScalarFunction.Shift, C("i1"), L(LiteralValue.NewInt64(1))), ["n0"], "i0"));
    Window("lag over n0 by i0: s2", W(Fn(ScalarFunction.Shift, C("s2"), L(LiteralValue.NewInt64(1))), ["n0"], "i0"));
    Window("running max over n0 by i0", W(A(AggKind.Max, C("d1")), ["n0"], "i0", true));
    Window("sum, rank, lag over n0 by i0", W(sum, ["n0"], "i0", true), W(rank, ["n0"], "i0"), W(Fn(ScalarFunction.Shift, C("i1"), L(LiteralValue.NewInt64(1))), ["n0"], "i0"));
    // Frames with distances: narrow, wider than a cache, by values, to an end of the partition.
    ScalarExpr Fr(ScalarExpr e, string by, string order, FrameUnit unit, long? from, long? to) => ScalarExpr.NewWindow(e, ListModule.OfArray<ScalarExpr>(by is null ? [] : [C(by)]), ListModule.OfArray<SortOrder>([new SortOrder(C(order), false, true)]),
        WindowFrame.NewBetween(unit, from is { } f ? FSharpOption<long>.Some(f) : FSharpOption<long>.None, to is { } t ? FSharpOption<long>.Some(t) : FSharpOption<long>.None));
    ScalarExpr mean = A(AggKind.Mean, C("d1")), max = A(AggKind.Max, C("d1"));
    foreach (var (name, e) in ((string, ScalarExpr)[])[("sum", sum), ("mean", mean), ("max", max)])
    {
        Window($"frame, {name} of 4 rows over n0 by i0", Fr(e, "n0", "i0", FrameUnit.Rows, -3, 0));
        Window($"frame, {name} of 100 rows over sel by i0", Fr(e, "sel", "i0", FrameUnit.Rows, -99, 0));
        Window($"frame, {name} of 10001 rows over sel by i0", Fr(e, "sel", "i0", FrameUnit.Rows, -5000, 5000));
        Window($"frame, {name} of values over n0 by i0", Fr(e, "n0", "i0", FrameUnit.Range, -10000, 0));
    }
    Window("frame, sum of 4 rows by i0", Fr(sum, null, "i0", FrameUnit.Rows, -3, 0));
    Window("frame, sum to 2 rows behind over n0 by i0", Fr(sum, "n0", "i0", FrameUnit.Rows, null, 2));
    Window("frame, sum of 3 groups over n0 by i0", Fr(sum, "n0", "i0", FrameUnit.Groups, -1, 1));
    Window("frame, last of 4 rows over n0 by i0", Fr(A(AggKind.Last, C("i1")), "n0", "i0", FrameUnit.Rows, 0, 3));
    Window("frame, max of 4 rows over n0 by i0: s2", Fr(A(AggKind.Max, C("s2")), "n0", "i0", FrameUnit.Rows, -3, 0));
    Window("frame, sum, mean, max of 4 rows over n0 by i0", Fr(sum, "n0", "i0", FrameUnit.Rows, -3, 0), Fr(mean, "n0", "i0", FrameUnit.Rows, -3, 0), Fr(max, "n0", "i0", FrameUnit.Rows, -3, 0));
    // Joins alone: t against its own distinct keys, in another order, with one column to take; summed, so that no result is written.
    MemoryBatchSource Keys(LogicalPlan rows, string[] keys)
    {
        using var stream = CompiledQuery.Create(G(rows, [.. keys.Select(C)], ("v", A(AggKind.Max, C("i1")))), [SourceBinding.NewTable(src)], new(Threads: 1)).Execute();
        List<RecordBatch> batches = [];
        while (stream.ReadNextRecordBatch() is { } b) batches.Add(b);
        return new("keys", batches[0].Schema, batches);
    }
    void Joined(string name, LogicalPlan probe, JoinKind kind, params string[] keys)
    {
        if (args.Length > 2 && !name.Contains(args[2])) return;
        MemoryBatchSource right = Keys(probe, keys);
        FSharpList<ScalarExpr> on = ListModule.OfArray([.. keys.Select(C)]);
        LogicalPlan join = LogicalPlan.NewJoin(probe, LogicalPlan.NewScan(LogicalPlanSource.NewSlot(1), right.Schema), on, on, kind, null, JoinKeyCoalescing.Default, false, false);
        CaseOf(name, P(join, ("n", A(AggKind.Len, null)), ("s", A(AggKind.Sum, C(kind.IsSemi ? "i1" : "v")))), [src, right], n);
    }
    LogicalPlan wide = P(scan, ("w", B(BinaryOp.Multiply, C("i0"), L(LiteralValue.NewInt64(1_000_003)))), ("i1", C("i1")));
    Joined("join by n0 (10K keys)", scan, JoinKind.Inner, "n0");
    Joined("join by i0 (0.9M keys, a short range)", scan, JoinKind.Inner, "i0");
    Joined("join by w (0.9M keys, hashed)", wide, JoinKind.Inner, "w");
    Joined("join by sel, n0 (two keys)", scan, JoinKind.Inner, "sel", "n0");
    Joined("join by s0 (strings)", scan, JoinKind.Inner, "s0");
    Joined("semi join by n0", scan, JoinKind.Semi, "n0");
    Case("sort by i0, 12 columns", S(scan, "i0"), src, n);
    foreach (var (k, count) in ((string, uint)[])[("i0", 10), ("i0", 10000), ("s2", 10)]) Case($"sort by {k}, first {count}, 12 columns", LogicalPlan.NewLimit(S(scan, k), 0, count), src, n);
    Case("sort by s2, i0", S(P(scan, ("s2", C("s2")), ("i0", C("i0"))), "s2", "i0"), src, n);
    Case("sort by s0, i0", S(P(scan, ("s0", C("s0")), ("i0", C("i0"))), "s0", "i0"), src, n);
    Case("sort by d1, i0", S(P(scan, ("d1", C("d1")), ("i0", C("i0"))), "d1", "i0"), src, n);
    // Keys of 10K values each: numbers over the whole range of 64 bits, long strings.
    if (args.Length < 3 || "sort by few long, i0 sort by few wide, i0 window: running sum over few long by i0 window: running sum over few wide by i0".Contains(args[2]))
    {
        List<RecordBatch> few = [.. bs.Select(b =>
        {
            StringViewArray.Builder text = new(); Int64Array.Builder wide = new();
            foreach (int? v in (Int32Array)b.Column("n0")) { long x = v!.Value * 7919L % 10007; wide.Append(unchecked(x * 0x1E37_79B9_7F4A_7C15)); text.Append($"a longer text, one of few: {x:00000}, and its end"); }
            return new RecordBatch(new Schema([new Field("long", Apache.Arrow.Types.StringViewType.Default, true), new Field("wide", Apache.Arrow.Types.Int64Type.Default, true), new Field("i0", Apache.Arrow.Types.Int64Type.Default, true), new Field("i1", Apache.Arrow.Types.Int64Type.Default, true)], null), [text.Build(), wide.Build(), b.Column("i0"), b.Column("i1")], b.Length);
        })];
        MemoryBatchSource fewSource = new("few", few[0].Schema, few);
        LogicalPlan fewScan = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), fewSource.Schema);
        foreach (string k in (string[])["long", "wide"])
        {
            Case($"sort by few {k}, i0", S(P(fewScan, (k, C(k)), ("i0", C("i0"))), k, "i0"), fewSource, n);
            Case($"window: running sum over few {k} by i0", P(fewScan, ("w", W(sum, [k], "i0", true))), fewSource, n);
        }
    }
    // The same where every row, or every second one, comes before all others so far: the threads' bounds fall all the time.
    if (args.Length < 3 || "first 3 over sel by down first 3 over sel by half down first 3 by down first 3 by half down".Contains(args[2]))
    {
        long row = n;
        List<RecordBatch> falling = [.. bs.Select(b =>
        {
            Int64Array.Builder down = new(), half = new(), sel = new();
            foreach (long? v in (Int64Array)b.Column("sel")) { row--; down.Append(row); half.Append((row & 1) == 0 ? row : row + 2L * n); sel.Append(v!.Value); }
            return new RecordBatch(new Schema([.. ((string[])["down", "half", "sel"]).Select(static c => new Field(c, Apache.Arrow.Types.Int64Type.Default, true))], null), [down.Build(), half.Build(), sel.Build()], b.Length);
        })];
        MemoryBatchSource fallingSource = new("falling", falling[0].Schema, falling);
        LogicalPlan fallingScan = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), fallingSource.Schema);
        foreach (string by in (string[])["down", "half"])
        {
            string shown = by == "half" ? "half down" : by;
            foreach (string[] keys in (string[][])[["sel"], []])
                Case($"first 3 {(keys.Length > 0 ? "over sel " : "")}by {shown}", LogicalPlan.NewFilter(P(fallingScan, (by, C(by)), ("sel", C("sel")), ("r", W(rank, keys, by))), B(BinaryOp.LtEq, C("r"), L(LiteralValue.NewInt64(3)))), fallingSource, n);
        }
    }
    // The first rows of each partition, by a rank that a filter bounds.
    foreach (var (k, most) in ((string, int)[])[("sel", 3), ("n0", 3), ("n0", 50), ("i0", 1)])
    {
        string[] all = [.. src.Schema.Fields.Select(static f => f.Name)];
        LogicalPlan Ranked(string[] columns) => LogicalPlan.NewFilter(P(scan, [.. columns.Select(c => (c, C(c))), ("r", W(rank, [k], "i1"))]), B(BinaryOp.LtEq, C("r"), L(LiteralValue.NewInt64(most))));
        Case($"first {most} over {k} by i1, 12 columns", Ranked(all), src, n);
        Case($"first {most} over {k} by i1, 2 columns", Ranked([k, "i1"]), src, n);
    }
}
long Count(CompiledQuery q) { long n = 0; using var s = q.Execute(); while (s.ReadNextRecordBatch() is { } b) using (b) n += b.Length; return n; }
IEnumerable<string> Lines(CompiledQuery q)
{
    using var s = q.Execute();
    while (s.ReadNextRecordBatch() is { } b)
        using (b)
            for (int i = 0; i < b.Length; i++)
                yield return string.Join('\t', Enumerable.Range(0, b.ColumnCount).Select(c => b.Column(c).IsNull(i) ? "NULL" : b.Column(c) switch { StringViewArray a => a.GetString(i), Decimal128Array a => a.GetString(i), DoubleArray a => a.GetValue(i)!.Value.ToString("R", System.Globalization.CultureInfo.InvariantCulture), UInt32Array a => $"{a.GetValue(i)}", Int32Array a => $"{a.GetValue(i)}", Int64Array a => $"{a.GetValue(i)}", Date32Array a => a.GetDateOnly(i)!.Value.ToString("yyyy-MM-dd"), var a => a.Data.DataType.Name }));
}

// The engine as the SQL front end sees it: it finds no repeated subplans itself.
sealed class Backend : IQueryBackend
{
    public static readonly Backend Instance = new();
    public bool SupportsAssertions => true;
    public bool RunsWindowFrames => true;
    public bool ChecksSourceOrder => true;
    public bool IsRegexPatternSupported(string pattern) => true;
    public bool IsDateTextSupported(string format, string culture) => true;
    public bool SharesRepeatedSubplanItself(LogicalPlan subplan) => false;
    public bool IsEngineAssembly(System.Reflection.Assembly assembly) => false;
    public FSharpOption<ILogicalTableSource> TryBindExternalSource(object value) => null;
    public Exception CreatePushdownFailure(string stage, string expressionText, string unsupportedFeature) => new NotSupportedException(unsupportedFeature);
}
