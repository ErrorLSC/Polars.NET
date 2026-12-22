using System.Diagnostics;
using Apache.Arrow;
using Kaminari.Inazuma; using Kaminari.Samidare; using Kaminari.Samidare.IR; using Kaminari.Seseragi.Files.Ipc; using Microsoft.FSharp.Collections; using Microsoft.FSharp.Core;
string data = args[0];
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
void Case(string name, LogicalPlan p, MemoryBatchSource src, long rows, bool show = false)
{
    if (args.Length > 2 && !name.Contains(args[2])) return;
    foreach (string o in (Environment.GetEnvironmentVariable("T") ?? "1,2,4,8,16").Split(','))
    {
    int E(string v, int d) => int.TryParse(Environment.GetEnvironmentVariable(v), out int x) ? x : d;
    var q = CompiledQuery.Create(p, [SourceBinding.NewTable(src)], new(BlockRows: E("B", EngineOptions.Default.BlockRows), Threads: int.Parse(o), MorselRows: E("M", EngineOptions.Default.MorselRows), RowsApart: E("A", EngineOptions.Default.RowsApart)));
    if (show) Console.WriteLine("      " + Show(q));
    var w = Stopwatch.StartNew(); while (w.Elapsed.TotalSeconds < 1.2) Run(q);
    List<double> ts = []; w.Restart(); while (w.Elapsed.TotalSeconds < 1.2 || ts.Count < 5) { long t = Stopwatch.GetTimestamp(); Run(q); ts.Add(Stopwatch.GetElapsedTime(t).TotalMilliseconds); }
    ts.Sort(); double m = ts[ts.Count / 2]; Console.WriteLine($"{name,-40} T{o,-3} {m,8:F2} ms {m * 1e6 / rows,7:F2} ns/row"); show = false;
    }
}
if (args[1] is "li")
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
    Case("ungrouped: len, sum, mean, max", P(scan, a), src, n);
    Case("sort by i0, 12 columns", S(scan, "i0"), src, n);
    Case("sort by s2, i0", S(P(scan, ("s2", C("s2")), ("i0", C("i0"))), "s2", "i0"), src, n);
}
