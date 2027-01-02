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
// CONSUME: what is done with a result's batches. Unset: each is dropped as it comes; keep: all are held to the end (as a frame collected is);
// sum: the first 8-byte column of each is added up, then it is dropped (someone reads what was read).
string consume = Environment.GetEnvironmentVariable("CONSUME") ?? "";
Dictionary<int, int> sizes = []; int offsets = 0; bool printed = false;
void Run(CompiledQuery q)
{
    using var s = q.Execute();
    List<RecordBatch> kept = [];
    long sum = 0;
    while (s.ReadNextRecordBatch() is { } b)
    {
        if (consume == "keep") { kept.Add(b); continue; }
        if (consume == "sizes") { sizes[b.Length] = sizes.GetValueOrDefault(b.Length) + 1; offsets += b.ColumnCount > 0 && b.Column(0).Data.Offset != 0 ? 1 : 0; }
        if (consume == "sum")
            for (int c = 0; c < b.ColumnCount; c++)
                if (b.Column(c) is Int64Array a) { foreach (long v in a.Values) sum += v; break; }
        b.Dispose();
    }
    foreach (RecordBatch b in kept) b.Dispose();
    if (consume == "sizes" && !printed) { printed = true; Console.WriteLine($"  batches (rows x count): {string.Join(", ", sizes.OrderByDescending(static p => p.Value).Take(6).Select(static p => $"{p.Key} x {p.Value}"))}; with an offset: {offsets}"); }
    sizes.Clear(); offsets = 0;
    GC.KeepAlive(sum);
}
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
if (args[1] is "snappy")
{
    // The Snappy decoder alone, over the pages three writers stored (run.sh makes them with snappy_pages.py): ours, Snappier's
    // (the library that compresses for us) and any class Snappy* with a Decompress(source, destination) dropped beside this
    // file (the decoder of another commit under another name: both in one process, in turn). DEC: only the decoders
    // whose name contains it; PASSES: that many passes instead of a time (for perf stat: counts a pass).
    var decoders = new List<(string Name, SnappyDecoder Decode)> { ("ours", Kaminari.Sazanami.Compression.SnappyBlock.Decompress), ("snappier", Snappier.Snappy.Decompress) };
    foreach (Type t in typeof(Backend).Assembly.GetTypes().Where(static t => t.Name.StartsWith("Snappy")).OrderBy(static t => t.Name))
        if (t.GetMethod("Decompress", [typeof(ReadOnlySpan<byte>), typeof(Span<byte>)]) is { IsStatic: true } m) decoders.Add((t.Name[6..].ToLowerInvariant(), m.CreateDelegate<SnappyDecoder>()));
    if (Environment.GetEnvironmentVariable("DEC") is { } only) decoders.RemoveAll(d => !d.Name.Contains(only));
    int passes = int.Parse(Environment.GetEnvironmentVariable("PASSES") ?? "0");
    Console.WriteLine($"{"pages",-24} {"MB",6} {"ratio",5} {"tags",9} {"lit",4} {">16",4} {"c1",4} {"c2",4} {"off<8",5} {"<16",4}   " + string.Join("  ", decoders.Select(static d => $"{d.Name,8} GB/s ns/tag")));
    // Shapes no lineitem column has, made here and compressed by Snappier in pages of 1 MB: runs, short periods, text of several kinds.
    static byte[] Made(string shape)
    {
        var random = new Random(7);
        MemoryStream plain = new();
        using (BinaryWriter w = new(plain, System.Text.Encoding.UTF8, leaveOpen: true))
        {
            string[] words = ["the", "quick", "request", "failed", "status", "user", "id", "timeout", "retrying", "connection", "order", "shipped", "pending", "accepted", "warehouse", "delivery", "a", "of", "to", "in"];
            while (plain.Length < 8 << 20)
            {
                switch (shape)
                {
                    case "zeros": w.Write(0L); break;
                    case "runs-int64": { long v = random.NextInt64(1L << 40); for (int n = random.Next(1, 40); n > 0; n--) w.Write(v); break; }
                    case "runs-bytes": { byte v = (byte)random.Next(8); for (int n = random.Next(1, 200); n > 0; n--) w.Write(v); break; }
                    case "small-int32": w.Write(random.Next(1000)); break;
                    case "utf16": foreach (char c in words[random.Next(words.Length)]) w.Write((short)c); w.Write((short)' '); break;
                    case "periods": { int period = random.Next(1, 16); byte[] unit = new byte[period]; random.NextBytes(unit); for (int n = random.Next(1, 12); n > 0; n--) w.Write(unit); break; }
                    case "words": w.Write(System.Text.Encoding.UTF8.GetBytes(words[random.Next(words.Length)] + " ")); break;
                    case "json": w.Write(System.Text.Encoding.UTF8.GetBytes($$"""{"id":{{random.Next(1_000_000)}},"user":"u{{random.Next(5000)}}","status":"{{words[random.Next(words.Length)]}}","at":"2026-12-{{random.Next(1, 29):D2}}T{{random.Next(24):D2}}:{{random.Next(60):D2}}:00Z","note":"{{words[random.Next(words.Length)]}} {{words[random.Next(words.Length)]}}"}""" + "\n")); break;
                    case "hex": { Span<byte> id = stackalloc byte[16]; random.NextBytes(id); w.Write(System.Text.Encoding.UTF8.GetBytes(Convert.ToHexString(id) + (random.Next(4) == 0 ? " repeated-suffix-of-some-length\n" : "\n"))); break; }
                    default: throw new ArgumentException(shape);
                }
            }
        }
        byte[] all = plain.GetBuffer(), page = new byte[Snappier.Snappy.GetMaxCompressedLength(1 << 20)];
        MemoryStream file = new();
        for (int at = 0; at < 8 << 20; at += 1 << 20) { int n = Snappier.Snappy.Compress(all.AsSpan(at, 1 << 20), page); file.Write(BitConverter.GetBytes(n)); file.Write(page, 0, n); }
        return file.ToArray();
    }
    string[] made = ["zeros", "runs-int64", "runs-bytes", "small-int32", "utf16", "periods", "words", "json", "hex"];
    foreach (string path in (string[])[.. Directory.GetFiles(Path.Combine(data, "snappy"), "*.snappy").Order(), .. made.Select(static m => "made." + m)])
    {
        string name = path.StartsWith("made.") ? path : Path.GetFileNameWithoutExtension(path);
        if (args.Length > 2 && !name.Contains(args[2])) continue;
        byte[] file = path.StartsWith("made.") ? Made(path[5..]) : File.ReadAllBytes(path);
        List<(int Start, int Length)> pages = [];
        for (int p = 0; p < file.Length;) { int n = BitConverter.ToInt32(file, p); pages.Add((p + 4, n)); p += 4 + n; }
        long stored = pages.Sum(static p => (long)p.Length), plain = 0; int largest = 0;
        long[] k = new long[7]; // tags, literals, literals over 16 bytes, copies of a 1-byte offset, of a 2-byte one, offsets under 8, under 16
        foreach (var (start, length) in pages)
        {
            ReadOnlySpan<byte> s = file.AsSpan(start, length);
            int whole = Kaminari.Sazanami.Compression.SnappyBlock.UncompressedLength(s); plain += whole; largest = Math.Max(largest, whole);
            int i = 0; while (s[i++] >= 0x80) { }
            while (i < s.Length)
            {
                int tag = s[i++]; k[0]++;
                if ((tag & 3) == 0)
                {
                    int n = (tag >> 2) + 1;
                    if (n > 60) { int bytes = n - 60; n = 0; for (int b = 0; b < bytes; b++) n |= s[i + b] << (8 * b); n++; i += bytes; }
                    k[1]++; if (n > 16) k[2]++; i += n;
                }
                else
                {
                    int offset = (tag & 3) switch { 1 => tag >> 5 << 8 | s[i], 2 => BitConverter.ToUInt16(s[i..]), _ => BitConverter.ToInt32(s[i..]) };
                    if ((tag & 3) != 3) k[2 + (tag & 3)]++; // a copy of a 4-byte offset has no column: the shares of c1 and c2 then leave a rest
                    i += (tag & 3) == 3 ? 4 : tag & 3;
                    if (offset < 8) k[5]++; else if (offset < 16) k[6]++;
                }
            }
        }
        // Read and written as a page is: from a buffer of its own bytes alone, into one of its length.
        byte[] expected = new byte[largest], output = new byte[largest];
        foreach (var d in decoders)
        {
            foreach (var (start, length) in pages)
            {
                int whole = Snappier.Snappy.Decompress(file.AsSpan(start, length), expected);
                output.AsSpan().Fill(0xCC);
                if (d.Decode(file.AsSpan(start, length), output.AsSpan(0, whole)) != whole || !output.AsSpan(0, whole).SequenceEqual(expected.AsSpan(0, whole))) throw new InvalidDataException($"{d.Name} decodes a page of {name} wrongly");
            }
        }
        double Pass(SnappyDecoder decode)
        {
            long t = Stopwatch.GetTimestamp();
            foreach (var (start, length) in pages) decode(file.AsSpan(start, length), output.AsSpan(0, Kaminari.Sazanami.Compression.SnappyBlock.UncompressedLength(file.AsSpan(start, 5))));
            return Stopwatch.GetElapsedTime(t).TotalMilliseconds;
        }
        List<double>[] times = [.. decoders.Select(static _ => new List<double>())];
        if (passes > 0) for (int d = 0; d < decoders.Count; d++) for (int i = 0; i < passes; i++) times[d].Add(Pass(decoders[d].Decode));
        else
        {
            foreach (var d in decoders) { var w = Stopwatch.StartNew(); while (w.Elapsed.TotalSeconds < 0.4) Pass(d.Decode); }
            // In turn, a slice of the time each, forward then backward: what drifts (frequency, heat) falls on all alike.
            const int Slices = 8;
            for (int slice = 0; slice < Slices; slice++)
            {
                for (int j = 0; j < decoders.Count; j++)
                {
                    int d = slice % 2 == 0 ? j : decoders.Count - 1 - j;
                    var w = Stopwatch.StartNew(); do times[d].Add(Pass(decoders[d].Decode)); while (w.Elapsed.TotalSeconds < seconds / Slices);
                }
            }
        }
        string Share(long count, long of) => $"{100.0 * count / Math.Max(of, 1),3:F0}%";
        Console.WriteLine($"{name,-24} {plain / 1e6,6:F1} {(double)stored / plain,5:F2} {k[0],9} {Share(k[1], k[0])} {Share(k[2], k[0])} {Share(k[3], k[0])} {Share(k[4], k[0])} {Share(k[5], k[0]),5} {Share(k[6], k[0])}   "
            + string.Join("  ", times.Select(ts => { ts.Sort(); double m = ts[ts.Count / 2]; return $"{plain / 1e6 / m,8:F2}      {m * 1e6 / k[0],6:F2}"; })));
    }
    return;
}
if (args[1] is "tpch" or "sql")
{
    // Every query's text of a folder over a folder of Parquet tables held in memory. TPCH_OUT: the rows of each into a file, to be compared.
    // sql: the queries of the file QUERIES, one a line, over the tables of the folder TABLES.
    bool own = args[1] is "sql";
    string tables = Environment.GetEnvironmentVariable(own ? "TABLES" : "TPCH_DATA"), texts = Path.Combine(data, "..", "tpch-sql"), outTo = Environment.GetEnvironmentVariable("TPCH_OUT");
    // FORMAT=orc|ipc|avro|csv|json (ORC=1: orc): the folder's files of that format, always read from the files; but for ORC, each Parquet file of the
    // folder is written so beside it on the first run.
    string format = Environment.GetEnvironmentVariable("FORMAT") ?? (Environment.GetEnvironmentVariable("ORC") is not null ? "orc" : "parquet"), pattern = $"*.{format}";
    bool others = format != "parquet";
    if (format is "ipc" or "avro" or "csv" or "json")
    {
        foreach (string f in Directory.GetFiles(tables, "*.parquet"))
        {
            string made = Path.ChangeExtension(f, format), part = made + ".part";
            if (File.Exists(made)) continue;
            using ParquetFile file = ParquetFile.Open(f);
            using ParquetReader reader = file.OpenReader();
            switch (format)
            {
                case "ipc": Kaminari.Seseragi.Files.Ipc.IpcWriter.Write(part, reader.Schema, reader.ReadBatches()); break;
                case "avro": Kaminari.Seseragi.Files.Avro.AvroWriter.Write(part, reader.Schema, reader.ReadBatches()); break;
                case "csv": Kaminari.Seseragi.Files.Csv.CsvWriter.Write(part, reader.Schema, reader.ReadBatches()); break;
                default: Kaminari.Seseragi.Files.Json.JsonWriter.Write(part, reader.Schema, reader.ReadBatches()); break;
            }
            File.Move(part, made);
        }
    }
    IBatchSource Opened(string f)
    {
        string name = Path.GetFileNameWithoutExtension(f);
        // Text has no types: those of the Parquet file it was written from, so that every query means the same over it.
        Schema typed = null;
        if (format is "csv" or "json") { using ParquetFile from = ParquetFile.Open(Path.ChangeExtension(f, "parquet")); typed = from.Schema; }
        return format switch
        {
            "orc" => Kaminari.Inazuma.Files.ReaderBatchSource.Of(name, Kaminari.Seseragi.Files.Orc.OrcDataset.Open(f)),
            "ipc" => Kaminari.Inazuma.Files.ReaderBatchSource.Of(name, Kaminari.Seseragi.Files.Ipc.IpcDataset.Open(f)),
            "avro" => Kaminari.Inazuma.Files.ReaderBatchSource.Of(name, Kaminari.Seseragi.Files.Avro.AvroDataset.Open(f)),
            "csv" => Kaminari.Inazuma.Files.ReaderBatchSource.Of(name, Kaminari.Seseragi.Files.Csv.CsvDataset.Open(f, new() { Schema = typed })),
            "json" => Kaminari.Inazuma.Files.ReaderBatchSource.Of(name, Kaminari.Seseragi.Files.Json.JsonDataset.Open(f, new() { Schema = typed })),
            "parquet" => Kaminari.Inazuma.Files.ParquetBatchSource.Open(f),
            _ => throw new ArgumentException($"FORMAT={format}: orc, ipc, avro, csv, json or parquet."),
        };
    }
    SqlCatalog catalog = new();
    foreach (string f in Directory.GetFiles(tables, pattern).Order())
    {
        // FILES=1: read from the files by each run, their pages in the system's cache.
        if (others || Environment.GetEnvironmentVariable("FILES") is not null) { catalog.Register(Path.GetFileNameWithoutExtension(f), Opened(f)); continue; }
        using ParquetFile file = ParquetFile.Open(f);
        using ParquetReader reader = file.OpenReader();
        List<RecordBatch> batches = [.. reader.ReadBatches()];
        // NONULL=1: the columns that hold no null are declared so, as a frame's of `int` members are.
        Schema declared = Environment.GetEnvironmentVariable("NONULL") is null ? batches[0].Schema
            : new([.. batches[0].Schema.FieldsList.Select((f, c) => new Field(f.Name, f.DataType, batches.Exists(b => Kaminari.Sazanami.Arrow.Compute.ArrowNulls.Count(b.Column(c)) > 0), f.Metadata))], null);
        // In the order its file says, if it says one, or in that of the columns ORDER names, those it has.
        (string, Kaminari.Sazanami.Ordering.SortKey)[] said = Environment.GetEnvironmentVariable("ORDER") is { } order ? [.. order.Split(',').Where(c => batches[0].Schema.GetFieldIndex(c) >= 0).Select(static c => (c, new Kaminari.Sazanami.Ordering.SortKey()))] : [.. Kaminari.Inazuma.Files.ParquetBatchSource.Open(f).RowOrder.Select(static o => (o.Column, new Kaminari.Sazanami.Ordering.SortKey(o.Descending, o.NullsLast.IsSome && !o.NullsLast.Value)))];
        catalog.Register(Path.GetFileNameWithoutExtension(f), new MemoryBatchSource(Path.GetFileNameWithoutExtension(f), declared, batches, said));
    }
    double sum = 0, logs = 0; int ran = 0;
    IEnumerable<(string Name, string Text)> queries = own ? File.ReadLines(Environment.GetEnvironmentVariable("QUERIES")).Where(static l => l.Trim().Length > 0).Select(static (l, i) => ($"q{i + 1:00} {(l.Length > 110 ? l[..110] + ".." : l)}", l))
        : Directory.GetFiles(texts, "q*.sql").Order(StringComparer.Ordinal).Select(static f => (Path.GetFileNameWithoutExtension(f), File.ReadAllText(f)));
    foreach (var (q, text) in queries)
    {
        if (args.Length > 2 && args[2] != "plan" && (own ? !q.Contains(args[2]) && !text.Contains(args[2]) : q != args[2])) continue;
        try
        {
            long c = Stopwatch.GetTimestamp();
            var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, Backend.Instance, text);
            double planned = Stopwatch.GetElapsedTime(c).TotalMilliseconds;
            if (args.Contains("plan")) Console.WriteLine(IrOps.Format(plan));
            if (Environment.GetEnvironmentVariable("ANEW") is not null)
            {
                // What it takes to plan the query over files opened anew, as a program does that runs it once: footers read, columns sampled.
                List<double> anew = [];
                for (int i = 0; i < 9; i++)
                {
                    SqlCatalog opened = new();
                    foreach (string f in Directory.GetFiles(tables, pattern).Order()) opened.Register(Path.GetFileNameWithoutExtension(f), Opened(f));
                    long t = Stopwatch.GetTimestamp(); SqlFrontend.Plan(opened, Backend.Instance, text); anew.Add(Stopwatch.GetElapsedTime(t).TotalMilliseconds);
                }
                anew.Sort(); sum += anew[4]; logs += Math.Log(anew[4]); ran++;
                Console.WriteLine($"{q}  planned anew in {anew[4],8:F1} ms");
                continue;
            }
            List<string> line = [];
            double bound = 0;
            foreach (string o in (Environment.GetEnvironmentVariable("T") ?? "1,16").Split(','))
            {
                EngineOptions knobs = new(Threads: int.Parse(o));
                if (Environment.GetEnvironmentVariable("A") is { } apart) knobs = knobs with { RowsApart = int.Parse(apart) };
                if (Environment.GetEnvironmentVariable("MERGE") is "0") knobs = knobs with { Merge = false };
                if (Environment.GetEnvironmentVariable("AHEAD") is { } ahead) knobs = knobs with { MergeAhead = int.Parse(ahead) };
                if (Environment.GetEnvironmentVariable("ABYTES") is { } aheadBytes) knobs = knobs with { AheadBytes = long.Parse(aheadBytes) };
                if (Environment.GetEnvironmentVariable("MOSTAPART") is { } mostApart) knobs = knobs with { MostApart = int.Parse(mostApart) };
                // MEMLIMIT=<MiB>: what the process may hold before rows go to files (-1: none ever do), in SPILLDIR; ONCE=1: each query once, with the peak of its data and what it wrote.
                Kaminari.Inazuma.Execution.SpillWatch spills = new();
                if (Environment.GetEnvironmentVariable("MEMLIMIT") is { } limit) knobs = knobs with { MemoryLimit = long.Parse(limit) << 20, SpillDirectory = Environment.GetEnvironmentVariable("SPILLDIR"), Spills = spills };
                long binding = Stopwatch.GetTimestamp();
                var query = CompiledQuery.Create(plan, sources, knobs, inOrder);
                bound = Stopwatch.GetElapsedTime(binding).TotalMilliseconds;
                if (outTo is not null) { Directory.CreateDirectory(outTo); File.WriteAllLines(Path.Combine(outTo, q.Split(' ')[0] + ".tsv"), Lines(query)); continue; }
                if (Environment.GetEnvironmentVariable("ONCE") is not null)
                {
                    Kaminari.Sazanami.Buffers.NativeMemoryLedger.ResetPeak();
                    long t = Stopwatch.GetTimestamp();
                    string gave;
                    try { gave = $"{Count(query),10} rows"; }
                    catch (NotSupportedException e) { gave = $"failed: {e.Message}"; }
                    line.Add($"T{o} {Stopwatch.GetElapsedTime(t).TotalSeconds,6:F2} s  {gave}  peak {Kaminari.Sazanami.Buffers.NativeMemoryLedger.Peak >> 20} MiB  runs: {spills.Sorted} sorted, {spills.Grouped} grouped, {spills.Joined} joined, {spills.Kept} kept");
                    continue;
                }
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
                if (Environment.GetEnvironmentVariable("ALLOC") is "1")
                {
                    long before = GC.GetTotalAllocatedBytes(precise: true);
                    for (int i = 0; i < 4; i++) Run(query);
                    line.Add($"({(GC.GetTotalAllocatedBytes(precise: true) - before) / 4096.0,8:F0} KB managed)");
                }
                if (o == (Environment.GetEnvironmentVariable("T") ?? "1,16").Split(',')[^1]) { sum += m; logs += Math.Log(m); ran++; }
            }
            Console.WriteLine($"{q}  {string.Join("  ", line)}   (planned in {planned:F0} ms, bound in {bound:F1} ms)");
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
    // ROW_GROUPS=<rows>: the same table written again in row groups of that many rows, and read; FILE=<path>: another file read (the cases of rows alone).
    if (Environment.GetEnvironmentVariable("ROW_GROUPS") is { } groups)
    {
        string again = Path.Combine(data, $"lineitem-groups-{groups}.parquet");
        if (!File.Exists(again))
        {
            using ParquetFile whole = ParquetFile.Open(sorted);
            using ParquetReader all = whole.OpenReader();
            List<RecordBatch> rows = [.. all.ReadBatches()];
            ParquetWriter.Write(again, rows[0].Schema, rows, new ParquetWriteOptions { RowGroupRows = int.Parse(groups) });
            rows.ForEach(static b => b.Dispose());
        }
        sorted = again;
    }
    if (Environment.GetEnvironmentVariable("FILE") is { } other) sorted = other;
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
            // (A plan that keeps its Sort is timed with it: the engine, left to itself, would leave it out as the optimizer does.)
            var q = CompiledQuery.Create(optimized, sources, new(Threads: int.Parse(o), Merge: leaning ? null : false, Group: leaning ? null : false), check ?? [.. leaned]);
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
        // The same read without its rows kept: what a read costs before the result is written (the memory it moves, at many threads).
        Timed($"ord file: maxima, {what}", files, G(Of(scan, columns), [], [.. columns.Select(c => (c, A(AggKind.Max, C(c))))]), false);
        Timed($"ord file: rows, {what}, order checked", files, Of(scan, columns), false, [0]);
    }
    // Rows behind a filter the engine applies (a table in memory filters nothing itself): one that keeps every row, the first half by the
    // key, half the rows here and there.
    foreach (var (what, column, below) in ((string, string, long)[])[("every row", "l_orderkey", long.MaxValue), ("the first half", "l_orderkey", 3_000_000), ("half, here and there", "l_partkey", 100_000)])
        Timed($"ord memory: rows where {what}, 4 columns", silent, Of(LogicalPlan.NewFilter(scan, ScalarExpr.NewBinary(BinaryOp.Lt, C(column), ScalarExpr.NewLiteral(LiteralValue.NewInt64(below)))), four), false);
}
else if (args[1] is "parts")
{
    // Several files in one order: lineitem-sorted (`time ord` writes it) cut into PARTS files, each saying its order, a folder part=NN each. Every run opens
    // the table anew, as a query of its own does. FOOTERS=1: the footers of all files read before the query is planned.
    string sorted = Path.Combine(data, "lineitem-sorted.parquet");
    bool ask = Environment.GetEnvironmentVariable("FOOTERS") is not null;
    foreach (string f in (Environment.GetEnvironmentVariable("PARTS") ?? "1,16,64").Split(','))
    foreach (string size in (Environment.GetEnvironmentVariable("FILEROWS") ?? "0,2000").Split(',')) // rows a file (0: the whole table shared out)
    {
        int files = int.Parse(f); long each = long.Parse(size);
        string folder = Path.Combine(data, $"lineitem-parts-{files}-{each}");
        if (!Directory.Exists(folder))
        {
            using ParquetFile whole = ParquetFile.Open(sorted);
            long share = each > 0 ? each : (whole.Metadata.RowCount + files - 1) / files;
            for (int part = 0; part < files; part++)
            {
                using ParquetReader reader = whole.OpenReader(new ParquetReadOptions { Rows = Kaminari.Sazanami.Rows.RowRanges.Of([(part * share, Math.Min(share, whole.Metadata.RowCount - part * share))]) });
                List<RecordBatch> held = [.. reader.ReadBatches()];
                string to = Path.Combine(folder + ".new", $"part={part:D2}");
                Directory.CreateDirectory(to);
                ParquetWriter.Write(Path.Combine(to, "rows.parquet"), held[0].Schema, held, new ParquetWriteOptions { SortingColumns = [new ParquetSortingColumn("l_orderkey"), new ParquetSortingColumn("l_linenumber")], VerifySortingColumns = true });
                held.ForEach(static b => b.Dispose());
            }
            Directory.Move(folder + ".new", folder);
        }
        Kaminari.Inazuma.Files.ParquetBatchSource Table() => Kaminari.Inazuma.Files.ParquetBatchSource.Open(folder);
        var scan = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), Table().Schema);
        string[] four = ["l_orderkey", "l_partkey", "l_extendedprice", "l_shipdate"];
        LogicalPlan Of(LogicalPlan p) => P(p, [.. four.Select(c => (c, C(c)))]);
        LogicalPlan Counted(LogicalPlan p) => G(p, [C("l_orderkey")], ("n", A(AggKind.Len, null)), ("most", A(AggKind.Max, C("l_partkey"))));
        LogicalPlan onePart = LogicalPlan.NewFilter(scan, B(BinaryOp.Eq, C("part"), L(LiteralValue.NewInt64(files - 1))));
        LogicalPlan ByKey(LogicalPlan p, bool descending) => LogicalPlan.NewSort(p, ListModule.OfArray([new SortOrder(C("l_orderkey"), descending, !descending)]));
        foreach (var (name, plan) in ((string, LogicalPlan)[])[
            ("opened, not read", null), ("first 10", LogicalPlan.NewLimit(Of(scan), 0, 10)), ("one part grouped by key", Counted(onePart)), ("one part by key, first 10", LogicalPlan.NewLimit(ByKey(Of(onePart), false), 0, 10)),
            ("first 10 groups by key", LogicalPlan.NewLimit(Counted(scan), 0, 10)), ("first 10 by key", LogicalPlan.NewLimit(ByKey(Of(scan), false), 0, 10)), ("first 10 by key desc", LogicalPlan.NewLimit(ByKey(Of(scan), true), 0, 10)),
            ("grouped by key", Counted(scan)), ("every row by key", ByKey(Of(scan), false)), ("every row by key desc", ByKey(Of(scan), true))])
        {
            if (args.Length > 2 && !name.Contains(args[2])) continue;
            foreach (string o in (Environment.GetEnvironmentVariable("T") ?? "1,16").Split(','))
            {
                void Once()
                {
                    var table = Table();
                    if (ask) GC.KeepAlive(table.EstimatedRows);
                    if (plan is null) return;
                    SourceBinding[] sources = [SourceBinding.NewTable(table)];
                    var (optimized, leaned) = LogicalOptimizer.optimizeCompleteInOrder(false, false, sources, plan);
                    Run(CompiledQuery.Create(optimized, sources, new(Threads: int.Parse(o)), [.. leaned]));
                }
                Once(); Once();
                List<double> ts = []; var w = Stopwatch.StartNew(); while (w.Elapsed.TotalSeconds < seconds || ts.Count < 5) { long t = Stopwatch.GetTimestamp(); Once(); ts.Add(Stopwatch.GetElapsedTime(t).TotalMilliseconds); }
                ts.Sort();
                Kaminari.Sazanami.Buffers.NativeMemoryLedger.ResetPeak(); long before = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes; Once(); long peak = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Peak - before;
                Console.WriteLine($"{files,3} files of {(each > 0 ? each : 6001215 / files),7} rows: {name,-26} T{o,-3} {ts[ts.Count / 2],9:F3} ms  peak {peak / 1048576.0,7:F1} MB");
            }
        }
    }
}
else if (args[1] is "end")
{
    // The end of a file read (lineitem in the order of its key, as `time ord` writes it): what the engine does today, and by hand what a
    // read from the end would cost: the row groups last to first, each batch turned round, or the last rows alone.
    string path = Path.Combine(data, "lineitem-sorted.parquet");
    var source = Kaminari.Inazuma.Files.ParquetBatchSource.Open(path);
    using ParquetFile file = ParquetFile.Open(path);
    long n = file.Metadata.RowCount; int groupsOf = file.Metadata.RowGroups.Count; int[] backwards = [.. Enumerable.Range(0, groupsOf).Reverse()];
    string[] four = ["l_orderkey", "l_partkey", "l_extendedprice", "l_shipdate"];
    var scan = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), source.Schema);
    LogicalPlan rows = P(scan, [.. four.Select(c => (c, C(c)))]);
    ScalarExpr few = B(BinaryOp.Lt, C("l_partkey"), L(LiteralValue.NewInt64(2000))); // a row in a hundred
    LogicalPlan fewRows = P(LogicalPlan.NewFilter(scan, few), [.. four.Select(c => (c, C(c)))]);
    LogicalPlan Descending(LogicalPlan p) => LogicalPlan.NewSort(p, ListModule.OfArray([new SortOrder(C("l_orderkey"), true, true)]));
    List<RecordBatch> inMemory;
    using (ParquetReader reader = file.OpenReader()) inMemory = [.. reader.ReadBatches()];
    MemoryBatchSource memory = new("lineitem", inMemory[0].Schema, inMemory);
    LogicalPlan SortedBy(LogicalPlan p, string column, bool descending = true) => LogicalPlan.NewSort(p, ListModule.OfArray([new SortOrder(C(column), descending, descending)]));
    IBatchSource byDay = Written("day", SortedBy(rows, "l_shipdate", false), "l_shipdate"), byOne = Written("one", P(scan, [.. four.Select(c => (c, C(c))), ("one", L(LiteralValue.NewInt64(1)))]), "one");
    // The rows of a plan as a file that says they come sorted by a column: made once.
    IBatchSource Written(string name, LogicalPlan plan, string key)
    {
        string to = Path.Combine(data, $"lineitem-by-{name}.parquet");
        if (!File.Exists(to))
        {
            using var s = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], new(Threads: 8)).Execute();
            List<RecordBatch> made = [];
            while (s.ReadNextRecordBatch() is { } b) made.Add(b);
            ParquetWriter.Write(to, made[0].Schema, made, new ParquetWriteOptions { SortingColumns = [new ParquetSortingColumn(key)], VerifySortingColumns = true });
            made.ForEach(static b => b.Dispose());
        }
        return Kaminari.Inazuma.Files.ParquetBatchSource.Open(to);
    }
    void Measure(string name, string o, Func<(long Rows, long Key)> run)
    {
        if (args.Length > 2 && !name.Contains(args[2])) return;
        var said = run(); run();
        List<double> ts = []; var w = Stopwatch.StartNew(); while (w.Elapsed.TotalSeconds < seconds || ts.Count < 5) { long t = Stopwatch.GetTimestamp(); run(); ts.Add(Stopwatch.GetElapsedTime(t).TotalMilliseconds); }
        ts.Sort();
        Kaminari.Sazanami.Buffers.NativeMemoryLedger.ResetPeak(); long before = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes; run(); long peak = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Peak - before;
        Console.WriteLine($"{name,-58} T{o,-3} {ts[ts.Count / 2],9:F2} ms  peak {peak / 1048576.0,7:F1} MB  {said.Rows} rows, first key {said.Key}");
    }
    static long Key(RecordBatch b) => b.Length == 0 ? -1 : ((Int64Array)b.Column(0)).GetValue(0).Value;
    foreach (string o in (Environment.GetEnvironmentVariable("T") ?? "1,16").Split(','))
    {
        int threads = int.Parse(o);
        void Engine(string name, LogicalPlan plan, IBatchSource from = null)
        {
            SourceBinding[] sources = [SourceBinding.NewTable(from ?? source)];
            var q = CompiledQuery.Create(LogicalOptimizer.optimizeComplete(false, false, sources, plan), sources, new(Threads: threads));
            Measure("today   " + name, o, () =>
            {
                using var s = q.Execute(); long count = 0, key = -1;
                while (s.ReadNextRecordBatch() is { } b) using (b) { if (count == 0) key = Key(b); count += b.Length; }
                return (count, key);
            });
        }
        // By hand; most: the rows after which the read is closed (0: none).
        void Hand(string name, ParquetReadOptions options, bool turn = false, long most = 0) => Measure("by hand " + name, o, () =>
        {
            using ParquetReader reader = file.OpenReader(options with { Columns = four, MaxDegreeOfParallelism = options.MaxDegreeOfParallelism == 1 ? 1 : threads });
            long count = 0, key = -1; Queue<Task<RecordBatch>> turning = [];
            RecordBatch Turned(RecordBatch b) { using (b) { int[] back = new int[b.Length]; for (int i = 0; i < back.Length; i++) back[i] = back.Length - 1 - i; return Kaminari.Sazanami.Arrow.Compute.ArrowTake.Take(b, back); } }
            void Seen(RecordBatch b) { using (b) { if (count == 0) key = Key(b); count += b.Length; } }
            foreach (RecordBatch b in reader.ReadBatches())
            {
                if (!turn) Seen(b);
                else if (threads == 1 || most > 0) Seen(Turned(b));
                else { turning.Enqueue(Task.Run(() => Turned(b))); if (turning.Count >= threads) Seen(turning.Dequeue().Result); }
                if (most > 0 && count >= most) break;
            }
            while (turning.TryDequeue(out var left)) Seen(left.Result);
            return (count, key);
        });
        ParquetReadOptions one = new() { MaxDegreeOfParallelism = 1 }, all = new();
        Engine("every row", rows);
        Engine("first 10", LogicalPlan.NewLimit(rows, 0, 10));
        Hand("first 10: MaxRows", all with { MaxRows = 10 });
        Engine("last 10", LogicalPlan.NewLimit(rows, -10, 10));
        Hand("last 10: a range of rows", all with { Rows = Kaminari.Sazanami.Rows.RowRanges.Of([(n - 10, 10)]) });
        Hand("last 10: the last row group whole", all with { RowGroups = [groupsOf - 1] });
        Engine("first 10 where 1 %", LogicalPlan.NewLimit(fewRows, 0, 10));
        Engine("last 10 where 1 %", LogicalPlan.NewLimit(fewRows, -10, 10));
        Hand("last 10 where 1 %: groups backwards, closed", all with { RowGroups = backwards, Filter = few, FilterRows = true }, true, 10);
        Hand("last 10 where 1 %: the same, no read-ahead", one with { RowGroups = backwards, Filter = few, FilterRows = true }, true, 10);
        Engine("first 10 by key", LogicalPlan.NewLimit(LogicalPlan.NewSort(rows, ListModule.OfArray([new SortOrder(C("l_orderkey"), false, true)])), 0, 10));
        Engine("first 10 by key desc", LogicalPlan.NewLimit(Descending(rows), 0, 10));
        Hand("first 10 by key desc: groups backwards, closed", all with { RowGroups = backwards }, true, 10);
        Hand("first 10 by key desc: the same, no read-ahead", one with { RowGroups = backwards }, true, 10);
        Engine("every row by key desc", Descending(rows));
        Hand("every row by key desc: groups backwards, turned", all with { RowGroups = backwards }, true);
        Hand("every row: groups backwards, not turned", all with { RowGroups = backwards });
        // Rows of equal keys: some thousand each (by the day), and all of them (one key).
        Engine("every row by day desc", SortedBy(P(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), byDay.Schema), [.. four.Select(c => (c, C(c)))]), "l_shipdate"), byDay);
        Engine("first 10 by day desc", LogicalPlan.NewLimit(SortedBy(P(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), byDay.Schema), [.. four.Select(c => (c, C(c)))]), "l_shipdate"), 0, 10), byDay);
        Engine("every row by one key desc", SortedBy(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), byOne.Schema), "one"), byOne);
        Engine("first 10 by one key desc", LogicalPlan.NewLimit(SortedBy(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), byOne.Schema), "one"), 0, 10), byOne);
        Engine("every row reversed", LogicalPlan.NewReverse(rows));
        // Of a table in memory: every row, and the last ones.
        Engine("every row reversed, from memory", LogicalPlan.NewReverse(rows), memory);
        Engine("last 10, from memory", LogicalPlan.NewLimit(rows, -10, 10), memory);
        foreach (int last in (int[])[100_000, 3_000_000, 5_900_000])
        {
            Engine($"last {last}", LogicalPlan.NewLimit(rows, -last, (uint)last));
            Hand($"last {last}: a range of rows", all with { Rows = Kaminari.Sazanami.Rows.RowRanges.Of([(n - last, last)]) });
        }
        Engine("last 5900000, from memory", LogicalPlan.NewLimit(rows, -5_900_000, 5_900_000), memory);
        // What comes behind a limit that is behind a filter the engine applies itself (that of a table in memory).
        LogicalPlan limited = LogicalPlan.NewLimit(LogicalPlan.NewFilter(rows, B(BinaryOp.Lt, C("l_partkey"), L(LiteralValue.NewInt64(100_000)))), 0, 2_500_000);
        Engine("2500000 behind a filter, from memory", limited, memory);
        Engine("2500000 behind a filter, filtered again, from memory", LogicalPlan.NewFilter(limited, B(BinaryOp.Lt, C("l_partkey"), L(LiteralValue.NewInt64(50_000)))), memory);
        Engine("10 behind all others", LogicalPlan.NewLimit(rows, n - 10, 10));
        Engine("3000000 behind as many", LogicalPlan.NewLimit(rows, 3_000_000, 3_000_000));
    }
    if (args.Length > 2) return;
    // The turning alone, a batch of 65536 rows after another, on one thread.
    using ParquetReader held = file.OpenReader(new ParquetReadOptions { Columns = four });
    List<RecordBatch> batches = [.. held.ReadBatches()];
    for (int c = 0; c < 4; c++)
    {
        List<double> ts = [];
        for (int r = 0; r < 7; r++)
        {
            long t = Stopwatch.GetTimestamp();
            foreach (RecordBatch b in batches) { int[] back = new int[b.Length]; for (int i = 0; i < back.Length; i++) back[i] = back.Length - 1 - i; Kaminari.Sazanami.Arrow.Compute.ArrowTake.Take(b.Column(c), back).Dispose(); }
            ts.Add(Stopwatch.GetElapsedTime(t).TotalNanoseconds / n);
        }
        ts.Sort(); Console.WriteLine($"turning {four[c]} ({batches[0].Column(c).Data.DataType.Name}): {ts[3]:F2} ns a row");
    }
}
else if (args[1] is "mj")
{
    // A join of two tables whose files say the order of their rows by the join's key: lineitem and orders as TPCH_DATA has them (both by
    // the order key), each written again with that order declared. One optimized plan, hashed and merged (EngineOptions.Merge alone
    // differs), from the files and from memory, the tables trusted; then the merged join with the order checked. A count and a sum of
    // each side: no result is written. The peak is what the ledger saw of one run.
    string tpch = Environment.GetEnvironmentVariable("TPCH_DATA");
    // (lineitem as `time ord` writes it, so that either may come first.)
    string Sorted(string table, params string[] keys)
    {
        string to = Path.Combine(data, $"{table}-sorted.parquet");
        if (File.Exists(to)) return to;
        using ParquetFile file = ParquetFile.Open(Path.Combine(tpch, $"{table}.parquet"));
        using ParquetReader reader = file.OpenReader();
        List<RecordBatch> rows = [.. reader.ReadBatches()];
        ParquetWriter.Write(to, rows[0].Schema, rows, new ParquetWriteOptions { SortingColumns = [.. keys.Select(static k => new ParquetSortingColumn(k))], VerifySortingColumns = true });
        rows.ForEach(static b => b.Dispose());
        return to;
    }
    List<RecordBatch> Rows(IBatchSource source, params string[] columns)
    {
        var scan = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), source.Schema);
        using var s = CompiledQuery.Create(P(scan, [.. columns.Select(c => (c, C(c)))]), [SourceBinding.NewTable(source)], new(Threads: 8)).Execute();
        List<RecordBatch> all = [];
        while (s.ReadNextRecordBatch() is { } b) all.Add(b);
        return all;
    }
    string lineitem = Sorted("lineitem", "l_orderkey", "l_linenumber"), orders = Sorted("orders", "o_orderkey");
    // OPPOSITE=1: orders stored in the descending order of its key.
    bool opposite = Environment.GetEnvironmentVariable("OPPOSITE") == "1";
    if (opposite)
    {
        string to = Path.Combine(data, "orders-descending.parquet");
        if (!File.Exists(to))
        {
            var stored = Kaminari.Inazuma.Files.ParquetBatchSource.Open(orders);
            using var s = CompiledQuery.Create(LogicalPlan.NewReverse(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), stored.Schema)), [SourceBinding.NewTable(stored)], new(Threads: 8)).Execute();
            List<RecordBatch> all = [];
            while (s.ReadNextRecordBatch() is { } b) all.Add(b);
            ParquetWriter.Write(to, all[0].Schema, all, new ParquetWriteOptions { SortingColumns = [new ParquetSortingColumn("o_orderkey", descending: true)], VerifySortingColumns = true });
            all.ForEach(static b => b.Dispose());
        }
        orders = to;
    }
    IBatchSource Files(string path, DeclaredOrder declared) => Kaminari.Inazuma.Files.ParquetBatchSource.Open(path, declaredOrder: declared);
    IBatchSource lf = Files(lineitem, DeclaredOrder.Trust), of = Files(orders, DeclaredOrder.Trust);
    Kaminari.Sazanami.Ordering.SortKey asFile = new(false, false);
    List<RecordBatch> lrows = Rows(lf, "l_orderkey", "l_partkey"), orows = Rows(of, "o_orderkey", "o_custkey");
    IBatchSource Memory(string name, List<RecordBatch> rows, string key, DeclaredOrder declared) => new MemoryBatchSource(name, rows[0].Schema, rows, [(key, opposite && key == "o_orderkey" ? new(true, false) : asFile)], declared);
    long n = lrows.Sum(static b => (long)b.Length);
    void Time(string name, string o, CompiledQuery q)
    {
        if (args.Length > 2 && !name.Contains(args[2])) return;
        string Read()
        {
            using var s = q.Execute(); string said = "";
            while (s.ReadNextRecordBatch() is { } b) using (b) said = string.Join(" ", Enumerable.Range(0, b.ColumnCount).Select(c => b.Column(c) switch { Int64Array a => a.GetValue(0).ToString(), UInt32Array a => a.GetValue(0).ToString(), UInt64Array a => a.GetValue(0).ToString(), Decimal128Array a => a.GetString(0), var a => a.Data.DataType.Name }));
            return said;
        }
        string said = Read();
        var w = Stopwatch.StartNew(); while (w.Elapsed.TotalSeconds < 1.2) Read();
        List<double> ts = []; w.Restart(); while (w.Elapsed.TotalSeconds < seconds || ts.Count < 5) { long t = Stopwatch.GetTimestamp(); Read(); ts.Add(Stopwatch.GetElapsedTime(t).TotalMilliseconds); }
        ts.Sort(); double m = ts[ts.Count / 2];
        Kaminari.Sazanami.Buffers.NativeMemoryLedger.ResetPeak(); long before = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes; Read(); long peak = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Peak - before;
        Console.WriteLine($"{name,-44} T{o,-3} {m,8:F2} ms {m * 1e6 / n,7:F2} ns/row  peak {peak / 1048576.0,7:F1} MB  joins merged: {q.Merged}  {said}");
    }
    foreach (var (where, left, right, checkedLeft, checkedRight) in ((string, IBatchSource, IBatchSource, IBatchSource, IBatchSource)[])[
        ("file", lf, of, Files(lineitem, DeclaredOrder.Check), Files(orders, DeclaredOrder.Check)),
        ("memory", Memory("lineitem", lrows, "l_orderkey", DeclaredOrder.Trust), Memory("orders", orows, "o_orderkey", DeclaredOrder.Trust), Memory("lineitem", lrows, "l_orderkey", DeclaredOrder.Check), Memory("orders", orows, "o_orderkey", DeclaredOrder.Check))])
    {
        SourceBinding[] sources = [SourceBinding.NewTable(left), SourceBinding.NewTable(right)], checking = [SourceBinding.NewTable(checkedLeft), SourceBinding.NewTable(checkedRight)];
        LogicalPlan Scan(int slot, IBatchSource s, params string[] columns) => P(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(slot), s.Schema), [.. columns.Select(c => (c, C(c)))]);
        LogicalPlan join = LogicalPlan.NewJoin(Scan(0, left, "l_orderkey", "l_partkey"), Scan(1, right, "o_orderkey", "o_custkey"), ListModule.OfArray([C("l_orderkey")]), ListModule.OfArray([C("o_orderkey")]), JoinKind.Inner, null, JoinKeyCoalescing.Default, false, false);
        LogicalPlan plan = LogicalOptimizer.optimizeComplete(false, false, sources, P(join, ("n", A(AggKind.Len, null)), ("a", A(AggKind.Sum, C("l_partkey"))), ("b", A(AggKind.Sum, C("o_custkey")))));
        if (args.Contains("plan")) Console.WriteLine(IrOps.Format(plan));
        foreach (string o in (Environment.GetEnvironmentVariable("T") ?? "1,16").Split(','))
        {
            EngineOptions options = new(Threads: int.Parse(o), MergeAhead: int.Parse(Environment.GetEnvironmentVariable("AHEAD") ?? "0"), AheadBytes: long.Parse(Environment.GetEnvironmentVariable("ABYTES") ?? "67108864"));
            Time($"mj {where}: hashed", o, CompiledQuery.Create(plan, sources, options with { Merge = false, Group = false }));
            Thread.Sleep(300);
            Time($"mj {where}: merged", o, CompiledQuery.Create(plan, sources, options with { Merge = true }));
            Time($"mj {where}: merged, order checked", o, CompiledQuery.Create(plan, checking, options with { Merge = true }));
        }
    }
}
else if (args[1] is "mjs")
{
    // Two tables held in memory in the order of their key, joined by it (a count and a sum of each side): hashed and merged, in turn in
    // one process, the median of five after a run that is dropped; both must say the same. args[2], the shape:
    // fk (ROWS left rows, two a key, half as many right ones, a row a key), rev (the sides the other way round), sparse (a left row for every
    // 16th right key), hot (keys of 3000 rows on both sides), str (fk, the key a string), filter (fk, each side behind a filter that keeps
    // every row), nested (fk joined with the right table once more), check (fk, the order checked), left (fk as a left join, every other
    // right key missing). ARM=hashed|merged: that one alone. AHEAD, ABYTES: EngineOptions.MergeAhead and AheadBytes.
    long rows = long.Parse(Environment.GetEnvironmentVariable("ROWS") ?? "20000000");
    string shape = args.Length > 2 ? args[2] : "fk", arm = Environment.GetEnvironmentVariable("ARM");
    var pool = Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance;
    // The key's kind: a string of 11 digits (str), one of 24 bytes behind a prefix all share (strlong), a number and a string of two digits
    // (two), two numbers the second of which is null in every sixteenth row (i64n2); else one number.
    string kind = shape is "str" or "strlong" or "two" or "i64n2" ? shape : shape == "hotw" || Environment.GetEnvironmentVariable("WIDE") == "1" ? "wide" : "";
    long keyRows = long.Parse(Environment.GetEnvironmentVariable("KEYROWS") ?? "3000");
    // OPPOSITE=1: the right table stored in the descending order of its key.
    bool opposite = Environment.GetEnvironmentVariable("OPPOSITE") == "1";
    List<RecordBatch> Table(string key, string value, long n, Func<long, long> stored)
    {
        Func<long, long> of = opposite && key == "rk" ? r => stored(n - 1 - r) : stored;
        var int64 = Apache.Arrow.Types.Int64Type.Default; Apache.Arrow.Types.IArrowType str = Environment.GetEnvironmentVariable("VIEWS") == "1" ? Apache.Arrow.Types.StringViewType.Default : Apache.Arrow.Types.StringType.Default;
        Field[] fields = kind switch
        {
            "str" or "strlong" => [new(key, str, true), new(value, int64, true)],
            "two" => [new(key, int64, true), new(key + "2", str, true), new(value, int64, true)],
            "i64n2" => [new(key, int64, true), new(key + "2", int64, true), new(value, int64, true)],
            "wide" => [new(key, int64, true), new(value, int64, true), new(value + "2", int64, true), new(value + "s", str, true)],
            _ => [new(key, int64, true), new(value, int64, true)],
        };
        Schema schema = new(fields, null);
        List<RecordBatch> all = [];
        // BATCH: the rows of the tables' batches; VMOD: the values of the column the filter looks at are below it (DROP then leaves out one row in so many).
        int batch = int.Parse(Environment.GetEnvironmentVariable("BATCH") ?? "65536"); long vmod = long.Parse(Environment.GetEnvironmentVariable("VMOD") ?? "10007");
        for (long first = 0; first < n; first += batch)
        {
            int length = (int)Math.Min(batch, n - first);
            IArrowArray Longs(Func<long, long?> at) { Int64Array.Builder b = new(); b.Reserve(length); for (long r = first; r < first + length; r++) { if (at(r) is { } x) b.Append(x); else b.AppendNull(); } return b.Build(pool); }
            // VIEWS=1: the strings as views, as the engine has them, and not with offsets.
            IArrowArray Texts(Func<long, string> at)
            {
                if (Environment.GetEnvironmentVariable("VIEWS") == "1") { StringViewArray.Builder w = new(); for (long r = first; r < first + length; r++) w.Append(at(r)); return w.Build(pool); }
                StringArray.Builder b = new(); for (long r = first; r < first + length; r++) b.Append(at(r)); return b.Build(pool);
            }
            IArrowArray v = Longs(r => r * 7919 % vmod);
            IArrowArray[] columns = kind switch
            {
                "str" => [Texts(r => of(r).ToString("D11")), v],
                "strlong" => [Texts(r => "key-" + of(r).ToString("D20")), v],
                "two" => [Longs(r => of(r) / 16), Texts(r => (of(r) % 16).ToString("D2")), v],
                "i64n2" => [Longs(r => of(r) / 16), Longs(r => of(r) % 16 == 15 ? null : of(r) % 16), v],
                "wide" => [Longs(r => of(r)), v, Longs(static r => r % 1013), Texts(static r => "payload of the row " + (r * 31 % 100003).ToString("D8"))],
                _ => [Longs(r => of(r)), v],
            };
            all.Add(new(schema, columns, length));
        }
        return all;
    }
    var (lrows, rrows) = shape switch
    {
        "rev" => (Table("k", "a", rows / 2, static r => r), Table("rk", "b", rows, static r => r / 2)),
        "sparse" => (Table("k", "a", rows / 16, static r => r * 16), Table("rk", "b", rows, static r => r)),
        "hot" or "hotw" => (Table("k", "a", rows, r => r / keyRows), Table("rk", "b", rows, r => r / keyRows)),
        "left" => (Table("k", "a", rows, static r => r / 2), Table("rk", "b", rows / 4, static r => r * 2)),
        _ => (Table("k", "a", rows, static r => r / 2), Table("rk", "b", rows / 2, static r => r)),
    };
    bool twoKeys = kind is "two" or "i64n2";
    DeclaredOrder declared = shape == "check" ? DeclaredOrder.Check : DeclaredOrder.Trust;
    (string, Kaminari.Sazanami.Ordering.SortKey)[] Order(string key) => twoKeys ? [(key, Way(key)), (key + "2", Way(key))] : [(key, Way(key))];
    Kaminari.Sazanami.Ordering.SortKey Way(string key) => new(opposite && key == "rk");
    IBatchSource left = new MemoryBatchSource("left", lrows[0].Schema, lrows, Order("k"), declared);
    IBatchSource right = new MemoryBatchSource("right", rrows[0].Schema, rrows, Order("rk"), declared);
    SourceBinding[] sources = [SourceBinding.NewTable(left), SourceBinding.NewTable(right)];
    LogicalPlan Scan(int slot, IBatchSource s)
    {
        LogicalPlan scan = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(slot), s.Schema);
        string v = slot == 0 ? "a" : "b";
        if (shape != "filter") return scan;
        // KEEP=<percent>: the filter keeps that share of the rows, scattered (by the value); DROP=<value>: all but the rows of that value (one in
        // 10007, scattered); KEEPKEY=<percent>: the first so many, by the key; else every row.
        ScalarExpr L(long x) => ScalarExpr.NewLiteral(LiteralValue.NewInt64(x));
        ScalarExpr kept = Environment.GetEnvironmentVariable("KEEP") is { } share ? ScalarExpr.NewBinary(BinaryOp.Lt, C(v), L(10007 * long.Parse(share) / 100))
            : Environment.GetEnvironmentVariable("KEEPV") is { } below ? ScalarExpr.NewBinary(BinaryOp.Lt, C(v), L(long.Parse(below)))
            : Environment.GetEnvironmentVariable("DROP") is { } one ? ScalarExpr.NewBinary(BinaryOp.NotEq, C(v), L(long.Parse(one)))
            : Environment.GetEnvironmentVariable("KEEPKEY") is { } first ? ScalarExpr.NewBinary(BinaryOp.Lt, C(slot == 0 ? "k" : "rk"), L(rows / 2 * long.Parse(first) / 100))
            : ScalarExpr.NewBinary(BinaryOp.NotEq, ScalarExpr.NewBinary(BinaryOp.Add, C(v), L(1)), C(v));
        return LogicalPlan.NewFilter(scan, kept);
    }
    ScalarExpr[] Keys(string key) => twoKeys ? [C(key), C(key + "2")] : [C(key)];
    LogicalPlan join = LogicalPlan.NewJoin(Scan(0, left), Scan(1, right), ListModule.OfArray(Keys("k")), ListModule.OfArray(Keys("rk")), shape == "left" ? JoinKind.Left : JoinKind.Inner, null, JoinKeyCoalescing.Default, false, false);
    if (shape == "nested")
        join = LogicalPlan.NewJoin(P(join, ("k", C("k")), ("a", C("a")), ("b", C("b"))), P(Scan(1, right), ("k2", C("rk")), ("c", C("b"))), ListModule.OfArray([C("k")]), ListModule.OfArray([C("k2")]), JoinKind.Inner, null, JoinKeyCoalescing.Default, false, false);
    (string, ScalarExpr)[] read = [("n", A(AggKind.Len, null)), ("a", A(AggKind.Sum, C("a"))), ("b", A(AggKind.Sum, C("b")))];
    // hotw: more columns of each side are read, a string among them.
    if (kind == "wide") read = [.. read, ("a2", A(AggKind.Sum, C("a2"))), ("b2", A(AggKind.Sum, C("b2"))), ("as", A(AggKind.Max, C("as"))), ("bs", A(AggKind.Max, C("bs")))];
    LogicalPlan plan = LogicalOptimizer.optimizeComplete(false, false, sources, P(join, read));
    if (args.Contains("plan")) Console.WriteLine(IrOps.Format(plan));
    long n = lrows.Sum(static b => (long)b.Length);
    if (Environment.GetEnvironmentVariable("KEEP") is { } keep) shape += " " + keep + "%";
    if (Environment.GetEnvironmentVariable("KEEPKEY") is { } keepKey) shape += " k" + keepKey + "%";
    if (Environment.GetEnvironmentVariable("DROP") is not null) shape += " drop";
    foreach (string o in (Environment.GetEnvironmentVariable("T") ?? "1,4,16").Split(','))
    {
        (string Name, bool? Merge)[] arms = [("hashed", false), ("merged", true)];
        arms = [.. arms.Where(a => arm is null || a.Name.StartsWith(arm))];
        MergingWatch watch = new();
        EngineOptions asked = new(Threads: int.Parse(o), MergeAhead: int.Parse(Environment.GetEnvironmentVariable("AHEAD") ?? "0"), AheadBytes: long.Parse(Environment.GetEnvironmentVariable("ABYTES") ?? "67108864"), RunPairs: int.Parse(Environment.GetEnvironmentVariable("RUNPAIRS") ?? "16384")) { Merging = watch };
        CompiledQuery[] queries = [.. arms.Select(a => CompiledQuery.Create(plan, sources, asked with { Merge = a.Merge, Group = a.Merge == false ? false : null }))];
        // Left to itself the engine merges what it merges when asked to: the merged arm is what it does of its own accord.
        if (CompiledQuery.Create(plan, sources, asked with { Merge = null }) is var unasked && unasked.Merged != CompiledQuery.Create(plan, sources, asked with { Merge = true }).Merged || unasked.Merged == 0)
            throw new InvalidOperationException($"left to the engine, {unasked.Merged} joins are merged");
        string Read(int a)
        {
            using var s = queries[a].Execute(); string said = "";
            while (s.ReadNextRecordBatch() is { } b) using (b) said = string.Join(" ", Enumerable.Range(0, b.ColumnCount).Select(c => b.Column(c) switch { Int64Array x => x.GetValue(0).ToString(), UInt32Array x => x.GetValue(0).ToString(), UInt64Array x => x.GetValue(0).ToString(), StringViewArray x => x.GetString(0), var x => x.Data.DataType.Name }));
            if (arms[a].Merge == true && queries[a].Merged == 0) throw new InvalidOperationException($"{arms[a].Name}: the join was not merged");
            return said;
        }
        string[] said = [.. arms.Select((_, a) => Read(a))]; // the run that is dropped
        if (said.Distinct().Count() != 1) throw new InvalidOperationException($"the ways differ: {string.Join(" | ", said)}");
        if (Environment.GetEnvironmentVariable("PERF_CTL") is { } control) File.WriteAllText(control, "enable\n");
        List<double>[] times = [.. arms.Select(static _ => new List<double>())];
        int rounds = arm is null ? 5 : (int)Math.Max(5, seconds / 0.05);
        for (int round = 0; round < rounds; round++)
        {
            for (int a = 0; a < arms.Length; a++) { long t = Stopwatch.GetTimestamp(); Read(a); times[a].Add(Stopwatch.GetElapsedTime(t).TotalMilliseconds); if (arms.Length > 1) Thread.Sleep(arms[a].Merge == false ? 300 : 50); }
        }
        if (Environment.GetEnvironmentVariable("PERF_CTL") is { } done) File.WriteAllText(done, "disable\n");
        for (int a = 0; a < arms.Length; a++)
        {
            times[a].Sort(); double m = times[a][times[a].Count / 2];
            Kaminari.Sazanami.Buffers.NativeMemoryLedger.ResetPeak(); long before = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes; Read(a); long peak = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Peak - before;
            // (Counted ahead: what the join's own count of the bytes it holds ahead came to at the most, in the run that is measured for its peak.)
            string counted = arms[a].Merge == true && watch.Bytes is { } bytes ? $"  counted ahead {bytes.Peak / 1048576.0,6:F1} MB (sides {(watch.Left?.Peak ?? 0) / 1048576.0:F1} + {(watch.Right?.Peak ?? 0) / 1048576.0:F1}), {watch.Items} items, {watch.Alone} alone, {watch.Runs} runs" : "";
            Console.WriteLine($"mjs {shape,-7} {n} left rows  {arms[a].Name,-7} T{o,-3} {m,8:F2} ms {m * 1e6 / n,6:F2} ns/row  peak {peak / 1048576.0,7:F1} MB  {said[a]}{counted}");
        }
    }
}
else if (args[1] is "grp")
{
    // ROWS rows held in memory in the order of their key (args[2]: its kind), GROUP rows a key (a list), grouped by it (a count, a sum and the
    // greatest of each group), the groups counted and added up: each way of grouping in one process, in turn, the median of five after one
    // that is dropped; all must say the same. HASHED=1: the hashed grouping too (it holds every group). ARM=hashed|as: that one alone (prof).
    long rows = long.Parse(Environment.GetEnvironmentVariable("ROWS") ?? "20000000");
    string kind = args.Length > 2 ? args[2] : "i64", arm = Environment.GetEnvironmentVariable("ARM");
    var pool = Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance;
    // (The file's rows have the keys they have: one pass, whatever GROUP says; its rows are counted by the first run.)
    foreach (string eachText in kind == "file" ? ["0"] : (Environment.GetEnvironmentVariable("GROUP") ?? "1,4,1000").Split(','))
    {
        int each = int.Parse(eachText);
        List<RecordBatch> all = []; Schema schema = null; string[] keys = null;
        int batchRows = int.Parse(Environment.GetEnvironmentVariable("BATCH") ?? "65536");
        // mixed: a key of 200000 rows, then as many rows of keys of `each`, and so on.
        long Key(long r) { if (kind != "mixed") return r / each; long at = r % 400_000, ahead = r / 400_000 * (1 + 200_000 / each); return ahead + (at < 200_000 ? 0 : 1 + (at - 200_000) / each); }
        for (long first = 0; kind != "file" && first < rows; first += batchRows)
        {
            int length = (int)Math.Min(batchRows, rows - first);
            long low = first / each, count = (first + length - 1) / each - low + 1;
            IArrowArray Longs(Func<long, long?> of) { Int64Array.Builder b = new(); b.Reserve(length); for (long r = first; r < first + length; r++) { if (of(r) is { } x) b.Append(x); else b.AppendNull(); } return b.Build(pool); }
            IArrowArray Texts(long from, long n, Func<long, string> of) { StringArray.Builder b = new(); for (long r = from; r < from + n; r++) b.Append(of(r)); return b.Build(pool); }
            (string, IArrowArray)[] columns = kind switch
            {
                "i64" or "check" => [("k", Longs(r => r / each))],
                "mixed" => [("k", Longs(r => Key(r)))],
                "i64n" => [("k", Longs(r => r >= rows - rows / 100 ? null : r / each))],
                "f64" => [("k", new DoubleArray.Builder().AppendRange(Enumerable.Range(0, length).Select(i => (double)((first + i) / each))).Build(pool))],
                "str" => [("k", Texts(first, length, r => (r / each).ToString("D11")))],
                "fsb" => [("k", new Apache.Arrow.Arrays.FixedSizeBinaryArray(new ArrayData(new Apache.Arrow.Types.FixedSizeBinaryType(16), length, 0, 0, [ArrowBuffer.Empty,
                    new ArrowBuffer.Builder<byte>().AppendRange(Enumerable.Range(0, length).SelectMany(i => System.Text.Encoding.ASCII.GetBytes(((first + i) / each).ToString("D16")))).Build(pool)])))],
                "strlong" => [("k", Texts(first, length, r => "key-" + (r / each).ToString("D20")))],
                "two" => [("a", Longs(r => r / each / 16)), ("b", Texts(first, length, r => (r / each % 16).ToString("D2")))],
                "dec" => [("k", new Decimal128Array(new ArrayData(new Apache.Arrow.Types.Decimal128Type(38, 0), length, 0, 0, [ArrowBuffer.Empty,
                    new ArrowBuffer.Builder<Int128>().AppendRange(Enumerable.Range(0, length).Select(i => (Int128)((first + i) / each))).Build(pool)])))],
                "dict" => [("k", new DictionaryArray(new Apache.Arrow.Types.DictionaryType(Apache.Arrow.Types.Int32Type.Default, Apache.Arrow.Types.StringType.Default, false),
                    new Int32Array.Builder().AppendRange(Enumerable.Range(0, length).Select(i => (int)((first + i) / each - low))).Build(pool), Texts(low, count, g => g.ToString("D11"))))],
                "dictu" => [("k", new DictionaryArray(new Apache.Arrow.Types.DictionaryType(Apache.Arrow.Types.Int32Type.Default, Apache.Arrow.Types.StringType.Default, false),
                    new Int32Array.Builder().AppendRange(Enumerable.Range(0, length).Select(i => (int)(count - 1 - ((first + i) / each - low)))).Build(pool), Texts(0, count, g => (low + count - 1 - g).ToString("D11"))))],
                _ => throw new ArgumentException($"no kind of key '{kind}': i64, check, i64n, f64, str, strlong, fsb, two, dec, dict, dictu, mixed, file"),
            };
            keys ??= [.. columns.Select(static c => c.Item1)];
            schema ??= new([.. columns.Select(static c => new Field(c.Item1, c.Item2.Data.DataType, true)), new Field("v", Apache.Arrow.Types.Int64Type.Default, true)], null);
            all.Add(new(schema, [.. columns.Select(static c => c.Item2), Longs(static r => r * 7919 % 10007)], length));
        }
        IBatchSource table = kind == "file" ? Kaminari.Inazuma.Files.ParquetBatchSource.Open(Path.Combine(data, "lineitem-sorted.parquet"), declaredOrder: DeclaredOrder.Trust)
            : new MemoryBatchSource("table", schema, all, [.. keys.Select(static k => (k, new Kaminari.Sazanami.Ordering.SortKey()))], kind == "check" ? DeclaredOrder.Check : DeclaredOrder.Trust);
        SourceBinding[] one = [SourceBinding.NewTable(table)];
        LogicalPlan input = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), table.Schema);
        if (kind == "file") { input = P(input, ("k", C("l_orderkey")), ("v", C("l_partkey"))); keys = ["k"]; }
        // FILTER=1: behind a filter that keeps every row, so that the input's stage computes.
        if (Environment.GetEnvironmentVariable("FILTER") == "1") input = LogicalPlan.NewFilter(input, ScalarExpr.NewBinary(BinaryOp.NotEq, ScalarExpr.NewBinary(BinaryOp.Add, C("v"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(1))), C("v")));
        LogicalPlan groups = G(input, [.. keys.Select(C)], ("n", A(AggKind.Len, null)), ("s", A(AggKind.Sum, C("v"))), ("m", A(AggKind.Max, C("v"))));
        LogicalPlan plan = LogicalOptimizer.optimizeComplete(false, false, one, P(groups, ("groups", A(AggKind.Len, null)), ("n", A(AggKind.Sum, C("n"))), ("s", A(AggKind.Sum, C("s"))), ("m", A(AggKind.Sum, C("m")))));
        if (args.Contains("plan")) Console.WriteLine(IrOps.Format(plan));
        foreach (string o in (Environment.GetEnvironmentVariable("T") ?? "1").Split(','))
        {
            (string Name, bool Grouped)[] arms = [("hashed", false), ("as they come", true)];
            arms = [.. arms.Where(a => arm is null ? a.Grouped || Environment.GetEnvironmentVariable("HASHED") == "1" : a.Name.StartsWith(arm))];
            GroupingWatch watch = new();
            EngineOptions asked = new(Threads: int.Parse(o), GroupRows: int.Parse(Environment.GetEnvironmentVariable("GROUPROWS") ?? "65536"), GroupAhead: int.Parse(Environment.GetEnvironmentVariable("AHEAD") ?? "0"), AheadBytes: long.Parse(Environment.GetEnvironmentVariable("ABYTES") ?? "67108864")) { Watch = watch };
            CompiledQuery[] queries = [.. arms.Select(a => CompiledQuery.Create(plan, one, asked with { Group = a.Grouped, Merge = a.Grouped ? null : false }))];
            // Left to itself the engine makes the groups as the rows come: that arm is what it does of its own accord.
            if (CompiledQuery.Create(plan, one, asked).Grouped == 0) throw new InvalidOperationException("left to the engine, the grouping is not done as the rows come");
            string Read(int a)
            {
                using var s = queries[a].Execute(); string said = "";
                while (s.ReadNextRecordBatch() is { } b) using (b) said = string.Join(" ", Enumerable.Range(0, b.ColumnCount).Select(c => b.Column(c) switch { Int64Array x => x.GetValue(0).ToString(), UInt32Array x => x.GetValue(0).ToString(), UInt64Array x => x.GetValue(0).ToString(), var x => x.Data.DataType.Name }));
                if (arms[a].Grouped && queries[a].Grouped == 0) throw new InvalidOperationException($"{arms[a].Name}: the grouping was not done as the rows come");
                return said;
            }
            string[] said = [.. arms.Select((_, a) => Read(a))]; // the run that is dropped
            if (said.Distinct().Count() != 1) throw new InvalidOperationException($"the ways differ: {string.Join(" | ", said)}");
            if (kind == "file") rows = long.Parse(said[0].Split(' ')[1]);
            if (Environment.GetEnvironmentVariable("PERF_CTL") is { } control) File.WriteAllText(control, "enable\n");
            List<double>[] times = [.. arms.Select(static _ => new List<double>())];
            int rounds = arm is null ? 5 : (int)Math.Max(5, seconds / 0.2);
            for (int round = 0; round < rounds; round++)
            {
                for (int a = 0; a < arms.Length; a++) { long t = Stopwatch.GetTimestamp(); Read(a); times[a].Add(Stopwatch.GetElapsedTime(t).TotalSeconds); if (arms.Length > 1) Thread.Sleep(100); }
            }
            if (Environment.GetEnvironmentVariable("PERF_CTL") is { } done) File.WriteAllText(done, "disable\n");
            for (int a = 0; a < arms.Length; a++)
            {
                times[a].Sort(); double m = times[a][times[a].Count / 2];
                Kaminari.Sazanami.Buffers.NativeMemoryLedger.ResetPeak(); long before = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes; Read(a); long peak = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Peak - before;
                string counted = arms[a].Grouped && watch.Bytes is { } bytes ? $"  counted ahead {bytes.Peak / 1048576.0,6:F1} MB (input {(watch.Input?.Peak ?? 0) / 1048576.0:F1})" : "";
                Console.WriteLine($"grp {kind,-8} {rows} rows, {each,4} a key  {arms[a].Name,-12} T{o,-3} {m,7:F3} s {m * 1e9 / rows,6:F2} ns/row  peak {peak / 1048576.0,8:F1} MB  {said[a]}{counted}");
            }
        }
        foreach (RecordBatch batch in all) batch.Dispose();
    }
}
else if (args[1] is "big")
{
    // Tables made as they are read, far larger than memory may hold: ROWS left rows (two a key) joined with half as many right ones (a
    // row a key), a count and a sum of each side; MERGE=1 merged, else hashed. Once, not timed again: run under a small MEM (run.sh).
    long rows = long.Parse(Environment.GetEnvironmentVariable("ROWS") ?? "100000000");
    bool merge = Environment.GetEnvironmentVariable("MERGE") == "1";
    if (Environment.GetEnvironmentVariable("GROUP") is { } each)
    {
        // GROUP=<rows a key>: the rows grouped by k instead (a count, a sum and the greatest value of each group), the groups counted and
        // added up; GROUPED=1: the groups made as the rows come (EngineOptions.Group), else hashed; SORTED=1: the groups sorted by k and
        // read as they are (counted and added up here) instead.
        bool asRowsCome = Environment.GetEnvironmentVariable("GROUPED") == "1", sorted = Environment.GetEnvironmentVariable("SORTED") == "1";
        // HELD=1: the table made first and held in memory, saying its order, and each case run three times, the fastest told (what is
        // timed against Python Polars is `grp`).
        bool held = Environment.GetEnvironmentVariable("HELD") == "1";
        IBatchSource table = new Made("table", rows, int.Parse(each));
        if (held)
        {
            List<RecordBatch> all = [];
            using (IBatchStream made = table.Open([0, 1])) while (made.ReadNextRecordBatch() is { } batch) all.Add(batch);
            table = new MemoryBatchSource("table", all[0].Schema, all, [("k", new Kaminari.Sazanami.Ordering.SortKey())], DeclaredOrder.Trust);
        }
        SourceBinding[] one = [SourceBinding.NewTable(table)];
        LogicalPlan groups = G(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), table.Schema), [C("k")], ("n", A(AggKind.Len, null)), ("s", A(AggKind.Sum, C("v"))), ("m", A(AggKind.Max, C("v"))));
        LogicalPlan grouped = LogicalOptimizer.optimizeComplete(false, false, one,
            sorted ? S(groups, "k") : P(groups, ("groups", A(AggKind.Len, null)), ("n", A(AggKind.Sum, C("n"))), ("s", A(AggKind.Sum, C("s"))), ("m", A(AggKind.Sum, C("m")))));
        foreach (string o in (Environment.GetEnvironmentVariable("T") ?? "16").Split(','))
        {
            CompiledQuery q = CompiledQuery.Create(grouped, one, new(Threads: int.Parse(o), Group: asRowsCome));
            double best = double.MaxValue; long peak = 0; string said = "";
            for (int run = 0; run < (held ? 3 : 1); run++)
            {
            Kaminari.Sazanami.Buffers.NativeMemoryLedger.ResetPeak(); long before = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes;
            var w = Stopwatch.StartNew(); long count = 0, sum = 0;
            using (var s = q.Execute()) while (s.ReadNextRecordBatch() is { } b) using (b)
            {
                if (sorted)
                {
                    count += b.Length;
                    foreach (long? v in (Int64Array)b.Column(0)) sum += v ?? 0;
                    said = $"{count} {sum}";
                }
                else said = string.Join(" ", Enumerable.Range(0, b.ColumnCount).Select(c => b.Column(c) switch { Int64Array a => a.GetValue(0).ToString(), UInt32Array a => a.GetValue(0).ToString(), UInt64Array a => a.GetValue(0).ToString(), Decimal128Array a => a.GetString(0), var a => a.Data.DataType.Name }));
            }
            (best, peak) = (Math.Min(best, w.Elapsed.TotalSeconds), Math.Max(peak, Kaminari.Sazanami.Buffers.NativeMemoryLedger.Peak - before));
            }
            Console.WriteLine($"big: {rows} rows, {each} a key{(held ? ", held" : "")}, grouped {(asRowsCome ? "as the rows come" : "hashed")}{(sorted ? ", sorted" : "")} T{o,-3} {best,7:F2} s  peak {peak / 1048576.0,8:F1} MB  groupings as the rows come: {q.Grouped}  {said}");
        }
        return;
    }
    Made left = new("left", rows, 2), right = new("right", rows / 2, 1);
    SourceBinding[] sources = [SourceBinding.NewTable(left), SourceBinding.NewTable(right)];
    LogicalPlan Scan(int slot, string v) => P(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(slot), left.Schema), ("k", C("k")), (v, C("v")));
    LogicalPlan join = LogicalPlan.NewJoin(Scan(0, "a"), P(Scan(1, "b"), ("rk", C("k")), ("b", C("b"))), ListModule.OfArray([C("k")]), ListModule.OfArray([C("rk")]), JoinKind.Inner, null, JoinKeyCoalescing.Default, false, false);
    LogicalPlan plan = LogicalOptimizer.optimizeComplete(false, false, sources, P(join, ("n", A(AggKind.Len, null)), ("a", A(AggKind.Sum, C("a"))), ("b", A(AggKind.Sum, C("b")))));
    foreach (string o in (Environment.GetEnvironmentVariable("T") ?? "16").Split(','))
    {
        CompiledQuery q = CompiledQuery.Create(plan, sources, new(Threads: int.Parse(o), Merge: merge));
        Kaminari.Sazanami.Buffers.NativeMemoryLedger.ResetPeak(); long before = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes;
        var w = Stopwatch.StartNew(); string said = "";
        using (var s = q.Execute()) while (s.ReadNextRecordBatch() is { } b) using (b) said = string.Join(" ", Enumerable.Range(0, b.ColumnCount).Select(c => b.Column(c) switch { Int64Array a => a.GetValue(0).ToString(), UInt32Array a => a.GetValue(0).ToString(), UInt64Array a => a.GetValue(0).ToString(), Decimal128Array a => a.GetString(0), var a => a.Data.DataType.Name }));
        Console.WriteLine($"big: {rows} x {rows / 2} rows {(merge ? "merged" : "hashed")} T{o,-3} {w.Elapsed.TotalSeconds,7:F2} s  peak {(Kaminari.Sazanami.Buffers.NativeMemoryLedger.Peak - before) / 1048576.0,8:F1} MB  joins merged: {q.Merged}  {said}");
    }
}
#if FACADE
else if (args[1] is "linq")
{
    // The facade (api/Kaminari), as its users get it: ROWS rows held in a list as objects, the rows of a LINQ query over them asked for
    // (ToList): the query compiled (met before: its plan is the compiler's to keep), bound, the objects made batches as the engine reads,
    // run on every thread, the result read back as objects. Beside each, LINQ to Objects over the same list: the same work asked of both.
    int n = int.Parse(Environment.GetEnvironmentVariable("ROWS") ?? "2000000");
    List<Sale> sales = [.. Enumerable.Range(0, n).Select(static i => new Sale(i, i % 1000, i * 7919L % 10007 * 0.25, $"r{i % 7}"))];
    List<Sale> none = [];
    void Time(string name, Func<int> run)
    {
        if (args.Length > 2 && !name.Contains(args[2])) return;
        int rows = 0; var w = Stopwatch.StartNew(); while (w.Elapsed.TotalSeconds < 1.2) rows = run();
        List<double> ts = []; w.Restart(); while (w.Elapsed.TotalSeconds < seconds || ts.Count < 5) { long t = Stopwatch.GetTimestamp(); run(); ts.Add(Stopwatch.GetElapsedTime(t).TotalMilliseconds); }
        ts.Sort(); double m = ts[ts.Count / 2]; Console.WriteLine($"{name,-52} {m,9:F3} ms {m * 1e6 / n,7:F2} ns/row  ({rows} rows out)");
    }
    Time("facade   no rows: compile, bind, run", () => Kaminari.Linq.QueryExtensions.AsQuery(none).Where(static s => s.Key % 16 == 0).Select(static s => new KeyPrice(s.Key, s.Price)).ToList().Count);
    Time("facade   filter 1 of 16, two columns", () => Kaminari.Linq.QueryExtensions.AsQuery(sales).Where(static s => s.Key % 16 == 0).Select(static s => new KeyPrice(s.Key, s.Price)).ToList().Count);
    Time("objects  filter 1 of 16, two columns", () => sales.Where(static s => s.Key % 16 == 0).Select(static s => new KeyPrice(s.Key, s.Price)).ToList().Count);
    Time("facade   every row read back", () => Kaminari.Linq.QueryExtensions.AsQuery(sales).Where(static s => s.Id >= 0).ToList().Count);
    Time("objects  every row read back", () => sales.Where(static s => s.Id >= 0).Select(static s => s with { }).ToList().Count);
    Time("facade   1000 groups, a count and a sum", () => Kaminari.Linq.QueryExtensions.AsQuery(sales).GroupBy(static s => s.Key).Select(static g => new KeySum(g.Key, g.Count(), g.Sum(static s => s.Price))).ToList().Count);
    Time("objects  1000 groups, a count and a sum", () => sales.GroupBy(static s => s.Key).Select(static g => new KeySum(g.Key, g.Count(), g.Sum(static s => s.Price))).ToList().Count);
    Time("facade   sorted by a string, then a number", () => Kaminari.Linq.QueryExtensions.AsQuery(sales).OrderBy(static s => s.Region).ThenByDescending(static s => s.Id).Select(static s => s.Id).ToList().Count);
    Time("objects  sorted by a string, then a number", () => sales.OrderBy(static s => s.Region, StringComparer.Ordinal).ThenByDescending(static s => s.Id).Select(static s => s.Id).ToList().Count);
    Time("facade   the first by a number", () => Kaminari.Linq.QueryExtensions.AsQuery(sales).OrderBy(static s => s.Price).First().Id * 0 + 1);
    Time("facade   the last by a number", () => Kaminari.Linq.QueryExtensions.AsQuery(sales).OrderBy(static s => s.Price).Last().Id * 0 + 1);
    Time("objects  the last by a number", () => sales.OrderBy(static s => s.Price).Last().Id * 0 + 1);
    Time("facade   the last as they come", () => Kaminari.Linq.QueryExtensions.AsQuery(sales).Last().Id * 0 + 1);
    Time("facade   count where", () => Kaminari.Linq.QueryExtensions.AsQuery(sales).Count(static s => s.Key % 16 == 0));
    Time("objects  count where", () => sales.Count(static s => s.Key % 16 == 0));
}
else if (args[1] is "scan")
{
    // Query.Scan<Format> over ROWS rows in four files of each format (written once, as this library writes them), every thread, the files in the page cache:
    // opened anew by every run, as a user's program does.
    int n = int.Parse(Environment.GetEnvironmentVariable("ROWS") ?? "2000000");
    bool wide = Environment.GetEnvironmentVariable("WIDE") == "1"; // the files' whole numbers are longs, the members ints
    string root = Path.Combine(data, $"scan-{n}{(wide ? "-wide" : "")}");
    foreach (string format in (string[])["parquet", "ipc", "orc", "avro", "csv", "json"])
    {
        string folder = Path.Combine(root, format);
        if (!Directory.Exists(folder))
        {
            string made = folder + ".part"; Directory.CreateDirectory(made);
            for (int f = 0; f < 4; f++)
            {
                string file = Path.Combine(made, $"{f}.{format}"); Sale[] sales = [.. Enumerable.Range(f * (n / 4), n / 4).Select(static i => new Sale(i, i % 1000, i * 7919L % 10007 * 0.25, $"r{i % 7}"))];
                if (wide) SaleFiles.Write(format, file, [.. sales.Select(static s => new WideSale(s.Id, s.Key, s.Price, s.Region))]);
                else SaleFiles.Write(format, file, sales);
            }
            Directory.Move(made, folder);
        }
        Kaminari.Query<Sale> Scan() => format switch
        {
            "parquet" => Kaminari.Query.ScanParquet<Sale>(folder), "ipc" => Kaminari.Query.ScanIpc<Sale>(folder), "orc" => Kaminari.Query.ScanOrc<Sale>(folder),
            "avro" => Kaminari.Query.ScanAvro<Sale>(folder), "csv" => Kaminari.Query.ScanCsv<Sale>(folder), _ => Kaminari.Query.ScanJson<Sale>(folder),
        };
        void Time(string name, Func<int> run)
        {
            name = $"{format,-8} {name}";
            if (args.Length > 2 && !name.Contains(args[2])) return;
            int rows = 0; var w = Stopwatch.StartNew(); while (w.Elapsed.TotalSeconds < 1.2) rows = run();
            List<double> ts = []; w.Restart(); while (w.Elapsed.TotalSeconds < seconds || ts.Count < 5) { long t = Stopwatch.GetTimestamp(); run(); ts.Add(Stopwatch.GetElapsedTime(t).TotalMilliseconds); }
            ts.Sort(); double m = ts[ts.Count / 2]; Console.WriteLine($"{name,-52} {m,9:F3} ms {m * 1e6 / n,7:F2} ns/row  ({rows} rows out)");
        }
        Time("opened", () => Scan().Expression is null ? 0 : 1);
        Time("the first ten", () => Scan().Take(10).ToList().Count);
        Time("the last by the file's order", () => Scan().Last().Id * 0 + 1);
        Time("count", () => Scan().Count() * 0 + 1);
        Time("filter 1 of 16, two columns", () => Scan().Where(static s => s.Key % 16 == 0).Select(static s => new KeyPrice(s.Key, s.Price)).ToList().Count);
        Time("filter 1 of 1000, all columns", () => Scan().Where(static s => s.Key == 7).ToList().Count);
        Time("1000 groups, a count and a sum", () => Scan().GroupBy(static s => s.Key).Select(static g => new KeySum(g.Key, g.Count(), g.Sum(static s => s.Price))).ToList().Count);
        Time("joined with 1000 of its rows", () => Scan().Join(Scan().Where(static s => s.Id < 1000), static s => s.Id, static s => s.Id, static (a, b) => new { a.Id, b.Price }).ToList().Count);
        Time("1000 of its rows joined with all", () => Scan().Where(static s => s.Id < 1000).Join(Scan(), static s => s.Id, static s => s.Id, static (a, b) => new { a.Id, b.Price }).ToList().Count);
        string small = Path.Combine(root, $"small.{format}");
        if (!File.Exists(small)) SaleFiles.Write(format, small, [.. Enumerable.Range(0, 1000).Select(static i => new Sale(i * 1999, i, i, "s"))]);
        Kaminari.Query<Sale> Small() => format switch
        {
            "parquet" => Kaminari.Query.ScanParquet<Sale>(small), "ipc" => Kaminari.Query.ScanIpc<Sale>(small), "orc" => Kaminari.Query.ScanOrc<Sale>(small),
            "avro" => Kaminari.Query.ScanAvro<Sale>(small), "csv" => Kaminari.Query.ScanCsv<Sale>(small), _ => Kaminari.Query.ScanJson<Sale>(small),
        };
        Time("all joined with a file of 1000", () => Scan().Join(Small(), static s => s.Id, static s => s.Id, static (a, b) => new { a.Id, b.Price }).ToList().Count);
        Time("a file of 1000 joined with all", () => Small().Join(Scan(), static s => s.Id, static s => s.Id, static (a, b) => new { a.Id, b.Price }).ToList().Count);
        Time("1000 rows past three quarters", () => Scan().Skip(n / 4 * 3 + 100).Take(1000).ToList().Count);
        Time("the last 1000", () => Scan().TakeLast(1000).ToList().Count);
        Time("the first ten of 1 of 1000", () => Scan().Where(static s => s.Key == 7).Take(10).ToList().Count);
        Time("the last ten of 1 of 1000", () => Scan().Where(static s => s.Key == 7).TakeLast(10).ToList().Count);
        Time("every row, turned round", () => Scan().Reverse().Select(static s => s.Key).ToList().Count);
        // The rows' order said by the caller, beside the same queries that sort them.
        static IOrderedQueryable<Sale> ById(IQueryable<Sale> rows) => rows.OrderBy(static s => s.Id);
        Kaminari.Query<Sale> Said() => format switch
        {
            "parquet" => Kaminari.Query.ScanParquet<Sale>(folder, sortedBy: ById), "ipc" => Kaminari.Query.ScanIpc<Sale>(folder, sortedBy: ById), "orc" => Kaminari.Query.ScanOrc<Sale>(folder, sortedBy: ById),
            "avro" => Kaminari.Query.ScanAvro<Sale>(folder, sortedBy: ById), "csv" => Kaminari.Query.ScanCsv<Sale>(folder, sortedBy: ById), _ => Kaminari.Query.ScanJson<Sale>(folder, sortedBy: ById),
        };
        foreach (var (how, rows) in ((string, Func<Kaminari.Query<Sale>>)[])[("sorted", Scan), ("order said", Said)])
        {
            Time($"{how}: the ten last by id", () => rows().OrderByDescending(static s => s.Id).Take(10).ToList().Count);
            Time($"{how}: every price by id", () => rows().OrderBy(static s => s.Id).Select(static s => s.Price).ToList().Count);
            Time($"{how}: a group an id", () => rows().GroupBy(static s => s.Id).Select(static g => new KeySum(g.Key, g.Count(), g.Sum(static s => s.Price))).Count(static g => g.Sum > 100));
            Time($"{how}: joined with itself by id", () => rows().Join(rows(), static s => s.Id, static s => s.Id, static (a, b) => new { a.Id, b.Price }).Count(static x => x.Price > 100));
        }
    }
}
#endif
else if (args[1] is "nest") Nest.Run(data, args);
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
        // The value of the row chosen by a key, of the rows a condition holds for; all the values of a group, some of them in an order.
        ScalarExpr few = B(BinaryOp.Lt, C("sel"), L(LiteralValue.NewInt64(50)));
        ScalarExpr Where(ScalarExpr value) => Call(ScalarFunction.Filter, LogicalType.Unknown, value, few);
        ScalarExpr By(ScalarExpr value) => ScalarExpr.NewSortBy(value, ListModule.OfArray([new SortOrder(C("d1"), false, false)]));
        Case($"first in the order of d1 by {k}: i1", G(scan, [C(k)], ("f", A(AggKind.First, By(C("i1"))))), src, n);
        Case($"first where by {k}: i1", G(scan, [C(k)], ("f", A(AggKind.First, Where(C("i1"))))), src, n);
        Case($"distinct count where by {k}: n1", G(scan, [C(k)], ("f", ScalarExpr.NewAggregation(AggKind.Count, FSharpOption<ScalarExpr>.Some(Where(C("n1"))), true))), src, n);
        Case($"list by {k}: i1", G(scan, [C(k)], ("f", A(AggKind.List, C("i1")))), src, n);
        Case($"list in the order of d1, first 3, by {k}: i1", G(scan, [C(k)], ("f", Call(ScalarFunction.Implode, LogicalType.Unknown, ScalarExpr.NewSlice(By(C("i1")), 0, 3), L(LiteralValue.NewBool(true))))), src, n);
        // How many items of each list are above a number, and above a value of the list's row.
        LogicalPlan listed = G(scan, [C(k)], ("f", A(AggKind.List, C("i1"))), ("m", A(AggKind.Min, C("i1"))));
        foreach (var (than, bound) in ((string, ScalarExpr)[])[("a number", L(LiteralValue.NewInt64(1000))), ("the row's", C("m"))])
            Case($"items above {than}, lists by {k}: i1", P(listed, ("x", Call(ScalarFunction.ListAny, LogicalTypes.Boolean, C("f"), B(BinaryOp.Lt, C(""), bound)))), src, n);
        Case($"median where by {k}: d1", G(scan, [C(k)], ("f", A(AggKind.Median, ScalarExpr.NewConditional(few, C("d1"), L(LiteralValue.NewNull(LogicalTypes.Float64)))))), src, n);
    }
    // Rows kept because two parts of a plan read them: once all of them, and half of them.
    foreach (var (name, columns) in ((string, string[])[])[("few numbers", ["sel", "i1", "d1"]), ("nine numbers", [.. src.Schema.Fields.Where(f => f.Name[0] != 's' || f.Name == "sel").Select(f => f.Name)]), ("strings", ["sel", "s0", "s2"])])
    {
        foreach (int most in (int[])[98, 49])
        {
            LogicalPlan kept = LogicalPlan.NewShared(1, P(LogicalPlan.NewFilter(scan, B(BinaryOp.LtEq, C("sel"), L(LiteralValue.NewInt64(most)))), [.. columns.Select(c => (c, C(c)))]));
            string last = columns[^1];
            Case($"read twice, {most + 1} %: {name}", LogicalPlan.NewUnion(P(kept, ("n", A(AggKind.Count, C(last))), ("x", A(AggKind.Max, C(columns[1])))), P(kept, ("n", A(AggKind.Count, C(columns[1]))), ("x", A(AggKind.Min, C(columns[1])))), true), src, n);
        }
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
                yield return string.Join('\t', Enumerable.Range(0, b.ColumnCount).Select(c => b.Column(c).IsNull(i) ? "NULL" : b.Column(c) switch { StringViewArray a => a.GetString(i), Decimal128Array a => a.GetString(i), DoubleArray a => a.GetValue(i)!.Value.ToString("R", System.Globalization.CultureInfo.InvariantCulture), UInt32Array a => $"{a.GetValue(i)}", Int32Array a => $"{a.GetValue(i)}", Int64Array a => $"{a.GetValue(i)}", Date32Array a => a.GetDateOnly(i)!.Value.ToString("yyyy-MM-dd"), BooleanArray a => a.GetValue(i) == true ? "true" : "false", TimestampArray a => a.GetTimestamp(i)!.Value.UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss.ffffff"), StringArray a => a.GetString(i), FloatArray a => a.GetValue(i)!.Value.ToString("R", System.Globalization.CultureInfo.InvariantCulture), Int8Array a => $"{a.GetValue(i)}", Int16Array a => $"{a.GetValue(i)}", UInt64Array a => $"{a.GetValue(i)}", var a => a.Data.DataType.Name }));
}

delegate int SnappyDecoder(ReadOnlySpan<byte> source, Span<byte> destination);

// The engine as the SQL front end sees it: it finds no repeated subplans itself.
sealed class Backend : IQueryBackend
{
    public static readonly Backend Instance = new();
    public bool SupportsAssertions => true;
    public bool RunsWindowFrames => true;
    public bool ChecksSourceOrder => true;
    public bool CountsDistinctByGrouping => true;
    public bool IsRegexPatternSupported(string pattern) => true;
    public bool IsDateTextSupported(string format, string culture) => true;
    public bool SharesRepeatedSubplanItself(LogicalPlan subplan) => false;
    public bool RepeatsSubplans => true;
    public bool GroupsFasterByNumbers => true;
    public bool CallsBack => false;
    public bool HasEnumType => false;
    public bool IsEngineType(Type declaring) => false;
    public FSharpOption<ILogicalTableSource> TryBindExternalSource(object value) => null;
    public Exception CreatePushdownFailure(string stage, string expressionText, string unsupportedFeature) => new NotSupportedException(unsupportedFeature);
}

/// <summary>A table of (k, v) made as it is read, in the order of k: <paramref name="each"/> rows of every key from 0 on, v the row's number scrambled (a greatest value that is not the last one).</summary>
sealed class Made(string name, long rows, int each) : IBatchSource, ISourceStatistics, ISourceOrdering
{
    private static readonly Schema s_schema = new([new Field("k", Apache.Arrow.Types.Int64Type.Default, true), new Field("v", Apache.Arrow.Types.Int64Type.Default, true)], null);

    public string Name => name;

    public LogicalSchema Schema { get; } = new(ListModule.OfSeq(s_schema.FieldsList.Select(static f => new LogicalField(f.Name, LogicalType.NewArrow(f.DataType), f.IsNullable))));

    public FSharpOption<long> EstimatedRows => FSharpOption<long>.Some(rows);

    public FSharpList<ColumnOrder> RowOrder => ListModule.OfArray([new ColumnOrder("k", false, FSharpValueOption<bool>.Some(true))]);

    public IBatchStream Open(IReadOnlyList<int> columns) => new Batches(new Schema([.. columns.Select(static c => s_schema.FieldsList[c])], null), [.. columns], rows, each);

    private sealed class Batches(Schema schema, int[] columns, long rows, int each) : IBatchStream
    {
        private long _next;

        public Schema Schema => schema;

        public ValueTask<RecordBatch> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => new(ReadNextRecordBatch(cancellationToken));

        public RecordBatch ReadNextRecordBatch(CancellationToken cancellationToken = default)
        {
            if (_next >= rows) return null;
            int length = (int)Math.Min(65536, rows - _next);
            var arrays = new IArrowArray[columns.Length];
            for (int c = 0; c < arrays.Length; c++)
            {
                Int64Array.Builder values = new();
                values.Reserve(length);
                for (long row = _next; row < _next + length; row++) values.Append(columns[c] == 0 ? row / each : row * 7919 % 10007);
                arrays[c] = values.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance);
            }
            _next += length;
            return new(schema, arrays, length);
        }

        public void Dispose() { }
    }
}

#if FACADE
public sealed record Sale(int Id, int Key, double Price, string Region);
public sealed record WideSale(long Id, long Key, double Price, string Region);
public sealed record KeyPrice(int Key, double Price);
public sealed record KeySum(int Key, int Count, double Sum);

internal static class SaleFiles
{
    public static void Write<T>(string format, string path, T[] rows)
    {
        switch (format)
        {
            case "parquet": { using var w = ParquetWriter<T>.Create(path); w.WriteRows(rows); break; }
            case "csv": { using var w = Kaminari.Seseragi.Files.Csv.CsvWriter<T>.Create(path); w.WriteRows(rows); break; }
            case "json": { using var w = Kaminari.Seseragi.Files.Json.JsonWriter<T>.Create(path); w.WriteRows(rows); break; }
            case "ipc": { using var w = Kaminari.Seseragi.Files.Ipc.IpcWriter<T>.Create(path); w.WriteRows(rows); break; }
            case "avro": { using var w = Kaminari.Seseragi.Files.Avro.AvroWriter<T>.Create(path); w.WriteRows(rows); break; }
            default:
            {
                using Kaminari.Sazanami.Data.Building.ArrowRowBuilder<T> builder = new(); builder.AppendRange(rows);
                using RecordBatch batch = builder.ExportBatch(); using FileStream file = File.Create(path);
                using var w = Kaminari.Seseragi.Files.Orc.OrcWriter.Create(file, batch.Schema); w.Write(batch); w.Complete();
                break;
            }
        }
    }
}
#endif
