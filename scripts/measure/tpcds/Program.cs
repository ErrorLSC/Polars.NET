using System.Diagnostics;
using System.Globalization;
using Kaminari;
using Kaminari.Samidare;
using Kaminari.Sql;
using Polars.Tpcds;

// TPC-DS on the managed engine: each query in LINQ, as the tests have it, beside DuckDB's text of it in SQL, over the same files.
//   rows  [Q1,Q2]    the rows of both against DuckDB's
//   time  [Q1,Q2]    both timed, in turn, planned anew by every run (SECS a query, 3)
//   plan  [Q1,Q2]    both plans written to OUT, a file each
// ONLY=linq|sql: `time` runs that one alone (to profile it).
// TPCDS_DATA: the folder of the tables; TPCDS_TEXTS that of the texts.

string mode = args.Length > 0 ? args[0] : "time";
TpcdsCase[] cases = args.Length > 1 ? [.. args[1].Split(',').Select(TpcdsCatalog.Get)] : [.. TpcdsCatalog.All];
string texts = Environment.GetEnvironmentVariable("TPCDS_TEXTS")!;
double seconds = double.Parse(Environment.GetEnvironmentVariable("SECS") ?? "3", CultureInfo.InvariantCulture);
SqlCatalog catalog = new();
foreach (string path in Directory.GetFiles(TpcdsData.DataDir, "*.parquet")) catalog.Add(Path.GetFileNameWithoutExtension(path), Query.ScanParquet(path));
string? only = Environment.GetEnvironmentVariable("ONLY");
double logs = 0;
double linqTotal = 0, sqlTotal = 0;
int timed = 0;
foreach (TpcdsCase query in cases)
{
    string text = File.ReadAllText(Path.Combine(texts, $"q{int.Parse(query.Name[1..], CultureInfo.InvariantCulture):00}.sql"));
    try
    {
        switch (mode)
        {
            case "rows":
            {
                using var duck = TpcdsVerification.OpenDuckDb();
                string? linq = TpcdsVerification.FindDifference(TpcdsVerification.Rows(duck, query.Sql()), query.Run());
                Console.WriteLine($"{query.Name}: {linq ?? "ok"}");
                break;
            }
            case "plan":
            {
                string folder = Environment.GetEnvironmentVariable("OUT")!;
                File.WriteAllText(Path.Combine(folder, $"{query.Name}.linq.txt"), query.Plan());
                Query sql = catalog.Query(text);
                File.WriteAllText(Path.Combine(folder, $"{query.Name}.sql.txt"), Kaminari.Samidare.IR.LogicalPlanOps.formatPlan(SqlFrontend.Optimize(sql.Table, EngineBackend.Instance).Item1));
                break;
            }
            default:
            {
                List<double> linq = [], sql = [];
                Stopwatch all = Stopwatch.StartNew();
                while (all.Elapsed.TotalSeconds < seconds || linq.Count < 5)
                {
                    linq.Add(only == "sql" ? 1 : Timed(() => query.Drain()));
                    sql.Add(only == "linq" ? 1 : Timed(() => Drain(catalog.Query(text))));
                }
                (double l, double s) = (Best(linq), Best(sql));
                Console.WriteLine($"{query.Name,-5} linq {l,8:F1} ms   sql {s,8:F1} ms   {l / s:F2}");
                (linqTotal, sqlTotal, logs, timed) = (linqTotal + l, sqlTotal + s, logs + Math.Log(l / s), timed + 1);
                break;
            }
        }
    }
    catch (Exception e)
    {
        Console.WriteLine($"{query.Name}: {e.GetType().Name}: {e.Message.ReplaceLineEndings(" ")[..Math.Min(e.Message.Length, 400)]}");
    }
}
if (timed > 0) Console.WriteLine($"all {timed}: linq {linqTotal:F0} ms, sql {sqlTotal:F0} ms, geomean {Math.Exp(logs / timed):F3}");

// The median of the faster half: what the others wait for is not theirs.
static double Best(List<double> times)
{
    times.Sort();
    return times[times.Count / 4];
}

static double Timed(Action run)
{
    long from = Stopwatch.GetTimestamp();
    run();
    return Stopwatch.GetElapsedTime(from).TotalMilliseconds;
}

static void Drain(Query query)
{
    using System.Data.Common.DbDataReader rows = query.ToDataReader();
    while (rows.Read()) { }
}
