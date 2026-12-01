using Polars.CSharp;
using Polars.NET.Core.Config;
using Polars.NET.Core.Wrappers;
using static Polars.CSharp.Polars;
using Pl = Polars.CSharp.Polars;

namespace Polars.Config.Tests;

/// <summary>
/// The streaming engine's memory budget: half the memory the process may use unless set (Polars' 0.8 assumes Polars alone
/// on jemalloc), kept out of a saved state, restored by RestoreDefaults; the budget in megabytes as Python's
/// <c>Config.set_memory_budget</c>; and a sort whose data passes the budget spills (the native library counts its
/// allocations) and still sorts.
/// </summary>
public class OutOfCoreTests
{
    private sealed record Row(long id, int x);

    [Fact]
    public void The_default_is_applied_when_the_library_loads_and_the_native_library_counts_on_the_system_allocator()
    {
        Pl.Config.RestoreDefaults();
        try
        {
            // Another fraction on the native side only, as before the library's initializer ran: it puts the default back.
            PolarsWrapper.SetNativeEnvVar("POLARS_OOC_MEMORY_BUDGET_FRACTION", "0.9");
            PolarsWrapper.ReloadEnvVar("POLARS_OOC_MEMORY_BUDGET_FRACTION");
            CoreConfig.DefaultOOCMemoryBudgetApplied = false;
            Assert.Equal(0.9, CoreConfig.OOCMemoryBudgetFraction);
            CoreConfig.ImportLegacyEnvironment();
            Assert.Equal(0.5, CoreConfig.OOCMemoryBudgetFraction);
        }
        finally
        {
            Pl.Config.RestoreDefaults();
        }
        // polars-ooc's default feature puts jemalloc under the counting allocator: memory the library allocates would be
        // freed by the other allocator elsewhere (it crashed). The library must carry no jemalloc.
        string library = Directory.EnumerateFiles(AppContext.BaseDirectory, "*native_shim*").First(static f => f.EndsWith(".so", StringComparison.Ordinal)
            || f.EndsWith(".dll", StringComparison.Ordinal) || f.EndsWith(".dylib", StringComparison.Ordinal));
        Assert.Equal(-1, File.ReadAllBytes(library).AsSpan().IndexOf("jemalloc"u8));
    }

    [Fact]
    public void The_budget_is_half_the_memory_unless_set_and_a_saved_state_holds_only_what_was_set()
    {
        Pl.Config.RestoreDefaults();
        try
        {
            Assert.Equal(CoreConfig.DefaultOOCMemoryBudgetFraction, CoreConfig.OOCMemoryBudgetFraction);
            Assert.Equal(0.5, CoreConfig.DefaultOOCMemoryBudgetFraction);
            Assert.Null(Pl.Config["POLARS_OOC_MEMORY_BUDGET_FRACTION"]);
            Assert.DoesNotContain("POLARS_OOC_MEMORY_BUDGET_FRACTION", Pl.Config.Save(ifSet: true));
            // Set, then unset: the default again (not Polars' 0.8).
            Pl.Config["POLARS_OOC_MEMORY_BUDGET_FRACTION"] = "0.7";
            Assert.Equal(0.7, CoreConfig.OOCMemoryBudgetFraction);
            Assert.Contains("POLARS_OOC_MEMORY_BUDGET_FRACTION", Pl.Config.Save(ifSet: true));
            Pl.Config["POLARS_OOC_MEMORY_BUDGET_FRACTION"] = null;
            Assert.Equal(0.5, CoreConfig.OOCMemoryBudgetFraction);
            Pl.Config["POLARS_OOC_MEMORY_BUDGET_FRACTION"] = "0.6";
            Pl.Config.RestoreDefaults();
            Assert.Equal(0.5, CoreConfig.OOCMemoryBudgetFraction);

            Pl.Config.SetMemoryBudget(1500);
            Assert.Equal("1500", Pl.Config["POLARS_OOC_MEMORY_BUDGET_MB"]);
            Assert.Equal(1500UL, CoreConfig.OOCMemoryBudgetMB);
            string saved = Pl.Config.Save(ifSet: true);
            Assert.Contains("POLARS_OOC_MEMORY_BUDGET_MB", saved);
            Pl.Config.RestoreDefaults();
            Assert.Null(Pl.Config["POLARS_OOC_MEMORY_BUDGET_MB"]);
            Assert.Equal(0.5, CoreConfig.OOCMemoryBudgetFraction);
            Pl.Config.Load(saved);
            Assert.Equal("1500", Pl.Config["POLARS_OOC_MEMORY_BUDGET_MB"]);
            Pl.Config.SetMemoryBudget(null);
            Assert.Null(Pl.Config["POLARS_OOC_MEMORY_BUDGET_MB"]);
        }
        finally
        {
            Pl.Config.RestoreDefaults();
        }
    }

    /// <summary>
    /// The spill directory of this test process: one for the process, kept to its end (Polars makes its per-process
    /// directory under it on the first spill and keeps using that: a directory changed or removed later makes spills fail).
    /// </summary>
    private static readonly string SpillDir = SpillDirectory();

    private static string SpillDirectory()
    {
        string dir = Directory.CreateTempSubdirectory("polars-ooc-").FullName;
        AppDomain.CurrentDomain.ProcessExit += (_, _) =>
        {
            try
            {
                Directory.Delete(dir, recursive: true);
            }
            catch (IOException)
            {
            }
        };
        return dir;
    }

    /// <summary>Runs <paramref name="query"/> with every allocation counted against a zero budget (as Python Polars' own spill
    /// tests), and counts the spill files made meanwhile.</summary>
    private static int Spills(Action query)
    {
        Pl.Config.RestoreDefaults();
        int created = 0;
        using var watcher = new FileSystemWatcher(SpillDir) { IncludeSubdirectories = true, EnableRaisingEvents = true };
        watcher.Created += (_, e) => { if (e.Name?.EndsWith(".ipc", StringComparison.Ordinal) == true) Interlocked.Increment(ref created); };
        try
        {
            // Each thread counts its allocations past a drift of 4 MB otherwise: these few megabytes would go unseen.
            Pl.Config.SetMemoryBudget(0).SetEngineAffinity(Engine.Streaming);
            Pl.Config["POLARS_OOC_SPILL_DIR"] = SpillDir;
            Pl.Config["POLARS_OOC_SPILL_MIN_BYTES"] = "1";
            Pl.Config["POLARS_OOC_DRIFT_THRESHOLD"] = "0";
            query();
        }
        finally
        {
            Pl.Config.RestoreDefaults();
        }
        // The watcher's events come on its own thread: wait a little for the first.
        for (int waited = 0; Volatile.Read(ref created) == 0 && waited < 2000; waited += 20) Thread.Sleep(20);
        return Volatile.Read(ref created);
    }

    [Fact]
    public void Group_bys_and_joins_whose_data_passes_the_budget_spill_and_still_compute()
    {
        Row[] rows = [.. Enumerable.Range(0, 2_000_000).Select(static i => new Row(i, i % 300_000))];
        string file = Path.Combine(SpillDir, "rows.parquet");
        using (DataFrame df = DataFrame.From(rows)) df.WriteParquet(file);
        Assert.True(Spills(() =>
        {
            using LazyFrame grouped = LazyFrame.ScanParquet(file).GroupBy(Col("x")).Agg(Col("id").Sum().Alias("s"));
            using DataFrame result = grouped.Collect();
            Assert.Equal(300_000, result.Height);
            Assert.Equal(rows.Sum(static r => r.id), result["s"].ToArray<long>().Sum());
        }) > 0, "the group-by spilled nothing");
        Assert.True(Spills(() =>
        {
            using LazyFrame joined = LazyFrame.ScanParquet(file).Join(LazyFrame.ScanParquet(file).Select(Col("id"), Col("x").Alias("y")), Col("id"), Col("id"), JoinType.Inner);
            using DataFrame result = joined.Collect();
            Assert.Equal(2_000_000, result.Height);
            Assert.Equal(result["x"].ToArray<int>().Order(), result["y"].ToArray<int>().Order());
        }) > 0, "the join spilled nothing");
    }

    [Fact]
    public void A_sort_whose_data_passes_the_budget_spills_and_still_sorts()
    {
        var random = new Random(5);
        Row[] rows = [.. Enumerable.Range(0, 1_000_000).Select(i => new Row(i, random.Next()))];
        Assert.True(Spills(() =>
        {
            using DataFrame df = DataFrame.From(rows);
            using LazyFrame sorted = df.Lazy().Sort(Col("x"), descending: true);
            using DataFrame result = sorted.Collect();
            Assert.Equal(rows.Select(static r => r.x).OrderDescending(), result["x"].ToArray<int>());
        }) > 0, "the sort spilled nothing");
    }
}
