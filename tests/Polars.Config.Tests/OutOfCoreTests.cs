using Kaminari.Sazanami.Buffers;
using Polars.CSharp;
using Polars.NET.Core.Config;
using Polars.NET.Core.Native;
using Polars.NET.Core.Wrappers;
using static Polars.CSharp.Polars;
using Pl = Polars.CSharp.Polars;

namespace Polars.Config.Tests;

/// <summary>
/// The streaming engine's memory budget: half the memory the process may use unless set (Polars' 0.8 assumes Polars alone
/// on jemalloc), kept out of a saved state, restored by RestoreDefaults; the budget in megabytes as Python's
/// <c>Config.set_memory_budget</c>; and a sort whose data passes the budget spills (the native library counts its
/// allocations) and still sorts. The native memory of Polars.NET's own data (its buffer pool) is mirrored into the
/// engine's accounting, which counts only its own allocations: frames built here and batches of managed readers count too.
/// </summary>
public class OutOfCoreTests : IClassFixture<OutOfCoreTests.Spill>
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
    // One directory for all the class's tests (the engine keeps to the one it first spilled into): made before the first, gone
    // after the last.
    private static readonly string SpillDir = Path.Combine(Path.GetTempPath(), $"polars-ooc-{Path.GetRandomFileName()}");

    /// <summary>The spill directory, for as long as the class's tests run.</summary>
    public sealed class Spill : IDisposable
    {
        public Spill() => Directory.CreateDirectory(SpillDir);

        public void Dispose()
        {
            try
            {
                Directory.Delete(SpillDir, recursive: true);
            }
            catch (IOException)
            {
            }
        }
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

    private const long Chunk = NativeMemoryLedger.Granularity;

    /// <summary>Lets go of what earlier tests left to finalizers, so that the ledger holds still.</summary>
    private static void Quiet()
    {
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
    }

    [Fact]
    public void A_frame_built_here_is_reserved_in_the_engine_while_it_lives()
    {
        Pl.Config.RestoreDefaults();
        Quiet();
        long before = NativeMemoryLedger.Bytes;
        Row[] rows = [.. Enumerable.Range(0, 4_000_000).Select(static i => new Row(i, i % 1000))];
        using (DataFrame df = DataFrame.From(rows))
        {
            // The frame's columns stay in the pool (the engine took them zero-copy), and the engine counts them.
            long now = NativeMemoryLedger.Bytes;
            Assert.True(now - before >= rows.Length * 12L, $"the ledger grew by {now - before} bytes");
            Assert.InRange(EngineMemoryMirror.Reserved, now - 2 * Chunk, now + Chunk);
            Assert.Equal(rows.Length, df.Height);
        }
        Quiet();
        // Freed with the frame: the reservations go with it.
        Assert.Equal(before, NativeMemoryLedger.Bytes);
        Assert.True(EngineMemoryMirror.Reserved <= NativeMemoryLedger.Bytes + Chunk,
            $"{EngineMemoryMirror.Reserved} bytes reserved for {NativeMemoryLedger.Bytes} held");
    }

    [Fact]
    public void Data_of_the_engine_handed_out_here_is_not_counted_again()
    {
        Pl.Config.RestoreDefaults();
        Row[] rows = [.. Enumerable.Range(0, 2_000_000).Select(static i => new Row(i, i % 1000))];
        string file = Path.Combine(SpillDir, "engine.parquet");
        using (DataFrame df = DataFrame.From(rows)) df.WriteParquet(file);
        using DataFrame read = DataFrame.ReadParquet(file); // the engine's own memory, counted by its allocator
        Quiet();
        long before = NativeMemoryLedger.Bytes;
        using Apache.Arrow.RecordBatch batch = read.ToArrow();
        Assert.Equal(rows.Length, batch.Length);
        Assert.True(NativeMemoryLedger.Bytes - before < Chunk, $"the ledger grew by {NativeMemoryLedger.Bytes - before} bytes");
    }

    [Fact]
    public void A_sort_of_rows_read_here_spills_and_still_sorts_and_the_reservations_follow_the_memory_held()
    {
        var random = new Random(7);
        Row[] rows = [.. Enumerable.Range(0, 2_000_000).Select(i => new Row(i, random.Next()))];
        // The rows come through the engine's I/O plugin bridge (batches built here, taken zero-copy): the engine spills
        // them while it waits for room at the bridge.
        Assert.True(Spills(() =>
        {
            using LazyFrame sorted = LazyFrame.ScanEnumerable(rows).Sort(Col("x"), descending: true);
            using DataFrame result = sorted.Collect();
            Assert.Equal(rows.Select(static r => r.x).OrderDescending(), result["x"].ToArray<int>());
        }) > 0, "the sort spilled nothing");
        Quiet();
        // Memory of ours freed while the engine spilled to make room gives its reservations back.
        Assert.True(EngineMemoryMirror.Reserved <= NativeMemoryLedger.Bytes + Chunk,
            $"{EngineMemoryMirror.Reserved} bytes reserved for {NativeMemoryLedger.Bytes} held");
    }

    [Fact]
    public void A_udf_that_builds_series_on_the_engine_threads_while_the_engine_spills_completes()
    {
        var random = new Random(9);
        Row[] rows = [.. Enumerable.Range(0, 2_000_000).Select(i => new Row(i, random.Next(1_000_000)))];
        // Each batch the function gets is a safe point on an engine thread, and so is each series it builds.
        Assert.True(Spills(() =>
        {
            using LazyFrame query = LazyFrame.ScanEnumerable(rows)
                .WithColumns(Col("x").MapBatches(static s => Series.From<long>("x", [.. s.ToArray<int>().Select(static v => (long)v * 2)]), DataType.Int64).Alias("y"))
                .Sort(Col("y"));
            using DataFrame result = query.Collect();
            Assert.Equal(rows.Select(static r => (long)r.x * 2).Order(), result["y"].ToArray<long>());
        }) > 0, "nothing spilled");
    }

    [Fact]
    public void Rows_read_here_and_kept_by_the_engine_are_reserved()
    {
        Pl.Config.RestoreDefaults();
        Quiet();
        long before = NativeMemoryLedger.Bytes;
        Row[] rows = [.. Enumerable.Range(0, 4_000_000).Select(static i => new Row(i, i % 1000))];
        // The batches come through the I/O plugin bridge: the engine takes each at a safe point, and keeps them.
        using LazyFrame scan = LazyFrame.ScanEnumerable(rows);
        using DataFrame result = scan.Collect();
        long now = NativeMemoryLedger.Bytes;
        Assert.True(now - before >= rows.Length * 12L, $"the ledger grew by {now - before} bytes");
        Assert.InRange(EngineMemoryMirror.Reserved, now - 2 * Chunk, now + Chunk);
        Assert.Equal(rows.Length, result.Height);
    }

    [Fact]
    public async Task Memory_held_here_is_reserved_at_the_next_safe_point_only()
    {
        Pl.Config.RestoreDefaults();
        using DataFrame df = DataFrame.From<Row>([new(1, 2), new(3, 4)]);
        using LazyFrame query = df.Lazy();
        Quiet();
        long reserved = EngineMemoryMirror.Reserved;
        nint block = Alloc(64L << 20);
        try
        {
            // Allocating never waits: the engine hears of the memory at the next safe point, here taking a batch.
            Assert.True(EngineMemoryMirror.Reserved - reserved < Chunk, "reserved while allocating");
            int batches = 0;
            await foreach (DataFrame batch in query.CollectBatchesAsync(engine: Engine.Streaming))
            {
                using (batch)
                {
                    long now = NativeMemoryLedger.Bytes;
                    Assert.True(now >= 64L << 20);
                    Assert.InRange(EngineMemoryMirror.Reserved, now - 2 * Chunk, now + Chunk);
                    batches++;
                }
            }
            Assert.True(batches > 0);
        }
        finally
        {
            Free(block);
        }

        static unsafe nint Alloc(long bytes) => (nint)NativeMemoryPool.Alloc(bytes);
        static unsafe void Free(nint block) => NativeMemoryPool.Free((void*)block);
    }

    [Fact]
    public void A_series_built_here_is_reserved_in_the_engine_while_it_lives()
    {
        Pl.Config.RestoreDefaults();
        Quiet();
        long before = NativeMemoryLedger.Bytes;
        // Records go through the column builder (a struct column in the pool, imported zero-copy); primitives are copied.
        Row[] values = [.. Enumerable.Range(0, 4_000_000).Select(static i => new Row(i, i % 1000))];
        using Series series = Series.From("v", values);
        long now = NativeMemoryLedger.Bytes;
        Assert.True(now - before >= values.Length * 12L, $"the ledger grew by {now - before} bytes");
        Assert.InRange(EngineMemoryMirror.Reserved, now - 2 * Chunk, now + Chunk);
        Assert.Equal(values.Length, series.Length);
    }

    [Fact]
    public void The_reservations_never_grow_where_the_caller_may_not_wait_and_settle_on_what_is_held_after_a_grow()
    {
        Pl.Config.RestoreDefaults();
        Quiet();
        long held = NativeMemoryLedger.Bytes;
        var mirror = new EngineMemoryMirror();
        mirror.Fell(held);
        long reserved = EngineMemoryMirror.Reserved;
        Assert.InRange(reserved, held - Chunk, held);
        // Told of a fall to more than it reserves (a frees racing a grow): it does not grow there, where it must not wait.
        Assert.Equal(reserved, mirror.Fell(held + 16 * Chunk));
        Assert.Equal(reserved, EngineMemoryMirror.Reserved);
        // Told of a rise to more than is held when it is done (memory freed while the engine spilled to make room): it
        // grows, then settles on what is held now.
        long settled = mirror.Rose(held + 16 * Chunk);
        Assert.Equal(EngineMemoryMirror.Reserved, settled);
        Assert.InRange(settled, held - Chunk, held);
    }
}
