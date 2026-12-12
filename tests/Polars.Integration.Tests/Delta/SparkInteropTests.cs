using System.Diagnostics;
using System.Text.Json;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Log;
using Kaminari.Seseragi.Lakehouse.Engine;
using Polars.CSharp;
using Polars.NET.Core;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Merging;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Helpers;
using Polars.NET.Core.Wrappers;
using Polars.NET.Core.Storage;

namespace Polars.Integration.Tests;

/// <summary>
/// A local Spark with Delta Lake: the Python of a virtual environment holding pyspark and delta-spark, and a JDK it
/// runs on. Set SESERAGI_SPARK_PYTHON and SESERAGI_SPARK_JAVA_HOME, or keep the defaults
/// (~/.cache/seseragi/spark-venv/bin/python and ~/.local/jdk-21).
/// </summary>
public static class LocalSpark
{
    private static string Home => Environment.GetFolderPath(Environment.SpecialFolder.UserProfile);

    public static string Python =>
        Environment.GetEnvironmentVariable("SESERAGI_SPARK_PYTHON") ?? Path.Combine(Home, ".cache", "seseragi", "spark-venv", "bin", "python");

    public static string JavaHome =>
        Environment.GetEnvironmentVariable("SESERAGI_SPARK_JAVA_HOME") ?? Path.Combine(Home, ".local", "jdk-21");

    public static bool Available => File.Exists(Python) && File.Exists(Path.Combine(JavaHome, "bin", "java"));

    private static string Script => Path.Combine(AppContext.BaseDirectory, "Spark", "delta_interop.py");

    /// <summary>
    /// Runs one command of the interop script; returns its JSON result lines. Commands go to a pool of Spark
    /// processes kept for the whole test run (each starts its JVM, Spark context and Delta once), one command per
    /// process at a time, so test classes running in parallel use up to SESERAGI_SPARK_SERVERS processes (4 by
    /// default; 1 serializes every command). Commands share no state: tables are passed by path. Set
    /// SESERAGI_SPARK_SERVER=0 to start a process per command instead.
    /// </summary>
    public static List<JsonDocument> Run(params string[] args)
    {
        SparkTests.EnsureEnabled();
        if (Environment.GetEnvironmentVariable("SESERAGI_SPARK_SERVER") == "0") return RunOnce(args);
        s_slots.Wait();
        SparkServer? server = null;
        try
        {
            server = s_idle.TryTake(out SparkServer? idle) ? idle : SparkServer.Start();
            List<JsonDocument> results = server.Run(args);
            s_idle.Add(server);
            server = null;
            return results;
        }
        catch (InvalidOperationException e) when (server is not null && e is not SparkServer.ServerGoneException)
        {
            // A failed command leaves its process serving.
            s_idle.Add(server);
            server = null;
            throw;
        }
        finally
        {
            // Only a process that died (not a failed command) is still held here: it is not used again.
            server?.Dispose();
            s_slots.Release();
        }
    }

    private static int PoolSize =>
        int.TryParse(Environment.GetEnvironmentVariable("SESERAGI_SPARK_SERVERS"), out int n) && n > 0 ? n : 4;

    private static readonly SemaphoreSlim s_slots = new(PoolSize, PoolSize);
    private static readonly System.Collections.Concurrent.ConcurrentBag<SparkServer> s_idle = [];

    private static ProcessStartInfo StartInfo(params string[] args)
    {
        var start = new ProcessStartInfo(Python) { RedirectStandardOutput = true, RedirectStandardError = true };
        start.ArgumentList.Add(Script);
        foreach (string arg in args) start.ArgumentList.Add(arg);
        start.Environment["JAVA_HOME"] = JavaHome;
        SparkTests.UseLocalDirs(start);
        return start;
    }

    private static List<JsonDocument> RunOnce(string[] args)
    {
        using Process process = Process.Start(StartInfo(args))!;
        Task<string> stderr = process.StandardError.ReadToEndAsync();
        string stdout = process.StandardOutput.ReadToEnd();
        process.WaitForExit();
        if (process.ExitCode != 0)
            throw new InvalidOperationException($"Spark failed ({process.ExitCode}):\n{stderr.Result[^Math.Min(4000, stderr.Result.Length)..]}");
        return [.. stdout.Split('\n').Where(l => l.StartsWith('{')).Select(l => JsonDocument.Parse(l))];
    }

    /// <summary>The script in serve mode: a command per line in, its results and a done or error line out.</summary>
    private sealed class SparkServer : IDisposable
    {
        public sealed class ServerGoneException(string message) : InvalidOperationException(message);

        private readonly Process _process;
        private readonly System.Text.StringBuilder _stderr = new();
        private readonly System.Text.StringBuilder _head = new(); // the first lines: why a process that died at start died

        private SparkServer(Process process)
        {
            _process = process;
            // Drain stderr all the time, or Spark blocks once the pipe fills; keep the head and the tail for error messages.
            process.ErrorDataReceived += (_, e) =>
            {
                if (e.Data is null) return;
                lock (_stderr)
                {
                    if (_head.Length < 4000) _head.AppendLine(e.Data);
                    _stderr.AppendLine(e.Data);
                    if (_stderr.Length > 64_000) _stderr.Remove(0, _stderr.Length - 32_000);
                }
            };
            process.BeginErrorReadLine();
        }

        public static SparkServer Start()
        {
            ProcessStartInfo start = StartInfo("serve");
            start.RedirectStandardInput = true;
            var server = new SparkServer(Process.Start(start)!);
            AppDomain.CurrentDomain.ProcessExit += (_, _) => server.Dispose();
            return server;
        }

        public List<JsonDocument> Run(string[] args)
        {
            _process.StandardInput.WriteLine(JsonSerializer.Serialize(args));
            _process.StandardInput.Flush();
            var results = new List<JsonDocument>();
            while (true)
            {
                string? line = _process.StandardOutput.ReadLine();
                if (line is null)
                {
                    // Waiting for the exit also waits for the rest of stderr.
                    _process.WaitForExit(15_000);
                    string exit = _process.HasExited ? $"exit code {_process.ExitCode}" : "still running";
                    string head;
                    lock (_stderr) head = _head.ToString();
                    throw new ServerGoneException($"The Spark process ended unexpectedly ({exit}); stderr starts:\n{head}\n... and ends:\n{Tail()}");
                }
                if (!line.StartsWith('{')) continue;
                JsonDocument doc = JsonDocument.Parse(line);
                if (doc.RootElement.TryGetProperty("done", out _)) return results;
                if (doc.RootElement.TryGetProperty("error", out JsonElement error))
                    throw new InvalidOperationException(
                        $"Spark failed: {error.GetString()}\n{doc.RootElement.GetProperty("trace").GetString()}\n{Tail()}");
                results.Add(doc);
            }
        }

        private string Tail()
        {
            lock (_stderr) return _stderr.ToString()[^Math.Min(4000, _stderr.Length)..];
        }

        public void Dispose()
        {
            try
            {
                if (!_process.HasExited)
                {
                    _process.StandardInput.Close(); // the script ends at the end of its input
                    if (!_process.WaitForExit(15_000)) _process.Kill(entireProcessTree: true);
                }
            }
            catch (InvalidOperationException)
            {
                // already gone
            }
            _process.Dispose();
        }
    }
}

/// <summary>
/// Whether tests that start Spark run: they take minutes (the whole Spark set about half an hour), so they are off
/// unless SESERAGI_RUN_SPARK=1. AGENTS.md: start them only with clear evidence that the change needs them.
/// </summary>
public static class SparkTests
{
    public const string Variable = "SESERAGI_RUN_SPARK";

    public static bool Enabled => Environment.GetEnvironmentVariable(Variable) == "1";

    /// <summary>
    /// Points a Spark process's scratch (its copies of the jars, shuffle and spill files: SPARK_LOCAL_DIRS) at
    /// /var/tmp/seseragi-spark-$USER on disk, unless the environment names a place. /tmp may be a small tmpfs with a
    /// per-user quota: each process copies about 100 MB of jars there at start, and several starting together failed
    /// with "Disk quota exceeded".
    /// </summary>
    public static void UseLocalDirs(ProcessStartInfo start)
    {
        if (Environment.GetEnvironmentVariable("SPARK_LOCAL_DIRS") is { Length: > 0 }) return;
        string dir = Path.Combine("/var/tmp", $"seseragi-spark-{Environment.UserName}");
        Directory.CreateDirectory(dir);
        start.Environment["SPARK_LOCAL_DIRS"] = dir;
    }

    /// <summary>Why a test that starts Spark is skipped, or null when it runs.</summary>
    public static string? SkipReason(bool available, string setUp) =>
        !Enabled ? $"Spark tests are off by default: set {Variable}=1 (only when the change needs them, see AGENTS.md)."
        : !available ? setUp
        : null;

    /// <summary>
    /// Refuses to start Spark while the Spark tests are off: a test that starts it without one of the Spark attributes
    /// fails here, instead of starting Spark in a run that was not meant to.
    /// </summary>
    public static void EnsureEnabled()
    {
        if (!Enabled)
            throw new InvalidOperationException("This test starts Spark but is not marked as a Spark test: give it [SparkFact]/[SparkTheory] "
                + $"(Delta) or [IcebergSparkFact]/[IcebergSparkTheory] (Iceberg), which skip it unless {Variable}=1.");
    }

    internal static string? DeltaSkipReason => SkipReason(LocalSpark.Available,
        $"No local Spark: set SESERAGI_SPARK_PYTHON / SESERAGI_SPARK_JAVA_HOME (looked for {LocalSpark.Python} and {LocalSpark.JavaHome}).");
}

/// <summary>A fact that starts the local Spark with Delta (see <see cref="LocalSpark"/>): off unless <see cref="SparkTests.Enabled"/>.</summary>
public sealed class SparkFactAttribute : FactAttribute
{
    public SparkFactAttribute() => Skip = SparkTests.DeltaSkipReason;
}

/// <summary>A theory that starts the local Spark with Delta (see <see cref="LocalSpark"/>): off unless <see cref="SparkTests.Enabled"/>.</summary>
public sealed class SparkTheoryAttribute : TheoryAttribute
{
    public SparkTheoryAttribute() => Skip = SparkTests.DeltaSkipReason;
}

/// <summary>A fact that starts Spark with Iceberg (<see cref="Fixtures.IcebergOracles.Spark"/>): off unless <see cref="SparkTests.Enabled"/>.</summary>
public sealed class IcebergSparkFactAttribute : FactAttribute
{
    public IcebergSparkFactAttribute() => Skip = Fixtures.IcebergOracles.SparkSkipReason;
}

/// <summary>A theory that starts Spark with Iceberg (<see cref="Fixtures.IcebergOracles.Spark"/>): off unless <see cref="SparkTests.Enabled"/>.</summary>
public sealed class IcebergSparkTheoryAttribute : TheoryAttribute
{
    public IcebergSparkTheoryAttribute() => Skip = Fixtures.IcebergOracles.SparkSkipReason;
}

/// <summary>
/// The managed Delta kernel against Spark, both ways: Spark reads tables the kernel writes, and the kernel reads
/// tables Spark writes with deletion vectors, the change data feed, checkpoints and column mapping.
/// </summary>
public class SparkInteropTests
{
    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void Spark_ReadsTables_TheKernelWrites()
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_spark_{Guid.NewGuid():N}");
        try
        {
            string typed = Path.Combine(root, "typed");
            Write(typed, Typed([1, 2, 3], "east"), KernelWriteMode.ErrorIfExists, ["region"]);
            Write(typed, Typed([4, 5], "west"), KernelWriteMode.Append);
            Write(typed, Typed([6, 7], "north"), KernelWriteMode.Overwrite);
            Write(typed, Typed([8], "a b/c:d=e%東京"), KernelWriteMode.Append);

            string ntz = Path.Combine(root, "ntz");
            using (var df = DataFrame.FromColumns(new { Id = new[] { 1, 2 }, At = new[] { new DateTime(2024, 5, 6, 7, 8, 9), new DateTime(2025, 1, 1) } }))
                Write(ntz, df, KernelWriteMode.ErrorIfExists);

            string empties = Path.Combine(root, "null_partitions");
            using (var df = DataFrame.FromColumns(new { Id = new[] { 1, 2, 3 }, Region = new string?[] { null, "", "x" } }))
                Write(empties, df, KernelWriteMode.ErrorIfExists, ["Region"]);

            // A table the kernel checkpointed, with the commits before its last checkpoint removed: Spark must read
            // the checkpoint (MAP, LIST and nested columns written by the kernel's own Parquet writer).
            string checkpointed = Path.Combine(root, "checkpointed");
            var properties = new Dictionary<string, string> { ["delta.checkpointInterval"] = "3" };
            using (var df = Typed([1, 2], "east"))
                DeltaKernelWrite.Write(checkpointed, PolarsWrapper.LazyClone(df.Lazy().Handle), KernelWriteMode.ErrorIfExists, ["region"], null, properties);
            for (int i = 3; i <= 9; i++) // versions 1 to 7; checkpoints at 3 and 6
                Write(checkpointed, Typed([i], i % 2 == 0 ? "east" : "a b/c"), i == 5 ? KernelWriteMode.Overwrite : KernelWriteMode.Append);
            Assert.True(File.Exists(Path.Combine(checkpointed, "_delta_log", $"{6:D20}.checkpoint.parquet")));
            for (int v = 0; v <= 6; v++) File.Delete(Path.Combine(checkpointed, "_delta_log", $"{v:D20}.json"));

            string[] tables = [typed, ntz, empties, checkpointed];
            List<JsonDocument> spark = LocalSpark.Run(["read", .. tables]);
            Assert.Equal(tables.Length, spark.Count);
            foreach (JsonDocument table in spark)
            {
                string path = table.RootElement.GetProperty("path").GetString()!;
                AssertSameRows(path, table.RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(path)));
            }
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void Kernel_ReadsTables_SparkWrites()
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_spark_{Guid.NewGuid():N}");
        try
        {
            List<JsonDocument> spark = LocalSpark.Run("write", root);
            Assert.Equal(4, spark.Count);
            foreach (JsonDocument table in spark)
            {
                string path = table.RootElement.GetProperty("path").GetString()!;
                bool changes = table.RootElement.TryGetProperty("changes", out _);
                AssertSameRows(changes ? path + " (change feed)" : path, table.RootElement.GetProperty("rows"),
                    KernelRows(changes ? ChangeFeedWithoutTime(path) : DeltaKernelScan.Scan(path)));
            }

            // Spark did write the features the kernel had to handle.
            string log = string.Concat(Directory.GetFiles(Path.Combine(root, "dv_cdf", "_delta_log"), "*.json").Select(File.ReadAllText));
            Assert.Contains("\"deletionVector\":{", log);
            Assert.Contains("\"cdc\":{", log);
            Assert.NotEmpty(Directory.GetFiles(Path.Combine(root, "checkpointed", "_delta_log"), "*.checkpoint*.parquet"));
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void Spark_AndTheKernel_AppendConcurrently_WithoutLosingACommit()
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_spark_{Guid.NewGuid():N}");
        try
        {
            string table = Path.Combine(root, "shared");
            using (var seed = DataFrame.FromColumns(new { id = new[] { 0 }, src = new[] { "seed" } }))
                Write(table, seed, KernelWriteMode.ErrorIfExists);

            const int sparkCommits = 12, kernelCommits = 24;
            Task<List<JsonDocument>> spark = Task.Run(() => LocalSpark.Run("append", table, sparkCommits.ToString()));
            // Kernel appends from several threads while Spark appends from its own process.
            Parallel.For(0, kernelCommits, new ParallelOptions { MaxDegreeOfParallelism = 4 }, i =>
            {
                using var row = DataFrame.FromColumns(new { id = new[] { 1 + i }, src = new[] { "kernel" } });
                DeltaKernelWrite.Write(table, PolarsWrapper.LazyClone(row.Lazy().Handle), KernelWriteMode.Append);
            });
            spark.Wait();

            // Every commit landed, in one version each, and both readers see all rows.
            var log = Directory.GetFiles(Path.Combine(table, "_delta_log"), "*.json").Select(Path.GetFileName).Order().ToList();
            Assert.Equal(Enumerable.Range(0, 1 + sparkCommits + kernelCommits).Select(v => $"{v:D20}.json"), log);
            JsonElement kernelRows = KernelRows(DeltaKernelScan.Scan(table));
            Assert.Equal(1 + sparkCommits + kernelCommits, kernelRows.GetArrayLength());
            List<JsonDocument> sparkFinal = LocalSpark.Run("read", table);
            AssertSameRows(table, sparkFinal[0].RootElement.GetProperty("rows"), kernelRows);
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void V2Checkpoints_WrittenByEither_AreReadByTheOther()
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_spark_{Guid.NewGuid():N}");
        try
        {
            string table = Path.Combine(root, "v2");
            LocalSpark.Run("create_v2", table);
            string log = Path.Combine(table, "_delta_log");

            // The kernel appends; at version 2 it writes a V2 checkpoint (JSON, file actions inline).
            for (int i = 1; i <= 3; i++)
            {
                using var row = DataFrame.FromColumns(new { id = new[] { (long)i }, src = new[] { "kernel" } });
                DeltaKernelWrite.Write(table, PolarsWrapper.LazyClone(row.Lazy().Handle), KernelWriteMode.Append);
            }
            string ours = Assert.Single(Directory.GetFiles(log, $"{2:D20}.checkpoint.*.json"));

            // Without the commits before it, Spark has to start from that checkpoint.
            for (int v = 0; v <= 2; v++) File.Delete(Path.Combine(log, $"{v:D20}.json"));
            JsonDocument spark = LocalSpark.Run("read", table)[0];
            AssertSameRows(table, spark.RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(table)));

            // Spark appends and checkpoints at version 4 its own way (sidecars); the kernel reads that.
            JsonDocument afterSpark = LocalSpark.Run("append", table, "1")[0];
            Assert.NotEmpty(Directory.GetFiles(log, $"{4:D20}.checkpoint.*"));
            for (int v = 3; v <= 4; v++) File.Delete(Path.Combine(log, $"{v:D20}.json"));
            File.Delete(ours);
            AssertSameRows(table, afterSpark.RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(table)));
            Assert.Equal(4, afterSpark.RootElement.GetProperty("rows").GetArrayLength());
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void Spark_ReadsDeletes_TheKernelCommits_AndDeletesOnTop()
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_spark_{Guid.NewGuid():N}");
        try
        {
            static ExprHandle Id(Func<ExprHandle, ExprHandle, ExprHandle> op, int value) =>
                op(PolarsWrapper.Col("id"), PolarsWrapper.Lit(value));

            // Deletion vectors and the change data feed: partial deletes give vectors (one merged with an earlier
            // one), deleting the last live row of a file removes it.
            string vectors = Path.Combine(root, "dv_cdf");
            CreateTable(vectors, new() { ["delta.enableDeletionVectors"] = "true", ["delta.enableChangeDataFeed"] = "true" });
            DeltaKernelDelete.Delete(vectors, PolarsWrapper.Or(Id(PolarsWrapper.Eq, 2), Id(PolarsWrapper.GtEq, 7)));
            DeltaKernelDelete.Delete(vectors, Id(PolarsWrapper.Eq, 5));
            DeltaKernelDelete.Delete(vectors, Id(PolarsWrapper.Eq, 6)); // the last live row of its file

            // The change data feed without vectors: files are rewritten.
            string rewritten = Path.Combine(root, "rewrite_cdf");
            CreateTable(rewritten, new() { ["delta.enableChangeDataFeed"] = "true" });
            DeltaKernelDelete.Delete(rewritten, PolarsWrapper.Or(Id(PolarsWrapper.Eq, 3), Id(PolarsWrapper.Eq, 6)));

            List<JsonDocument> spark = LocalSpark.Run("read_changes", vectors, rewritten);
            Assert.Equal(4, spark.Count);
            foreach (JsonDocument table in spark)
            {
                string path = table.RootElement.GetProperty("path").GetString()!;
                bool changes = table.RootElement.TryGetProperty("changes", out _);
                AssertSameRows(changes ? path + " (change feed)" : path, table.RootElement.GetProperty("rows"),
                    KernelRows(changes ? ChangeFeedWithoutTime(path) : DeltaKernelScan.Scan(path)));
            }
            Assert.Equal(3, spark[0].RootElement.GetProperty("rows").GetArrayLength());
            Assert.Equal(8, spark[2].RootElement.GetProperty("rows").GetArrayLength());

            // Spark deletes on top of the kernel's vectors: it has to read and extend them.
            JsonDocument afterSpark = LocalSpark.Run("delete", vectors, "id IN (1, 3)")[0];
            AssertSameRows(vectors, afterSpark.RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(vectors)));
            Assert.Equal(1, afterSpark.RootElement.GetProperty("rows").GetArrayLength());
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }

    }

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void Spark_ReadsUpdates_TheKernelCommits_AndUpdatesOnTop()
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_spark_{Guid.NewGuid():N}");
        try
        {
            static ExprHandle IdIs(int value) => PolarsWrapper.Eq(PolarsWrapper.Col("id"), PolarsWrapper.Lit(value));
            static ExprHandle Times(string column, double factor) => PolarsWrapper.Mul(PolarsWrapper.Col(column), PolarsWrapper.Lit(factor));

            // Deletion vectors and the change data feed: updated rows move to new files, one to another partition.
            string vectors = Path.Combine(root, "dv_cdf");
            CreateTable(vectors, new() { ["delta.enableDeletionVectors"] = "true", ["delta.enableChangeDataFeed"] = "true" });
            DeltaKernelUpdate.Update(vectors, PolarsWrapper.Or(IdIs(2), IdIs(7)), [("price", Times("price", 10)), ("note", PolarsWrapper.Lit("changed"))]);
            DeltaKernelUpdate.Update(vectors, IdIs(3), [("region", PolarsWrapper.Lit("north"))]);

            // The change data feed without vectors: files are rewritten with the rows in place.
            string rewritten = Path.Combine(root, "rewrite_cdf");
            CreateTable(rewritten, new() { ["delta.enableChangeDataFeed"] = "true" });
            DeltaKernelUpdate.Update(rewritten, PolarsWrapper.Or(IdIs(3), IdIs(6)), [("amount", PolarsWrapper.Lit(0.5m))]);

            List<JsonDocument> spark = LocalSpark.Run("read_changes", vectors, rewritten);
            Assert.Equal(4, spark.Count);
            foreach (JsonDocument table in spark)
            {
                string path = table.RootElement.GetProperty("path").GetString()!;
                bool changes = table.RootElement.TryGetProperty("changes", out _);
                AssertSameRows(changes ? path + " (change feed)" : path, table.RootElement.GetProperty("rows"),
                    KernelRows(changes ? ChangeFeedWithoutTime(path) : DeltaKernelScan.Scan(path)));
            }

            // Spark updates on top of the kernel's vectors.
            JsonDocument afterSpark = LocalSpark.Run("update", vectors, "price = -1", "id IN (1, 2, 8)")[0];
            AssertSameRows(vectors, afterSpark.RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(vectors)));
            Assert.Equal(10, afterSpark.RootElement.GetProperty("rows").GetArrayLength());
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void Spark_ReadsMerges_TheKernelCommits_AndMergesOnTop()
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_spark_{Guid.NewGuid():N}");
        try
        {
            static ExprHandle Src(string column) => PolarsWrapper.Col(column + Polars.NET.Core.Merging.MergeJoin.SourceSuffix);
            static MergeClause[] Clauses() =>
            [
                new(MergeClauseKind.MatchedDelete, PolarsWrapper.Lt(Src("price"), PolarsWrapper.Lit(0.0))),
                new(MergeClauseKind.MatchedUpdate, PolarsWrapper.Lit(true)),
                new(MergeClauseKind.NotMatchedInsert, PolarsWrapper.Lit(true)),
                new(MergeClauseKind.NotMatchedBySourceDelete, PolarsWrapper.Eq(PolarsWrapper.Col("id"), PolarsWrapper.Lit(10))),
            ];

            // ids 2 and 7 updated (7 moves to another partition), 3 deleted, 10 deleted by source, 11 and 12 inserted.
            static DataFrame Source()
            {
                using DataFrame rows = Typed([2, 3, 7, 11, 12], "north");
                return rows.WithColumns(
                    Polars.CSharp.Polars.When(Polars.CSharp.Polars.Col("id") == 3).Then(Polars.CSharp.Polars.Lit(-1.0)).Otherwise(Polars.CSharp.Polars.Col("price")).Alias("price"),
                    Polars.CSharp.Polars.When(Polars.CSharp.Polars.Col("id") == 2).Then(Polars.CSharp.Polars.Lit("east")).Otherwise(Polars.CSharp.Polars.Col("region")).Alias("region"));
            }

            string vectors = Path.Combine(root, "dv_cdf");
            CreateTable(vectors, new() { ["delta.enableDeletionVectors"] = "true", ["delta.enableChangeDataFeed"] = "true" });
            using (DataFrame source = Source())
                DeltaKernelMerge.Merge(vectors, PolarsWrapper.LazyClone(source.Lazy().Handle), ["id"], Clauses());

            string rewritten = Path.Combine(root, "rewrite_cdf");
            CreateTable(rewritten, new() { ["delta.enableChangeDataFeed"] = "true" });
            using (DataFrame source = Source())
                DeltaKernelMerge.Merge(rewritten, PolarsWrapper.LazyClone(source.Lazy().Handle), ["id"], Clauses());

            List<JsonDocument> spark = LocalSpark.Run("read_changes", vectors, rewritten);
            Assert.Equal(4, spark.Count);
            foreach (JsonDocument table in spark)
            {
                string path = table.RootElement.GetProperty("path").GetString()!;
                bool changes = table.RootElement.TryGetProperty("changes", out _);
                AssertSameRows(changes ? path + " (change feed)" : path, table.RootElement.GetProperty("rows"),
                    KernelRows(changes ? ChangeFeedWithoutTime(path) : DeltaKernelScan.Scan(path)));
            }
            Assert.Equal(10, spark[0].RootElement.GetProperty("rows").GetArrayLength());

            // Spark merges on top of the kernel's vectors and files.
            JsonDocument afterSpark = LocalSpark.Run("sql", vectors,
                "MERGE INTO {table} t USING (SELECT * FROM VALUES (1, 99.0), (11, 0.5), (50, 1.0) AS s(id, price)) s ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET t.price = s.price WHEN NOT MATCHED THEN INSERT (id, region, price) VALUES (s.id, 'south', s.price)")[0];
            AssertSameRows(vectors, afterSpark.RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(vectors)));
            Assert.Equal(11, afterSpark.RootElement.GetProperty("rows").GetArrayLength());
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void Spark_ReadsOptimizedTables_AndTheKernelReadsSparksOptimize()
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_spark_{Guid.NewGuid():N}");
        try
        {
            // Deletion vectors and small files, compacted; then Z-ordered.
            string table = Path.Combine(root, "optimized");
            CreateTable(table, new() { ["delta.enableDeletionVectors"] = "true", ["delta.enableChangeDataFeed"] = "true" });
            for (int i = 11; i <= 14; i++) Write(table, Typed([i], "west"), KernelWriteMode.Append);
            DeltaKernelDelete.Delete(table, PolarsWrapper.Or(
                PolarsWrapper.Eq(PolarsWrapper.Col("id"), PolarsWrapper.Lit(2)), PolarsWrapper.Eq(PolarsWrapper.Col("id"), PolarsWrapper.Lit(6))));
            var compacted = DeltaKernelOptimize.Optimize(table);
            Assert.True(compacted.DeletionVectorsRemoved >= 2);
            DeltaKernelOptimize.Optimize(table, zOrderColumns: ["price", "day"]);

            JsonDocument spark = LocalSpark.Run("read_changes", table)[0];
            AssertSameRows(table, spark.RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(table)));
            Assert.Equal(12, spark.RootElement.GetProperty("rows").GetArrayLength());

            // Spark's own OPTIMIZE ZORDER BY on top; the kernel reads the result and the change feed stays the same.
            JsonDocument afterSpark = LocalSpark.Run("sql", table, "OPTIMIZE {table} ZORDER BY (id)")[0];
            AssertSameRows(table, afterSpark.RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(table)));
            List<JsonDocument> changes = LocalSpark.Run("read_changes", table);
            AssertSameRows(table + " (change feed)", changes[1].RootElement.GetProperty("rows"), KernelRows(ChangeFeedWithoutTime(table)));
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void Vacuum_ByEither_LeavesATableTheOtherReads()
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_spark_{Guid.NewGuid():N}");
        try
        {
            string table = Path.Combine(root, "vacuumed");
            CreateTable(table, new() { ["delta.enableDeletionVectors"] = "true", ["delta.enableChangeDataFeed"] = "true" });
            DeltaKernelDelete.Delete(table, PolarsWrapper.Eq(PolarsWrapper.Col("id"), PolarsWrapper.Lit(2)));
            DeltaKernelOptimize.Optimize(table);

            // Spark deletes with its own vectors and change files; the kernel vacuums everything Spark and the
            // kernel replaced, with no retention.
            LocalSpark.Run("sql", table, "DELETE FROM {table} WHERE id IN (5, 6)");
            var vacuumed = DeltaKernelVacuum.Vacuum(table, 0, enforceRetention: false, full: true);
            Assert.NotEmpty(vacuumed.Files);
            Assert.Contains(vacuumed.Files, f => f.StartsWith("deletion_vector_", StringComparison.Ordinal));

            JsonDocument spark = LocalSpark.Run("read", table)[0];
            AssertSameRows(table, spark.RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(table)));
            Assert.Equal(7, spark.RootElement.GetProperty("rows").GetArrayLength());

            // Spark's own VACUUM on what the kernel wrote next.
            DeltaKernelUpdate.Update(table, PolarsWrapper.Eq(PolarsWrapper.Col("id"), PolarsWrapper.Lit(7)), [("note", PolarsWrapper.Lit("spark vacuums this"))]);
            JsonDocument afterSpark = LocalSpark.Run("sql", table, "VACUUM {table} RETAIN 0 HOURS")[0];
            AssertSameRows(table, afterSpark.RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(table)));
            Assert.Empty(DeltaKernelVacuum.Vacuum(table, 0, enforceRetention: false, dryRun: true, full: true).Files);
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void RandomFilePrefixes_KernelOperations_SparkReads_AndVacuumKeepsLiveFiles()
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_spark_{Guid.NewGuid():N}");
        try
        {
            static ExprHandle Id(int value) => PolarsWrapper.Eq(PolarsWrapper.Col("id"), PolarsWrapper.Lit(value));
            static Snapshot Load(string path) => Snapshot.Load(new LocalFileSystem(path));
            static void AllPrefixed(string path, int length) => Assert.All(Load(path).Files, f =>
                Assert.Matches($"^[0-9A-Za-z]{{{length}}}/part-", f.Path));

            // delta.randomizeFilePrefixes: data, change data and deletion vector files under random prefixes.
            string randomized = Path.Combine(root, "randomized");
            CreateTable(randomized, new()
            {
                ["delta.randomizeFilePrefixes"] = "true", ["delta.randomPrefixLength"] = "3",
                ["delta.enableDeletionVectors"] = "true", ["delta.enableChangeDataFeed"] = "true",
            });
            DeltaKernelDelete.Delete(randomized, Id(2));
            DeltaKernelUpdate.Update(randomized, Id(7), [("price", PolarsWrapper.Lit(0.0))]);
            AllPrefixed(randomized, 3);
            Assert.Contains(Load(randomized).Files, f => f.DeletionVector is { } dv && dv.FilePath().Length > "deletion_vector_".Length + 40);
            Assert.False(Directory.Exists(Path.Combine(randomized, "_change_data")));

            // Column mapping alone: data files under prefixes, deletion vectors at the root (as Spark).
            string mapped = Path.Combine(root, "mapped");
            CreateTable(mapped, new() { ["delta.columnMapping.mode"] = "name", ["delta.enableDeletionVectors"] = "true" });
            DeltaKernelDelete.Delete(mapped, Id(3));
            AllPrefixed(mapped, 2);
            Assert.All(Load(mapped).Files.Where(f => f.DeletionVector is not null), f =>
                Assert.StartsWith("deletion_vector_", f.DeletionVector!.FilePath(), StringComparison.Ordinal));

            List<JsonDocument> spark = LocalSpark.Run("read_changes", randomized);
            spark.AddRange(LocalSpark.Run("read", mapped));
            Assert.Equal(3, spark.Count);
            foreach (JsonDocument table in spark)
            {
                string path = table.RootElement.GetProperty("path").GetString()!;
                bool changes = table.RootElement.TryGetProperty("changes", out _);
                AssertSameRows(changes ? path + " (change feed)" : path, table.RootElement.GetProperty("rows"),
                    KernelRows(changes ? ChangeFeedWithoutTime(path) : DeltaKernelScan.Scan(path)));
            }

            // Optimize compacts into prefixed files; Spark deletes on top of the kernel's vectors; a full vacuum
            // with no retention deletes only what neither the table nor its change feed's latest version needs.
            DeltaKernelOptimize.Optimize(randomized);
            AllPrefixed(randomized, 3);
            LocalSpark.Run("sql", randomized, "DELETE FROM {table} WHERE id = 5");
            var vacuumed = DeltaKernelVacuum.Vacuum(randomized, 0, enforceRetention: false, full: true);
            Assert.NotEmpty(vacuumed.Files);
            JsonDocument afterVacuum = LocalSpark.Run("read", randomized)[0];
            AssertSameRows(randomized, afterVacuum.RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(randomized)));
            Assert.Equal(8, afterVacuum.RootElement.GetProperty("rows").GetArrayLength());
            Assert.All(Load(randomized).Files, f => Assert.True(File.Exists(Path.Combine(randomized, f.DecodedPath)), f.Path));

            // Spark appends to the mapped table; the kernel reads both kinds of files.
            JsonDocument appended = LocalSpark.Run("sql", mapped, "INSERT INTO {table} SELECT * FROM {table} WHERE id = 1")[0];
            AssertSameRows(mapped, appended.RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(mapped)));
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void Restore_ByEither_AndTheKernelReadsSparksHistory()
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_spark_{Guid.NewGuid():N}");
        try
        {
            string table = Path.Combine(root, "restored");
            CreateTable(table, new() { ["delta.enableDeletionVectors"] = "true", ["delta.enableChangeDataFeed"] = "true" }); // v0, v1
            DeltaKernelDelete.Delete(table, PolarsWrapper.Eq(PolarsWrapper.Col("id"), PolarsWrapper.Lit(2)));             // v2
            LocalSpark.Run("sql", table, "UPDATE {table} SET price = 0 WHERE id > 7");                                    // v3

            // The kernel restores to v1 (before both deletes and updates); Spark reads the result and its change feed.
            Assert.Equal(4, DeltaKernelHistory.Restore(table, version: 1).Version);
            List<JsonDocument> spark = LocalSpark.Run("read_changes", table);
            AssertSameRows(table, spark[0].RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(table)));
            AssertSameRows(table + " (change feed)", spark[1].RootElement.GetProperty("rows"), KernelRows(ChangeFeedWithoutTime(table)));
            Assert.Equal(10, spark[0].RootElement.GetProperty("rows").GetArrayLength());

            // Spark restores to v2; the kernel reads it, and its history has Spark's operations as Spark wrote them.
            JsonDocument afterSpark = LocalSpark.Run("sql", table, "RESTORE TABLE {table} TO VERSION AS OF 2")[0];
            AssertSameRows(table, afterSpark.RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(table)));
            var history = DeltaKernelHistory.Read(table);
            Assert.Equal([5L, 4, 3, 2, 1, 0], history.Select(e => e.Version));
            Assert.Equal(["RESTORE", "RESTORE", "UPDATE", "DELETE", "WRITE", "WRITE"], history.Select(e => e.CommitInfo!.Operation));
            Assert.Contains("Apache-Spark", history[0].CommitInfo!.Json);
            Assert.Contains(Kaminari.Seseragi.Lakehouse.Delta.Transaction.EngineInfo, history[1].CommitInfo!.Json);
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void Spark_ReadsSchemasTheKernelEvolved_AndWritesOnTop()
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_spark_{Guid.NewGuid():N}");
        try
        {
            static void Write(string path, DataFrame df, KernelWriteMode mode, Dictionary<string, string>? properties = null, bool evolve = false)
            {
                using (df)
                    DeltaKernelWrite.Write(path, PolarsWrapper.LazyClone(df.Lazy().Handle), mode, null, null, properties, evolve);
            }

            // Column mapping from the start, then a merge that adds a column.
            string mapped = Path.Combine(root, "mapped");
            Write(mapped, DataFrame.FromColumns(new { id = new[] { 1, 2 }, name = new[] { "a", "b" } }), KernelWriteMode.ErrorIfExists,
                new() { ["delta.columnMapping.mode"] = "name" });
            using (var source = DataFrame.FromColumns(new { id = new[] { 2, 3 }, name = new[] { "B", "c" }, score = new[] { 1.5, 2.5 } }))
                DeltaKernelMerge.Merge(mapped, PolarsWrapper.LazyClone(source.Lazy().Handle), ["id"], [], canEvolve: true);

            // Type widening: int widened to long by an evolving append.
            string widened = Path.Combine(root, "widened");
            Write(widened, DataFrame.FromColumns(new { id = new[] { 1, 2 } }), KernelWriteMode.ErrorIfExists, new() { ["delta.enableTypeWidening"] = "true" });
            Write(widened, DataFrame.FromColumns(new { id = new[] { 5_000_000_000L } }), KernelWriteMode.Append, evolve: true);

            // A schema replaced by an overwrite.
            string replaced = Path.Combine(root, "replaced");
            Write(replaced, DataFrame.FromColumns(new { id = new[] { 1 }, old = new[] { "x" } }), KernelWriteMode.ErrorIfExists);
            Write(replaced, DataFrame.FromColumns(new { id = new[] { 7L }, fresh = new[] { true } }), KernelWriteMode.Overwrite, evolve: true);

            // Nested fields added by evolution: in a struct and in an array of structs.
            string nested = Path.Combine(root, "nested");
            static DataFrame Nested(int id, bool withNew)
            {
                using var flat = DataFrame.FromColumns(new { id = new[] { id }, a = new[] { id }, b = new[] { $"new{id}" } });
                ExprHandle[] sFields = withNew ? [PolarsWrapper.Col("a"), PolarsWrapper.Col("b")] : [PolarsWrapper.Col("a")];
                ExprHandle[] eFields = withNew
                    ? [PolarsWrapper.Alias(PolarsWrapper.Col("a"), "x"), PolarsWrapper.Alias(PolarsWrapper.Col("b"), "y")]
                    : [PolarsWrapper.Alias(PolarsWrapper.Col("a"), "x")];
                var lf = PolarsWrapper.LazySelect(PolarsWrapper.LazyClone(flat.Lazy().Handle),
                [
                    PolarsWrapper.Col("id"),
                    PolarsWrapper.Alias(PolarsWrapper.AsStruct(sFields), "s"),
                    PolarsWrapper.Alias(PolarsWrapper.Implode(PolarsWrapper.AsStruct(eFields), maintainOrder: true), "arr"),
                ]);
                return new DataFrame(PolarsWrapper.LazyCollect(lf, PlEngine.Auto));
            }
            Write(nested, Nested(1, false), KernelWriteMode.ErrorIfExists);
            Write(nested, Nested(2, true), KernelWriteMode.Append, evolve: true);

            List<JsonDocument> spark = LocalSpark.Run("read", mapped, widened, replaced, nested);
            foreach (JsonDocument table in spark)
            {
                string path = table.RootElement.GetProperty("path").GetString()!;
                AssertSameRows(path, table.RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(path)));
            }
            Assert.Contains("score", spark[0].RootElement.GetProperty("schema").GetString());
            Assert.Contains("id:bigint", spark[1].RootElement.GetProperty("schema").GetString());
            Assert.Contains("s:struct<a:int,b:string>", spark[3].RootElement.GetProperty("schema").GetString());
            Assert.Contains("arr:array<struct<x:int,y:string>>", spark[3].RootElement.GetProperty("schema").GetString());

            // Spark writes on top: the kernel reads what it wrote.
            (string, string)[] items = [
                         (mapped, "INSERT INTO {table} (id, name, score) VALUES (9, 'z', 9.5)"),
                         (widened, "INSERT INTO {table} VALUES (6000000000)"),
                         (replaced, "INSERT INTO {table} VALUES (8, false)"),
                         (nested, "INSERT INTO {table} VALUES (3, named_struct('a', 3, 'b', 'spark'), array(named_struct('x', 3, 'y', 'spark')))"),
                     ];
            foreach (var (path, statement) in items)
            {
                JsonDocument after = LocalSpark.Run("sql", path, statement)[0];
                AssertSameRows(path, after.RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(path)));
            }
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void Kernel_ReadsWidenedColumns_SkipsSafely_AndRewritesOldFiles()
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_spark_{Guid.NewGuid():N}");
        try
        {
            // Spark widens every kind of column after the first insert: the first file holds the older types.
            string table = Path.Combine(root, "widened");
            JsonDocument spark = LocalSpark.Run("create_widened", table)[0];
            AssertSameRows(table, spark.RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(table)));
            Assert.Contains("\"typeWidening\"", string.Concat(Directory.GetFiles(Path.Combine(table, "_delta_log"), "*.json").Select(File.ReadAllText)));

            // The first file's largest f is the float 0.1, a little above the double 0.1: f > 0.1 must keep it.
            var kept = KernelRows(DeltaKernelScan.Scan(table,
                filter: Kaminari.Seseragi.Lakehouse.Skipping.Predicate.Gt(new Kaminari.Seseragi.Lakehouse.Skipping.ColumnPath("f"), 0.1)));
            Assert.Contains(kept.EnumerateArray(), row => row.GetProperty("id").GetInt64() == 1);

            // Deleting a row rewrites the old file in the table's current types; Spark reads the result.
            var result = DeltaKernelDelete.Delete(table, PolarsWrapper.Eq(PolarsWrapper.Col("id"), PolarsWrapper.Lit(2L)));
            Assert.Equal(1, result.RewrittenFiles);
            JsonDocument after = LocalSpark.Run("read", table)[0];
            AssertSameRows(table, after.RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(table)));
            Assert.Equal(2, after.RootElement.GetProperty("rows").GetArrayLength());
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    /// <summary>ids 1..4 east, 5..9 west (one file each), then 10 west (a file of one row).</summary>
    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void TablePropertiesTheKernelSets_MatchSparks_AndSparkWritesWithThem()
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_spark_{Guid.NewGuid():N}");
        try
        {
            static ProtocolAction ProtocolOf(string path) => Snapshot.Load(new LocalFileSystem(path)).Protocol;
            static void AssertSameProtocol(string what, ProtocolAction spark, ProtocolAction kernel)
            {
                Assert.True((spark.MinReaderVersion, spark.MinWriterVersion) == (kernel.MinReaderVersion, kernel.MinWriterVersion),
                    $"{what}: Spark {spark.MinReaderVersion}/{spark.MinWriterVersion}, kernel {kernel.MinReaderVersion}/{kernel.MinWriterVersion}");
                Assert.Equal(spark.ReaderFeatures?.Order(), kernel.ReaderFeatures?.Order());
                Assert.Equal(spark.WriterFeatures?.Order(), kernel.WriterFeatures?.Order());
            }

            // The same ALTER on twin tables, once by Spark and once by the kernel: the same protocol.
            (string Property, string Value)[] alters =
            [
                ("delta.enableDeletionVectors", "true"), ("delta.enableChangeDataFeed", "true"), ("delta.columnMapping.mode", "name"),
                ("delta.enableInCommitTimestamps", "true"), ("delta.feature.timestampNtz", "supported"),
            ];
            foreach (var (property, value) in alters)
            {
                string name = property.Replace('.', '_');
                string bySpark = Path.Combine(root, name + "_spark"), byKernel = Path.Combine(root, name + "_kernel");
                CreateTable(bySpark, []);
                CreateTable(byKernel, []);
                LocalSpark.Run("sql", bySpark, $"ALTER TABLE {{table}} SET TBLPROPERTIES ('{property}' = '{value}')");
                Assert.Equal(2, DeltaKernelAlter.SetTableProperties(byKernel, new Dictionary<string, string> { [property] = value }));
                AssertSameProtocol(property, ProtocolOf(bySpark), ProtocolOf(byKernel));
            }

            // The tables below checkpoint every second version: the alter commits (v2) and v4 get checkpoints, which
            // both sides then read.
            static Dictionary<string, string> Checkpointed() => new() { ["delta.checkpointInterval"] = "2" };
            static void AssertCheckpointed(string path) =>
                Assert.True(File.Exists(Path.Combine(path, "_delta_log", "00000000000000000002.checkpoint.parquet")), $"{path}: no checkpoint at v2");

            // Deletion vectors added by the kernel: the kernel's delete and then Spark's write vectors, and both
            // read the result.
            string vectors = Path.Combine(root, "dv");
            CreateTable(vectors, Checkpointed());
            Assert.Equal(2, DeltaKernelAlter.AddFeature(vectors, "deletionVectors"));
            DeltaKernelDelete.Delete(vectors, PolarsWrapper.Eq(PolarsWrapper.Col("id"), PolarsWrapper.Lit(2)));
            Assert.Contains(Snapshot.Load(new LocalFileSystem(vectors)).Files, f => f.DeletionVector is not null);
            JsonDocument afterDelete = LocalSpark.Run("delete", vectors, "id IN (1, 6)")[0];
            AssertSameRows(vectors, afterDelete.RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(vectors)));
            Assert.Equal(7, afterDelete.RootElement.GetProperty("rows").GetArrayLength());
            AssertCheckpointed(vectors);

            // The change data feed turned on by the kernel: the kernel's delete and Spark's update feed it, and
            // both read the same feed.
            string changes = Path.Combine(root, "cdf");
            CreateTable(changes, Checkpointed());
            DeltaKernelAlter.SetTableProperties(changes, new Dictionary<string, string> { ["delta.enableChangeDataFeed"] = "true" });
            DeltaKernelDelete.Delete(changes, PolarsWrapper.Eq(PolarsWrapper.Col("id"), PolarsWrapper.Lit(3)));
            LocalSpark.Run("update", changes, "price = 0", "id > 7");
            List<JsonDocument> feed = LocalSpark.Run("read_changes_from", changes, "2");
            AssertSameRows(changes, feed[0].RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(changes)));
            AssertSameRows(changes + " (change feed)", feed[1].RootElement.GetProperty("rows"), KernelRows(ChangeFeedWithoutTime(changes, 2)));
            Assert.Equal(7, feed[1].RootElement.GetProperty("rows").GetArrayLength()); // delete of 3; 8, 9, 10 pre and post images
            AssertCheckpointed(changes);

            // Column mapping turned on by the kernel: the kernel appends with a new column (schema evolution under
            // mapping), Spark renames a column, and both read the old files by their physical names.
            string mapped = Path.Combine(root, "mapping");
            CreateTable(mapped, Checkpointed());
            DeltaKernelAlter.SetTableProperties(mapped, new Dictionary<string, string> { ["delta.columnMapping.mode"] = "name" });
            using (DataFrame typed = Typed([11], "east"))
            using (DataFrame wider = typed.WithColumns(Polars.CSharp.Polars.Lit(7).Alias("extra")))
                DeltaKernelWrite.Write(mapped, PolarsWrapper.LazyClone(wider.Lazy().Handle), KernelWriteMode.Append, canEvolve: true);
            JsonDocument renamed = LocalSpark.Run("sql", mapped, "ALTER TABLE {table} RENAME COLUMN price TO cost")[0];
            string sparkSchema = renamed.RootElement.GetProperty("schema").GetString()!;
            Assert.Contains("cost", sparkSchema);
            Assert.Contains("extra", sparkSchema);
            AssertSameRows(mapped, renamed.RootElement.GetProperty("rows"), KernelRows(DeltaKernelScan.Scan(mapped)));
            Assert.Equal(11, renamed.RootElement.GetProperty("rows").GetArrayLength());
            AssertCheckpointed(mapped);

            // In-commit timestamps turned on by the kernel: the kernel and then Spark append after them, and time
            // travel by the enablement timestamp finds the kernel's alter.
            string timed = Path.Combine(root, "ict");
            CreateTable(timed, Checkpointed());
            DeltaKernelAlter.SetTableProperties(timed, new Dictionary<string, string> { ["delta.enableInCommitTimestamps"] = "true" });
            Write(timed, Typed([11], "east"), KernelWriteMode.Append);
            LocalSpark.Run("sql", timed, "INSERT INTO {table} SELECT * FROM {table} WHERE id = 1");
            Snapshot afterInsert = Snapshot.Load(new LocalFileSystem(timed));
            long enabledAt = long.Parse(afterInsert.Metadata.Configuration[CommitTimeline.EnablementTimestampKey]);
            Assert.Equal(2, Snapshot.LoadAsOf(new LocalFileSystem(timed), DateTimeOffset.FromUnixTimeMilliseconds(enabledAt)).Version);
            Assert.Contains("\"inCommitTimestamp\"", File.ReadAllText(Path.Combine(timed, "_delta_log", "00000000000000000003.json")));
            Assert.Equal(12, LocalSpark.Run("read", timed)[0].RootElement.GetProperty("rows").GetArrayLength());
            AssertCheckpointed(timed);
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    // ------------------------------------------------------------------ row tracking and identity columns

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void RowTracking_KernelOperations_GiveTheRowIdsSparkReads()
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_spark_{Guid.NewGuid():N}");
        try
        {
            string table = Path.Combine(root, "tracked");
            CreateTable(table, new() { ["delta.enableRowTracking"] = "true" });
            AssertSameRowIds(table, "created");

            DeltaKernelDelete.Delete(table, PolarsWrapper.Eq(PolarsWrapper.Col("id"), PolarsWrapper.Lit(2)));
            AssertSameRowIds(table, "after the kernel's delete");
            DeltaKernelUpdate.Update(table, PolarsWrapper.Eq(PolarsWrapper.Col("id"), PolarsWrapper.Lit(3)), [("price", PolarsWrapper.Lit(0.0))]);
            AssertSameRowIds(table, "after the kernel's update");
            using (DataFrame source = Typed([4, 11], "east"))
            {
                DeltaKernelMerge.Merge(table, PolarsWrapper.LazyClone(source.Lazy().Handle), ["id"],
                    [new(MergeClauseKind.MatchedUpdate, PolarsWrapper.Lit(true)), new(MergeClauseKind.NotMatchedInsert, PolarsWrapper.Lit(true))]);
            }
            AssertSameRowIds(table, "after the kernel's merge");
            var beforeOptimize = KernelRowIds(table);
            DeltaKernelOptimize.Optimize(table, zOrderColumns: ["id"]);
            AssertSameRowIds(table, "after the kernel's optimize");
            Assert.Equal(beforeOptimize, KernelRowIds(table));

            // Spark updates on top (materializing ids in its own files); the kernel's delete keeps them.
            LocalSpark.Run("sql", table, "UPDATE {table} SET price = -1 WHERE id IN (5, 6)");
            var beforeDelete = KernelRowIds(table);
            DeltaKernelDelete.Delete(table, PolarsWrapper.Eq(PolarsWrapper.Col("id"), PolarsWrapper.Lit(5)));
            AssertSameRowIds(table, "after the kernel's delete on Spark's update");
            Assert.Equal(beforeDelete.Where(r => r.Id != 5), KernelRowIds(table));
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void RowTracking_OnSparksTables_TheKernelKeepsTheIds()
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_spark_{Guid.NewGuid():N}");
        try
        {
            bool[] vectorsValues = [false, true];
            foreach (bool vectors in vectorsValues)
            {
                string table = Path.Combine(root, vectors ? "dv" : "plain");
                LocalSpark.Run("sql", table,
                    "CREATE TABLE {table} (id INT, region STRING, price DOUBLE) USING delta TBLPROPERTIES ('delta.enableRowTracking'='true'" +
                    (vectors ? ", 'delta.enableDeletionVectors'='true')" : ")"));
                LocalSpark.Run("sql", table, "INSERT INTO {table} SELECT id, IF(id % 2 = 0, 'east', 'west'), id * 1.5 FROM RANGE(1, 9)");
                LocalSpark.Run("sql", table, "UPDATE {table} SET price = 0 WHERE id IN (1, 2)");
                var spark = KernelRowIds(table);
                AssertSameRowIds(table, "Spark's table");

                DeltaKernelDelete.Delete(table, PolarsWrapper.Eq(PolarsWrapper.Col("id"), PolarsWrapper.Lit(3)));
                DeltaKernelUpdate.Update(table, PolarsWrapper.Eq(PolarsWrapper.Col("id"), PolarsWrapper.Lit(4)), [("price", PolarsWrapper.Lit(9.0))]);
                AssertSameRowIds(table, "after the kernel's delete and update");
                var after = KernelRowIds(table);
                // Untouched rows keep id and version; the updated row keeps its id under a newer version.
                Assert.Equal(spark.Where(r => r.Id is not (3 or 4)), after.Where(r => r.Id != 4));
                var (_, oldId, oldVersion) = spark.Single(r => r.Id == 4);
                var (_, newId, newVersion) = after.Single(r => r.Id == 4);
                Assert.Equal(oldId, newId);
                Assert.True(newVersion > oldVersion);
            }
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void RowTracking_SuspendedAndResumed_ByTheKernelAndSparkInTurn()
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_spark_{Guid.NewGuid():N}");
        try
        {
            static bool AllFilesHaveIds(string table) => Snapshot.Load(new LocalFileSystem(table)).Files.All(f => f.BaseRowId is not null);

            // The kernel suspends and appends; Spark resumes, appends, and the kernel turns tracking on.
            string byKernel = Path.Combine(root, "kernel");
            CreateTable(byKernel, new() { ["delta.enableRowTracking"] = "true" });
            DeltaKernelAlter.SetTableProperties(byKernel, new Dictionary<string, string>
            {
                ["delta.enableRowTracking"] = "false", ["delta.rowTrackingSuspended"] = "true",
            });
            Write(byKernel, Typed([11], "east"), KernelWriteMode.Append);
            Assert.False(AllFilesHaveIds(byKernel));
            LocalSpark.Run("sql", byKernel, "ALTER TABLE {table} SET TBLPROPERTIES ('delta.rowTrackingSuspended'='false')");
            LocalSpark.Run("sql", byKernel, "INSERT INTO {table} SELECT * FROM {table} WHERE id = 1");
            DeltaKernelAlter.SetTableProperties(byKernel, new Dictionary<string, string> { ["delta.enableRowTracking"] = "true" });
            Assert.True(AllFilesHaveIds(byKernel));
            AssertSameRowIds(byKernel, "after Spark resumed and the kernel turned tracking on");

            // Spark suspends and appends; the kernel appends (no ids) and resumes with tracking on in one change.
            string bySpark = Path.Combine(root, "spark");
            CreateTable(bySpark, new() { ["delta.enableRowTracking"] = "true" });
            LocalSpark.Run("sql", bySpark, 
                "ALTER TABLE {table} SET TBLPROPERTIES ('delta.enableRowTracking'='false', 'delta.rowTrackingSuspended'='true')");
            LocalSpark.Run("sql", bySpark, "INSERT INTO {table} SELECT * FROM {table} WHERE id = 1");
            Write(bySpark, Typed([12], "west"), KernelWriteMode.Append);
            Assert.False(AllFilesHaveIds(bySpark));
            var error = Assert.ThrowsAny<Exception>(() =>
                DeltaKernelAlter.SetTableProperties(bySpark, new Dictionary<string, string> { ["delta.enableRowTracking"] = "true" }));
            Assert.Contains("both set to true", error.Message);
            DeltaKernelAlter.SetTableProperties(bySpark, new Dictionary<string, string>
            {
                ["delta.enableRowTracking"] = "true", ["delta.rowTrackingSuspended"] = "false",
            });
            Assert.True(AllFilesHaveIds(bySpark));
            AssertSameRowIds(bySpark, "after the kernel resumed with tracking on");
            var ids = KernelRowIds(bySpark).Select(r => r.RowId).ToList();
            Assert.Equal(ids.Count, ids.Distinct().Count());
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void IdentityColumns_TheKernelAndSparkTakeTurns_WithoutRepeatingAValue()
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_spark_{Guid.NewGuid():N}");
        try
        {
            static void Append(string table, params string[] values)
            {
                using DataFrame rows = DataFrame.FromColumns(new { v = values });
                DeltaKernelWrite.Write(table, PolarsWrapper.LazyClone(rows.Lazy().Handle), KernelWriteMode.Append);
            }
            static List<(string V, long? Id)> Read(JsonDocument spark) =>
                [.. spark.RootElement.GetProperty("rows").EnumerateArray()
                    .Select(r => (r.GetProperty("v").GetString()!, r.GetProperty("id").ValueKind == JsonValueKind.Null ? (long?)null : r.GetProperty("id").GetInt64()))];

            // GENERATED ALWAYS, start 10, step 5: the kernel, Spark and the kernel again append.
            string always = Path.Combine(root, "always");
            LocalSpark.Run("create_identity", always, "always", "10", "5");
            Append(always, "k1", "k2", "k3");
            var afterSpark = Read(LocalSpark.Run("sql", always, "INSERT INTO {table} (v) VALUES ('s1'), ('s2')")[0]);
            Append(always, "k4");
            var all = Read(LocalSpark.Run("read", always)[0]);
            Assert.Equal(6, all.Count);
            Assert.Equal(6, all.Select(r => r.Id).Distinct().Count());
            Assert.All(all, r => Assert.True(r.Id >= 10 && (r.Id - 10) % 5 == 0, $"{r.V}: {r.Id}"));
            Assert.Equal([10L, 15L, 20L], all.Where(r => r.V.StartsWith('k') && r.V != "k4").Select(r => r.Id!.Value).Order());
            Assert.All(all.Where(r => r.V.StartsWith('s')), r => Assert.True(r.Id > 20));
            Assert.True(all.Single(r => r.V == "k4").Id > all.Where(r => r.V.StartsWith('s')).Max(r => r.Id));
            Assert.Contains("GENERATED ALWAYS", Assert.ThrowsAny<Exception>(() =>
            {
                using DataFrame given = DataFrame.FromColumns(new { id = new[] { 1L }, v = new[] { "x" } });
                DeltaKernelWrite.Write(always, PolarsWrapper.LazyClone(given.Lazy().Handle), KernelWriteMode.Append);
            }).Message);

            // GENERATED BY DEFAULT: values given are kept and do not move the mark; Spark's next values follow ours.
            string byDefault = Path.Combine(root, "by_default");
            LocalSpark.Run("create_identity", byDefault, "default", "1", "1");
            using (DataFrame given = DataFrame.FromColumns(new { id = new[] { 500L }, v = new[] { "given" } }))
                DeltaKernelWrite.Write(byDefault, PolarsWrapper.LazyClone(given.Lazy().Handle), KernelWriteMode.Append);
            Append(byDefault, "k1", "k2");
            var rows = Read(LocalSpark.Run("sql", byDefault, "INSERT INTO {table} (v) VALUES ('s1')")[0]);
            Assert.Equal(500L, rows.Single(r => r.V == "given").Id);
            Assert.Equal([1L, 2L], rows.Where(r => r.V.StartsWith('k')).Select(r => r.Id!.Value).Order());
            Assert.True(rows.Single(r => r.V == "s1").Id > 2);
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    /// <summary>Every live row's (id, row id, row commit version) as the kernel derives them, by id.</summary>
    private static List<(long Id, long RowId, long Version)> KernelRowIds(string table)
    {
        Snapshot snapshot = Snapshot.Load(new LocalFileSystem(table));
        var columns = RowTracking.MaterializedColumns(snapshot.Metadata)
            ?? throw new InvalidOperationException("The table names no materialized row tracking columns.");
        var result = new List<(long, long, long)>();
        foreach (AddAction file in snapshot.Files)
        {
            using LazyFrameHandle lf = DeltaKernelScan.ScanFile(new LocalFileSystem(table), table, snapshot, file, CloudArgs.Local, rowTracking: columns);
            using DataFrameHandle df = PolarsWrapper.LazyCollect(
                PolarsWrapper.LazySelect(lf,
                [
                    PolarsWrapper.ExprCast(PolarsWrapper.Col("id"), PolarsWrapper.DataTypeExprFromDataType(PolarsWrapper.NewPrimitiveType((int)PlDataType.Int64)), strict: true, wrapNumerical: false),
                    PolarsWrapper.Col(DeltaKernelScan.RowIdColumn),
                    PolarsWrapper.Col(DeltaKernelScan.RowCommitVersionColumn),
                ]), PlEngine.Auto);
            long[] ids = Longs(df, "id"), rowIds = Longs(df, DeltaKernelScan.RowIdColumn), versions = Longs(df, DeltaKernelScan.RowCommitVersionColumn);
            for (int i = 0; i < ids.Length; i++) result.Add((ids[i], rowIds[i], versions[i]));
        }
        return [.. result.OrderBy(r => r.Item1).ThenBy(r => r.Item2)];

        static long[] Longs(DataFrameHandle df, string name)
        {
            using var column = (Apache.Arrow.Int64Array)Polars.NET.Core.Helpers.EngineExprs.ArrowColumn(df, name);
            return column.Values.ToArray();
        }
    }

    /// <summary>Spark's _metadata.row_id and row_commit_version equal the kernel's, and the ids are unique.</summary>
    private static void AssertSameRowIds(string table, string step)
    {
        JsonDocument spark = LocalSpark.Run("row_ids", table)[0];
        var expected = spark.RootElement.GetProperty("rows").EnumerateArray()
            .Select(r => (r.GetProperty("id").GetInt64(), r.GetProperty("row_id").GetInt64(), r.GetProperty("row_commit_version").GetInt64()))
            .OrderBy(r => r.Item1).ThenBy(r => r.Item2).ToList(); // rows of one id in row id order (files come in any order)
        var actual = KernelRowIds(table);
        Assert.True(expected.SequenceEqual(actual), $"{step}: Spark {string.Join(" ", expected)} / kernel {string.Join(" ", actual)}");
        Assert.Equal(actual.Count, actual.Select(r => r.RowId).Distinct().Count());
    }

    private static void CreateTable(string path, Dictionary<string, string> properties)
    {
        using DataFrame east = Typed([1, 2, 3, 4], "east"), west = Typed([5, 6, 7, 8, 9], "west");
        using DataFrame first = east.VStack(west);
        DeltaKernelWrite.Write(path, PolarsWrapper.LazyClone(first.Lazy().Handle), KernelWriteMode.ErrorIfExists, ["region"], null, properties);
        Write(path, Typed([10], "west"), KernelWriteMode.Append);
    }

    private static DataFrame Typed(int[] ids, string region) => DataFrame.FromColumns(new
    {
        id = ids,
        region = ids.Select(_ => region).ToArray(),
        price = ids.Select(i => i * 1.5).ToArray(),
        day = ids.Select(i => new DateOnly(2024, 1, i)).ToArray(),
        at = ids.Select(i => new DateTimeOffset(2024, 1, i, 8, 30, 0, 123, TimeSpan.Zero).AddTicks(4560)).ToArray(),
        amount = ids.Select(i => i + 0.25m).ToArray(),
        flag = ids.Select(i => i % 2 == 0).ToArray(),
        note = ids.Select(i => i == 2 ? null : new string('x', i * 20)).ToArray(),
    });

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void NonFinitePartitionValues_RoundTripWithSpark()
    {
        // NaN and the infinities have no JSON number; their partition values are Java's Double.toString both ways.
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_spark_{Guid.NewGuid():N}");
        string[] expected = ["NaN", "Infinity", "-Infinity", "1.5", ""];
        try
        {
            // The kernel writes, Spark reads (the values as Spark prints them: JSON has no NaN either).
            string ours = Path.Combine(root, "ours");
            using (var df = DataFrame.FromColumns(new { Id = new[] { 1, 2, 3, 4, 5 }, P = new double?[] { double.NaN, double.PositiveInfinity, double.NegativeInfinity, 1.5, null } }))
                Write(ours, df, KernelWriteMode.ErrorIfExists, ["P"]);
            JsonElement rows = LocalSpark.Run("query", ours, "SELECT Id, CAST(P AS STRING) AS P FROM {table} ORDER BY Id")[0].RootElement.GetProperty("rows");
            Assert.Equal(expected, rows.EnumerateArray().Select(r => r.GetProperty("P").GetString() ?? ""));

            // Spark writes, the kernel reads: Spark's partition values are the same strings.
            string theirs = Path.Combine(root, "theirs");
            LocalSpark.Run("query", theirs, "CREATE TABLE {table} (Id INT, P DOUBLE) USING delta PARTITIONED BY (P)");
            LocalSpark.Run("query", theirs, "INSERT INTO {table} VALUES (1, double('NaN')), (2, double('Infinity')), (3, double('-Infinity')), (4, 1.5), (5, NULL)");
            string[] logged = [.. Directory.GetFiles(Path.Combine(theirs, "_delta_log"), "*.json")
                .SelectMany(File.ReadLines).Select(l => JsonDocument.Parse(l).RootElement)
                .Where(a => a.TryGetProperty("add", out _)).Select(a => a.GetProperty("add").GetProperty("partitionValues").GetProperty("P").GetString() ?? "")
                .OrderBy(v => v, StringComparer.Ordinal)];
            Assert.Equal(expected.OrderBy(v => v, StringComparer.Ordinal), logged);
            using DataFrameHandle read = PolarsWrapper.LazyCollect(PolarsWrapper.LazyFrameSort(DeltaKernelScan.Scan(theirs), [PolarsWrapper.Col("Id")], [false], [false], maintainOrder: false), PlEngine.Auto);
            using Apache.Arrow.RecordBatch batch = Polars.NET.Core.Arrow.ArrowFfiBridge.ExportDataFrame(read);
            var p = (Apache.Arrow.DoubleArray)batch.Column(batch.Schema.GetFieldIndex("P"));
            Assert.True(double.IsNaN(p.GetValue(0)!.Value));
            Assert.Equal([double.PositiveInfinity, double.NegativeInfinity, 1.5], [p.GetValue(1)!.Value, p.GetValue(2)!.Value, p.GetValue(3)!.Value]);
            Assert.True(p.IsNull(4));
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    private static void Write(string path, DataFrame df, KernelWriteMode mode, string[]? partitionBy = null)
    {
        using (df)
            DeltaKernelWrite.Write(path, PolarsWrapper.LazyClone(df.Lazy().Handle), mode, partitionBy);
    }

    private static LazyFrameHandle ChangeFeedWithoutTime(string path, long start = 0)
    {
        LazyFrameHandle lf = DeltaKernelScan.ReadChangeFeed(path, start);
        string[] keep = [.. PolarsSchemaExtractor.GetColumnNames(lf).Where(c => c != DeltaKernelScan.CommitTimestampColumn)];
        return PolarsWrapper.LazySelect(lf, [.. keep.Select(PolarsWrapper.Col)]);
    }

    /// <summary>Rows of a kernel frame in the canonical form of the interop script.</summary>
    private static JsonElement KernelRows(LazyFrameHandle lf)
    {
        var exprs = new List<ExprHandle>();
        foreach (var (name, type) in PolarsSchemaExtractor.GetFields(lf))
        {
            using (type)
            {
                PlDataType? target = PolarsWrapper.GetDataTypeKind(type) switch
                {
                    PlDataType.Date => PlDataType.Int32,
                    PlDataType.Datetime => PlDataType.Int64,
                    _ => null,
                };
                ExprHandle col = PolarsWrapper.Col(name);
                if (target is PlDataType t)
                {
                    using DataTypeHandle dt = PolarsWrapper.NewPrimitiveType((int)t);
                    col = PolarsWrapper.ExprCast(col, PolarsWrapper.DataTypeExprFromDataType(dt), strict: true, wrapNumerical: false);
                }
                exprs.Add(PolarsWrapper.Alias(col, name));
            }
        }
        using DataFrameHandle df = PolarsWrapper.LazyCollect(PolarsWrapper.LazySelect(lf, [.. exprs]), PlEngine.Auto);
        using NativeBuffer json = Polars.NET.Core.Json.ManagedJson.WriteJsonNativeMemory(df, PlJsonFormat.Json);
        using JsonDocument doc = JsonDocument.Parse(json.Memory.ToArray());
        return doc.RootElement.Clone();
    }

    private static void AssertSameRows(string table, JsonElement spark, JsonElement kernel)
    {
        // Rows sort by id, then (in a change feed) version and change type.
        static string Key(JsonElement row)
        {
            string Part(string name) => row.TryGetProperty(name, out JsonElement v) ? v.ToString().PadLeft(12) : "";
            return Part(row.EnumerateObject().First().Name) + "|" + Part("_commit_version") + "|" + Part("_change_type");
        }
        var expected = spark.EnumerateArray().OrderBy(Key, StringComparer.Ordinal).ToList();
        var actual = kernel.EnumerateArray().OrderBy(Key, StringComparer.Ordinal).ToList();
        Assert.True(expected.Count == actual.Count, $"{table}: Spark has {expected.Count} rows, the kernel {actual.Count}");
        for (int i = 0; i < expected.Count; i++)
        {
            Assert.True(JsonEqual(expected[i], actual[i]),
                $"{table}, row {i}:\nSpark:  {expected[i].GetRawText()}\nkernel: {actual[i].GetRawText()}");
        }
    }

    /// <summary>Equal JSON values; numbers by value, object properties by name (Spark and the engine may order them alike or not).</summary>
    private static bool JsonEqual(JsonElement a, JsonElement b)
    {
        if (a.ValueKind == JsonValueKind.Number && b.ValueKind == JsonValueKind.Number) return a.GetDouble() == b.GetDouble();
        if (a.ValueKind != b.ValueKind) return false;
        switch (a.ValueKind)
        {
            case JsonValueKind.Object:
            {
                var bProps = b.EnumerateObject().ToDictionary(p => p.Name, p => p.Value);
                var aProps = a.EnumerateObject().ToList();
                return aProps.Count == bProps.Count && aProps.All(p => bProps.TryGetValue(p.Name, out JsonElement v) && JsonEqual(p.Value, v));
            }
            case JsonValueKind.Array:
                return a.GetArrayLength() == b.GetArrayLength() && a.EnumerateArray().Zip(b.EnumerateArray()).All(p => JsonEqual(p.First, p.Second));
            case JsonValueKind.String:
                return a.GetString() == b.GetString();
            default:
                return true; // null, true, false: equal kinds
        }
    }
}
