using System.Diagnostics;
using System.Text.Json;

namespace Polars.Integration.Tests.Fixtures;

/// <summary>
/// The Iceberg oracles of the integration tests, run as processes: Spark 4.1 with Iceberg 1.12 (SESERAGI_ICEBERG_SPARK_PYTHON,
/// default ~/.cache/seseragi/iceberg-spark41-venv/bin/python; SESERAGI_SPARK_JAVA_HOME, default ~/.local/jdk-21) and
/// pyiceberg 0.12 (SESERAGI_PYICEBERG_PYTHON, default ~/.cache/seseragi/iceberg-venv/bin/python).
/// </summary>
public static class IcebergOracles
{
    private static string Home => Environment.GetFolderPath(Environment.SpecialFolder.UserProfile);

    /// <summary>The Python of the Spark 4.1 + Iceberg environment.</summary>
    public static string SparkPython => Environment.GetEnvironmentVariable("SESERAGI_ICEBERG_SPARK_PYTHON")
                                        ?? Path.Combine(Home, ".cache", "seseragi", "iceberg-spark41-venv", "bin", "python");

    /// <summary>Why a test that starts Spark with Iceberg is skipped, or null when it runs.</summary>
    internal static string? SparkSkipReason => SparkTests.SkipReason(File.Exists(SparkPython),
        $"No Spark with Iceberg: set SESERAGI_ICEBERG_SPARK_PYTHON (looked for {SparkPython}).");

    /// <summary>
    /// Runs Spark SQL with a script of the Spark directory (its catalog given by <paramref name="argument"/>) and returns
    /// the rows of each query (a statement starting with <c>Q:</c>, of one string column), in order.
    /// </summary>
    public static List<string[]> Spark(string script, string argument, params string[] statements)
    {
        SparkTests.EnsureEnabled();
        string python = SparkPython;
        var start = new ProcessStartInfo(python) { RedirectStandardInput = true, RedirectStandardOutput = true, RedirectStandardError = true, WorkingDirectory = Path.GetTempPath() };
        foreach (string arg in (string[])["-I", Path.Combine(AppContext.BaseDirectory, "Spark", script), argument]) start.ArgumentList.Add(arg);
        start.Environment["JAVA_HOME"] = Environment.GetEnvironmentVariable("SESERAGI_SPARK_JAVA_HOME") ?? Path.Combine(Home, ".local", "jdk-21");
        start.Environment["SPARK_USER"] = "spark";
        start.Environment["HADOOP_USER_NAME"] = "spark";
        SparkTests.UseLocalDirs(start);
        string output = Run(start, JsonSerializer.Serialize(statements, IcebergRestJson.Default.StringArray), TimeSpan.FromMinutes(10), "Spark");
        return [.. Lines(output).Select(l => JsonDocument.Parse(l).RootElement.GetProperty("rows").EnumerateArray().Select(r => r.GetString()!).ToArray())];
    }

    /// <summary>Runs a script of the Python directory with pyiceberg and returns its last JSON line.</summary>
    public static JsonDocument Pyiceberg(string script, params string[] arguments)
    {
        string python = Environment.GetEnvironmentVariable("SESERAGI_PYICEBERG_PYTHON")
                        ?? Path.Combine(Home, ".cache", "seseragi", "iceberg-venv", "bin", "python");
        var start = new ProcessStartInfo(python) { RedirectStandardInput = true, RedirectStandardOutput = true, RedirectStandardError = true, WorkingDirectory = Path.GetTempPath() };
        foreach (string arg in (string[])["-I", Path.Combine(AppContext.BaseDirectory, "Python", script), .. arguments]) start.ArgumentList.Add(arg);
        return JsonDocument.Parse(Lines(Run(start, "", TimeSpan.FromMinutes(3), "pyiceberg")).Last());
    }

    /// <summary>The rows pyiceberg reads of a table by its metadata file, each a JSON object's text (sorted).</summary>
    public static string[] PyicebergRows(string metadataFile, string? rowFilter = null)
    {
        using JsonDocument read = rowFilter is null ? Pyiceberg("pyiceberg_read.py", metadataFile) : Pyiceberg("pyiceberg_read.py", metadataFile, rowFilter);
        return [.. read.RootElement.GetProperty("rows").EnumerateArray().Select(r => r.GetString()!)];
    }

    private static string Run(ProcessStartInfo start, string input, TimeSpan limit, string what)
    {
        using var process = Process.Start(start)!;
        process.StandardInput.Write(input);
        process.StandardInput.Close();
        Task<string> errors = process.StandardError.ReadToEndAsync();
        Task<string> read = process.StandardOutput.ReadToEndAsync();
        if (!process.WaitForExit(limit))
        {
            process.Kill(entireProcessTree: true);
            throw new TimeoutException($"{what} did not finish within {limit.TotalMinutes} minutes.");
        }
        if (process.ExitCode != 0) throw new InvalidOperationException($"{what} failed ({process.ExitCode}): {errors.Result[^Math.Min(4000, errors.Result.Length)..]}");
        return read.Result;
    }

    private static IEnumerable<string> Lines(string output) => output.Split('\n', StringSplitOptions.RemoveEmptyEntries).Where(static l => l.StartsWith('{'));
}
