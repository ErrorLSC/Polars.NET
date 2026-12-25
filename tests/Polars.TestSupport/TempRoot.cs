using System.Diagnostics;

namespace Polars.TestSupport;

/// <summary>
/// The temporary directory of one run of a test assembly: a directory of its own under the system's, which
/// <c>Path.GetTempPath</c>, <c>Path.GetTempFileName</c> and <c>Directory.CreateTempSubdirectory</c> give from then on
/// (TMPDIR, as this process and the ones it starts see it; native code that asks the C library keeps the system's). Once the
/// tests ran, what is still there was left by a test: it is named, the run fails (<see cref="LeakCheckFramework"/>), and it
/// is deleted, with the directory itself when the process ends. A run that was killed leaves its directory: the next run of
/// any test assembly removes those whose process is gone.
/// </summary>
internal static class TempRoot
{
    private const string Prefix = "polars-tests-";

    private static readonly Lock s_lock = new();
    private static string? s_root;

    /// <summary>Makes the directory and points TMPDIR at it; once a process.</summary>
    public static void Begin()
    {
        lock (s_lock)
        {
            if (s_root is not null) return;
            string system = Path.GetTempPath();
            RemoveStale(system);
            string root = Path.Combine(system, $"{Prefix}{Environment.ProcessId}");
            Directory.CreateDirectory(root);
            Environment.SetEnvironmentVariable("TMPDIR", root);
            s_root = root;
            AppDomain.CurrentDomain.ProcessExit += static (_, _) => Delete(s_root);
        }
    }

    /// <summary>What the tests left in the directory, each entry with its kind and size, and deletes it; null when there is nothing.</summary>
    public static string? Left()
    {
        if (s_root is not { } root || !Directory.Exists(root)) return null;
        // (Polars makes a directory of its own there for what it spills, and keeps it: not a test's, while it is empty.)
        string polars = Path.Combine(root, $"polars-{Environment.UserName}");
        string[] entries = [.. Directory.EnumerateFileSystemEntries(root).Where(e => e != polars || Directory.EnumerateFileSystemEntries(e).Any()).Order(StringComparer.Ordinal)];
        if (entries.Length == 0) return null;
        string[] lines = [.. entries.Take(40).Select(Describe)];
        foreach (string entry in entries) Delete(entry);
        return $"{entries.Length} temporary file(s) or directories were left by the tests (deleted now; a test that makes one deletes it, also when it fails: `using` a holder that deletes, or try / finally):\n{string.Join('\n', lines)}{(entries.Length > lines.Length ? "\n   …" : "")}";

        static string Describe(string entry)
        {
            try
            {
                if (!Directory.Exists(entry)) return $"   {Path.GetFileName(entry)} ({new FileInfo(entry).Length} bytes)";
                string[] inside = [.. Directory.EnumerateFileSystemEntries(entry, "*", SearchOption.AllDirectories).Take(4).Select(e => Path.GetRelativePath(entry, e))];
                return $"   {Path.GetFileName(entry)}/ ({(inside.Length == 0 ? "empty" : string.Join(", ", inside) + (inside.Length == 4 ? ", …" : ""))})";
            }
            catch (IOException)
            {
                return $"   {Path.GetFileName(entry)}";
            }
        }
    }

    // The directories of runs whose process is gone (killed by a limit, or crashed).
    private static void RemoveStale(string system)
    {
        try
        {
            foreach (string stale in Directory.EnumerateDirectories(system, Prefix + "*"))
            {
                if (int.TryParse(Path.GetFileName(stale).AsSpan(Prefix.Length), out int id) && !Alive(id)) Delete(stale);
            }
        }
        catch (IOException)
        {
        }
        catch (UnauthorizedAccessException)
        {
        }

        static bool Alive(int id)
        {
            try
            {
                using Process process = Process.GetProcessById(id);
                return !process.HasExited;
            }
            catch (ArgumentException)
            {
                return false;
            }
            catch (InvalidOperationException)
            {
                return false;
            }
        }
    }

    private static void Delete(string? path)
    {
        try
        {
            if (Directory.Exists(path)) Directory.Delete(path, recursive: true);
            else if (path is not null) File.Delete(path);
        }
        catch (IOException)
        {
        }
        catch (UnauthorizedAccessException)
        {
        }
    }
}

/// <summary>Tests left temporary files behind (<see cref="TempRoot"/>).</summary>
public sealed class TemporaryFilesLeftException(string report) : Exception(report);
