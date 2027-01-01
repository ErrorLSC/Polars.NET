using System.Collections.Concurrent;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Lakehouse.Storage;

namespace Kaminari.Inazuma.Lakehouse;

/// <summary>A directory of Delta tables: each in a directory of its own, or in one of a folder there. A table is one object however it is named, so that its log is read once, and a run reads one version of it.</summary>
internal sealed class DeltaDirectory
{
    private static readonly EnumerationOptions s_all = new() { AttributesToSkip = 0, IgnoreInaccessible = true };

    private readonly ConcurrentDictionary<string, LakeTable> _tables = new(StringComparer.Ordinal);

    public DeltaDirectory(string directory)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);
        string root = StorageLocations.TableLocation(directory);
        if (StorageLocations.IsUrl(root)) throw new NotSupportedException($"A lake is a directory of this machine, not '{directory}': the tables of object stores are not read yet.");
        Root = Path.GetFullPath(root);
    }

    public string Root { get; }

    /// <summary>The table in a directory, whether there is one or not.</summary>
    public LakeTable Table(string directory) => _tables.GetOrAdd(directory, static d => new(d));

    /// <summary>Another for a table that was known as missing, which what is being planned has taken for that.</summary>
    public LakeTable Anew(string directory, LakeTable missing)
    {
        _tables.TryUpdate(directory, new(directory), missing);
        return Table(directory);
    }

    /// <summary>Whether a table right under the root was read by this name, in any case.</summary>
    public bool Knows(string name) => _tables.Any(t => t.Value.Known is not MissingTable && Path.GetDirectoryName(t.Key) == Root && Path.GetFileName(t.Key).Equals(name, StringComparison.OrdinalIgnoreCase));

    /// <summary>The directories in one that a name means: the one of this very name, else, where case does not count, those alike but for it.</summary>
    public static string[] Find(string within, string name, bool isExact)
    {
        string[] alike = [.. Directory.EnumerateDirectories(within, "*", s_all).Where(d => Path.GetFileName(d).Equals(name, StringComparison.OrdinalIgnoreCase))];
        string[] exact = [.. alike.Where(d => Path.GetFileName(d) == name)];
        return exact.Length > 0 || isExact ? exact : alike;
    }

    public static bool IsTable(string directory) => Directory.Exists(Path.Combine(directory, "_delta_log"));

    /// <summary>The names of the tables right in a directory, and with <paramref name="folders"/> those in its folders, each of its two parts; in order.</summary>
    public static string[][] List(string within, bool folders)
    {
        List<string[]> names = [];
        foreach (string directory in Shown(within))
        {
            if (IsTable(directory)) names.Add([Path.GetFileName(directory)]);
            else if (folders) names.AddRange(Shown(directory).Where(IsTable).Select(d => (string[])[Path.GetFileName(directory), Path.GetFileName(d)]));
        }
        return [.. names];

        // (What begins so is no table to other engines either.)
        static IEnumerable<string> Shown(string within) => Directory.EnumerateDirectories(within, "*", s_all).Where(static d => Path.GetFileName(d)[0] is not ('_' or '.')).Order(StringComparer.Ordinal);
    }
}
