using Kaminari.Inazuma.Execution;

namespace Kaminari;

/// <summary>
/// What all queries of the process go by: how much memory they may have before what they hold goes to temporary files, and where those lie. A query takes the settings there are as it begins to run.
/// </summary>
/// <example>
/// <code>
/// QuerySettings.MemoryLimit = 4L &lt;&lt; 30;                // 4 GiB
/// QuerySettings.TemporaryDirectory = "/data/scratch";
/// </code>
/// </example>
public static class QuerySettings
{
    /// <summary>
    /// The bytes the process may hold, by its rows and its managed objects, before a sort, a grouping or a join writes rows to a temporary file; null (the default): seven tenths of the memory the process may use,
    /// which is the machine's, or three quarters of its container's. It is no wall: what cannot be written is held all the same.
    /// Of a limit that is all the process may use, or more, the last eighth is kept free: rows are written before it is reached.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">It is not above 0.</exception>
    public static long? MemoryLimit
    {
        get => QueryMemory.ProcessLimit is > 0 and var limit ? limit : null;
        set
        {
            if (value is { } limit) ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit, nameof(value));
            QueryMemory.ProcessLimit = value ?? 0;
        }
    }

    /// <summary>
    /// Where those files are made (the directory too, where it is not there); null (the default): <c>/var/tmp</c>, on Windows the user's directory for temporary files. A directory on a disk with room: one that is
    /// memory itself, as <c>/tmp</c> often is on Linux, saves none. The files are gone with the query, and with the process however that ends.
    /// </summary>
    public static string? TemporaryDirectory
    {
        get => QueryMemory.ProcessDirectory;
        set => QueryMemory.ProcessDirectory = value;
    }
}
