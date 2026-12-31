namespace Kaminari.Inazuma.Execution;

/// <summary>
/// What the runs of the same stages one after another, over a source that has other rows each time (the round), keep between them: the rows and the tables of the stages that
/// read nothing of it, worked out by the first run and read by the others. Not thread-safe: one run ends before the next begins.
/// </summary>
internal sealed class LastingStages : IDisposable
{
    private readonly Stage[] _stages;
    private readonly bool[] _lasts;
    private readonly SharedRows?[] _kept;
    private bool _complete; // a run got past them all

    public LastingStages(Stage[] stages, IBatchSource round)
    {
        (_stages, _lasts, _kept) = (stages, Lasts(stages, round), new SharedRows?[stages.Length]);
        ReadsTables = stages.Where((stage, s) => !_lasts[s] && stage.Pipelines.Any(p => p.Entry is not null || p.Source is not null && p.Source != round)).Any();
    }

    /// <summary>For runs of <paramref name="stages"/> of which the first one is done: it gathered <paramref name="first"/>, which is this one's from now on.</summary>
    public LastingStages(Stage[] stages, SharedRows first)
    {
        (_stages, _lasts, _kept, _complete) = (stages, new bool[stages.Length], new SharedRows?[stages.Length], true);
        (_lasts[0], _kept[0]) = (true, first);
    }

    // Whether each stage reads neither the round nor a stage that does. (What an entry runs is not looked into; and the last stage's rows are the result, never kept.)
    private static bool[] Lasts(Stage[] stages, IBatchSource round)
    {
        var lasts = new bool[stages.Length];
        for (int s = 0; s < stages.Length - 1; s++) lasts[s] = stages[s].Pipelines.All(p => p.Source != round && p.Entry is null) && stages[s].Reads.All(read => lasts[read]);
        return lasts;
    }

    /// <summary>Whether the runs read a table beside the round again each time.</summary>
    public bool ReadsTables { get; }

    /// <summary>Whether the first run is over: what lasts is there.</summary>
    public bool IsComplete => _complete;

    /// <summary>Whether a run before did this stage, whose rows are then among <paramref name="gathered"/> where a later stage of this run reads them.</summary>
    public bool Has(int stage, SharedRows?[] gathered)
    {
        if (!_complete || !_lasts[stage]) return false;
        if (_kept[stage] is not { } rows) return true; // read by such stages alone
        rows.Hold();
        (rows.Blocks as JoinRows)?.StartOver();
        gathered[stage] = rows;
        return true;
    }

    /// <summary>Takes note of what a stage gathered.</summary>
    public void Keep(int stage, SharedRows rows)
    {
        if (!_lasts[stage] || !_stages.Where((_, s) => !_lasts[s]).Any(reader => reader.Reads.Contains(stage))) return;
        rows.Hold();
        _kept[stage] = rows;
    }

    public bool IsKept(int stage) => _kept[stage] is not null;

    /// <summary>A run ended well.</summary>
    public void Complete() => _complete = true;

    public void Dispose()
    {
        foreach (SharedRows? rows in _kept) rows?.Release();
        System.Array.Clear(_kept);
    }
}
