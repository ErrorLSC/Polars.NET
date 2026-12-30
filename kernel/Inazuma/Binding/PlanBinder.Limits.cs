using Kaminari.Inazuma.Execution;

namespace Kaminari.Inazuma.Binding;

/// <summary>
/// Limits behind a step that leaves rows out: which rows they take is known as those before are counted. Where a limit is the last thing to
/// leave rows out and the rows go on in order, the threads work ahead of it and their pieces are counted (<see cref="StageRun"/>). Where more
/// comes behind it (a filter, a join, the items of lists, another limit, groups made by every thread), what is up to the limit is
/// cut off as stages of its own, in which it is that last thing, and the rest reads the rows they give (<see cref="LimitedInput"/>), on every thread.
/// </summary>
internal sealed partial class PlanBinder
{
    /// <summary>
    /// How many inputs that are read as their rows are needed (those of a merged join, of a grouping done as its rows come, of what is behind a limit) lie in one another at most: each is a run of its own on the
    /// stack of the thread that reads the one around it. What is over them is done the other way: hashed, or on one thread.
    /// </summary>
    private const int MostWithin = 16;

    private readonly Dictionary<Draft, int> _within = new(ReferenceEqualityComparer.Instance);

    /// <summary>How many such inputs lie in one another in what gives the rows of <paramref name="end"/>, itself still being made.</summary>
    private int Within(Draft end)
    {
        int most = 0;
        foreach (Draft read in ReadBy(end)) most = Math.Max(most, Known(read));
        foreach (Draft? input in (Draft?[])[end.Merge?.Left, end.Merge?.Right, end.Grouped?.Input, end.Turned?.Input, end.Limited])
        {
            if (input is not null) most = Math.Max(most, 1 + Known(input));
        }
        return most;

        int Known(Draft made) => _within.TryGetValue(made, out int known) ? known : _within[made] = Within(made);
    }

    /// <summary>Cuts the pipelines that end in <paramref name="last"/> behind their limits, wherever one would keep the work to one thread.</summary>
    private static void CutLimits(Draft last)
    {
        for (bool cut = true; cut;)
        {
            List<Draft> drafts = Reached(last);
            cut = false;
            foreach (Draft draft in Enumerable.Reverse(drafts))
            {
                if (LimitToCut(draft, draft.Sink is not null || draft == last) is not ({ } limit) || !CanCut(draft, limit, drafts, last)) continue;
                draft.CutBehind(limit);
                cut = true;
                break; // what is before it is another's from here
            }
        }
    }

    /// <summary>The place among the draft's steps of the last limit that has more behind it, if one; <paramref name="ends"/>: whether its stage ends in it.</summary>
    private static int? LimitToCut(Draft draft, bool ends)
    {
        List<Step> steps = draft.Expressions.Steps;
        bool window = draft.Inputs.Length == 0 && draft.Part == BuildRows.All; // the first limits may be the window of the rows that enter
        bool computed = false;
        List<int> limits = [];
        int lastSelecting = -1;
        for (int s = 0; s < steps.Count; s++)
        {
            if (steps[s] is SelectingStep)
            {
                window &= steps[s] is LimitStep { Start.Skip: var skip } && (skip == 0 || !computed);
                if (window) continue;
                lastSelecting = s;
                if (steps[s] is LimitStep) limits.Add(s);
            }
            else computed = true;
        }
        // The last of all, before rows that go on in order: the threads work ahead of it as it is.
        if (ends && draft.Sink is null or { Merges: false, OneThread: false } && limits.Count > 0 && limits[^1] == lastSelecting) limits.RemoveAt(limits.Count - 1);
        return limits.Count > 0 ? limits[^1] : null;
    }

    /// <summary>Whether what is up to the draft's limit can be stages of its own: nobody else reads what those read, and every row has the values that go on.</summary>
    private static bool CanCut(Draft draft, int limit, List<Draft> drafts, Draft last)
    {
        // (The one row of an aggregation is looked at whether anyone reads it or not.)
        if (draft.Reads is { Sink: AggregateSink { Keys: [] } }) return false;
        HashSet<Step> before = [.. draft.Expressions.Steps[..(limit + 1)]];
        HashSet<Draft> taken = [.. ((IEnumerable<Draft>)[.. draft.Reads is null ? (Draft[])[] : [draft.Reads], .. draft.Inputs, .. draft.Kept.Where(k => before.Contains(k.Step)).Select(static k => k.Build)]).SelectMany(Reached)];
        IEnumerable<Draft> behind = [.. draft.Probe is var (build, _) ? (Draft[])[build] : [], .. draft.Kept.Where(k => !before.Contains(k.Step)).Select(static k => k.Build)];
        if (behind.Any(taken.Contains) || drafts.Any(other => other != draft && !taken.Contains(other) && ReadBy(other).Any(taken.Contains))) return false;
        HashSet<int> made = [.. draft.Columns.Select(static c => c.Register), .. before.Select(static s => s.Writes).Where(static r => r >= 0)];
        return draft.Expressions.Steps[(limit + 1)..].SelectMany(static s => s.Reads).Concat(draft.Given).Concat(draft.Probe is var (_, join) ? join.Reads : [])
            .Concat(draft.Many?.Reads ?? []).Concat(draft.Sink?.Inputs ?? []).Where(made.Contains).All(draft.Expressions.HoldsEveryRow);
    }

    /// <summary>The drafts whose rows or tables <paramref name="draft"/> reads.</summary>
    private static IEnumerable<Draft> ReadBy(Draft draft) =>
        [.. draft.Reads is null ? (Draft[])[] : [draft.Reads], .. draft.Inputs, .. draft.Probe is var (build, _) ? (Draft[])[build] : [], .. draft.Kept.Select(static k => k.Build)];

    /// <summary><paramref name="last"/> and every draft it gets rows from or probes, each after those it does.</summary>
    private static List<Draft> Reached(Draft last)
    {
        List<Draft> drafts = [];
        HashSet<Draft> seen = [];
        Visit(last);
        return drafts;

        void Visit(Draft draft)
        {
            if (!seen.Add(draft)) return;
            foreach (Draft read in ReadBy(draft)) Visit(read);
            drafts.Add(draft);
        }
    }
}
