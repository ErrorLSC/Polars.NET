using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;

namespace Kaminari.Inazuma.Execution;

/// <summary>A literal's value: its type, how a block stores it, and its bytes (null for a null).</summary>
internal sealed record Literal(IArrowType Type, StorageType Storage, byte[]? Bytes);

/// <summary>A column read from the source, or the stage before: its place among that one's columns, its type, and the register it goes to.</summary>
internal sealed record SourceColumn(int Ordinal, string Name, IArrowType Type, int Register);

/// <summary>
/// The steps of a stage: its input's columns into registers, then the steps, then the registers of what it gives. Immutable;
/// each run has <see cref="Worker"/>s of its own.
/// </summary>
/// <param name="Source">Where the rows come from; null: from the stage before it, or there are none.</param>
/// <param name="Follows">Whether a stage before it gives its rows.</param>
/// <param name="Columns">The columns read.</param>
/// <param name="Steps">What is done to each block of rows, in order.</param>
/// <param name="Output">The registers of the result's columns, or those a <see cref="StageSink"/> takes.</param>
/// <param name="Literals">The literals of the steps, by number.</param>
/// <param name="Registers">How many registers there are.</param>
/// <param name="Predicates">How many predicate programs there are (each keeps a state per worker).</param>
/// <param name="Limits">The limits' starting counts, by number.</param>
internal sealed record Pipeline(
    IBatchSource? Source, bool Follows, SourceColumn[] Columns, Step[] Steps, int[] Output, Literal[] Literals, int Registers, int Predicates, (long Skip, long Take)[] Limits)
{
    /// <summary>
    /// The pipeline without what the result does not need: steps whose register no one reads, source columns no step
    /// reads; and with each filter and limit told what comes after it. <paramref name="storageOf"/> says how a register's
    /// values are stored; <paramref name="gathers"/>, whether a <see cref="StageSink"/> takes the rows (all of them compacted).
    /// </summary>
    public static Pipeline Pruned(Pipeline whole, Func<int, StorageType> storageOf, bool gathers)
    {
        HashSet<int> live = [.. whole.Output];
        List<Step> steps = [];
        NextUse next = NextUse.Result;
        PredicateProgram[] filters = []; // those that come before anything else is computed
        foreach (Step step in whole.Steps.Reverse())
        {
            if (step.Writes >= 0 && !live.Remove(step.Writes)) continue;
            if (step is SelectingStep selecting)
            {
                selecting.Live = [.. live.Order()];
                selecting.Next = next;
                selecting.Copies = Copies(live);
                // The last filter's rows are compacted anyway: before values are computed, where that is less to copy.
                selecting.CompactsAnyway = gathers && next == NextUse.Values && !steps.OfType<SelectingStep>().Any() && selecting.Copies <= Copies(whole.Output.Distinct());
                if (next == NextUse.Filter) selecting.Filters = filters;
                if (step is FilterStep filter)
                {
                    filters = next == NextUse.Filter ? [filter.Predicate, .. filters] : [filter.Predicate];
                    next = NextUse.Filter;
                }
            }
            else if (step.Computes) next = NextUse.Values;
            live.UnionWith(step.Reads);
            steps.Add(step);
        }
        steps.Reverse();
        return whole with { Steps = [.. steps], Columns = [.. whole.Columns.Where(c => live.Contains(c.Register))] };

        double Copies(IEnumerable<int> registers) => registers.Sum(r => storageOf(r) is StorageType.Int128 or StorageType.Views ? 2.0 : 1);
    }
}
