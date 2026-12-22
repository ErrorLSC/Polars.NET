using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;

namespace Kaminari.Inazuma.Execution;

/// <summary>A literal's value: its type, how a block stores it, and its bytes (null for a null).</summary>
internal sealed record Literal(IArrowType Type, StorageType Storage, byte[]? Bytes);

/// <summary>A column read from the source: its place in the source's schema, its type, and the register it goes to.</summary>
internal sealed record SourceColumn(int Ordinal, string Name, IArrowType Type, int Register);

/// <summary>
/// A compiled plan: the source's columns into registers, then the steps, then the registers of the result. Immutable;
/// each run has <see cref="Worker"/>s of its own.
/// </summary>
/// <param name="Source">Where the rows come from; null: there are none.</param>
/// <param name="Columns">The columns read from it.</param>
/// <param name="Steps">What is done to each block of rows, in order.</param>
/// <param name="Output">The registers of the result's columns.</param>
/// <param name="Literals">The literals of the steps, by number.</param>
/// <param name="Registers">How many registers there are.</param>
/// <param name="Predicates">How many predicate programs there are (each keeps a state per worker).</param>
/// <param name="Limits">The limits' starting counts, by number.</param>
internal sealed record Pipeline(
    IBatchSource? Source, SourceColumn[] Columns, Step[] Steps, int[] Output, Literal[] Literals, int Registers, int Predicates, (long Skip, long Take)[] Limits)
{
    /// <summary>
    /// The pipeline without what the result does not need: steps whose register no one reads, source columns no step
    /// reads; and with each filter and limit told what comes after it. <paramref name="storageOf"/> says how a register's
    /// values are stored.
    /// </summary>
    public static Pipeline Pruned(Pipeline whole, Func<int, StorageType> storageOf)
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
                selecting.Copies = live.Sum(r => storageOf(r) is StorageType.Int128 or StorageType.Views ? 2.0 : 1);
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
    }
}
