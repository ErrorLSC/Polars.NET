using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Data.Udf;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// What a method of the user's gives for the values of <paramref name="inputs"/>: called once for each row of <paramref name="active"/>, in their order, but for those where a
/// parameter without room for a null would be given one, whose result is null. What it throws is the query's failure, as it is.
/// </summary>
internal sealed class UserCallStep(int target, int[] inputs, UserFunction function, IUserArgument[] arguments, ActiveRows active) : Step
{
    public override IEnumerable<int> Reads => [.. inputs, .. active.Tests.Select(static t => t.Test)];

    public override int Writes => target;

    public override bool TakesSelection => true;

    /// <summary>Texts of a dictionary are made strings of once each, however many rows have them.</summary>
    public override bool TakesEntries { get; } = function.Parameters.Any(static p => p.IsText);

    public override bool MayFail => true;

    public override void Run(Worker worker)
    {
        UserRun run = worker.State(this, static (step, _) => ((UserCallStep)step).Open());
        Span<ulong> rows = active.Load(worker);
        run.Load(worker.Gather(inputs), rows, worker.Length, worker.Scratch);
        if (worker.IsApart) InvokeApart(worker, run, rows);
        else run.Invoke(rows);
        worker.Registers[target] = run.Store(rows, worker.Length, worker.Scratch);
    }

    private UserRun Open() => function.Open(arguments);

    // Items of lists: whether one of them is reached, and so its failure, is not known here. They are called one by one, those that fail told.
    private static void InvokeApart(Worker worker, UserRun run, Span<ulong> rows)
    {
        Dictionary<int, Exception>? errors = null;
        Span<ulong> one = worker.Scratch.RentMask(worker.Length);
        one.Clear();
        for (int row = Masks.NextSet(rows, 0, worker.Length); row < worker.Length; row = Masks.NextSet(rows, row + 1, worker.Length))
        {
            one[row >> 6] = 1UL << (row & 63);
            try
            {
                run.Invoke(one);
            }
            catch (Exception e)
            {
                (errors ??= []).Add(row, e);
            }
            one[row >> 6] = 0;
        }
        if (errors is null) return;
        foreach (int row in errors.Keys)
        {
            one[row >> 6] |= 1UL << (row & 63);
            rows[row >> 6] &= ~(1UL << (row & 63));
        }
        worker.Fail(one, row => errors[row]);
    }
}
