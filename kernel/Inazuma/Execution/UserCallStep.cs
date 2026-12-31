using System.Globalization;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Data.Udf;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// What a method of .NET code, the user's or .NET's own, gives for the values of <paramref name="inputs"/>: called once for each row of <paramref name="active"/>, in their order, but for those where a
/// parameter without room for a null would be given one, whose result is null. What it throws is the query's failure, as it is. It runs under the
/// culture of whoever bound the query, which each run does anew, on whatever thread.
/// </summary>
internal sealed class UserCallStep(int target, int[] inputs, UserFunction function, IUserArgument[] arguments, ActiveRows active) : Step
{
    private readonly CultureInfo _culture = CultureInfo.CurrentCulture;

    public override IEnumerable<int> Reads => [.. inputs, .. active.Tests.Select(static t => t.Test)];

    public override int Writes => target;

    public override bool TakesSelection => true;

    /// <summary>Texts of a dictionary are made strings of once each, however many rows have them.</summary>
    public override bool TakesEntries { get; } = function.Parameters.Any(static p => p.IsText) && !function.Parameters.Any(static p => p.IsSeveral);

    /// <summary>Whether the method is given several values a row, a group's or a list's: a call may be worth a thread, however few rows there are.</summary>
    public bool TakesSeveral { get; } = function.Parameters.Any(static p => p.IsSeveral);

    public override bool MayFail => true;

    public override void Run(Worker worker)
    {
        UserRun run = worker.State(this, static (step, _) => ((UserCallStep)step).Open());
        Span<ulong> rows = active.Load(worker);
        run.Load(worker.Gather(inputs), rows, worker.Length, worker.Scratch);
        CultureInfo before = CultureInfo.CurrentCulture;
        bool isOther = !ReferenceEquals(before, _culture);
        if (isOther) CultureInfo.CurrentCulture = _culture;
        try
        {
            if (worker.IsApart) InvokeApart(worker, run, rows);
            else run.Invoke(rows);
        }
        finally
        {
            if (isOther) CultureInfo.CurrentCulture = before;
        }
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
