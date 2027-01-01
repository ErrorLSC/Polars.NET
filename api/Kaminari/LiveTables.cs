using System.Runtime.ExceptionServices;
using Kaminari.Samidare.IR;

namespace Kaminari;

/// <summary>Plans over tables that may have changed since the last run.</summary>
internal static class LiveTables
{
    /// <summary>
    /// What <paramref name="plan"/> makes over the tables as they are now. The files it read are looked up once, where there is IO for it, and where some are others it is made again: planning itself
    /// waits for nothing. Within another such call it is made over that one's tables. Without <paramref name="async"/> the task is done when it returns.
    /// </summary>
    public static async ValueTask<TPlan> PlanAsync<TPlan>(Func<TPlan> plan, bool async, CancellationToken cancellationToken)
    {
        if (TableAsk.IsUnderWay) return plan();
        TableAsk ask = new();
        while (true)
        {
            TPlan? made = default;
            ExceptionDispatchInfo? failed = null;
            try
            {
                made = ask.Run(plan);
            }
            catch (Exception e) when (ask.HasToLook)
            {
                // (A column, or a file, that was there before.)
                failed = ExceptionDispatchInfo.Capture(e);
            }
            bool isOther = false;
            if (ask.HasToLook)
            {
                foreach (OutsideTable table in ask.ToLook)
                {
                    await table.LookAsync(async, cancellationToken).ConfigureAwait(false);
                    isOther |= ask.Looked(table);
                }
            }
            if (isOther) continue;
            failed?.Throw();
            return made!;
        }
    }
}
