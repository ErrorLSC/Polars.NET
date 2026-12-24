using Kaminari.Samidare.IR;
using Kaminari.Samidare.IR.Passes;

namespace Polars.TestSupport;

/// <summary>
/// Counts where a known row order would still spare work (<c>KnownOrder.count</c>; the optimizer has taken out the
/// sorts of rows that the plan itself tells are in order) in every plan the optimizer completes
/// while the tests of a process run, when <see cref="Variable"/> names a file: as the process ends, a line per set of
/// facts is written to a file of the process's own beside it (the name, then the test assembly and the process id:
/// test processes run side by side). A plan is counted once however often it is compiled. Changes no plan, and fails
/// none: a plan the counting fails on is counted as such.
/// </summary>
public static class OrderCounts
{
    /// <summary>The environment variable naming the file the counts are written beside.</summary>
    public const string Variable = "POLARS_ORDER_COUNTS";

    /// <summary>The sets of facts counted under, in the order of <see cref="Count"/>'s result.</summary>
    public static readonly string[] Facts = ["as the sources are", "as if the TPC tables said their order", "and joins kept their left order"];

    // The order the rows of the TPC-H and TPC-DS test files are in (one file a table, written by DuckDB; none declares
    // it), found by reading them: the six sales and returns tables of TPC-DS by their order or ticket number alone.
    private static readonly string[][] TpcOrders =
    [
        ["l_orderkey", "l_linenumber"], ["o_orderkey"], ["ps_partkey"], ["c_custkey"], ["p_partkey"], ["s_suppkey"], ["n_nationkey"], ["r_regionkey"],
        ["inv_date_sk", "inv_warehouse_sk", "inv_item_sk"], ["ss_ticket_number"], ["sr_ticket_number"], ["cs_order_number"], ["cr_order_number"],
        ["ws_order_number"], ["wr_order_number"], ["cc_call_center_sk"], ["cp_catalog_page_sk"], ["c_customer_sk"], ["ca_address_sk"], ["cd_demo_sk"],
        ["d_date_sk"], ["hd_demo_sk"], ["ib_income_band_sk"], ["i_item_sk"], ["p_promo_sk"], ["r_reason_sk"], ["sm_ship_mode_sk"], ["s_store_sk"],
        ["t_time_sk"], ["w_warehouse_sk"], ["wp_web_page_sk"], ["web_site_sk"],
    ];

    private static readonly Lock _lock = new();
    private static readonly HashSet<string> _seen = [];
    private static readonly int[][] _totals = [.. Facts.Select(_ => new int[KnownOrder.counters.Length])];
    private static bool _started;
    private static int _failed;

    /// <summary>A plan's counts under each of <see cref="Facts"/>, in the order of <c>KnownOrder.counters</c>.</summary>
    public static int[][] Count(LogicalPlan plan, SourceBinding[] sources) =>
    [
        KnownOrder.count(KnownOrder.factsAsIf(sources, [], false), plan),
        KnownOrder.count(KnownOrder.factsAsIf(sources, TpcOrders, false), plan),
        KnownOrder.count(KnownOrder.factsAsIf(sources, TpcOrders, true), plan),
    ];

    /// <summary>The counts as lines of text: a header, then one line per set of facts, tab-separated.</summary>
    public static IEnumerable<string> Lines(string what, int[][] counts) =>
        [$"what\tfacts\t{string.Join('\t', KnownOrder.counters)}", .. Facts.Select((facts, i) => $"{what}\t{facts}\t{string.Join('\t', counts[i])}")];

    /// <summary>Starts counting when the variable is set; once a process.</summary>
    public static void StartIfAsked(string what)
    {
        if (Environment.GetEnvironmentVariable(Variable) is not { Length: > 0 } file) return;
        lock (_lock)
        {
            if (_started) return;
            _started = true;
        }
        OptimizerProbe.completed = static (plan, sources) =>
        {
            try
            {
                var text = LogicalPlanOps.formatPlan(plan);
                var counts = Count(plan, sources);
                lock (_lock)
                {
                    if (!_seen.Add(text)) return;
                    for (int f = 0; f < counts.Length; f++)
                        for (int i = 0; i < counts[f].Length; i++)
                            _totals[f][i] += counts[f][i];
                }
            }
            catch (Exception)
            {
                // Counting must not fail the query it looks at.
                Interlocked.Increment(ref _failed);
            }
        };
        AppDomain.CurrentDomain.ProcessExit += (_, _) =>
        {
            lock (_lock)
                File.WriteAllLines($"{file}.{what}.{Environment.ProcessId}", [.. Lines(what, _totals), $"{what}\tplans the counting failed on\t{_failed}"]);
        };
    }
}
