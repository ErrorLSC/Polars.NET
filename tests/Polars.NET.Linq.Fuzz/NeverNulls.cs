using System.Collections.Concurrent;
using Kaminari.Samidare.Config;
using Kaminari.Samidare.IR;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using Polars.NET.Core;
using Polars.NET.Core.Linq.Backend;
using Polars.NET.Core.Linq.Execution;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Linq.Fuzz;

/// <summary>
/// With NEVERNULL=1 in the environment, in every mode: what <c>NeverNull</c> says of the plans of the queries, against their rows. Of each node of each optimized plan the columns that are
/// said never to be null are looked through, by the engine. A frame's columns may all be null, so that hardly anything would be said: those that have no null in the case's data are
/// declared so first. What is found, and how much was looked at, is written to the console, and the process then ends with 1.
/// </summary>
internal static class NeverNulls
{
    private static readonly bool s_on = Environment.GetEnvironmentVariable("NEVERNULL") is "1";
    private static readonly ConcurrentQueue<(LogicalPlan Plan, SourceBinding[] Sources)> s_plans = new();
    private static readonly HashSet<string> s_found = [];
    private static long s_cases, s_nodes, s_columns, s_said, s_failed;

    /// <summary>Has the plans told from here on; a plan is optimized for each query, none taken from the cache.</summary>
    public static void Start()
    {
        if (!s_on) return;
        SamidareConfig.QueryCacheEnabled = false;
        OptimizerProbe.completed = static (plan, sources) => s_plans.Enqueue((plan, sources));
        AppDomain.CurrentDomain.ProcessExit += static (_, _) =>
        {
            Console.WriteLine($"NEVERNULL cases={s_cases} nodes={s_nodes} columns={s_columns} said={s_said} failed={s_failed}; {s_found.Count} findings");
            if (s_found.Count > 0) Environment.ExitCode = 1;
        };
    }

    /// <summary>Looks at the plans of the queries run since the last call. The frames they read are not disposed yet.</summary>
    public static void Check()
    {
        if (!s_on) return;
        s_cases++;
        while (s_plans.TryDequeue(out var query))
        {
            var (plan, sources) = query;
            Dictionary<LogicalPlan, LogicalPlan> known = new(ReferenceEqualityComparer.Instance);
            LogicalPlan declared = Declared(plan);
            NeverNull facts = new();
            HashSet<LogicalPlan> seen = new(ReferenceEqualityComparer.Instance);
            Look(declared);

            // The plan over the same sources, their columns without a null declared so.
            LogicalPlan Declared(LogicalPlan node)
            {
                if (known.TryGetValue(node, out LogicalPlan? made)) return made;
                return known[node] = node is LogicalPlan.Scan scan
                    ? LogicalPlan.NewScan(scan.source, new(ListModule.OfSeq(scan.schema.Fields.Select(f => new LogicalField(f.Name, f.DataType, HasNull(sources, node, [f.Name]) != false)))))
                    : LogicalPlanOps.mapInputs(FuncConvert.FromFunc<LogicalPlan, LogicalPlan>(Declared), node);
            }

            void Look(LogicalPlan node)
            {
                if (!seen.Add(node)) return;
                foreach (LogicalPlan input in LogicalPlanOps.getInputs(node)) Look(input);
                if (node is LogicalPlan.Scan) return;
                string[] never = [.. facts.Columns(node)];
                s_nodes++;
                s_columns += SchemaInference.inferPlanSchema(node).FieldCount;
                s_said += never.Length;
                if (never.Length == 0) return;
                bool? wrong = HasNull(sources, node, never);
                if (wrong is null) s_failed++;
                if (wrong != true) return;
                string report = $"{string.Join(", ", never.Where(name => HasNull(sources, node, [name]) != false))} said never to be null, in\n{LogicalPlanOps.formatPlan(node)}";
                if (s_found.Add(report) && s_found.Count <= 30) Console.WriteLine($"\n--- NEVERNULL (check {s_cases}) {report}");
            }
        }
    }

    /// <summary>Whether a row of the plan has a null in one of the columns; null where the plan does not run alone (what it reads fails, or was not made to be read).</summary>
    private static bool? HasNull(SourceBinding[] sources, LogicalPlan plan, string[] columns)
    {
        ScalarExpr anyNull = columns.Select(static name => ScalarExpr.NewUnary(UnaryOp.IsNull, ScalarExpr.NewColumn(name))).Aggregate(static (a, b) => ScalarExpr.NewBinary(BinaryOp.Or, a, b));
        try
        {
            using DataFrameHandle rows = EngineErrors.Collect(PolarsPhysicalLowerer.LowerPlan(sources, LogicalPlan.NewLimit(LogicalPlan.NewFilter(plan, anyNull), 0, 1)));
            return PolarsWrapper.DataFrameHeight(rows) > 0;
        }
        catch (Exception)
        {
            return null;
        }
    }
}
