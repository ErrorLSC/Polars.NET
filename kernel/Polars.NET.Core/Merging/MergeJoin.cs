using System.Text.Json;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Helpers;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Core.Merging;

/// <summary>
/// The rows a merge plans over: the full join of the target's rows and the source's on the merge keys (null keys match
/// nothing), each side marked, the source's columns suffixed; the clause each joined row takes; and what both formats
/// check over them (the clauses, a target row matched more than once) and read from the source (the keys' range).
/// </summary>
internal static class MergeJoin
{
    /// <summary>The suffix that tells source columns apart in clause conditions and values (the public API's <c>MergeContext</c>).</summary>
    public const string SourceSuffix = "_src_tmp";

    /// <summary>The marker columns of joined rows with a target row and with a source row (true, or null).</summary>
    public const string InTarget = "__merge_in_target", InSource = "__merge_in_source";

    /// <summary>The index of the clause a joined row takes (-1: none), once <see cref="WithClause"/> adds it.</summary>
    public const string ClauseColumn = "__merge_clause";

    /// <summary>
    /// The full join of <paramref name="target"/> (consumed: the target's rows, with whatever columns tell them apart)
    /// and the source's columns (<paramref name="sourceColumns"/>: each value consumed, named its column +
    /// <see cref="SourceSuffix"/>) on the keys, with the markers <see cref="InTarget"/> and <see cref="InSource"/>.
    /// </summary>
    public static LazyFrameHandle Join(LazyFrameHandle target, DataFrameHandle source, IEnumerable<(string Column, ExprHandle Value)> sourceColumns, string[] keys)
    {
        target = PolarsWrapper.LazyWithColumns(target, [PolarsWrapper.Alias(PolarsWrapper.Lit(true), InTarget)]);
        LazyFrameHandle rows = PolarsWrapper.LazySelect(PolarsWrapper.DataFrameToLazy(PolarsWrapper.CloneDataFrame(source)),
            [.. sourceColumns.Select(static c => PolarsWrapper.Alias(c.Value, c.Column + SourceSuffix)), PolarsWrapper.Alias(PolarsWrapper.Lit(true), InSource)]);
        return PolarsWrapper.Join(
            target, rows,
            [.. keys.Select(PolarsWrapper.Col)], [.. keys.Select(static k => PolarsWrapper.Col(k + SourceSuffix))],
            PlJoinType.Outer, suffix: null, PlJoinValidation.ManyToMany, PlJoinCoalesce.KeepColumns, PlJoinMaintainOrder.None,
            PlJoinSide.None, nullsEqual: false, sliceOffset: null, sliceLen: 0);
    }

    /// <summary>Whether a joined row has a target row.</summary>
    public static ExprHandle FromTarget() => PolarsWrapper.IsNotNull(PolarsWrapper.Col(InTarget));

    /// <summary>Whether a joined row has a source row.</summary>
    public static ExprHandle FromSource() => PolarsWrapper.IsNotNull(PolarsWrapper.Col(InSource));

    /// <summary>Whether a joined row is a target row a source row matches.</summary>
    public static ExprHandle Matched() => PolarsWrapper.And(FromTarget(), FromSource());

    /// <summary>The joined rows (consumed) with <see cref="ClauseColumn"/>.</summary>
    public static LazyFrameHandle WithClause(LazyFrameHandle joined, IReadOnlyList<MergeClause> clauses) =>
        PolarsWrapper.LazyWithColumns(joined, [PolarsWrapper.Alias(ClauseOf(clauses), ClauseColumn)]);

    /// <summary>
    /// The index of the first clause, in order, that takes each joined row: its state (matched, not matched, not matched
    /// by source) and its condition hold (a null condition does not); -1 for none.
    /// </summary>
    private static ExprHandle ClauseOf(IReadOnlyList<MergeClause> clauses)
    {
        ExprHandle clause = PolarsWrapper.Lit(-1);
        for (int i = clauses.Count - 1; i >= 0; i--)
        {
            ExprHandle state = clauses[i].Kind switch
            {
                MergeClauseKind.MatchedUpdate or MergeClauseKind.MatchedDelete => Matched(),
                MergeClauseKind.NotMatchedInsert => PolarsWrapper.And(FromSource(), PolarsWrapper.Not(FromTarget())),
                _ => PolarsWrapper.And(FromTarget(), PolarsWrapper.Not(FromSource())),
            };
            ExprHandle condition = PolarsWrapper.FillNull(PolarsWrapper.CloneExpr(clauses[i].Condition), PolarsWrapper.Lit(false));
            clause = PolarsWrapper.IfElse(PolarsWrapper.And(state, condition), PolarsWrapper.Lit(i), clause);
        }
        return clause;
    }

    /// <summary>The indexes of the clauses of <paramref name="kinds"/>.</summary>
    public static int[] Indexes(IReadOnlyList<MergeClause> clauses, params MergeClauseKind[] kinds) =>
        [.. Enumerable.Range(0, clauses.Count).Where(i => kinds.Contains(clauses[i].Kind))];

    /// <summary>Whether a joined row takes one of the clauses of <paramref name="indexes"/>.</summary>
    public static ExprHandle InClauses(int[] indexes) => indexes.Length == 0
        ? PolarsWrapper.Lit(false)
        : PolarsWrapper.IsIn(PolarsWrapper.Col(ClauseColumn),
            PolarsWrapper.Implode(PolarsWrapper.Lit(PolarsWrapper.SeriesNew("clauses", indexes)), maintainOrder: false), nullsEqual: false);

    /// <summary>Whether a joined row takes a clause of one of <paramref name="kinds"/>.</summary>
    public static ExprHandle Taking(IReadOnlyList<MergeClause> clauses, params MergeClauseKind[] kinds) => InClauses(Indexes(clauses, kinds));

    /// <summary>Whether a joined row takes a clause (any).</summary>
    public static ExprHandle TakingAny() => PolarsWrapper.Gt(PolarsWrapper.Col(ClauseColumn), PolarsWrapper.Lit(-1));

    /// <summary>The rows of <paramref name="joined"/> (consumed; with <see cref="ClauseColumn"/>) the clauses take, by kind.</summary>
    public static MergeRowCounts Counts(LazyFrameHandle joined, IReadOnlyList<MergeClause> clauses)
    {
        using DataFrameHandle totals = PolarsWrapper.LazyCollect(PolarsWrapper.LazySelect(joined,
        [
            Taken(nameof(MergeRowCounts.Inserted), MergeClauseKind.NotMatchedInsert),
            Taken(nameof(MergeRowCounts.Updated), MergeClauseKind.MatchedUpdate, MergeClauseKind.NotMatchedBySourceUpdate),
            Taken(nameof(MergeRowCounts.Deleted), MergeClauseKind.MatchedDelete, MergeClauseKind.NotMatchedBySourceDelete),
        ]), PlEngine.Auto);
        return new(Read(nameof(MergeRowCounts.Inserted)), Read(nameof(MergeRowCounts.Updated)), Read(nameof(MergeRowCounts.Deleted)));

        ExprHandle Taken(string name, params MergeClauseKind[] kinds) =>
            PolarsWrapper.Alias(PolarsWrapper.Sum(EngineExprs.Int64(Taking(clauses, kinds))), name);

        long Read(string name)
        {
            using SeriesHandle total = PolarsWrapper.DataFrameGetColumn(totals, name);
            return PolarsWrapper.SeriesGetInt64Fast(total, 0);
        }
    }

    /// <summary>
    /// Refuses what Spark refuses of clauses: a column set that is not one of <paramref name="tableColumns"/> (or set twice
    /// by a clause); a clause of target rows no source row matches that reads source columns, or that updates without
    /// assignments.
    /// </summary>
    /// <param name="table">The table as the refusal names it (<c>The table</c>, <c>The table at …</c>).</param>
    /// <param name="error">The exception of a refusal.</param>
    public static void CheckClauses(IReadOnlyList<MergeClause> clauses, IReadOnlyList<string> tableColumns, string table, Func<string, Exception> error)
    {
        foreach (MergeClause clause in clauses)
        {
            if (clause.Set is { } set)
            {
                foreach (MergeAssignment a in set)
                {
                    if (!tableColumns.Contains(a.Column, StringComparer.Ordinal))
                        throw error(CaseTwin(a.Column, tableColumns) is { } twin
                            ? $"{table} has no column '{a.Column}' to set: its column '{twin}' differs only in case, and names match exactly; set '{twin}'."
                            : $"{table} has no column '{a.Column}' to set (its columns: {string.Join(", ", tableColumns)}).");
                }
                if (set.GroupBy(static a => a.Column, StringComparer.Ordinal).FirstOrDefault(static g => g.Count() > 1) is { } twice)
                    throw error($"A merge clause sets the column '{twice.Key}' twice.");
            }
            if (clause.Kind is MergeClauseKind.NotMatchedBySourceUpdate or MergeClauseKind.NotMatchedBySourceDelete)
            {
                if (clause.Kind == MergeClauseKind.NotMatchedBySourceUpdate && clause.Set is not { Count: > 0 })
                    throw error("A merge clause updating target rows no source row matches names the columns it sets: there is no source row to take.");
                IEnumerable<ExprHandle> read = [clause.Condition, .. clause.Set?.Select(static a => a.Value) ?? []];
                if (read.SelectMany(PolarsWrapper.RootNames).FirstOrDefault(static n => n.EndsWith(SourceSuffix, StringComparison.Ordinal)) is { } column)
                    throw error($"A merge clause of target rows no source row matches reads the source's column '{column[..^SourceSuffix.Length]}': "
                                + "those rows have no source row; read the target's columns only.");
            }
        }
    }

    /// <summary>
    /// The one of <paramref name="names"/> that differs from <paramref name="name"/> only in case (for a refusal where names
    /// match exactly); null when none does.
    /// </summary>
    public static string? CaseTwin(string name, IEnumerable<string> names) =>
        names.FirstOrDefault(n => n != name && string.Equals(n, name, StringComparison.OrdinalIgnoreCase));

    /// <summary>
    /// The first target row (told apart by <paramref name="fileColumn"/> and <paramref name="positionColumn"/>) that more
    /// than one source row matched among the joined rows (consumed): its keys as <c>key=value, …</c> and how many source
    /// rows matched it; null when there is none.
    /// </summary>
    public static (string Keys, string Count)? RepeatedMatch(LazyFrameHandle joined, string[] keys, string fileColumn, string positionColumn)
    {
        LazyFrameHandle counted = PolarsWrapper.LazyGroupByAgg(PolarsWrapper.LazyFilter(joined, Matched()),
            [PolarsWrapper.Col(fileColumn), PolarsWrapper.Col(positionColumn)],
            [
                PolarsWrapper.Alias(PolarsWrapper.Len(), "n"),
                .. keys.Select(static k => PolarsWrapper.Alias(PolarsWrapper.First(PolarsWrapper.Col(k), ignoreNulls: false), k)),
            ], null, maintainOrder: false);
        LazyFrameHandle repeated = PolarsWrapper.LazySlice(PolarsWrapper.LazyFilter(counted, PolarsWrapper.Gt(PolarsWrapper.Col("n"), PolarsWrapper.Lit(1))), 0, 1);
        using DataFrameHandle first = PolarsWrapper.LazyCollect(repeated, PlEngine.Auto);
        if (PolarsWrapper.DataFrameHeight(first) == 0) return null;
        using EngineRow row = EngineExprs.OneRow(first, [.. keys.Select(PolarsWrapper.Col), PolarsWrapper.Col("n")]);
        return (string.Join(", ", keys.Select((k, i) => $"{k}={row.Shown(i)}")), row.Shown(keys.Length));
    }

    /// <summary>
    /// The smallest and largest value of each key over the source, in the table's type (<paramref name="engineType"/>
    /// gives it: a source key of another type is cast to it strictly, as the join takes it), as one row whose fields are
    /// <c>lo:key</c> and <c>hi:key</c> (null where the source has no value of the key): key <c>k</c>'s at
    /// <c>2k</c> and <c>2k + 1</c>.
    /// </summary>
    public static EngineRow KeyBounds(DataFrameHandle source, IReadOnlyList<string> keys, Func<string, DataTypeHandle> engineType)
    {
        List<ExprHandle> bounds = [];
        foreach (string key in keys)
        {
            using DataTypeHandle type = engineType(key);
            bounds.Add(PolarsWrapper.Alias(PolarsWrapper.Min(Key()), "lo:" + key));
            bounds.Add(PolarsWrapper.Alias(PolarsWrapper.Max(Key()), "hi:" + key));
            ExprHandle Key() => PolarsWrapper.ExprCast(PolarsWrapper.Col(key), PolarsWrapper.DataTypeExprFromDataType(type), strict: true, wrapNumerical: false);
        }
        return EngineExprs.OneRow(source, [.. bounds]);
    }
}
