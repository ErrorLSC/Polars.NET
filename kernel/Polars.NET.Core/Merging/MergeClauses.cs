namespace Polars.NET.Core.Merging;

/// <summary>What a merge clause does to the rows it takes.</summary>
internal enum MergeClauseKind
{
    /// <summary>
    /// A target row with a matching source row is updated: by the clause's assignments, or (none) to the source row
    /// (a source lacking a table column is refused, unless the merge evolves the schema: then the column keeps its value).
    /// </summary>
    MatchedUpdate,
    /// <summary>A target row with a matching source row is deleted.</summary>
    MatchedDelete,
    /// <summary>
    /// A source row without a matching target row is inserted: the clause's assignments (columns they leave out null),
    /// or (none) the source row.
    /// </summary>
    NotMatchedInsert,
    /// <summary>A target row without a matching source row is deleted.</summary>
    NotMatchedBySourceDelete,
    /// <summary>A target row without a matching source row is updated by the clause's assignments (over the target's columns only).</summary>
    NotMatchedBySourceUpdate,
}

/// <summary>A column a merge clause sets, and its value (over target columns and suffixed source columns).</summary>
internal readonly record struct MergeAssignment(string Column, ExprHandle Value);

/// <summary>
/// One clause of a merge: what to do, and when (over target columns and suffixed source columns), with the columns it
/// sets (an update's or an insert's; null: the whole row). Owns its expressions.
/// </summary>
internal readonly record struct MergeClause(MergeClauseKind Kind, ExprHandle Condition, IReadOnlyList<MergeAssignment>? Set = null) : IDisposable
{
    /// <summary>The clauses of a merge given none: matched rows updated to the source's, the others inserted.</summary>
    public static MergeClause[] Upsert() =>
        [new(MergeClauseKind.MatchedUpdate, Wrappers.PolarsWrapper.Lit(true)), new(MergeClauseKind.NotMatchedInsert, Wrappers.PolarsWrapper.Lit(true))];

    /// <summary>A copy with copies of the expressions (a merge made again on a conflict consumes its own).</summary>
    public MergeClause Copy() => new(Kind, Wrappers.PolarsWrapper.CloneExpr(Condition),
        Set is null ? null : [.. Set.Select(static a => new MergeAssignment(a.Column, Wrappers.PolarsWrapper.CloneExpr(a.Value)))]);

    public void Dispose()
    {
        Condition.Dispose();
        foreach (MergeAssignment assignment in Set ?? []) assignment.Value.Dispose();
    }
}

/// <summary>The source columns a merge's schema evolution takes, as Spark's <c>MERGE WITH SCHEMA EVOLUTION</c> takes them.</summary>
internal static class MergeEvolution
{
    /// <summary>
    /// Every source column when a clause takes whole rows (an update or insert without assignments); else the source
    /// columns a matched update's or an insert's assignments name (a clause of rows no source row matches evolves nothing).
    /// </summary>
    public static HashSet<string> Columns(IReadOnlyList<MergeClause> clauses, IEnumerable<string> sourceColumns)
    {
        HashSet<string> source = new(sourceColumns, StringComparer.Ordinal);
        if (TakesWholeRows(clauses)) return source;
        HashSet<string> named = new(StringComparer.Ordinal);
        foreach (MergeClause clause in clauses)
        {
            if (clause.Kind is not (MergeClauseKind.MatchedUpdate or MergeClauseKind.NotMatchedInsert)) continue;
            foreach (MergeAssignment a in clause.Set ?? [])
            {
                if (source.Contains(a.Column)) named.Add(a.Column);
            }
        }
        return named;
    }

    /// <summary>Whether a clause takes whole source rows (an update or insert without assignments: Spark's <c>UPDATE SET *</c>, <c>INSERT *</c>).</summary>
    public static bool TakesWholeRows(IReadOnlyList<MergeClause> clauses) =>
        clauses.Any(static c => c.Set is null && c.Kind is MergeClauseKind.MatchedUpdate or MergeClauseKind.NotMatchedInsert);

    /// <summary>
    /// The refusal of a merge without schema evolution whose clause of whole rows the source lacks table columns for (Spark's
    /// <c>UPDATE SET *</c> and <c>INSERT *</c> refuse it).
    /// </summary>
    public static string Lacking(IReadOnlyList<string> columns)
    {
        string named = string.Join(", ", columns.Select(static c => $"'{c}'"));
        return columns.Count == 1
            ? $"The merge's source lacks the table's column {named}, which a clause of whole rows (an update or insert without assignments) takes "
              + "from the source, as Spark's UPDATE SET * and INSERT * do: give it, name the columns the clause sets, or merge with canEvolve, which keeps "
              + "an updated row's value and writes an inserted row's default (or null)."
            : $"The merge's source lacks the table's columns {named}, which a clause of whole rows (an update or insert without assignments) takes "
              + "from the source, as Spark's UPDATE SET * and INSERT * do: give them, name the columns the clause sets, or merge with canEvolve, which "
              + "keeps an updated row's values and writes an inserted row's defaults (or nulls).";
    }
}
