using Kaminari.Sazanami.Marshalling;

namespace Kaminari;

/// <summary>Why a query is refused.</summary>
internal enum RefusalKind
{
    /// <summary>The engine does not run a part of the plan (yet).</summary>
    Engine,

    /// <summary>A step would have to run over the rows in memory, by the client's own code: never done unasked.</summary>
    ClientEvaluation,

    /// <summary>The elements are not rows: groups, chunks, pairs of a key and what its rows fold to.</summary>
    Elements,

    /// <summary>The query ends in a value the engine does not work out: a fold by a function of the caller's (Aggregate).</summary>
    Terminal,

    /// <summary>The query calls a method the compiler knows no plan for, and the engine does not call: one of .NET's, or no static one, or of values it does not pass.</summary>
    Method,
}

/// <summary>
/// A query that is not run: refused before a row is read, never run another way. Thrown as the
/// <see cref="NotSupportedException"/> it is; what it holds beside the message is for counting refusals.
/// </summary>
internal sealed class QueryRefusedException(RefusalKind kind, string message, IReadOnlyList<string> parts) : NotSupportedException(message)
{
    public RefusalKind Kind { get; } = kind;

    /// <summary>Each part refused: the engine's (one of the plan each), or the one reason of the other kinds.</summary>
    public IReadOnlyList<string> Parts { get; } = parts;
}

internal static class Refusals
{
    private const string InMemory =
        "Nothing was read. To run a step over the rows in memory yourself, end the query before it with AsEnumerable().";

    // How the plan's text names a call of a method that is no operator of the plan's.
    private const string Call = "UDF:";

    /// <summary>What the engine refuses of a plan; a method the compiler left in it as a call is told as that.</summary>
    public static QueryRefusedException Engine(IReadOnlyList<string> parts)
    {
        string[] methods = [.. parts.Where(static part => part.Contains(Call, StringComparison.Ordinal)).Select(static part => part[(part.IndexOf(Call, StringComparison.Ordinal) + Call.Length)..].Split('(')[0]).Distinct()];
        return methods.Length == 0
            ? Unrun(parts)
            : new(RefusalKind.Method,
                $"The query cannot run: it calls {(methods.Length == 1 ? "a method" : "methods")} the engine has no operator for and does not call ({string.Join(", ", methods)}). Called on the rows are methods of "
                + $"your own that take values of the row and give one: write a static method that does this, or end the query before that step with AsEnumerable(). In the plan:\n- {string.Join("\n- ", parts)}\n{InMemory}",
                parts);
    }

    /// <summary>What the engine refuses of a query without a row type: there is no step to be run in memory.</summary>
    public static QueryRefusedException Untyped(IReadOnlyList<string> parts) =>
        new(RefusalKind.Engine,
            $"The query cannot run: the engine does not run {(parts.Count == 1 ? "this part" : $"these {parts.Count} parts")} of its plan yet (each named by its operator, "
            + $"then the expression and the types it is over):\n- {string.Join("\n- ", parts)}\nNothing was read.",
            parts);

    private static QueryRefusedException Unrun(IReadOnlyList<string> parts) =>
        new(RefusalKind.Engine,
            $"The query cannot run: the engine does not run {(parts.Count == 1 ? "this part" : $"these {parts.Count} parts")} of its plan yet (each named by its operator, "
            + $"then the expression and the types it is over):\n- {string.Join("\n- ", parts)}\n{InMemory}",
            parts);

    public static QueryRefusedException Client(string reason) =>
        new(RefusalKind.ClientEvaluation,
            $"The query cannot run in the engine as a whole, and no part of a query is ever run over the rows in memory unasked: {reason}\n{InMemory}",
            [reason]);

    public static QueryRefusedException Elements(string what) =>
        new(RefusalKind.Elements,
            $"The query cannot run: its elements are {what}, which are made of the rows in memory, and queries give rows alone for now. "
            + "Select what is needed of each group in the query (its key, its aggregates), or end the query before that step with AsEnumerable().",
            [what]);

    public static QueryRefusedException Upcast(Type element, Type? rows) =>
        new(RefusalKind.Elements,
            $"The query cannot run: its elements are asked for as {ClrTypeHelper.NameOf(element)}, {(rows is null ? "which is no type of rows (it has no columns to read)" : $"not as the {ClrTypeHelper.NameOf(rows)} the rows are")}, "
            + "and rows are read as the type they are. End the query with AsEnumerable() before the cast.",
            [$"elements as {ClrTypeHelper.NameOf(element)}"]);

    public static QueryRefusedException Terminal(string method) =>
        new(RefusalKind.Terminal,
            $"The query cannot run: {method} is no value the engine works out. End the query with AsEnumerable() before {method} to take it of the rows in memory.",
            [method]);

    public static QueryRefusedException Fold() =>
        new(RefusalKind.Terminal,
            "The query cannot run: Aggregate folds the rows by a function of the caller's, one after another, which the engine does not do yet. "
            + "Sum, Min, Max, Count and Average run in the engine; to fold the rows in memory, end the query before it: AsEnumerable().Aggregate(...).",
            [nameof(Queryable.Aggregate)]);
}
