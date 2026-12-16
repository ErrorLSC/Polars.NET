namespace Kaminari.Sazanami.Data.Mapping;

/// <summary>
/// Which objects whose mapped columns are all null are read as null, as a query's outer join leaves a missing side, and
/// which as an object of nulls.
/// </summary>
public enum NullFolding
{
    /// <summary>None: every object is there (data read as rows).</summary>
    None,

    /// <summary>Those within a row (a tuple's element, a nested object); the row itself is there.</summary>
    Nested,

    /// <summary>
    /// The row itself too: by its <see cref="RowPresence.Column"/> where the rows have one, else where all its mapped
    /// columns are null.
    /// </summary>
    All,
}

/// <summary>
/// A column that says whether a row's object is there: null where it is missing, as a query's outer join leaves an object
/// none of whose members tells it (every one may be null). Read under <see cref="NullFolding.All"/>, never as a member.
/// </summary>
public static class RowPresence
{
    /// <summary>The column's name.</summary>
    public const string Column = "__sq_presence";
}
