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

    /// <summary>The row itself too.</summary>
    All,
}
