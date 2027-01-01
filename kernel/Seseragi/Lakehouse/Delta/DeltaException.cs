namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>
/// A Delta table cannot be read, written or changed as asked: its log is not valid, or the operation breaks one of
/// Delta's rules (a table that exists already, a partition or clustering rule, a NOT NULL column given nulls, a
/// declaration Spark refuses, …). The message says which.
/// </summary>
public class DeltaException : Exception
{
    /// <summary>Creates an exception with a message.</summary>
    public DeltaException(string message) : base(message) { }

    /// <summary>Creates an exception that wraps the failure underneath it.</summary>
    public DeltaException(string message, Exception? inner) : base(message, inner) { }
}

/// <summary>There is no Delta table at the location: the log directory holds no commit.</summary>
public sealed class DeltaTableNotFoundException(string message) : DeltaException(message);

/// <summary>Files of a version that is to be brought back were deleted, by a vacuum most likely: nothing was committed.</summary>
public sealed class DeltaFilesMissingException(long version, IReadOnlyList<string> files) : DeltaException(
    $"{files.Count} file(s) of version {version} no longer exist (vacuumed?), such as {string.Join(", ", files.Take(5))}. Restore with missing files ignored to bring back the rest.")
{
    /// <summary>The version.</summary>
    public long Version { get; } = version;

    /// <summary>The files, by their paths under the table.</summary>
    public IReadOnlyList<string> Files { get; } = files;
}

/// <summary>
/// The table's protocol or metadata is not one this kernel can honour: a protocol version or table feature it does not
/// implement, metadata the protocol does not allow (malformed clustering, constraints or invariants), or an action
/// that breaks the table's rules.
/// </summary>
public sealed class DeltaProtocolException(string message) : DeltaException(message);

/// <summary>
/// Rows a write would add break a rule the table sets on its rows: a CHECK constraint or a column invariant
/// (<see cref="DeltaConstraintViolationException"/>), or a NOT NULL column (<see cref="DeltaNotNullViolationException"/>).
/// Nothing was committed. Spark throws one exception class for both too (<c>DeltaInvariantViolationException</c>).
/// </summary>
public abstract class DeltaInvariantViolationException(string message) : DeltaException(message);

/// <summary>
/// A row a write would add violates a CHECK constraint or a column invariant of the table (its result is false or
/// null): nothing was committed. The message is Spark's: <c>[DELTA_VIOLATE_CONSTRAINT_WITH_VALUES] CHECK constraint c1
/// (a &gt; 0) violated by row with values:</c>, then a line per column the expression reads.
/// </summary>
public sealed class DeltaConstraintViolationException(string constraint, string expression, IReadOnlyList<KeyValuePair<string, string>> values)
    : DeltaInvariantViolationException(Format(constraint, expression, values))
{
    /// <summary>The constraint's name (for a column invariant, <c>EXPRESSION(('a &gt; 3))</c>, as Spark names it).</summary>
    public string Constraint { get; } = constraint;

    /// <summary>The expression as the table stores it.</summary>
    public string Expression { get; } = expression;

    /// <summary>The values of the row's columns the expression reads, by name (<c>st.x</c> for a struct's field), as
    /// Spark writes them: dates as days and timestamps as microseconds since the epoch, <c>null</c> for null.</summary>
    public IReadOnlyList<KeyValuePair<string, string>> Values { get; } = values;

    private static string Format(string constraint, string expression, IReadOnlyList<KeyValuePair<string, string>> values) =>
        $"[DELTA_VIOLATE_CONSTRAINT_WITH_VALUES] CHECK constraint {constraint} ({expression}) violated by row with values:"
        + string.Concat(values.Select(v => $"\n - {v.Key} : {v.Value}"));
}

/// <summary>
/// Rows a write would add hold nulls in columns the table declares NOT NULL (Spark's
/// <c>[DELTA_NOT_NULL_CONSTRAINT_VIOLATED]</c>): nothing was committed. A nested field counts only where the struct
/// holding it is not null, as Spark checks it.
/// </summary>
public sealed class DeltaNotNullViolationException(IReadOnlyList<string> columns)
    : DeltaInvariantViolationException($"The data has null values in columns the table declares NOT NULL: {string.Join(", ", columns)}.")
{
    /// <summary>The columns that got nulls, by name (<c>st.k</c> for a struct's field).</summary>
    public IReadOnlyList<string> Columns { get; } = columns;
}
