using Kaminari.Samidare.IR;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>How <see cref="OrcFile.OpenReader"/> reads an ORC file.</summary>
public sealed record OrcReadOptions
{
    /// <summary>
    /// The top-level columns to read, by name, returned in schema order (a name several columns share selects them
    /// all); null reads every column. The streams of the other columns are not decompressed or decoded (those lying
    /// between the columns read are read with them, in one range per stripe).
    /// </summary>
    public IReadOnlyList<string>? Columns { get; init; }

    /// <summary>The most rows to read, in order (with <see cref="FilterRows"/>, the rows delivered after filtering); null reads them all.</summary>
    public long? MaxRows { get; init; }

    /// <summary>
    /// A row filter in the query compiler's IR, evaluated with <see cref="FilterRows"/>. Columns are the top-level names,
    /// struct fields are reached with <c>StructFieldByName</c>; the semantics are the IR's (Kleene logic, NaN greater
    /// than every number).
    /// </summary>
    public ScalarExpr? Filter { get; init; }

    /// <summary>
    /// Whether only the rows where <see cref="Filter"/> is true are delivered (off by default). Conjuncts the reader
    /// cannot evaluate are left out, so the rows delivered may still include some the filter drops:
    /// <see cref="OrcReader.FiltersExactly"/> tells. Columns the filter reads are read even when not selected.
    /// </summary>
    public bool FilterRows { get; init; }

    /// <summary>
    /// The name of an Int64 column put first in the batches, numbering each row from 0 in the order of the file (before
    /// any filter: a row keeps its number); null adds none.
    /// </summary>
    public string? RowIndexColumn { get; init; }

    /// <summary>Added to the numbers in <see cref="RowIndexColumn"/> (a dataset numbers rows across its files).</summary>
    internal long RowIndexOffset { get; init; }

    /// <summary>
    /// The Arrow types columns are read as, by top-level name, where they differ from the file's own mapping: the unit
    /// of a timestamp (decoded straight into it: seconds, milliseconds and microseconds reach years 1 to 9999; a value
    /// with a finer fraction is refused). A dataset sets it from its schema.
    /// </summary>
    internal IReadOnlyDictionary<string, Apache.Arrow.Types.IArrowType>? Types { get; init; }

    internal void Validate()
    {
        if (MaxRows is < 0) throw new ArgumentOutOfRangeException(nameof(MaxRows), MaxRows, "The row limit is negative.");
        if (RowIndexColumn is "") throw new ArgumentException("The row index column needs a name.", nameof(RowIndexColumn));
    }
}
