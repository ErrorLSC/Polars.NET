using Apache.Arrow;
using Apache.Arrow.Types;

namespace Kaminari.Sazanami.Filters;

/// <summary>
/// A test of rows that a reader is handed beside its filter, by whoever knows more of the rows needed than an expression
/// says (a join, of the keys its other side has). It only ever leaves out rows that no one needs: a reader may apply it to
/// all rows, to some, or not at all, and whoever handed it in still decides each row himself.
/// </summary>
internal interface IRowTest
{
    /// <summary>The columns it reads, by name: top-level columns, whole.</summary>
    IReadOnlyList<string> Columns { get; }

    /// <summary>The type of each: a column read as another type is not tested.</summary>
    IReadOnlyList<IArrowType> Types { get; }

    /// <summary>
    /// Whether it leaves out nearly every row, once it knows some, by a column that costs little: a reader does best to ask it before a filter of dearer columns.
    /// </summary>
    bool ComesFirst => false;

    /// <summary>Whether it may still leave rows out. Once it does not, it never does again: a reader need not ask it, nor read columns for it alone.</summary>
    bool Asks { get; }

    /// <summary>
    /// Clears in <paramref name="keep"/> the rows that are not needed, of the <paramref name="length"/> first rows of
    /// <paramref name="columns"/> (as <see cref="Columns"/>, of <see cref="Types"/>). The mask has a bit for each of them, those past
    /// the last row clear (<see cref="Masks.Fill"/> leaves them so); rows already cleared stay so. From any thread, several at once,
    /// and after whoever made it is gone: all rows then stay.
    /// </summary>
    void Keep(ReadOnlySpan<IArrowArray> columns, int length, Span<ulong> keep);
}
