using System.Collections;
using System.Diagnostics.CodeAnalysis;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Data.Building;

namespace Kaminari;

/// <summary>
/// The columns of a table or of a query's rows, in their order: <c>sales.Schema["price"].Type</c>. Two are equal where their columns have the same names and types in the same order
/// (<c>int?</c> is another type than <c>int</c>), however the values are stored; what tells two apart is in their text (<see cref="ToString"/>).
/// </summary>
public sealed class TableSchema : IReadOnlyList<ColumnInfo>, IEquatable<TableSchema>
{
    private readonly Schema _arrow;
    private readonly ColumnInfo[] _columns;

    /// <param name="arrow">The columns as Arrow has them.</param>
    /// <param name="nodes">How the members of the rows' type are laid out, column by column; null where the rows have no type, or for a column of none.</param>
    internal TableSchema(Schema arrow, IReadOnlyList<RowNode?>? nodes = null) => (_arrow, _columns) = (arrow, [.. arrow.FieldsList.Select((f, i) => ColumnInfo.Of(f, nodes?[i]))]);

    /// <summary>The columns rows of <typeparamref name="T"/> have in memory: one for each of its public readable properties; of a type that is one value, one named <c>value</c>.</summary>
    /// <exception cref="NotSupportedException">The type has no columns (one that contains itself).</exception>
    public static TableSchema From<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>() => new(ArrowRowBuilder<T>.Schema, ArrowRowBuilder<T>.Columns);

    /// <summary>How many columns there are.</summary>
    public int Count => _columns.Length;

    /// <summary>The column at a place, from 0.</summary>
    public ColumnInfo this[int index] =>
        (uint)index < (uint)_columns.Length ? _columns[index] : throw new ArgumentOutOfRangeException(nameof(index), index, $"There are {_columns.Length} columns, counted from 0.");

    /// <summary>The column of a name: the one named so, else the only one named so but for case, else the only one but for case and underscores (<c>sale_id</c> for <c>SaleId</c>).</summary>
    /// <exception cref="KeyNotFoundException">There is none, or no telling which of several is meant: the message lists the columns.</exception>
    public ColumnInfo this[string name] => this[IndexOf(name)];

    /// <summary>The column of a name, found as <see cref="this[string]"/> finds it; false where there is none, or no telling which is meant.</summary>
    public bool TryGetColumn(string name, [NotNullWhen(true)] out ColumnInfo? column)
    {
        ArgumentNullException.ThrowIfNull(name);
        column = Places(name) is [var only] ? _columns[only] : null;
        return column is not null;
    }

    /// <summary>The place of the column <see cref="this[string]"/> finds.</summary>
    internal int IndexOf(string name)
    {
        ArgumentNullException.ThrowIfNull(name);
        return Places(name) switch
        {
            [var only] => only,
            [] => throw new KeyNotFoundException($"There is no column '{name}'. The columns are {string.Join(", ", _columns.Select(static c => c.Name))}."),
            var several => throw new KeyNotFoundException($"No column is named '{name}', and several are named alike: {string.Join(", ", several.Select(i => _columns[i].Name))}. Write the name as it is, or take the column by its place."),
        };
    }

    private int[] Places(string name)
    {
        int exact = System.Array.FindIndex(_columns, c => c.Name == name);
        if (exact >= 0) return [exact];
        int[] folded = Where(c => string.Equals(c.Name, name, StringComparison.OrdinalIgnoreCase));
        return folded.Length > 0 ? folded : Where(c => ArrowNames.AreAlike(c.Name, name));

        int[] Where(Func<ColumnInfo, bool> isMeant) => [.. Enumerable.Range(0, _columns.Length).Where(i => isMeant(_columns[i]))];
    }

    /// <summary>The columns as Apache Arrow has them, with how the values are stored.</summary>
    public Schema ToArrow() => _arrow;

    /// <inheritdoc/>
    public IEnumerator<ColumnInfo> GetEnumerator() => _columns.AsEnumerable().GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    /// <inheritdoc/>
    public bool Equals(TableSchema? other) => other is not null && (ReferenceEquals(this, other) || _columns.AsSpan().SequenceEqual(other._columns));

    /// <inheritdoc/>
    public override bool Equals(object? obj) => Equals(obj as TableSchema);

    /// <inheritdoc/>
    public override int GetHashCode()
    {
        HashCode hash = new();
        foreach (ColumnInfo column in _columns) hash.Add(column);
        return hash.ToHashCode();
    }

    /// <summary>Whether two have the same columns.</summary>
    public static bool operator ==(TableSchema? left, TableSchema? right) => left is null ? right is null : left.Equals(right);

    /// <summary>Whether two have other columns.</summary>
    public static bool operator !=(TableSchema? left, TableSchema? right) => !(left == right);

    /// <summary>A line for each column: its name and its type, with a <c>?</c> where it is a value type and may be null.</summary>
    public override string ToString()
    {
        int width = _columns.Select(static c => c.Name.Length).DefaultIfEmpty().Max();
        return string.Join('\n', _columns.Select(c => $"{c.Name.PadRight(width)}  {c.TypeText}"));
    }
}
