using System.ComponentModel;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Geo;

namespace Kaminari.Sazanami.Data.Generated;

/// <summary>How values of one type are laid out. Made by <see cref="FrameRows"/>.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public abstract class RowValue
{
    private protected RowValue(RowNode node) => Node = node;

    internal RowNode Node { get; }

    internal abstract Type Type { get; }
}

/// <inheritdoc/>
/// <typeparam name="T">The type of the values.</typeparam>
[EditorBrowsable(EditorBrowsableState.Never)]
public sealed class RowValue<T> : RowValue
{
    internal RowValue(RowNode node) : base(node)
    {
    }

    internal override Type Type => typeof(T);
}

/// <summary>A member of a row type, as declared: the facts alone, which column it stands for is decided when rows are read or written.</summary>
/// <param name="name">The member's name.</param>
/// <param name="value">How its values are laid out.</param>
[EditorBrowsable(EditorBrowsableState.Never)]
public sealed class RowMember(string name, RowValue value)
{
    internal string Name { get; } = name;

    internal RowValue Value { get; } = value;

    /// <summary>The member's <see cref="GeometryAttribute"/> or <see cref="GeographyAttribute"/>.</summary>
    public Attribute? Geo { get; init; }
}

/// <summary>The generated code of a row type: its members and the calls that write them.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public sealed class RowModel<T>
{
    /// <summary>The members written, in the order of the columns.</summary>
    public required RowMember[] Columns { get; init; }

    /// <summary>Writes a row: each of <see cref="Columns"/> once, in order.</summary>
    public required Action<T, RowWriter> Write { get; init; }

    internal RowColumn[] LayOut() =>
        [.. Columns.Select(static c => new RowColumn(c.Name, c.Value.Node,
            RowLayout.MemberMetadata(typeof(T), c.Name, c.Value.Type, c.Value.Node, c.Geo as GeometryAttribute, c.Geo as GeographyAttribute)))];
}

/// <summary>Takes the values of one row, or of one nested record.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public readonly struct RowWriter
{
    internal readonly ArrowValueWriter[] Columns;

    internal RowWriter(ArrowValueWriter[] columns) => Columns = columns;

    /// <summary>Writes the value of the column <paramref name="column"/>, whose <see cref="RowValue{T}"/> is of <typeparamref name="TValue"/>.</summary>
    /// <remarks>
    /// Unchecked: the generator writes the column and this call from one member. The check costs a nested row a tenth of
    /// its time (a cast to a generic base class walks the hierarchy).
    /// </remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Write<TValue>(int column, TValue value)
    {
        Debug.Assert(Columns[column] is ArrowValueWriter<TValue>);
        Unsafe.As<ArrowValueWriter<TValue>>(Columns[column]).Write(value);
    }
}
