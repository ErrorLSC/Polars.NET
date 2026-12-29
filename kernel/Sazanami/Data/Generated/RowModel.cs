using System.Collections.Concurrent;
using System.ComponentModel;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Data.Mapping;
using Kaminari.Sazanami.Geo;

namespace Kaminari.Sazanami.Data.Generated;

/// <summary>How values of one type are written and read. Made by <see cref="FrameRows"/>.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public abstract class RowValue
{
    private protected RowValue()
    {
    }

    /// <summary>The layout written; made when first asked for, which rows that are only read never do.</summary>
    internal abstract RowNode Node { get; }

    internal abstract Type Type { get; }

    /// <summary>The accessor of a column's values, as <see cref="ColumnAccessorFactory"/> makes it for the type.</summary>
    internal abstract ColumnAccessor Open(Field field, bool foldNulls);

    /// <summary>
    /// The same for a member, which <see cref="RowReader"/> reads: a <see cref="TypedColumnAccessor{T}"/> of the member's
    /// type, of the value of a nullable one.
    /// </summary>
    internal abstract ColumnAccessor AsMember(ColumnAccessor column);
}

/// <inheritdoc/>
/// <typeparam name="T">The type of the values.</typeparam>
[EditorBrowsable(EditorBrowsableState.Never)]
public sealed class RowValue<T> : RowValue
{
    private readonly Func<RowNode> _layOut;
    private readonly Func<Field, bool, ColumnAccessor> _open;
    private readonly Func<ColumnAccessor, ColumnAccessor> _asMember;

    internal RowValue(Func<RowNode> layOut, Func<Field, bool, ColumnAccessor> open, Func<ColumnAccessor, ColumnAccessor>? asMember = null) =>
        (_layOut, _open, _asMember) = (layOut, open, asMember ?? ConvertingAccessor<T>.Of);

    internal override RowNode Node => field ??= _layOut();

    internal override Type Type => typeof(T);

    internal override ColumnAccessor Open(Field field, bool foldNulls) => _open(field, foldNulls);

    internal override ColumnAccessor AsMember(ColumnAccessor column) => _asMember(column);
}

/// <summary>A member of a row type, as declared: the facts alone, which column it stands for is decided when rows are read or written.</summary>
/// <param name="name">The member's name; a constructor parameter's when rows are read through a constructor.</param>
/// <param name="value">How its values are written and read.</param>
[EditorBrowsable(EditorBrowsableState.Never)]
public sealed class RowMember(string name, RowValue value)
{
    internal string Name { get; } = name;

    internal RowValue Value { get; } = value;

    /// <summary>The name its <c>[JsonPropertyName]</c> gives, which a column may have instead.</summary>
    public string? JsonName { get; init; }

    /// <summary>The property a constructor parameter stands for, where its name or <see cref="PropertyJsonName"/> differs.</summary>
    public string? Property { get; init; }

    /// <summary>The name the <c>[JsonPropertyName]</c> of <see cref="Property"/> gives.</summary>
    public string? PropertyJsonName { get; init; }

    /// <summary>The member's <see cref="GeometryAttribute"/> or <see cref="GeographyAttribute"/>.</summary>
    public Attribute? Geo { get; init; }

    /// <summary>The column the member is read from.</summary>
    internal bool TryFind(ColumnsByName columns, out int column) =>
        columns.TryFind(Name, JsonName, 0, out column) || Property is { } property && columns.TryFind(property, PropertyJsonName, 0, out column);
}

/// <summary>The generated code of a row type: its members and the calls that write and read them.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public sealed class RowModel<T>
{
    private readonly ConcurrentDictionary<string, CompiledArrowRowMapper<T>> _mappers = new(StringComparer.Ordinal);

    /// <summary>The members written, in the order of the columns.</summary>
    public required RowMember[] Columns { get; init; }

    /// <summary>Writes a row: each of <see cref="Columns"/> once, in order, but those the writer has none of (<see cref="RowWriter.Has"/>).</summary>
    public required Action<T, RowWriter> Write { get; init; }

    /// <summary>The members read: the parameters of the constructor called, else the properties and fields that can be set.</summary>
    public required RowMember[] Members { get; init; }

    /// <summary>Reads a row from <see cref="Members"/>, by their positions.</summary>
    public required Func<RowReader, T> Read { get; init; }

    /// <summary>
    /// Whether the type, or a base of it, is of another assembly: the compiler sees no private member of it, so
    /// <see cref="Members"/> may lack a private setter or a larger private constructor.
    /// </summary>
    public bool External { get; init; }

    /// <summary>Whether a row is made of all of <see cref="Members"/> alone: where one has no column, the rows are read by reflection, which knows other ways to them.</summary>
    public bool Whole { get; init; }

    internal RowColumn[] LayOut() =>
        [.. Columns.Select(static c => new RowColumn(c.Name, c.Value.Node,
            RowLayout.MemberMetadata(typeof(T), c.Name, c.Value.Type, c.Value.Node, c.Geo as GeometryAttribute, c.Geo as GeographyAttribute)))];

    /// <summary>The mapper of objects of a nested column (<see cref="ArrowRowMapper{T}"/> keeps those of rows).</summary>
    internal CompiledArrowRowMapper<T> Mapper(Schema schema, NullFolding folding) =>
        _mappers.GetOrAdd(ArrowRowMapperHelpers.SchemaSignature(schema, folding), static (_, of) => of.Model.BuildMapper(of.Schema, of.Folding), (Model: this, Schema: schema, Folding: folding));

    /// <summary>What <see cref="ArrowRowMapper{T}.Reflected"/> compiles: the members' columns found, <see cref="Read"/> over their accessors.</summary>
    internal CompiledArrowRowMapper<T> BuildMapper(Schema schema, NullFolding folding)
    {
        if (External && RuntimeFeature.IsDynamicCodeSupported && !Members.Select(static m => m.Name).SequenceEqual(ArrowRowMapperHelpers.ReadMembers(typeof(T))))
            return ArrowRowMapper<T>.Reflected(schema, folding);

        ColumnsByName byName = new(schema);
        bool foldNulls = folding != NullFolding.None;
        int presence = folding == NullFolding.All ? schema.GetFieldIndex(RowPresence.Column) : -1;
        // The accessors of the members at their positions, then the presence column's.
        var open = new Func<ColumnAccessor>?[Members.Length + (presence >= 0 ? 1 : 0)];
        int[] columns = new int[open.Length];
        List<int> found = [];
        for (int i = 0; i < Members.Length; i++)
        {
            RowMember member = Members[i];
            if (!member.TryFind(byName, out int column)) continue;
            Field field = schema.GetFieldByIndex(column);
            ReadMember names = new(member.Name, field.Name);
            open[i] = () => member.Value.AsMember(member.Value.Open(field, foldNulls)).ReadsMember(names);
            columns[i] = column;
            found.Add(i);
        }
        int members = found.Count;
        if (presence >= 0)
        {
            Field field = schema.GetFieldByIndex(presence);
            open[^1] = () => ColumnAccessorFactory.Create(field, ArrowTypeResolver.GetNetTypeFromArrowType(field.DataType), foldNulls);
            columns[^1] = presence;
            found = [open.Length - 1];
        }
        if (Whole && members < Members.Length) return ArrowRowMapper<T>.Reflected(schema, folding);
        if (found.Count == 0 && schema.FieldsList.Count > 0 && ArrowRowMapperHelpers.MappedMembers(typeof(T)) is { Count: > 0 } mapped)
            throw ArrowRowMapperHelpers.NoMemberHasColumn(typeof(T), mapped, schema);

        Func<RowReader, T> read = Read;
        if (folding != NullFolding.All || typeof(T).IsValueType || found.Count == 0)
            return new(open, columns, (accessors, row) => read(new RowReader(accessors, row))) { Read = read };

        // A row that may be missing is null where its presence is, or without that column where all it is read from is.
        int[] missing = [.. found];
        return new(open, columns, (accessors, row) =>
        {
            foreach (int i in missing)
                if (!accessors[i].IsNull(row)) return read(new RowReader(accessors, row));
            return default!;
        });
    }
}

/// <summary>Takes the values of one row, or of one nested record.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public readonly struct RowWriter
{
    internal readonly ArrowValueWriter?[] Columns;

    internal RowWriter(ArrowValueWriter?[] columns) => Columns = columns;

    /// <summary>Whether the column is written: of rows of which some columns are needed, the others are not read either.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Has(int column) => Columns[column] is not null;

    /// <summary>Writes the value of the column <paramref name="column"/>, whose <see cref="RowValue{T}"/> is of <typeparamref name="TValue"/>.</summary>
    /// <remarks>
    /// Unchecked: the generator writes the column and this call from one member. The check costs a nested row a tenth of
    /// its time (a cast to a generic base class walks the hierarchy).
    /// </remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Write<TValue>(int column, TValue value)
    {
        Debug.Assert(Columns[column] is ArrowValueWriter<TValue>);
        Unsafe.As<ArrowValueWriter<TValue>>(Columns[column]!).Write(value);
    }
}

/// <summary>Gives the values of one row, or of one nested record.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public readonly struct RowReader
{
    private readonly ColumnAccessor?[] _members;
    private readonly int _row;

    internal RowReader(ColumnAccessor[] members, int row) => (_members, _row) = (members, row);

    /// <summary>Whether the member has a column; one without keeps the value it was made with.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Has(int member) => _members[member] is not null;

    /// <summary>The value of the member, whose <see cref="RowValue{T}"/> is of <typeparamref name="TValue"/>; the default of a member without a column.</summary>
    /// <exception cref="InvalidOperationException">The column holds a null, and the member takes none.</exception>
    /// <remarks>Unchecked, as <see cref="RowWriter.Write"/> is.</remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public TValue Get<TValue>(int member)
    {
        if (_members[member] is not { } column) return default!;
        if (column.FastNulls ? column.IsNullFast(_row) : column.IsNull(_row)) return Null<TValue>(column.Member!, _row);
        Debug.Assert(column is TypedColumnAccessor<TValue>);
        return Unsafe.As<TypedColumnAccessor<TValue>>(column).GetTypedValue(_row);
    }

    /// <summary>The same of a type code has no name for: that of <paramref name="value"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public TValue Get<TValue>(int member, RowValue<TValue> value) => Get<TValue>(member);

    /// <summary>The value of a member of type <c>TValue?</c>, null for a null and for a member without a column.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public TValue? GetNullable<TValue>(int member) where TValue : struct
    {
        if (_members[member] is not { } column || (column.FastNulls ? column.IsNullFast(_row) : column.IsNull(_row))) return null;
        Debug.Assert(column is TypedColumnAccessor<TValue>);
        return Unsafe.As<TypedColumnAccessor<TValue>>(column).GetTypedValue(_row);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static TValue Null<TValue>(ReadMember member, int row) =>
        default(TValue) is null ? default! : ArrowRowMapperHelpers.ThrowNullInNonNullableMember<TValue>(member.Name, member.Column, row);
}
