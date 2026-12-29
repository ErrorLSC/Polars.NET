using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Data.Generated;
using Kaminari.Sazanami.Data.Mapping;

namespace Kaminari.Sazanami.Data.Building;

/// <summary>
/// Builds Arrow record batches from rows of <typeparamref name="T"/> straight into native memory: the mirror of
/// <see cref="ArrowRowMapper{T}"/>. A record, class or struct (or F# record) gives one column per public readable
/// property, in declaration order; any other <typeparamref name="T"/> (a number, a string, a list, ...) one column
/// named <c>value</c>. The values are appended by code compiled once per type, without boxing.
/// <para>
/// Layout (the engine's): integers, floats and <see cref="Half"/> as themselves; <see cref="decimal"/> as
/// decimal(38, 18) (a value that does not fit exactly is refused); <see cref="DateTime"/> as a timestamp in
/// microseconds without time zone (its wall clock; <see cref="DateTime.Kind"/> ignored), <see cref="DateTimeOffset"/>
/// as a UTC timestamp in microseconds, <see cref="TimeSpan"/> as a duration in microseconds, <see cref="TimeOnly"/> as
/// time64 in nanoseconds, <see cref="DateOnly"/> as date32; strings and chars as string views, <c>byte[]</c> and
/// <see cref="Guid"/> as binary views; enums as a dictionary of their member names carrying the engine's Enum metadata
/// ([Flags] enums as their underlying integers); collections as large lists, dictionaries as
/// Arrow maps (a non-null <c>key</c>, a nullable <c>value</c>); nested records and classes as structs. A type with nothing of that (object, a class without
/// readable properties) is written as its <see cref="object.ToString"/>. Value types are non-nullable columns; reference
/// types, <see cref="Nullable{T}"/>, F# options, list items and every member of a nested record nullable ones.
/// </para>
/// </summary>
/// <remarks>
/// A row that fails to append (a value the layout refuses) leaves the builder unusable: every later call throws.
/// </remarks>
public sealed class ArrowRowBuilder<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T> : IDisposable
{
    private static readonly Lazy<RowPlan> Plan = new(RowPlan.Create);
    private static readonly ConcurrentDictionary<string, RowPlan?> Parts = new(StringComparer.Ordinal);

    private readonly NativeStructBuilder _root;
    private readonly RowPlan _plan;
    private readonly RowWriter _writers;
    private readonly Action<T, RowWriter> _append;
    private readonly bool _rowsAreRecords;
    private bool _faulted;

    public ArrowRowBuilder() : this(Plan.Value)
    {
    }

    internal ArrowRowBuilder(RowPlan plan)
    {
        _plan = plan;
        _root = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(plan.Schema.FieldsList));
        var writers = new ArrowValueWriter?[plan.Places is null ? plan.Columns.Length : plan.Written];
        for (int i = 0; i < plan.Columns.Length; i++) writers[plan.Places?[i] ?? i] = plan.Columns[i].CreateWriter(_root.Children[i]);
        _writers = new RowWriter(writers);
        _append = plan.Append;
        _rowsAreRecords = plan.RowsAreRecords;
    }

    /// <summary>
    /// A builder of <paramref name="columns"/> alone (places in <see cref="Schema"/>, one at least), in this order: the other members are not
    /// read. Null where the code for it cannot be made (without dynamic code, for a type without generated code).
    /// </summary>
    internal static ArrowRowBuilder<T>? OfColumns(IReadOnlyList<int> columns)
    {
        RowPlan whole = Plan.Value;
        if (columns.SequenceEqual(Enumerable.Range(0, whole.Columns.Length))) return new(whole);
        return Parts.GetOrAdd(string.Join(',', columns), static (_, of) => RowPlan.Part(of.Whole, of.Columns), (Whole: whole, Columns: columns)) is { } part ? new(part) : null;
    }

    /// <summary>Refuses a null row where rows are records: the one <paramref name="at"/> of the batch.</summary>
    /// <exception cref="ArgumentException">It is null.</exception>
    internal static void ThrowIfMissing(T row, int at)
    {
        if (row is null && Plan.Value.RowsAreRecords) throw Missing(at);
    }

    private static ArgumentException Missing(int at) => new($"A null {typeof(T).Name} row cannot be appended (row {at} of the batch).", "row");

    /// <summary>The schema of the batches: the columns of <typeparamref name="T"/>.</summary>
    public static Schema Schema => Plan.Value.Schema;

    /// <summary>Whether <typeparamref name="T"/> is laid out as records (one column per property; a null row is refused).</summary>
    public static bool RowsAreRecords => Plan.Value.RowsAreRecords;

    /// <summary>
    /// The columns holding dictionaries (Arrow maps), by path: struct members joined by '.', a list's
    /// item as <c>[]</c>, a map's key and value as <c>.key</c> / <c>.value</c> (as the Parquet writer names columns).
    /// </summary>
    public static IReadOnlySet<string> MapColumns => Plan.Value.MapColumns;

    /// <summary>The layout of each column (<see cref="Schema"/>'s fields), for formats that write some .NET types their own way.</summary>
    internal static IReadOnlyList<RowNode> Columns => Plan.Value.Columns;

    /// <summary>The rows appended since the last <see cref="ExportBatch"/>.</summary>
    public int Count => (int)_root.Length;

    /// <summary>Expects <paramref name="rows"/> more rows in this batch (the top-level buffers grow once).</summary>
    public void Reserve(int rows)
    {
        foreach (var child in _root.Children) child.Reserve(rows);
    }

    /// <summary>Appends a row.</summary>
    /// <exception cref="ArgumentException"><paramref name="row"/> is null (when rows are records).</exception>
    /// <exception cref="OverflowException">A decimal does not fit decimal(38, 18) exactly.</exception>
    public void Append(T row)
    {
        ThrowIfFaulted();
        if (_rowsAreRecords && row is null) throw Missing(Count);
        try
        {
            _append(row, _writers);
        }
        catch
        {
            _faulted = true;
            throw;
        }
        _root.EndStruct();
    }

    /// <summary>Appends rows.</summary>
    /// <inheritdoc cref="Append(T)"/>
    public void AppendRange(ReadOnlySpan<T> rows)
    {
        ThrowIfFaulted();
        int appended = 0;
        try
        {
            foreach (T row in rows)
            {
                if (_rowsAreRecords && row is null) break;
                _append(row, _writers);
                appended++;
            }
        }
        catch
        {
            _faulted = true;
            throw;
        }
        _root.EndStructs(appended);
        if (appended < rows.Length) throw Missing(Count);
    }

    /// <summary>
    /// The rows appended since the last export as a batch over native memory (freed when the batch is disposed);
    /// the builder starts the next batch empty.
    /// </summary>
    public RecordBatch ExportBatch()
    {
        ThrowIfFaulted();
        return _root.ExportBatch(_plan.Schema);
    }

    public void Dispose() => _root.Dispose();

    private void ThrowIfFaulted()
    {
        if (_faulted) throw new InvalidOperationException("A row failed to append; the builder holds a partial row and cannot be used further.");
    }

    /// <summary>The columns of the rows and the code appending one.</summary>
    internal sealed class RowPlan(Schema schema, RowNode[] columns, Action<T, RowWriter> append, bool rowsAreRecords)
    {
        public Schema Schema { get; } = schema;
        public RowNode[] Columns { get; } = columns;
        public Action<T, RowWriter> Append { get; } = append;
        public bool RowsAreRecords { get; } = rowsAreRecords;

        /// <summary>Which of the columns <see cref="Append"/> writes each of <see cref="Columns"/> is, where they are not all: generated code passes over the others.</summary>
        public int[]? Places { get; init; }

        /// <summary>How many columns <see cref="Append"/> writes of a whole row, where <see cref="Places"/> says which.</summary>
        public int Written { get; init; }

        public IReadOnlySet<string> MapColumns { get; } =
            columns.SelectMany((c, i) => RowLayout.MapPaths(c, schema.FieldsList[i].Name)).ToFrozenSet();

        /// <summary>The plan of the code generated for <typeparamref name="T"/>, else the reflected one.</summary>
        public static RowPlan Create()
        {
            if (Generated() is { } generated) return generated;
            try
            {
                return Reflected();
            }
            catch (Exception e) when (FrameRows.NeedsMark(e))
            {
                throw FrameRows.Unmarked(typeof(T), "written", e);
            }
        }

        /// <summary>The plan of the code generated for a type marked <see cref="FrameRowAttribute"/>; null for any other.</summary>
        public static RowPlan? Generated() =>
            FrameRows.Find(typeof(T)) is Registration<T> { Model: var model } ? OfRecords(model.LayOut(), model.Write) : null;

        /// <summary>The plan of some of the columns of <paramref name="whole"/>, its code compiled here; null where none can be, or where the members are not found as the columns are.</summary>
        public static RowPlan? Part(RowPlan whole, IReadOnlyList<int> columns)
        {
            if (FrameRows.Find(typeof(T)) is Registration<T>)
            {
                return new(new Schema([.. columns.Select(whole.Schema.GetFieldByIndex)], null), [.. columns.Select(c => whole.Columns[c])], whole.Append, rowsAreRecords: true)
                {
                    Places = [.. columns],
                    Written = whole.Columns.Length,
                };
            }
            if (!RuntimeFeature.IsDynamicCodeSupported || !whole.RowsAreRecords || RowLayout.Members(typeof(T)) is not { } members
                || !members.Select(static m => m.Name).SequenceEqual(whole.Schema.FieldsList.Select(static f => f.Name)))
                return null;
            var (part, append) = RowLayout.CompileMembers<T>([.. columns.Select(c => members[c])]);
            return new(new Schema([.. columns.Select(whole.Schema.GetFieldByIndex)], null), [.. part.Select(static c => c.Node)], append, rowsAreRecords: true);
        }

        /// <summary>The plan found by reflection, its code compiled here.</summary>
        public static RowPlan Reflected()
        {
            if (RowLayout.Members(typeof(T)) is { } members)
            {
                var (columns, append) = RowLayout.CompileMembers<T>(members);
                return OfRecords(columns, append);
            }
            RowNode node = RowLayout.Resolve(typeof(T));
            return new RowPlan(new Schema([node.Field("value")], null), [node], static (row, writer) => writer.Write(0, row), rowsAreRecords: false);
        }

        private static RowPlan OfRecords(RowColumn[] columns, Action<T, RowWriter> append) =>
            new(new Schema([.. columns.Select(static c => new Field(c.Name, c.Node.Type, c.Node.Nullable, c.Metadata))], null),
                [.. columns.Select(static c => c.Node)], append, rowsAreRecords: true);
    }
}

/// <summary>
/// Builds one Arrow array of values of <typeparamref name="T"/> in native memory, laid out as
/// <see cref="ArrowRowBuilder{T}"/> lays out a column of that type (a record as a struct).
/// </summary>
public sealed class ArrowColumnBuilder<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T> : IDisposable
{
    private readonly RowNode _node = RowLayout.Resolve(typeof(T));
    private readonly NativeColumnBuilder _builder;
    private readonly ArrowValueWriter<T> _writer;

    public ArrowColumnBuilder()
    {
        _builder = NativeColumnBuilder.Create(_node.Type);
        _writer = (ArrowValueWriter<T>)_node.CreateWriter(_builder);
    }

    /// <summary>The field of the values (its type, nullability and metadata) under <paramref name="name"/>.</summary>
    public Field Field(string name) => _node.Field(name);

    /// <summary>The values appended since the last export.</summary>
    public long Count => _builder.Length;

    /// <summary>Appends a value (null where <typeparamref name="T"/> takes one).</summary>
    public void Append(T value) => _writer.Write(value);

    /// <summary>Appends a null slot (for values given as objects, where a null stands for any type's absent value).</summary>
    public void AppendNull() => _builder.AppendNull();

    /// <summary>The values appended since the last export, as an array over native memory; the builder starts empty again.</summary>
    public IArrowArray ExportArray() => _builder.ExportArray();

    public void Dispose() => _builder.Dispose();
}

/// <summary>
/// 128-bit integers, which Arrow (and Apache.Arrow) has no type for, as decimal(38, 0) columns marked by field metadata:
/// a decimal128 holds the same 16 little-endian two's complement bytes, so a consumer with 128-bit integers reads them
/// as such (the engine does), and any other one as exact decimals while they have at most 38 digits (Parquet: values of
/// 39 digits are refused; unsigned ones above 2^127 too). Once Apache.Arrow has 128-bit integer types, this layout will
/// change to them.
/// </summary>
public static class WideIntegers
{
    /// <summary>The Arrow type of a 128-bit integer column.</summary>
    public static Decimal128Type Type { get; } = new(38, 0);

    /// <summary>The kind (<see cref="Signed"/>, <see cref="Unsigned"/>) of a 128-bit integer field, or null.</summary>
    public static string? KindOf(Field field) =>
        field.DataType is Decimal128Type { Scale: 0 } ? field.Metadata?.GetValueOrDefault(MetadataKey) : null;

    /// <summary>
    /// The kind of the column values of the .NET type <paramref name="type"/> are stored in (<see cref="BigInteger"/>:
    /// signed, values that fit), or null for a type that is no wide integer.
    /// </summary>
    internal static string? KindOf(Type type) =>
        type == typeof(Int128) || type == typeof(BigInteger) ? Signed : type == typeof(UInt128) ? Unsigned : null;

    /// <summary>The field metadata key marking a 128-bit integer column; its value is <see cref="Signed"/> or <see cref="Unsigned"/>.</summary>
    public const string MetadataKey = "kaminari:int128";

    public const string Signed = "i128";

    public const string Unsigned = "u128";
}
