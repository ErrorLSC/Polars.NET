using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Apache.Arrow;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using Microsoft.FSharp.Reflection;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Data.Generated;
using Kaminari.Sazanami.Marshalling;

namespace Kaminari.Sazanami.Data.Mapping;

/// <summary>
/// Pre-compiled, schema-bound row hydrator operating over ColumnAccessor[].
/// </summary>
public sealed class CompiledArrowRowMapper<T>
{
    // One accessor per member read; none (a null) for a member without a column, which generated code asks about.
    private readonly Func<ColumnAccessor>?[] _accessorFactories;
    private readonly int[] _arrowColIndices;

    public Func<ColumnAccessor[], int, T> HydrateRow { get; }

    /// <summary>The generated code behind <see cref="HydrateRow"/>, for a caller that spares the call between; null where there is none, or more to do.</summary>
    internal Func<RowReader, T>? Read { get; init; }

    internal CompiledArrowRowMapper(
        Func<ColumnAccessor>?[] accessorFactories,
        int[] arrowColIndices,
        Func<ColumnAccessor[], int, T> hydrateRow)
    {
        _accessorFactories = accessorFactories;
        _arrowColIndices = arrowColIndices;
        HydrateRow = hydrateRow;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ColumnAccessor[] CreateAccessors()
    {
        int len = _accessorFactories.Length;
        if (len == 0) return [];
        var arr = new ColumnAccessor[len];
        for (int i = 0; i < len; i++)
        {
            arr[i] = _accessorFactories[i]?.Invoke()!;
        }
        return arr;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void BindBatch(ColumnAccessor[] accessors, RecordBatch batch)
    {
        for (int i = 0; i < accessors.Length; i++)
        {
            accessors[i]?.SetBatch(batch.Column(_arrowColIndices[i]));
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void BindBatch(ColumnAccessor[] accessors, IReadOnlyList<IArrowArray> fields)
    {
        for (int i = 0; i < accessors.Length; i++)
        {
            accessors[i]?.SetBatch(fields[_arrowColIndices[i]]);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public T HydrateSingleRow(RecordBatch batch, int rowIndex)
    {
        var accessors = CreateAccessors();
        try
        {
            BindBatch(accessors, batch);
            return HydrateRow(accessors, rowIndex);
        }
        finally
        {
            for (int i = 0; i < accessors.Length; i++)
            {
                accessors[i]?.Dispose();
            }
        }
    }
}

/// <summary>
/// Disposable batch cursor holding a single exported Arrow RecordBatch and its bound ColumnAccessor[] array.
/// Provides zero-P/Invoke, zero-boxing row hydration on the hot path.
/// </summary>
public sealed class ArrowBatchCursor<T> : IDisposable
{
    private readonly RecordBatch? _batch;
    private readonly bool _ownsBatch;
    private readonly ColumnAccessor[] _accessors;
    private readonly Func<ColumnAccessor[], int, T> _hydrateRow;
    private readonly Func<RowReader, T>? _read;
    private bool _disposed;
    private bool _lent;

    public int Length { get; }

    internal ArrowBatchCursor(
        RecordBatch? batch,
        bool ownsBatch,
        ColumnAccessor[] accessors,
        Func<ColumnAccessor[], int, T> hydrateRow,
        int length,
        Func<RowReader, T>? read = null)
    {
        _batch = batch;
        _read = read;
        _ownsBatch = ownsBatch;
        _accessors = accessors;
        _hydrateRow = hydrateRow;
        Length = length;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public T ReadRow(int index) => _read is { } read ? read(new RowReader(_accessors, index)) : _hydrateRow(_accessors, index);

    /// <summary>The rows as they lie in the batch, where each is the number of its one column and none is null; else none at all.</summary>
    internal ReadOnlySpan<T> Values
    {
        get
        {
            if (_batch is not { ColumnCount: 1 } || _batch.Column(0) is not { NullCount: 0 } column || !IsStoredAs(column.Data.DataType)) return default;
            ReadOnlySpan<byte> bytes = column.Data.Buffers[1].Span.Slice(column.Offset * Unsafe.SizeOf<T>(), column.Length * Unsafe.SizeOf<T>());
            return MemoryMarshal.CreateReadOnlySpan(ref Unsafe.As<byte, T>(ref MemoryMarshal.GetReference(bytes)), column.Length);
        }
    }

    private static bool IsStoredAs(Apache.Arrow.Types.IArrowType type) =>
        typeof(T) == typeof(int) ? type is Apache.Arrow.Types.Int32Type
        : typeof(T) == typeof(long) ? type is Apache.Arrow.Types.Int64Type
        : typeof(T) == typeof(double) ? type is Apache.Arrow.Types.DoubleType
        : typeof(T) == typeof(float) ? type is Apache.Arrow.Types.FloatType
        : typeof(T) == typeof(short) ? type is Apache.Arrow.Types.Int16Type
        : typeof(T) == typeof(byte) ? type is Apache.Arrow.Types.UInt8Type
        : typeof(T) == typeof(uint) ? type is Apache.Arrow.Types.UInt32Type
        : typeof(T) == typeof(ulong) && type is Apache.Arrow.Types.UInt64Type;

    /// <summary>
    /// Whether rows read point into the batch (members such as <see cref="Kaminari.Sazanami.Variants.Variant"/> or
    /// <see cref="Kaminari.Sazanami.Geo.Wkb"/>). Disposing the cursor keeps them readable (each column's values
    /// copied once), unless <see cref="LendValues"/> was called.
    /// </summary>
    public bool Borrows => _accessors.Any(static a => a?.Borrows == true);

    /// <summary>
    /// The rows read are not kept past the cursor: their Variant / Wkb values point into the batch (nothing copied)
    /// and reading them after the cursor is disposed throws <see cref="ObjectDisposedException"/>. For a reader that
    /// hands rows out one at a time, readable until it moves on.
    /// </summary>
    public void LendValues() => _lent = true;

    /// <summary>Keeps the rows read readable after the cursor (and its batch) is disposed: their values copied once per column.</summary>
    public void KeepValues()
    {
        foreach (ColumnAccessor? accessor in _accessors) accessor?.KeepValues();
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        if (!_lent) KeepValues(); // rows may outlive the cursor (lists of them): their values stay readable
        for (int i = 0; i < _accessors.Length; i++)
        {
            _accessors[i]?.Dispose();
        }
        if (_ownsBatch)
        {
            _batch?.Dispose();
        }
    }
}

/// <summary>
/// A null a member cannot hold: an <see cref="InvalidOperationException"/> naming the row of the batch mapped, its parts
/// kept in <see cref="Exception.Data"/> so that a reader of several batches can name the row among all it read.
/// </summary>
internal static class RowNull
{
    private const string WhatKey = "kaminari.row-null.what", RowKey = "kaminari.row-null.row", AdviceKey = "kaminari.row-null.advice",
        MemberKey = "kaminari.row-null.member";

    /// <summary>
    /// The failure of a row whose <paramref name="member"/> (named for a caller that explains it otherwise) cannot hold a
    /// null: <paramref name="what"/> at <paramref name="row"/>, then <paramref name="advice"/>.
    /// </summary>
    public static InvalidOperationException Create(string what, long row, string advice, string member)
    {
        var e = new InvalidOperationException($"{what} at row {row}. {advice}");
        e.Data[WhatKey] = what;
        e.Data[RowKey] = row;
        e.Data[AdviceKey] = advice;
        e.Data[MemberKey] = member;
        return e;
    }

    /// <summary>The same failure at the row <paramref name="start"/> + its row in the batch; null when <paramref name="e"/> is another failure.</summary>
    public static InvalidOperationException? At(Exception e, long start) =>
        e is InvalidOperationException && e.Data[WhatKey] is string what && e.Data[RowKey] is long row && e.Data[AdviceKey] is string advice
            ? Create(what, start + row, advice, e.Data[MemberKey] as string ?? "")
            : null;

    /// <summary>The same failure at <paramref name="row"/>, in whose list or map it lies; null when <paramref name="e"/> is another failure.</summary>
    public static InvalidOperationException? In(Exception e, long row) => TryRead(e, out _, out long inner) ? At(e, row - inner) : null;

    /// <summary>The failure of a row in whose list or map one of the values, of a type that holds no null, is one.</summary>
    public static InvalidOperationException OfItem<TItem>(string whole, string? column, long row) =>
        Create($"One of the values of the {whole}{(column is null ? "" : $" in column '{column}'")} is null, which {typeof(TItem).Name} cannot hold,", row,
            $"Read them as {typeof(TItem).Name}? to receive nulls, or leave them out in the query.", "");

    /// <summary>The member and the row of a null a row's member cannot hold; false when <paramref name="e"/> is another failure.</summary>
    public static bool TryRead(Exception e, out string member, out long row)
    {
        (member, row) = e is InvalidOperationException && e.Data[MemberKey] is string m && e.Data[RowKey] is long r ? (m, r) : ("", -1L);
        return row >= 0;
    }
}

internal static class ArrowRowMapperHelpers
{
    /// <summary>
    /// The names and types of the columns, those within nested types to any depth: a compiled mapper reads each buffer as the
    /// type it was compiled for, so one is used for no other.
    /// </summary>
    public static string SchemaSignature(Schema schema, NullFolding folding = NullFolding.None)
    {
        StringBuilder signature = new(schema.FieldsList.Count * 24);
        AppendFields(schema.FieldsList);
        signature.Append(folding switch { NullFolding.None => "", NullFolding.Nested => "|nested", _ => "|all" });
        return signature.ToString();

        void AppendFields(IReadOnlyList<Field> fields)
        {
            signature.Append(fields.Count).Append('(');
            foreach (var field in fields)
            {
                // A name by its length: it may hold any character.
                signature.Append(field.Name.Length).Append(':').Append(field.Name).Append(' ');
                AppendType(field.DataType);
                signature.Append(',');
            }
            signature.Append(')');
        }

        void AppendType(Apache.Arrow.Types.IArrowType type)
        {
            signature.Append(type.TypeId).Append(' ');
            switch (type)
            {
                case Apache.Arrow.Types.TimestampType timestamp:
                    signature.Append(timestamp.Unit).Append(' ').Append(timestamp.Timezone);
                    break;
                case Apache.Arrow.Types.DurationType duration:
                    signature.Append(duration.Unit);
                    break;
                case Apache.Arrow.Types.TimeType time:
                    signature.Append(time.Unit);
                    break;
                // Decimals among them.
                case Apache.Arrow.Types.FixedSizeBinaryType binary:
                    signature.Append(binary.ByteWidth);
                    if (!ArrowTypes.IsFixedBinary(binary) && ArrowTypes.DecimalParameters(binary) is var (precision, scale)) signature.Append(' ').Append(precision).Append(' ').Append(scale);
                    break;
                case Apache.Arrow.Types.DictionaryType dictionary:
                    AppendType(dictionary.IndexType);
                    AppendType(dictionary.ValueType);
                    break;
                case Apache.Arrow.Types.NestedType nested:
                    if (nested is Apache.Arrow.Types.FixedSizeListType list) signature.Append(list.ListSize);
                    AppendFields(nested.Fields);
                    break;
                default:
                    signature.Append(type.Name);
                    break;
            }
        }
    }

    /// <summary>The public properties and fields of a type, for a message naming them.</summary>
    public static List<string> MappedMembers([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type type) =>
        [.. type.GetProperties(BindingFlags.Public | BindingFlags.Instance).Where(static p => p.GetIndexParameters().Length == 0).Select(static p => p.Name),
         .. type.GetFields(BindingFlags.Public | BindingFlags.Instance).Select(static f => f.Name)];

    /// <summary>Not one member found its column: the rows are of another shape, and would all be read as default values.</summary>
    public static InvalidOperationException NoMemberHasColumn(Type type, List<string> members, Schema schema) =>
        new($"No member of {type.Name} ({string.Join(", ", members)}) has a column of its name (columns: {string.Join(", ", schema.FieldsList.Select(static f => f.Name))}). "
            + "Read the rows as a type whose members are named as the columns, or rename the columns.");

    /// <summary>The constructor rows are read through: the one of the most parameters, a record's copy constructor aside; null when none has any.</summary>
    public static ConstructorInfo? PrimaryConstructor([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type type) =>
        type.GetConstructors(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance)
            .Where(c => c.GetParameters() is { Length: > 0 } parameters && !(parameters.Length == 1 && parameters[0].ParameterType == type))
            .OrderByDescending(static c => c.GetParameters().Length)
            .FirstOrDefault();

    /// <summary>The members rows are read into, by name: the parameters of <see cref="PrimaryConstructor"/>, else the properties and fields that can be set.</summary>
    public static IEnumerable<string> ReadMembers([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type type) =>
        PrimaryConstructor(type) is { } constructor
            ? constructor.GetParameters().Select(static p => p.Name!)
            :
            [
                .. type.GetProperties(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance)
                    .Where(static p => p.SetMethod is not null && p.GetIndexParameters().Length == 0).Select(static p => p.Name),
                .. type.GetFields(BindingFlags.Public | BindingFlags.Instance).Where(static f => !f.IsInitOnly).Select(static f => f.Name),
            ];

    [DoesNotReturn]
    [MethodImpl(MethodImplOptions.NoInlining)]
    public static TField ThrowNullInNonOptionField<TField>(string fieldName, string colName, int rowIndex)
    {
        string type = FSharpTypeName(typeof(TField));
        throw RowNull.Create($"Record field '{fieldName}' of type '{type}' cannot hold the null in column '{colName}'", rowIndex,
            $"Declare it {NullableDeclaration(typeof(TField), type)} to receive nulls, or fill the nulls before reading the rows.", fieldName);
    }

    /// <summary>A record field that takes no null and finds no column: a default value would pass for data.</summary>
    public static InvalidOperationException FieldWithoutColumn(string fieldName, Type fieldType, Schema schema)
    {
        string type = FSharpTypeName(fieldType);
        return new($"Record field '{fieldName}' of type '{type}' has no column (columns: {string.Join(", ", schema.FieldsList.Select(f => f.Name))}). " +
            $"Declare it {NullableDeclaration(fieldType, type)} to leave it empty, or give the column its name.");
    }

    private static string NullableDeclaration(Type t, string type) => t.IsValueType
        ? $"as '{type} option'"
        : $"as '{type} option', or as '{type} | null' with nullness checking enabled,";

    /// <summary>The F# name of a type, for messages: the F# abbreviation of a primitive, otherwise its name.</summary>
    private static string FSharpTypeName(Type t) => t switch
    {
        _ when t == typeof(string) => "string",
        _ when t == typeof(int) => "int",
        _ when t == typeof(long) => "int64",
        _ when t == typeof(short) => "int16",
        _ when t == typeof(sbyte) => "sbyte",
        _ when t == typeof(byte) => "byte",
        _ when t == typeof(uint) => "uint32",
        _ when t == typeof(ulong) => "uint64",
        _ when t == typeof(ushort) => "uint16",
        _ when t == typeof(double) => "float",
        _ when t == typeof(float) => "float32",
        _ when t == typeof(decimal) => "decimal",
        _ when t == typeof(bool) => "bool",
        _ when t == typeof(char) => "char",
        _ => t.Name,
    };

    public static TMember ThrowNullInNonNullableMember<TMember>(string memberName, string colName, int rowIndex)
    {
        throw RowNull.Create($"Member '{memberName}' of non-nullable type {typeof(TMember).Name} cannot hold the null in column '{colName}'", rowIndex,
            $"Declare it as {typeof(TMember).Name}? to receive nulls.", memberName);
    }

    public static readonly MethodInfo ThrowNullInNonNullableMemberDef =
        typeof(ArrowRowMapperHelpers).GetMethod(nameof(ThrowNullInNonNullableMember), BindingFlags.Public | BindingFlags.Static)!;

    public static readonly MethodInfo ThrowNullMethodDef =
        typeof(ArrowRowMapperHelpers).GetMethod(nameof(ThrowNullInNonOptionField), BindingFlags.Public | BindingFlags.Static)!;

    public static readonly MethodInfo IsNullMethod =
        typeof(ColumnAccessor).GetMethod(nameof(ColumnAccessor.IsNull), [typeof(int)])!;

    public static readonly MethodInfo IsNullFastMethod =
        typeof(ColumnAccessor).GetMethod(nameof(ColumnAccessor.IsNullFast), [typeof(int)])!;

    public static readonly MethodInfo GetValueMethod =
        typeof(ColumnAccessor).GetMethod(nameof(ColumnAccessor.GetValue), [typeof(int)])!;
}

/// <summary>The columns of a schema, found by the names of the members read from them.</summary>
internal sealed class ColumnsByName
{
    // A name ignoring case finds a column only where none has it exactly: members may differ in case alone.
    private readonly Dictionary<string, int> _exact, _folded;

    public ColumnsByName(Schema schema)
    {
        int count = schema.FieldsList.Count;
        _exact = new(count, StringComparer.Ordinal);
        _folded = new(count, StringComparer.OrdinalIgnoreCase);
        for (int i = 0; i < count; i++) _exact[schema.GetFieldByIndex(i).Name] = _folded[schema.GetFieldByIndex(i).Name] = i;
    }

    public bool TryGet(string name, out int index) => _exact.TryGetValue(name, out index) || _folded.TryGetValue(name, out index);

    /// <summary>The column of a member by its name, then by its serialized one; those of a tuple's element first (<c>name_left</c>, ...).</summary>
    public bool TryFind(string propName, string? serializedName, int tupleIndex, out int resolvedColIdx)
    {
        if (tupleIndex == 0)
        {
            if (TryGet($"{propName}_left", out resolvedColIdx)) return true;
            if (TryGet($"{propName}_first", out resolvedColIdx)) return true;
            if (serializedName != null && serializedName != propName)
            {
                if (TryGet($"{serializedName}_left", out resolvedColIdx)) return true;
                if (TryGet($"{serializedName}_first", out resolvedColIdx)) return true;
            }
        }
        else if (tupleIndex == 1)
        {
            if (TryGet($"{propName}_second", out resolvedColIdx)) return true;
            if (TryGet($"{propName}_right", out resolvedColIdx)) return true;
            if (serializedName != null && serializedName != propName)
            {
                if (TryGet($"{serializedName}_second", out resolvedColIdx)) return true;
                if (TryGet($"{serializedName}_right", out resolvedColIdx)) return true;
            }
        }
        else if (tupleIndex == 2)
        {
            if (TryGet($"{propName}_third", out resolvedColIdx)) return true;
            if (serializedName != null && serializedName != propName)
            {
                if (TryGet($"{serializedName}_third", out resolvedColIdx)) return true;
            }
        }

        if (TryGet(propName, out resolvedColIdx)) return true;
        if (serializedName != null && serializedName != propName && TryGet(serializedName, out resolvedColIdx))
        {
            return true;
        }

        resolvedColIdx = -1;
        return false;
    }
}

/// <summary>
/// Unified expression-tree compiler and cache for Arrow RecordBatch row mapping across C# and F#.
/// </summary>
public static class ArrowRowMapper<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>
{
    private static readonly ConcurrentDictionary<string, CompiledArrowRowMapper<T>> Cache = new(StringComparer.Ordinal);

    public static string[] ColumnNames => field ??= CollectRequiredNames(typeof(T));

    /// <summary>
    /// The mapper of rows of <paramref name="schema"/>, which reads objects of nulls alone as <paramref name="folding"/> says.
    /// </summary>
    public static CompiledArrowRowMapper<T> GetOrCreate(Schema schema, NullFolding folding = NullFolding.None)
    {
        string signature = ArrowRowMapperHelpers.SchemaSignature(schema, folding);
        if (Cache.TryGetValue(signature, out var cached))
        {
            return cached;
        }

        var compiled = BuildMapper(schema, folding);
        return Cache.GetOrAdd(signature, compiled);
    }

    /// <summary>
    /// Creates a row cursor over no rows and no batch.
    /// </summary>
    public static ArrowBatchCursor<T> CreateEmptyCursor()
        => new(null, ownsBatch: false, [], static (_, _) => default!, 0);

    /// <summary>
    /// Creates a row cursor over an existing Arrow RecordBatch (<paramref name="folding"/>: see <see cref="GetOrCreate"/>).
    /// </summary>
    public static ArrowBatchCursor<T> CreateCursor(RecordBatch batch, bool ownsBatch = false, NullFolding folding = NullFolding.None)
    {
        if (batch.Length == 0)
        {
            return new ArrowBatchCursor<T>(batch, ownsBatch, [], static (_, _) => default!, 0);
        }

        var mapper = GetOrCreate(batch.Schema, folding);
        var accessors = mapper.CreateAccessors();
        mapper.BindBatch(accessors, batch);
        return new ArrowBatchCursor<T>(batch, ownsBatch, accessors, mapper.HydrateRow, batch.Length, mapper.Read);
    }

    private static bool IsFSharpOption(Type t)
        => t.IsGenericType && t.GetGenericTypeDefinition() == typeof(FSharpOption<>);

    /// <summary>
    /// Whether the rows are objects that may be missing, each held whole in the one struct column, whose null is the missing
    /// object: an F# option, a Nullable struct or a tuple (`select x.Address` of an `Address option`, a method's `(int, int)?`).
    /// </summary>
    private static bool IsObjectHeldInOneStruct(Type t, Schema schema)
    {
        var held = IsFSharpOption(t) || IsFSharpValueOption(t) ? t.GetGenericArguments()[0] : Nullable.GetUnderlyingType(t) ?? (IsSystemTuple(t) ? t : null);
        if (held is null || schema.FieldsList.Count != 1 || schema.GetFieldByIndex(0).DataType is not Apache.Arrow.Types.StructType)
            return false;
        // Not a frame of the object's own columns, of which there is one (a tuple's members are fields: Item1 of a ValueTuple).
        var only = schema.GetFieldByIndex(0).Name;
        return !ClrTypeHelper.GetModelProperties(held).Any(p => p.Name == only) && held.GetField(only) is null;
    }

    /// <summary>System.Tuple and System.ValueTuple of any arity, F# tuples among them; Rest holds the elements past seven.</summary>
    private static bool IsSystemTuple(Type t)
        => t.IsGenericType && t.FullName is { } name
           && (name.StartsWith("System.ValueTuple`", StringComparison.Ordinal) || name.StartsWith("System.Tuple`", StringComparison.Ordinal));

    private static bool IsFSharpValueOption(Type t)
        => t.IsGenericType && t.GetGenericTypeDefinition() == typeof(FSharpValueOption<>);

    private static bool IsFSharpList(Type t)
        => t.IsGenericType && t.GetGenericTypeDefinition() == typeof(FSharpList<>);

    /// <summary>
    /// Whether a reference-type record field is declared as accepting null: <c>string | null</c> under F# nullness
    /// checking (or a nullable reference annotation from C#). A field without annotations does not.
    /// </summary>
    private static bool IsDeclaredNullable(PropertyInfo field)
        => !field.PropertyType.IsValueType
           && new NullabilityInfoContext().Create(field).ReadState == NullabilityState.Nullable;

    private static bool IsFSharpAnonymousObject(Type t)
        => t.FullName != null &&
           (t.FullName.StartsWith("Microsoft.FSharp.Linq.RuntimeHelpers.AnonymousObject", StringComparison.Ordinal) ||
            (t.IsGenericType && t.Name.StartsWith("AnonymousObject`", StringComparison.Ordinal)));

    private static bool IsScalarOrEnum(Type t)
        => ClrTypeHelper.IsScalarType(t) || t == typeof(string) || t.IsEnum || t == typeof(Int128) || t == typeof(UInt128)
           || t == typeof(Kaminari.Sazanami.Variants.Variant) || t == typeof(Kaminari.Sazanami.Geo.Wkb);

    private static bool IsScalarLike(Type t)
    {
        if (IsScalarOrEnum(t) || t == typeof(byte[])) return true;
        if (Nullable.GetUnderlyingType(t) is { } u) return IsScalarLike(u);
        if (IsFSharpOption(t) || IsFSharpValueOption(t)) return IsScalarLike(t.GetGenericArguments()[0]);
        return false;
    }

    private static bool IsCollectionLike(Type t)
    {
        if (t == typeof(string) || t == typeof(byte[])) return false;
        if (t.IsArray) return true;
        if (t.IsGenericType)
        {
            var gDef = t.GetGenericTypeDefinition();
            return gDef == typeof(List<>) ||
                   gDef == typeof(FSharpList<>) ||
                   gDef == typeof(FSharpSet<>) ||
                   gDef == typeof(HashSet<>) ||
                   gDef == typeof(IList<>) ||
                   gDef == typeof(ICollection<>) ||
                   gDef == typeof(IReadOnlyList<>) ||
                   gDef == typeof(IReadOnlyCollection<>) ||
                   gDef == typeof(IEnumerable<>) ||
                   gDef == typeof(IOrderedEnumerable<>) ||
                   MapAccessorTypes.TryGetKeyValue(t, out _, out _);
        }
        return false;
    }

    private static readonly FSharpOption<BindingFlags> AllRecordFlags =
        FSharpOption<BindingFlags>.Some(BindingFlags.Public | BindingFlags.NonPublic);

    private static string[] CollectRequiredNames([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type t)
    {
        if (IsScalarLike(t) || IsCollectionLike(t))
            return [];
        if (FSharpType.IsTuple(t))
            return [.. FSharpType.GetTupleElements(t).SelectMany(CollectRequiredNames)];
        if (t.IsValueType && t.FullName != null && t.FullName.StartsWith("System.ValueTuple`", StringComparison.Ordinal))
            return [.. t.GetGenericArguments().SelectMany(CollectRequiredNames)];
        if (FSharpType.IsRecord(t, AllRecordFlags))
            return [.. FSharpType.GetRecordFields(t, AllRecordFlags).Select(f => f.Name)];
        if (IsFSharpAnonymousObject(t))
            return [.. t.GetProperties(BindingFlags.Public | BindingFlags.Instance).Select(p => p.Name)];

        var writeable = t.GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Where(p => p.CanWrite)
            .Select(p => p.Name)
            .ToArray();

        return writeable.Length > 0
            ? writeable
            : [.. t.GetProperties(BindingFlags.Public | BindingFlags.Instance).Select(p => p.Name)];
    }

    private static CompiledArrowRowMapper<T> BuildMapper(Schema schema, NullFolding folding)
    {
        if (FrameRows.Find(typeof(T)) is Registration<T> { Model: var model }) return model.BuildMapper(schema, folding);
        if (ScalarRows.TryBuild<T>(schema, folding) is { } one) return one;
        try
        {
            return Reflected(schema, folding);
        }
        catch (Exception e) when (FrameRows.NeedsMark(e))
        {
            throw FrameRows.Unmarked(typeof(T), "read", e);
        }
    }

    /// <summary>The mapper found by reflection, its code compiled here (not cached).</summary>
    internal static CompiledArrowRowMapper<T> Reflected(Schema schema, NullFolding folding)
    {
        bool foldNulls = folding != NullFolding.None;
        // Columns without names of their own (a tuple's Item1, Item2, ...) stand for an anonymous type's members at their
        // positions; any others are a projection whose names were lost.
        bool readsByPosition = schema.FieldsList.Select(static (f, i) => f.Name == $"Item{i + 1}").All(static named => named);
        var targetType = typeof(T);
        var accessorsParam = Expression.Parameter(typeof(ColumnAccessor[]), "accessors");
        var idxParam = Expression.Parameter(typeof(int), "rowIndex");

        var accessorFactories = new List<Func<ColumnAccessor>>();
        var arrowColIndices = new List<int>();
        var slotVars = new List<ParameterExpression>();
        var slotInitExprs = new List<Expression>();
        var slotMap = new Dictionary<(int ColIdx, Type TargetType), (int SlotIdx, ColumnAccessor Sample, ParameterExpression SlotVar)>();
        var firstSlotByCol = new Dictionary<int, (int SlotIdx, ColumnAccessor Sample, ParameterExpression SlotVar)>();

        (int SlotIdx, ColumnAccessor Sample, ParameterExpression SlotVar) GetOrAddSlot(int colIdx, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type memberType)
        {
            var key = (colIdx, memberType);
            if (slotMap.TryGetValue(key, out var existing))
            {
                return existing;
            }

            Field field = schema.GetFieldByIndex(colIdx);
            ColumnAccessor sample = ColumnAccessorFactory.Create(field, memberType, foldNulls);
            int slotIdx = accessorFactories.Count;
            accessorFactories.Add(() => ColumnAccessorFactory.Create(field, memberType, foldNulls));
            arrowColIndices.Add(colIdx);

            Type concreteAccessorType = sample.GetType();
            var slotVar = Expression.Variable(concreteAccessorType, $"slot{slotIdx}");
            slotVars.Add(slotVar);
            slotInitExprs.Add(
                Expression.Assign(
                    slotVar,
                    Expression.Convert(Expression.ArrayIndex(accessorsParam, Expression.Constant(slotIdx)), concreteAccessorType)));

            var entry = (slotIdx, sample, slotVar);
            slotMap[key] = entry;
            if (!firstSlotByCol.ContainsKey(colIdx))
            {
                firstSlotByCol[colIdx] = entry;
            }
            return entry;
        }

        Expression CreateIsNullExpr(int colIdx)
        {
            if (!firstSlotByCol.TryGetValue(colIdx, out var entry))
            {
                var defaultNetType = ArrowTypeResolver.GetNetTypeFromArrowType(schema.GetFieldByIndex(colIdx).DataType);
                entry = GetOrAddSlot(colIdx, defaultNetType);
            }

            var isNullMethod = entry.Sample.UsesFastNullBitmap
                ? ArrowRowMapperHelpers.IsNullFastMethod
                : ArrowRowMapperHelpers.IsNullMethod;
            return Expression.Call(entry.SlotVar, isNullMethod, idxParam);
        }

        Expression CreateRawValueReadExpr(ParameterExpression slotVar, ColumnAccessor sample, Type desiredType)
        {
            var directMethod = sample.GetType().GetMethod(
                nameof(ITypedAccessor<int>.GetTypedValue),
                BindingFlags.Public | BindingFlags.Instance,
                null,
                [typeof(int)],
                null);
            if (directMethod != null && directMethod.ReturnType == desiredType)
            {
                return Expression.Call(slotVar, directMethod, idxParam);
            }

            Type typedInterface = typeof(ITypedAccessor<>).MakeGenericType(desiredType);
            if (typedInterface.IsAssignableFrom(sample.GetType()))
            {
                var typedAccessor = Expression.Convert(slotVar, typedInterface);
                var getMethod = typedInterface.GetMethod(nameof(ITypedAccessor<int>.GetTypedValue))!;
                return Expression.Call(typedAccessor, getMethod, idxParam);
            }

            var callGetValue = Expression.Call(slotVar, ArrowRowMapperHelpers.GetValueMethod, idxParam);
            return Expression.Convert(callGetValue, desiredType);
        }

        Expression CreateReadExpr(int colIdx, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type returnType, string fieldName, bool strictNonOptionNullCheck)
        {
            // 1. FSharpOption<U> or FSharpValueOption<U>
            if (IsFSharpOption(returnType) || IsFSharpValueOption(returnType))
            {
                var (_, sample, slotVar) = GetOrAddSlot(colIdx, returnType);
                return CreateRawValueReadExpr(slotVar, sample, returnType);
            }

            // 2. Nullable<TValue>
            var underlyingNullable = Nullable.GetUnderlyingType(returnType);
            if (underlyingNullable != null)
            {
                var (_, sample, slotVar) = GetOrAddSlot(colIdx, underlyingNullable);
                var isNullMethod = sample.UsesFastNullBitmap
                    ? ArrowRowMapperHelpers.IsNullFastMethod
                    : ArrowRowMapperHelpers.IsNullMethod;
                var isNullCall = Expression.Call(slotVar, isNullMethod, idxParam);

                var rawVal = CreateRawValueReadExpr(slotVar, sample, underlyingNullable);
                var nonNullValExpr = Expression.Convert(rawVal, returnType);

                return Expression.Condition(isNullCall, Expression.Default(returnType), nonNullValExpr);
            }

            // 3. Standard non-nullable value type or reference type
            {
                var (_, sample, slotVar) = GetOrAddSlot(colIdx, returnType);
                var isNullMethod = sample.UsesFastNullBitmap
                    ? ArrowRowMapperHelpers.IsNullFastMethod
                    : ArrowRowMapperHelpers.IsNullMethod;
                var isNullCall = Expression.Call(slotVar, isNullMethod, idxParam);
                var valExpr = CreateRawValueReadExpr(slotVar, sample, returnType);

                Expression onNullExpr;
                if (strictNonOptionNullCheck || returnType.IsValueType)
                {
                    // A null cannot be represented by a non-nullable value type: fail like LINQ to Objects
                    // instead of silently materializing default(T).
                    string colName = schema.GetFieldByIndex(colIdx).Name;
                    var throwDef = strictNonOptionNullCheck
                        ? ArrowRowMapperHelpers.ThrowNullMethodDef
                        : ArrowRowMapperHelpers.ThrowNullInNonNullableMemberDef;
                    onNullExpr = Expression.Call(
                        throwDef.MakeGenericMethod(returnType),
                        Expression.Constant(fieldName, typeof(string)),
                        Expression.Constant(colName, typeof(string)),
                        idxParam);
                }
                else
                {
                    onNullExpr = Expression.Default(returnType);
                }

                return Expression.Condition(isNullCall, onNullExpr, valExpr);
            }
        }

        int fieldCount = schema.FieldsList.Count;
        ColumnsByName columns = new(schema);

        // The row's own presence (RowPresence), read in place of its members' nulls.
        int presenceCol = folding == NullFolding.All ? schema.GetFieldIndex(RowPresence.Column) : -1;

        Expression BuildSingleObjectExpr([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type objTargetType, int tupleIndex, bool folds, bool isRow = false)
        {
            var underlyingNullable = Nullable.GetUnderlyingType(objTargetType);
            bool isOpt = IsFSharpOption(objTargetType);
            bool isVOpt = IsFSharpValueOption(objTargetType);
            bool isNullable = underlyingNullable != null || isOpt || isVOpt || !objTargetType.IsValueType;

            Type actualType = (isOpt || isVOpt)
                ? objTargetType.GetGenericArguments()[0]
                : (underlyingNullable ?? objTargetType);

            var usedColIndices = new List<int>();
            Expression instanceExpr;

            if (FSharpType.IsRecord(actualType, AllRecordFlags))
            {
                var fields = FSharpType.GetRecordFields(actualType, AllRecordFlags);
                var ctors = actualType.GetConstructors(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance);
                var recordCtor = ctors.FirstOrDefault(c => c.GetParameters().Length == fields.Length) ?? ctors[0];

                // Fields read by position only when none of them names a column: a field without a column among named ones
                // is left empty if it takes nulls and refused if not, never given the value of the column that happens to be at its position.
                var resolvedFieldCols = new int[fields.Length];
                bool anyNamedMatch = false;
                for (int i = 0; i < fields.Length; i++)
                {
                    bool found = columns.TryFind(fields[i].Name, ClrTypeHelper.GetSerializedName(fields[i]), tupleIndex, out int colIdx);
                    resolvedFieldCols[i] = found ? colIdx : -1;
                    anyNamedMatch |= found;
                }

                var ctorArgs = new Expression[fields.Length];
                for (int i = 0; i < fields.Length; i++)
                {
                    var f = fields[i];
                    var fType = f.PropertyType;
                    bool acceptsNull = IsFSharpOption(fType) ||
                                       IsFSharpValueOption(fType) ||
                                       Nullable.GetUnderlyingType(fType) != null ||
                                       IsFSharpList(fType) ||
                                       fType.IsArray ||
                                       IsDeclaredNullable(f);
                    // An anonymous record ({| … |}) is a query's result shape, as a tuple: its fields take the nulls the
                    // query gives them (a left join's missing side), as LINQ to Objects builds it.
                    bool strictNullCheck = !acceptsNull && !actualType.Name.Contains("AnonymousType", StringComparison.Ordinal);

                    int colIdx = resolvedFieldCols[i];
                    if (colIdx == -1 && !anyNamedMatch && tupleIndex == 0 && i < fieldCount)
                    {
                        colIdx = i;
                    }

                    if (colIdx != -1)
                    {
                        usedColIndices.Add(colIdx);
                        ctorArgs[i] = CreateReadExpr(colIdx, fType, f.Name, strictNullCheck);
                    }
                    else if (strictNullCheck)
                    {
                        throw ArrowRowMapperHelpers.FieldWithoutColumn(f.Name, fType, schema);
                    }
                    else
                    {
                        ctorArgs[i] = Expression.Default(fType);
                    }
                }

                instanceExpr = Expression.New(recordCtor, ctorArgs);
            }
            else
            {
                var primaryCtor = ArrowRowMapperHelpers.PrimaryConstructor(actualType);

                if (primaryCtor != null)
                {
                    var ctorParams = primaryCtor.GetParameters();
                    var ctorArgs = new Expression[ctorParams.Length];

                    // Check if any parameter matches a column by name
                    bool anyNamedMatch = false;
                    var resolvedParamCols = new int[ctorParams.Length];
                    for (int i = 0; i < ctorParams.Length; i++)
                    {
                        var param = ctorParams[i];
                        var cleanParamName = param.Name?.TrimStart('@') ?? string.Empty;
                        var serializedParamName = ClrTypeHelper.GetSerializedName(param);

                        if (columns.TryFind(cleanParamName, serializedParamName, tupleIndex, out int colIdx))
                        {
                            resolvedParamCols[i] = colIdx;
                            anyNamedMatch = true;
                        }
                        else
                        {
                            var matchingProp = actualType.GetProperties(BindingFlags.Public | BindingFlags.Instance)
                                .FirstOrDefault(p => string.Equals(p.Name, cleanParamName, StringComparison.OrdinalIgnoreCase));
                            if (matchingProp != null &&
                                columns.TryFind(matchingProp.Name, ClrTypeHelper.GetSerializedName(matchingProp), tupleIndex, out int propColIdx))
                            {
                                resolvedParamCols[i] = propColIdx;
                                anyNamedMatch = true;
                            }
                            else
                            {
                                resolvedParamCols[i] = -1;
                            }
                        }
                    }

                    bool isCompilerGenerated = actualType.IsDefined(typeof(CompilerGeneratedAttribute), inherit: false);

                    for (int i = 0; i < ctorParams.Length; i++)
                    {
                        var param = ctorParams[i];
                        int colIdx = resolvedParamCols[i];
                        if (colIdx == -1 && !anyNamedMatch && readsByPosition && isCompilerGenerated && tupleIndex == 0 && i < fieldCount)
                        {
                            colIdx = i;
                        }

                        if (colIdx != -1)
                        {
                            usedColIndices.Add(colIdx);
                            ctorArgs[i] = CreateReadExpr(colIdx, param.ParameterType, param.Name ?? $" arg{i}", strictNonOptionNullCheck: false);
                        }
                        else if (isCompilerGenerated)
                        {
                            // Every member of an anonymous type comes from the projection: a member without a
                            // column means the projection was lost, which must not read as default values.
                            var names = string.Join(", ", Enumerable.Range(0, fieldCount).Select(c => schema.GetFieldByIndex(c).Name));
                            throw new InvalidOperationException(
                                $"Member '{param.Name}' of {actualType.Name} has no column in the result (columns: {names}).");
                        }
                        else
                        {
                            ctorArgs[i] = Expression.Default(param.ParameterType);
                        }
                    }

                    instanceExpr = Expression.New(primaryCtor, ctorArgs);
                }
                else
                {
                    var defaultCtor = actualType.GetConstructor(
                        BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance,
                        null,
                        Type.EmptyTypes,
                        null);

                    var instanceVar = Expression.Variable(actualType, "subInstance");
                    Expression createInstanceExpr = defaultCtor != null
                        ? Expression.New(defaultCtor)
                        : Expression.New(actualType);

                    var blockExpressions = new List<Expression> { Expression.Assign(instanceVar, createInstanceExpr) };

                    // 1. Bind Properties (Standard and init-only)
                    var props = actualType.GetProperties(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance);
                    foreach (var prop in props)
                    {
                        if (prop.Name == "EqualityContract" || prop.GetIndexParameters().Length > 0) continue;

                        var setMethod = prop.SetMethod;
                        var backingField = setMethod == null
                            ? actualType.GetField($"<{prop.Name}>k__BackingField", BindingFlags.Instance | BindingFlags.NonPublic)
                            : null;
                        if (setMethod == null && (backingField == null || backingField.IsInitOnly))
                            continue;

                        string serializedPropName = ClrTypeHelper.GetSerializedName(prop);
                        if (columns.TryFind(prop.Name, serializedPropName, tupleIndex, out int colIdx))
                        {
                            usedColIndices.Add(colIdx);
                            var readExpr = CreateReadExpr(colIdx, prop.PropertyType, prop.Name, strictNonOptionNullCheck: false);

                            if (setMethod != null)
                            {
                                blockExpressions.Add(Expression.Call(instanceVar, setMethod, readExpr));
                            }
                            else
                            {
                                blockExpressions.Add(Expression.Assign(Expression.Field(instanceVar, backingField!), readExpr));
                            }
                        }
                    }

                    // 2. Bind Public Instance Fields
                    var fields = actualType.GetFields(BindingFlags.Public | BindingFlags.Instance);
                    foreach (var field in fields)
                    {
                        if (field.IsInitOnly || field.IsLiteral) continue;

                        string serializedFieldName = ClrTypeHelper.GetSerializedName(field);
                        if (columns.TryFind(field.Name, serializedFieldName, tupleIndex, out int colIdx))
                        {
                            usedColIndices.Add(colIdx);
                            var readExpr = CreateReadExpr(colIdx, field.FieldType, field.Name, strictNonOptionNullCheck: false);
                            blockExpressions.Add(Expression.Assign(Expression.Field(instanceVar, field), readExpr));
                        }
                    }

                    blockExpressions.Add(instanceVar);
                    instanceExpr = Expression.Block([instanceVar], blockExpressions);
                }
            }

            // Not one member found its column: the rows are of another shape, and would all be read as default values.
            bool readsPresence = isRow && presenceCol >= 0;
            if (usedColIndices.Count == 0 && fieldCount > 0 && !readsPresence && ArrowRowMapperHelpers.MappedMembers(actualType) is { Count: > 0 } members)
            {
                throw ArrowRowMapperHelpers.NoMemberHasColumn(actualType, members, schema);
            }

            // Outer Join Null folding: If target accepts null and all mapped columns are null in current row, fold to null/None/ValueNone;
            // a row with a presence column is missing exactly where that is null.
            if (folds && isNullable && (usedColIndices.Count > 0 || readsPresence))
            {
                var allNullExpr = readsPresence
                    ? CreateIsNullExpr(presenceCol)
                    : usedColIndices.Distinct().Select(CreateIsNullExpr).Aggregate(Expression.AndAlso);

                if (isOpt)
                {
                    var noneExpr = Expression.Default(objTargetType);
                    var someMethod = objTargetType.GetMethod("Some", [actualType])!;
                    var someExpr = Expression.Call(someMethod, instanceExpr);
                    return Expression.Condition(allNullExpr, noneExpr, someExpr);
                }
                if (isVOpt)
                {
                    var vnoneExpr = Expression.Default(objTargetType);
                    var vsomeMethod = objTargetType.GetMethod("NewValueSome", [actualType])!;
                    var vsomeExpr = Expression.Call(vsomeMethod, instanceExpr);
                    return Expression.Condition(allNullExpr, vnoneExpr, vsomeExpr);
                }
                if (underlyingNullable != null)
                {
                    var nullConst = Expression.Constant(null, objTargetType);
                    var valueExpr = Expression.Convert(instanceExpr, objTargetType);
                    return Expression.Condition(allNullExpr, nullConst, valueExpr);
                }
                else
                {
                    var nullConst = Expression.Constant(null, objTargetType);
                    return Expression.Condition(allNullExpr, nullConst, instanceExpr);
                }
            }

            if (isOpt)
            {
                var someMethod = objTargetType.GetMethod("Some", [actualType])!;
                return Expression.Call(someMethod, instanceExpr);
            }
            if (isVOpt)
            {
                var vsomeMethod = objTargetType.GetMethod("NewValueSome", [actualType])!;
                return Expression.Call(vsomeMethod, instanceExpr);
            }
            if (underlyingNullable != null)
            {
                return Expression.Convert(instanceExpr, objTargetType);
            }

            return instanceExpr;
        }

        Expression BuildTupleElementExpr([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type subType, int tupleIdx)
        {
            // An element packed into its own struct column (an entity of a join's tuple row) is read whole.
            if (!IsScalarLike(subType) && !IsCollectionLike(subType)
                && columns.TryGet($"Item{tupleIdx + 1}", out int packedIdx)
                && schema.GetFieldByIndex(packedIdx).DataType is Apache.Arrow.Types.StructType)
            {
                return CreateReadExpr(packedIdx, subType, $"Item{tupleIdx + 1}", strictNonOptionNullCheck: false);
            }

            if (IsScalarLike(subType) || IsCollectionLike(subType))
            {
                var candidateNames = new List<string> { $"Item{tupleIdx + 1}" };
                if (tupleIdx == 0)
                {
                    candidateNames.Add("Outer");
                    candidateNames.Add("Index");
                    candidateNames.Add("First");
                }
                else if (tupleIdx == 1)
                {
                    candidateNames.Add("Inner");
                    candidateNames.Add("Item");
                    candidateNames.Add("Second");
                }
                else if (tupleIdx == 2)
                {
                    candidateNames.Add("Third");
                }

                int colIdx = -1;
                foreach (var name in candidateNames)
                {
                    if (columns.TryGet(name, out int idx))
                    {
                        colIdx = idx;
                        break;
                    }
                }

                if (colIdx == -1 && tupleIdx < fieldCount)
                {
                    colIdx = tupleIdx;
                }

                if (colIdx != -1)
                {
                    return CreateReadExpr(colIdx, subType, candidateNames[0], strictNonOptionNullCheck: false);
                }

                return Expression.Default(subType);
            }

            return BuildSingleObjectExpr(subType, tupleIdx, foldNulls);
        }

        // A tuple whose elements are the columns from `offset` on. Past seven elements the eighth is the tuple's Rest, a tuple of
        // the others (`t.Item8` is `t.Rest.Item1`): read whole from a struct column named Rest (as a query builds it), or from
        // the columns after the seventh, Item8, Item9 and on.
        Expression BuildTupleExpr([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type tupleType, int offset)
        {
            var elemTypes = tupleType.GetGenericArguments();
            var tupleCtor = tupleType.GetConstructor(elemTypes)
                ?? throw new NotSupportedException($"Tuple constructor matching arguments could not be resolved for '{tupleType.FullName}'.");
            var tupleArgs = new Expression[elemTypes.Length];
            for (int i = 0; i < elemTypes.Length; i++)
            {
                tupleArgs[i] = i == 7 && IsSystemTuple(elemTypes[i])
                    ? offset == 0 && columns.TryGet("Rest", out int restIdx) && schema.GetFieldByIndex(restIdx).DataType is Apache.Arrow.Types.StructType
                        ? CreateReadExpr(restIdx, elemTypes[i], "Rest", strictNonOptionNullCheck: false)
                        : BuildTupleExpr(elemTypes[i], offset + 7)
                    : BuildTupleElementExpr(elemTypes[i], offset + i);
            }
            return Expression.New(tupleCtor, tupleArgs);
        }

        Expression rootExpr;

        // Branch 0: Target is a scalar/enum/option-scalar/collection/bytes read from column 0, or an object that may be missing
        // held whole in one struct column (IsObjectHeldInOneStruct), whose missing value is the column's null.
        if (IsScalarLike(targetType) || IsCollectionLike(targetType) || IsObjectHeldInOneStruct(targetType, schema))
        {
            if (fieldCount > 0)
            {
                rootExpr = CreateReadExpr(0, targetType, schema.GetFieldByIndex(0).Name, strictNonOptionNullCheck: false);
            }
            else
            {
                rootExpr = Expression.Default(targetType);
            }
        }
        // Branch 1: Tuple composite mapping (F# Tuple, System.ValueTuple, System.Tuple)
        else if (IsSystemTuple(targetType))
        {
            rootExpr = BuildTupleExpr(targetType, 0);
            // Rows that may be missing (a method's Tuple<int, string> that may return null): a reference tuple of nulls
            // alone is a missing one, as an object of other rows is (BuildSingleObjectExpr).
            if (folding == NullFolding.All && !targetType.IsValueType && firstSlotByCol.Count > 0)
            {
                var allNull = firstSlotByCol.Keys.Order().Select(CreateIsNullExpr).Aggregate(Expression.AndAlso);
                rootExpr = Expression.Condition(allNull, Expression.Constant(null, targetType), rootExpr);
            }
        }
        // Branch 2: F# AnonymousObject
        else if (IsFSharpAnonymousObject(targetType))
        {
            var ctors = targetType.GetConstructors(BindingFlags.Public | BindingFlags.Instance);
            var primaryCtor = ctors[0];
            var ctorParams = primaryCtor.GetParameters();

            var subArgs = new Expression[ctorParams.Length];
            for (int i = 0; i < ctorParams.Length; i++)
            {
                if (fieldCount > 0)
                {
                    int colIdx = i < fieldCount ? i : 0;
                    subArgs[i] = CreateReadExpr(colIdx, ctorParams[i].ParameterType, ctorParams[i].Name ?? $"Item{i + 1}", strictNonOptionNullCheck: false);
                }
                else
                {
                    subArgs[i] = Expression.Default(ctorParams[i].ParameterType);
                }
            }

            rootExpr = Expression.New(primaryCtor, subArgs);
        }
        // Branch 3: Standard single object, F# record, or C# record/class/struct
        else
        {
            rootExpr = BuildSingleObjectExpr(targetType, 0, folding == NullFolding.All, isRow: true);
        }

        try
        {
            Expression bodyExpr = slotVars.Count > 0
                ? Expression.Block(slotVars, [.. slotInitExprs, rootExpr])
                : rootExpr;

            var hydrateDelegate = Expression.Lambda<Func<ColumnAccessor[], int, T>>(bodyExpr, accessorsParam, idxParam).Compile();
            return new CompiledArrowRowMapper<T>([.. accessorFactories], [.. arrowColIndices], hydrateDelegate);
        }
        finally
        {
            foreach (var (SlotIdx, Sample, SlotVar) in slotMap.Values)
            {
                Sample.Dispose();
            }
        }
    }
}
