using Kaminari.Sazanami.Marshalling;
using System.Diagnostics.CodeAnalysis;
using System.Collections;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Data.Generated;
using Kaminari.Sazanami.Json;

namespace Kaminari.Sazanami.Data.Mapping;

/// <summary>Whether <typeparamref name="T"/>, the type of the values within a list or a map, has a place for a null.</summary>
internal static class NullItems<T>
{
    public static readonly bool AreTaken = !typeof(T).IsValueType || Nullable.GetUnderlyingType(typeof(T)) is not null
        || typeof(T).IsGenericType && typeof(T).GetGenericTypeDefinition() == typeof(FSharpValueOption<>);
}

/// <summary>A list or map column read as the nullable type of its items, opened at the first row that holds a null.</summary>
internal sealed class NullableReading(IArrowType type)
{
    private ColumnAccessor? _accessor;
    private IArrowArray? _array;
    private bool _isBound;

    public void SetBatch(IArrowArray array) => (_array, _isBound) = (array, false);

    public object? GetValue(int index)
    {
        _accessor ??= Open();
        if (!_isBound) _accessor.SetBatch(_array!);
        _isBound = true;
        return _accessor.GetAnyValue(index);
    }

    [UnconditionalSuppressMessage("Trimming", "IL2072", Justification = "Arrays and dictionaries of numbers, texts, dates and the like, none of whose members is looked for.")]
    private ColumnAccessor Open()
    {
        try
        {
            return ColumnAccessorFactory.Create(new Field("", type, true), ArrowTypeResolver.GetNetTypeFromArrowType(type, nullableItems: true));
        }
        catch (NotSupportedException) when (!RuntimeFeature.IsDynamicCodeSupported)
        {
            // Native AOT has no code for lists and dictionaries of types the program names nowhere: those of boxed values hold them all.
            return type is MapType ? new MapAccessor<object, object?>(typeof(Dictionary<object, object?>), type) : new ListAccessor<object?>(typeof(object?[]), type);
        }
    }

    public void Dispose()
    {
        _accessor?.Dispose();
        _array = null;
    }
}

internal sealed unsafe class ListAccessor<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TElement> : TypedColumnAccessor<TElement[]>,
    ITypedAccessor<TElement[]>,
    ITypedAccessor<List<TElement>>,
    ITypedAccessor<IList<TElement>>,
    ITypedAccessor<ICollection<TElement>>,
    ITypedAccessor<IReadOnlyList<TElement>>,
    ITypedAccessor<IReadOnlyCollection<TElement>>,
    ITypedAccessor<IEnumerable<TElement>>,
    ITypedAccessor<FSharpList<TElement>>,
    ITypedAccessor<FSharpSet<TElement>>,
    ITypedAccessor<HashSet<TElement>>,
    ITypedAccessor<IOrderedEnumerable<TElement>>
{
    private readonly ColumnAccessor _childAccessor;
    private readonly TypedColumnAccessor<TElement> _items;
    private readonly int _fixedListSize;
    private bool _looksForNulls;
    private readonly NullableReading _nullable;
    // Where the items of each row start: one of them, by the list's type; neither for lists of a fixed size.
    private int* _offsets;
    private long* _largeOffsets;

    // openItem makes the accessor of the items' field; without it, it is found by reflection.
    public ListAccessor(Type targetType, IArrowType arrowType, bool foldNulls = false, Func<Field, bool, ColumnAccessor>? openItem = null)
    {
        TargetType = targetType;
        _nullable = new(arrowType);

        IArrowType innerArrowType = arrowType switch
        {
            ListType lt => lt.ValueDataType,
            LargeListType llt => llt.ValueDataType,
            FixedSizeListType fslt => fslt.ValueDataType,
            _ => throw new InvalidOperationException("Not a list type")
        };

        if (arrowType is FixedSizeListType fixedType)
        {
            _fixedListSize = fixedType.ListSize;
        }

        // The item field itself: its metadata says how to read the values (an unsigned 128-bit integer's bits).
        Field itemField = arrowType switch
        {
            ListType lt => lt.ValueField,
            LargeListType llt => llt.ValueField,
            FixedSizeListType fslt => fslt.ValueField,
            _ => new Field("item", innerArrowType, true),
        };
        _childAccessor = openItem?.Invoke(itemField, foldNulls) ?? ColumnAccessorFactory.Create(itemField, typeof(TElement), foldNulls);
        _items = (TypedColumnAccessor<TElement>)ConvertingAccessor<TElement>.Of(_childAccessor);
    }

    public override Type TargetType { get; }

    public override void SetBatch(IArrowArray array)
    {
        _offsets = null;
        _largeOffsets = null;
        _nullable.SetBatch(array);
        switch (array)
        {
            case ListArray list:
                _offsets = BindPrimitiveBuffer<int>(array);
                _childAccessor.SetBatch(list.Values);
                break;
            case LargeListArray largeList:
                _largeOffsets = BindPrimitiveBuffer<long>(array);
                _childAccessor.SetBatch(largeList.Values);
                break;
            case FixedSizeListArray fixedList:
                BindNullBitmap(array);
                _childAccessor.SetBatch(fixedList.Values);
                break;
            default:
                throw new InvalidDataException($"A list column cannot be {array.Data.DataType}.");
        }
        _looksForNulls = !NullItems<TElement>.AreTaken && _childAccessor.MayHoldNulls;
    }

    // Of a list of lists, that of the column.
    internal override string? Column
    {
        get => base.Column;
        set => base.Column = _childAccessor.Column = value;
    }

    public override bool UsesFastNullBitmap => true;

    public override bool IsNull(int index) => IsNullFast(index);

    /// <summary>Where the items of a row start among those of all, and how many they are.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private (int Start, int Length) Items(int index)
    {
        if (_offsets != null) return (_offsets[index], _offsets[index + 1] - _offsets[index]);
        if (_largeOffsets != null) return (checked((int)_largeOffsets[index]), (int)(_largeOffsets[index + 1] - _largeOffsets[index]));
        return ((index + _offset) * _fixedListSize, _fixedListSize);
    }

    internal override object? GetAnyValue(int index) => !IsNullFast(index) && HoldsUnreadableNull(index) ? _nullable.GetValue(index) : GetValue(index);

    internal override bool HoldsUnreadableNull(int index)
    {
        var (start, length) = Items(index);
        for (int i = start; i < start + length; i++)
        {
            if (_childAccessor.IsNull(i))
            {
                if (_looksForNulls) return true;
            }
            else if (_childAccessor.HoldsUnreadableNull(i)) return true;
        }
        return false;
    }

    public override TElement[] GetTypedValue(int index)
    {
        var (start, length) = Items(index);
        if (length == 0) return [];
        var items = new TElement[length];
        Read(index, start, items);
        return items;
    }

    private void Read(int index, int start, Span<TElement> items)
    {
        for (int i = 0; _looksForNulls && i < items.Length; i++)
            if (_childAccessor.IsNull(start + i)) throw RowNull.OfItem<TElement>("list", Column, index);
        try
        {
            _items.ReadRange(start, items);
        }
        catch (InvalidOperationException e) when (RowNull.In(e, index) is { } failure)
        {
            throw failure;
        }
    }

    /// <summary>The items in a list of their own, read into its buffer.</summary>
    private List<TElement> GetList(int index)
    {
        var (start, length) = Items(index);
        List<TElement> items = new(length);
        if (length == 0) return items;
        CollectionsMarshal.SetCount(items, length);
        Read(index, start, CollectionsMarshal.AsSpan(items));
        return items;
    }

    /// <summary>This accessor as one of <see cref="List{T}"/>s, for a member of that type.</summary>
    public TypedColumnAccessor<List<TElement>> AsLists() => new Lists(this);

    private sealed class Lists(ListAccessor<TElement> source) : TypedColumnAccessor<List<TElement>>
    {
        public override Type TargetType => source.TargetType;

        public override bool UsesFastNullBitmap => true;

        public override bool Borrows => source.Borrows;

        public override void SetBatch(IArrowArray array)
        {
            source.SetBatch(array);
            BindNullBitmap(array);
        }

        public override bool IsNull(int index) => IsNullFast(index);

        public override List<TElement> GetTypedValue(int index) => source.GetList(index);

        public override void KeepValues() => source.KeepValues();

        public override void Dispose()
        {
            source.Dispose();
            base.Dispose();
        }
    }

    List<TElement> ITypedAccessor<List<TElement>>.GetTypedValue(int index) => GetList(index);
    IList<TElement> ITypedAccessor<IList<TElement>>.GetTypedValue(int index) => GetList(index);
    ICollection<TElement> ITypedAccessor<ICollection<TElement>>.GetTypedValue(int index) => GetList(index);
    IReadOnlyList<TElement> ITypedAccessor<IReadOnlyList<TElement>>.GetTypedValue(int index) => GetTypedValue(index);
    IReadOnlyCollection<TElement> ITypedAccessor<IReadOnlyCollection<TElement>>.GetTypedValue(int index) => GetTypedValue(index);
    IEnumerable<TElement> ITypedAccessor<IEnumerable<TElement>>.GetTypedValue(int index) => GetTypedValue(index);
    FSharpList<TElement> ITypedAccessor<FSharpList<TElement>>.GetTypedValue(int index) => ListModule.OfArray(GetTypedValue(index));
    FSharpSet<TElement> ITypedAccessor<FSharpSet<TElement>>.GetTypedValue(int index) => SetModule.OfArray(GetTypedValue(index));
    HashSet<TElement> ITypedAccessor<HashSet<TElement>>.GetTypedValue(int index) => [.. GetTypedValue(index)];
    IOrderedEnumerable<TElement> ITypedAccessor<IOrderedEnumerable<TElement>>.GetTypedValue(int index) => new PresortedOrderedEnumerable<TElement>(GetTypedValue(index));

    public override bool Borrows => _childAccessor.Borrows;

    public override void KeepValues() => _childAccessor.KeepValues();

    public override void Dispose()
    {
        _childAccessor.Dispose();
        _nullable.Dispose();
        _offsets = null;
        _largeOffsets = null;
        base.Dispose();
    }

    private sealed class PresortedOrderedEnumerable<TItem>(IList<TItem> source) : IOrderedEnumerable<TItem>
    {
        public IOrderedEnumerable<TItem> CreateOrderedEnumerable<TKey>(
            Func<TItem, TKey> keySelector,
            IComparer<TKey>? comparer,
            bool descending)
        {
            return descending
                ? source.OrderByDescending(keySelector, comparer)
                : source.OrderBy(keySelector, comparer);
        }

        public IEnumerator<TItem> GetEnumerator() => source.GetEnumerator();
        IEnumerator IEnumerable.GetEnumerator() => source.GetEnumerator();
    }
}

internal sealed class StructAccessor<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T> : TypedColumnAccessor<T>, ITypedAccessor<T>
{
    private StructArray? _array;
    private readonly ColumnAccessor[] _childAccessors;
    private readonly string[]? _dictFieldNames;
    private readonly CompiledArrowRowMapper<T>? _compiledMapper;
    private readonly Func<RowReader, T>? _read;

    /// <summary>Reads objects through a mapper at hand (a generated row's).</summary>
    public StructAccessor(CompiledArrowRowMapper<T> mapper)
    {
        TargetType = typeof(T);
        _compiledMapper = mapper;
        _read = mapper.Read;
        _childAccessors = mapper.CreateAccessors();
    }

    public StructAccessor(Type targetType, IArrowType arrowType, bool foldNulls = false)
    {
        TargetType = targetType;

        if (arrowType is not StructType structType)
            throw new InvalidOperationException($"Expected StructType, got {arrowType.Name}");

        if (targetType == typeof(Dictionary<string, object?>) ||
            targetType == typeof(Dictionary<string, object>) ||
            targetType == typeof(object))
        {
            int count = structType.Fields.Count;
            _childAccessors = new ColumnAccessor[count];
            _dictFieldNames = new string[count];
            for (int i = 0; i < count; i++)
            {
                var field = structType.Fields[i];
                _dictFieldNames[i] = field.Name;
                Type netType = ArrowTypeResolver.GetNetTypeFromArrowType(field.DataType);
                _childAccessors[i] = ColumnAccessorFactory.Create(field, netType, foldNulls);
            }
        }
        else
        {
            var structSchema = new Schema(structType.Fields, null);
            // Where there is no object, the struct itself is null: one of nulls alone is an object.
            _compiledMapper = ArrowRowMapper<T>.GetOrCreate(structSchema, foldNulls ? NullFolding.Nested : NullFolding.None);
            _childAccessors = _compiledMapper.CreateAccessors();
        }
    }

    public override Type TargetType { get; }

    public override void SetBatch(IArrowArray array)
    {
        _array = (StructArray)array;
        BindNullBitmap(array);
        if (_compiledMapper != null)
        {
            _compiledMapper.BindBatch(_childAccessors, _array.Fields);
        }
        else
        {
            for (int i = 0; i < _childAccessors.Length; i++)
            {
                _childAccessors[i].SetBatch(_array.Fields[i]);
            }
        }
    }

    public override bool UsesFastNullBitmap => true;

    public override bool IsNull(int index) => IsNullFast(index);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public override T GetTypedValue(int index)
    {
        if (IsNullFast(index)) return default!;

        if (_read is { } read) return read(new RowReader(_childAccessors, index));

        if (_compiledMapper != null)
        {
            return _compiledMapper.HydrateRow(_childAccessors, index);
        }

        var dict = new Dictionary<string, object?>(_childAccessors.Length);
        for (int i = 0; i < _childAccessors.Length; i++)
        {
            dict[_dictFieldNames![i]] = _childAccessors[i].IsNull(index) ? null : _childAccessors[i].GetAnyValue(index);
        }
        return (T)(object)dict;
    }

    internal override void ReadRange(int start, Span<T> values)
    {
        for (int i = 0; i < values.Length; i++) values[i] = GetTypedValue(start + i);
    }

    T ITypedAccessor<T>.GetTypedValue(int index) => GetTypedValue(index);

    public override bool Borrows => _childAccessors.Any(static c => c?.Borrows == true);

    public override void KeepValues()
    {
        foreach (ColumnAccessor? child in _childAccessors) child?.KeepValues();
    }

    public override void Dispose()
    {
        for (int i = 0; i < _childAccessors.Length; i++)
        {
            _childAccessors[i]?.Dispose();
        }
        _array = null;
        base.Dispose();
    }
}

internal sealed class StructToListAccessor<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TElement> : TypedColumnAccessor<TElement[]>,
    ITypedAccessor<TElement[]>,
    ITypedAccessor<List<TElement>>,
    ITypedAccessor<IList<TElement>>,
    ITypedAccessor<ICollection<TElement>>,
    ITypedAccessor<IReadOnlyList<TElement>>,
    ITypedAccessor<IReadOnlyCollection<TElement>>,
    ITypedAccessor<IEnumerable<TElement>>,
    ITypedAccessor<FSharpList<TElement>>
{
    private StructArray? _array;
    private readonly ColumnAccessor[] _childAccessors;
    private readonly ITypedAccessor<TElement>?[] _typedChildAccessors;

    // openItem makes the accessor of the items' field; without it, it is found by reflection.
    public StructToListAccessor(Type targetType, IArrowType arrowType, bool foldNulls = false, Func<Field, bool, ColumnAccessor>? openItem = null)
    {
        TargetType = targetType;

        if (arrowType is not StructType structType)
            throw new InvalidOperationException($"Expected StructType, got {arrowType.Name}");

        int count = structType.Fields.Count;
        _childAccessors = new ColumnAccessor[count];
        _typedChildAccessors = new ITypedAccessor<TElement>?[count];
        for (int i = 0; i < count; i++)
        {
            var field = structType.Fields[i];
            _childAccessors[i] = openItem?.Invoke(field, foldNulls) ?? ColumnAccessorFactory.Create(field, typeof(TElement), foldNulls);
            _typedChildAccessors[i] = _childAccessors[i] as ITypedAccessor<TElement>;
        }
    }

    public override Type TargetType { get; }

    public override void SetBatch(IArrowArray array)
    {
        _array = (StructArray)array;
        for (int i = 0; i < _childAccessors.Length; i++)
        {
            _childAccessors[i].SetBatch(_array.Fields[i]);
        }
    }

    public override bool IsNull(int index) => _array!.IsNull(index);

    public override TElement[] GetTypedValue(int index)
    {
        if (_array!.IsNull(index)) return null!;
        var items = new TElement[_childAccessors.Length];
        Read(index, items);
        return items;
    }

    /// <summary>The fields in a list of their own, read into its buffer.</summary>
    private List<TElement> GetList(int index)
    {
        if (_array!.IsNull(index)) return null!;
        List<TElement> items = new(_childAccessors.Length);
        CollectionsMarshal.SetCount(items, _childAccessors.Length);
        Read(index, CollectionsMarshal.AsSpan(items));
        return items;
    }

    private void Read(int index, Span<TElement> items)
    {
        for (int i = 0; i < items.Length; i++)
        {
            ColumnAccessor field = _childAccessors[i];
            items[i] = field.IsNull(index) ? NullItems<TElement>.AreTaken ? default! : throw RowNull.OfItem<TElement>("fields", Column, index)
                : _typedChildAccessors[i] is { } typed ? typed.GetTypedValue(index)
                : (TElement)(typeof(TElement) == typeof(object) ? field.GetAnyValue(index) : field.GetValue(index))!;
        }
    }

    List<TElement> ITypedAccessor<List<TElement>>.GetTypedValue(int index) => GetList(index);
    IList<TElement> ITypedAccessor<IList<TElement>>.GetTypedValue(int index) => GetList(index);
    ICollection<TElement> ITypedAccessor<ICollection<TElement>>.GetTypedValue(int index) => GetList(index);
    IReadOnlyList<TElement> ITypedAccessor<IReadOnlyList<TElement>>.GetTypedValue(int index) => GetTypedValue(index);
    IReadOnlyCollection<TElement> ITypedAccessor<IReadOnlyCollection<TElement>>.GetTypedValue(int index) => GetTypedValue(index);
    IEnumerable<TElement> ITypedAccessor<IEnumerable<TElement>>.GetTypedValue(int index) => GetTypedValue(index);
    FSharpList<TElement> ITypedAccessor<FSharpList<TElement>>.GetTypedValue(int index) => ListModule.OfArray(GetTypedValue(index));

    public override bool Borrows => _childAccessors.Any(static c => c?.Borrows == true);

    public override void KeepValues()
    {
        foreach (ColumnAccessor? child in _childAccessors) child?.KeepValues();
    }

    public override void Dispose()
    {
        for (int i = 0; i < _childAccessors.Length; i++)
        {
            _childAccessors[i]?.Dispose();
        }
        _array = null;
        base.Dispose();
    }
}

internal sealed class FSharpOptionAccessor<T>(ColumnAccessor innerAccessor, Type targetType) : TypedColumnAccessor<FSharpOption<T>>, ITypedAccessor<FSharpOption<T>>
{
    private readonly ITypedAccessor<T>? _typedInnerAccessor = innerAccessor as ITypedAccessor<T>;

    public override Type TargetType => targetType;
    public override void SetBatch(IArrowArray array) => innerAccessor.SetBatch(array);
    public override bool IsNull(int index) => innerAccessor.IsNull(index);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public override FSharpOption<T> GetTypedValue(int index)
    {
        if (innerAccessor.IsNull(index)) return null!;

        if (_typedInnerAccessor != null)
        {
            T rawValue = _typedInnerAccessor.GetTypedValue(index);
            return FSharpOption<T>.Some(rawValue);
        }

        var boxedValue = innerAccessor.GetValue(index);
        return FSharpOption<T>.Some((T)boxedValue!);
    }

    FSharpOption<T> ITypedAccessor<FSharpOption<T>>.GetTypedValue(int index) => GetTypedValue(index);

    public override bool Borrows => innerAccessor.Borrows;

    public override void KeepValues() => innerAccessor.KeepValues();

    public override void Dispose()
    {
        innerAccessor.Dispose();
        base.Dispose();
    }
}

internal sealed class FSharpValueOptionAccessor<T>(ColumnAccessor innerAccessor, Type targetType) : TypedColumnAccessor<FSharpValueOption<T>>, ITypedAccessor<FSharpValueOption<T>>
{
    private readonly ITypedAccessor<T>? _typedInnerAccessor = innerAccessor as ITypedAccessor<T>;

    public override Type TargetType => targetType;
    public override void SetBatch(IArrowArray array) => innerAccessor.SetBatch(array);
    public override bool IsNull(int index) => innerAccessor.IsNull(index);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public override FSharpValueOption<T> GetTypedValue(int index)
    {
        if (innerAccessor.IsNull(index)) return FSharpValueOption<T>.ValueNone;

        if (_typedInnerAccessor != null)
        {
            T rawValue = _typedInnerAccessor.GetTypedValue(index);
            return FSharpValueOption<T>.NewValueSome(rawValue);
        }

        var boxedValue = innerAccessor.GetValue(index);
        if (boxedValue == DBNull.Value || boxedValue == null) return FSharpValueOption<T>.ValueNone;

        return FSharpValueOption<T>.NewValueSome((T)boxedValue);
    }

    FSharpValueOption<T> ITypedAccessor<FSharpValueOption<T>>.GetTypedValue(int index) => GetTypedValue(index);

    public override bool Borrows => innerAccessor.Borrows;

    public override void KeepValues() => innerAccessor.KeepValues();

    public override void Dispose()
    {
        innerAccessor.Dispose();
        base.Dispose();
    }
}

internal sealed class JsonFallbackAccessor<T> : TypedColumnAccessor<T>, ITypedAccessor<T>
{
    private IArrowArray? _array;

    public override Type TargetType => typeof(T);
    public override void SetBatch(IArrowArray array) => _array = array;
    public override bool IsNull(int index) => _array!.IsNull(index);

    public override T GetTypedValue(int index)
    {
        var rawValue = ExtractValue(_array!, index);

        if (typeof(T) == typeof(string))
        {
            var json = rawValue is string s ? s : EncodeExtractedValue(rawValue);
            return (T)(object)json;
        }

        if (rawValue is T typedValue)
        {
            return typedValue;
        }

        if (rawValue != null)
        {
            throw new NotSupportedException(
                $"Cannot read Arrow column of type '{_array!.Data.DataType.Name}' (value type '{rawValue.GetType()}') " +
                $"as '{typeof(T)}'. Only string targets fall back to a JSON representation.");
        }

        return default!;
    }

    T ITypedAccessor<T>.GetTypedValue(int index) => GetTypedValue(index);

    [UnconditionalSuppressMessage("Trimming", "IL2026",
        Justification = "ExtractValue only yields null, numbers, booleans, strings and DateTime, which JsonValueEncoder " +
                        "writes directly; its reflection-based fallback is never reached.")]
    [UnconditionalSuppressMessage("AOT", "IL3050",
        Justification = "See IL2026: extracted values never reach the reflection-based fallback.")]
    private static string EncodeExtractedValue(object? value) => JsonValueEncoder.Encode(value);

    private static object? ExtractValue(IArrowArray array, int index)
    {
        return array switch
        {
            Int32Array i32 => i32.Values[index],
            Int64Array i64 => i64.Values[index],
            DoubleArray dbl => dbl.Values[index],
            FloatArray flt => flt.Values[index],
            BooleanArray b => b.Values[index],
            StringArray s => s.GetString(index),
            StringViewArray sv => sv.GetString(index),
            Date32Array d32 => d32.GetDateTime(index),
            Date64Array d64 => d64.GetDateTime(index),
            Time64Array t64 => t64.GetDateTime(index),
            TimestampArray ts => ts.GetTimestamp(index)?.DateTime,
            _ => null
        };
    }
}

/// <summary>Which .NET types read maps, and the Arrow layouts holding them.</summary>
internal static class MapAccessorTypes
{
    /// <summary>
    /// The key and value types of a dictionary type <see cref="MapAccessor{TKey, TValue}"/> fills:
    /// <see cref="Dictionary{TKey, TValue}"/>, <see cref="IDictionary{TKey, TValue}"/>,
    /// <see cref="IReadOnlyDictionary{TKey, TValue}"/> or an F# <c>Map</c>.
    /// </summary>
    public static bool TryGetKeyValue(Type type, [NotNullWhen(true)] out Type? keyType, [NotNullWhen(true)] out Type? valueType)
    {
        keyType = valueType = null;
        if (!type.IsGenericType) return false;
        Type definition = type.GetGenericTypeDefinition();
        if (definition != typeof(Dictionary<,>) && definition != typeof(IDictionary<,>)
            && definition != typeof(IReadOnlyDictionary<,>) && definition != typeof(FSharpMap<,>))
            return false;
        Type[] arguments = type.GetGenericArguments();
        (keyType, valueType) = (arguments[0], arguments[1]);
        return true;
    }

    /// <summary>
    /// The entries of a map layout: an Arrow map, or a list (or large list) of structs of two fields (how engines
    /// without a map type hold one); null for any other type.
    /// </summary>
    public static StructType? Entries(IArrowType type) => type switch
    {
        MapType map => map.KeyValueType,
        ListType { ValueDataType: StructType { Fields.Count: 2 } entries } => entries,
        LargeListType { ValueDataType: StructType { Fields.Count: 2 } entries } => entries,
        _ => null,
    };
}

/// <summary>
/// A map column (an Arrow map, or a list of key/value structs) as dictionaries: the key and value fields found by
/// name (<c>key</c> / <c>value</c>, ignoring case), else by position. A null key is refused (a .NET dictionary has
/// none), and so are nested keys (lists, structs, maps: no value equality for a dictionary to hash); a key repeated
/// keeps its first value, as a map lookup finds it.
/// </summary>
internal sealed class MapAccessor<TKey, TValue> : TypedColumnAccessor<Dictionary<TKey, TValue>>,
    ITypedAccessor<Dictionary<TKey, TValue>>,
    ITypedAccessor<IDictionary<TKey, TValue>>,
    ITypedAccessor<IReadOnlyDictionary<TKey, TValue>>,
    ITypedAccessor<FSharpMap<TKey, TValue>>
    where TKey : notnull
{
    private IArrowArray? _array;
    private readonly int _keyField, _valueField;
    private readonly ColumnAccessor _keys, _values;
    private readonly ITypedAccessor<TKey>? _typedKeys;
    private readonly ITypedAccessor<TValue>? _typedValues;
    private readonly NullableReading _nullable;

    // openKey and openValue make the accessors of the keys' and values' fields; without them, they are found by reflection.
    public MapAccessor(Type targetType, IArrowType arrowType, bool foldNulls = false,
        Func<Field, bool, ColumnAccessor>? openKey = null, Func<Field, bool, ColumnAccessor>? openValue = null)
    {
        TargetType = targetType;
        _nullable = new(arrowType);
        StructType entries = MapAccessorTypes.Entries(arrowType) ?? throw new InvalidOperationException($"{arrowType} holds no map.");
        static int Find(IReadOnlyList<Field> fields, string name, int fallback)
        {
            for (int i = 0; i < fields.Count; i++)
            {
                if (string.Equals(fields[i].Name, name, StringComparison.OrdinalIgnoreCase)) return i;
            }
            return fallback;
        }
        _keyField = Find(entries.Fields, "key", 0);
        _valueField = Find(entries.Fields, "value", 1);
        if (_keyField == _valueField) (_keyField, _valueField) = (0, 1);
        if (entries.Fields[_keyField].DataType is NestedType keyType)
            throw new NotSupportedException(
                $"A map keyed by {ArrowTypes.Describe(keyType)} cannot be read as a .NET dictionary: nested keys have no value equality to look them up by. "
                + "Read the map's entries as a list of key / value records instead (e.g. List<(K Key, V Value)>, or the map's Entries()).");
        _keys = openKey?.Invoke(entries.Fields[_keyField], foldNulls) ?? ColumnAccessorFactory.Create(entries.Fields[_keyField], typeof(TKey), foldNulls);
        _values = openValue?.Invoke(entries.Fields[_valueField], foldNulls) ?? ColumnAccessorFactory.Create(entries.Fields[_valueField], typeof(TValue), foldNulls);
        _typedKeys = _keys as ITypedAccessor<TKey>;
        _typedValues = _values as ITypedAccessor<TValue>;
    }

    public override Type TargetType { get; }

    public override void SetBatch(IArrowArray array)
    {
        _array = array;
        _nullable.SetBatch(array);
        BindNullBitmap(array);
        var entries = (StructArray)(array switch
        {
            ListArray list => list.Values, // a MapArray is a ListArray
            LargeListArray largeList => largeList.Values,
            _ => throw new InvalidDataException($"A map column cannot be {array.Data.DataType}."),
        });
        _keys.SetBatch(entries.Fields[_keyField]);
        _values.SetBatch(entries.Fields[_valueField]);
    }

    public override bool UsesFastNullBitmap => true;

    public override bool IsNull(int index) => IsNullFast(index);

    internal override string? Column
    {
        get => base.Column;
        set => base.Column = _values.Column = value;
    }

    internal override object? GetAnyValue(int index) => !IsNullFast(index) && HoldsUnreadableNull(index) ? _nullable.GetValue(index) : GetValue(index);

    internal override bool HoldsUnreadableNull(int index)
    {
        var (start, end) = Entries(index);
        for (int i = start; i < end; i++)
        {
            if (_values.IsNull(i))
            {
                if (!NullItems<TValue>.AreTaken) return true;
            }
            else if (_values.HoldsUnreadableNull(i)) return true;
        }
        return false;
    }

    /// <summary>Where the entries of a row lie among those of all.</summary>
    private (int Start, int End) Entries(int index) => _array switch
    {
        ListArray list => (list.ValueOffsets[index], list.ValueOffsets[index + 1]),
        LargeListArray largeList => (checked((int)largeList.ValueOffsets[index]), checked((int)largeList.ValueOffsets[index + 1])),
        _ => throw new InvalidDataException("Invalid map array."),
    };

    public override Dictionary<TKey, TValue> GetTypedValue(int index)
    {
        var (start, end) = Entries(index);
        var result = new Dictionary<TKey, TValue>(end - start);
        try
        {
            Read(result, start, end, index);
        }
        catch (InvalidOperationException e) when (RowNull.In(e, index) is { } failure)
        {
            throw failure;
        }
        return result;
    }

    private void Read(Dictionary<TKey, TValue> result, int start, int end, int index)
    {
        for (int i = start; i < end; i++)
        {
            if (_keys.IsNull(i)) throw new InvalidDataException($"Map entry {i - start} of row {index} has a null key, which a dictionary cannot hold.");
            TKey key = _typedKeys is not null ? _typedKeys.GetTypedValue(i) : (TKey)_keys.GetValue(i)!;
            ref TValue? slot = ref CollectionsMarshal.GetValueRefOrAddDefault(result, key, out bool repeated);
            if (!repeated)
                slot = _values.IsNull(i) ? NullItems<TValue>.AreTaken ? default! : throw RowNull.OfItem<TValue>("map", Column, index)
                    : _typedValues is not null ? _typedValues.GetTypedValue(i) : (TValue)_values.GetValue(i)!;
        }
    }

    /// <summary>The map at <paramref name="index"/> as <see cref="TargetType"/>: an F# Map for an F# Map, else a dictionary.</summary>
    public override object GetValue(int index)
    {
        if (IsNull(index)) return DBNull.Value;
        return TargetType.IsGenericType && TargetType.GetGenericTypeDefinition() == typeof(FSharpMap<,>)
            ? ((ITypedAccessor<FSharpMap<TKey, TValue>>)this).GetTypedValue(index)
            : GetTypedValue(index);
    }

    Dictionary<TKey, TValue> ITypedAccessor<Dictionary<TKey, TValue>>.GetTypedValue(int index) => GetTypedValue(index);
    IDictionary<TKey, TValue> ITypedAccessor<IDictionary<TKey, TValue>>.GetTypedValue(int index) => GetTypedValue(index);
    IReadOnlyDictionary<TKey, TValue> ITypedAccessor<IReadOnlyDictionary<TKey, TValue>>.GetTypedValue(int index) => GetTypedValue(index);
    FSharpMap<TKey, TValue> ITypedAccessor<FSharpMap<TKey, TValue>>.GetTypedValue(int index) =>
        new(GetTypedValue(index).Select(static e => Tuple.Create(e.Key, e.Value)));

    public override bool Borrows => _keys.Borrows || _values.Borrows;

    public override void KeepValues()
    {
        _keys.KeepValues();
        _values.KeepValues();
    }

    public override void Dispose()
    {
        _keys.Dispose();
        _values.Dispose();
        base.Dispose();
    }
}
