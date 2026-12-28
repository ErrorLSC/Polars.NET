using System.Collections;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using Microsoft.FSharp.Reflection;
using Kaminari.Sazanami.Marshalling;
using Kaminari.Sazanami.Arrow.TypeSystem;

namespace Kaminari.Sazanami.Data.Mapping;

public delegate void RefRowAssigner<TElement>(ref TElement entity, int rowIndex);

public static class ArrowReader
{
    public static IEnumerable<T> ReadRecordBatch<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(RecordBatch batch)
    {

        var targetType = typeof(T);

        // Scalar Mode
        if (IsScalarType(targetType))
        {
            if (batch.ColumnCount == 0) yield break;

            var col = batch.Column(0);
            var accessor = CreateAccessor(col, targetType);
            int count = batch.Length;

            for (int i = 0; i < count; i++)
            {
                var val = accessor(i);
                yield return val == null ? default! : (T)val;
            }
            yield break;
        }

        // =========================================================
        // Object Mapping Mode (No boxing)
        // =========================================================
        int rowCount = batch.Length;

        // Get writable prop
        var properties = targetType.GetProperties(BindingFlags.Public | BindingFlags.Instance)
                                    .Where(p => p.CanWrite).ToArray();

        // Get strongtyped Setter closure
        var setters = new RefRowAssigner<T>[properties.Length];

        for (int i = 0; i < properties.Length; i++)
        {
            var prop = properties[i];
            var serializedName = ClrTypeHelper.GetSerializedName(prop);
            var col = batch.Column(prop.Name) ?? batch.Column(serializedName);

            if (col == null)
            {
                setters[i] = (ref __, _) => { };
                continue;
            }

            // Call FastAccessorBuilder
            setters[i] = FastAccessorBuilder.BuildRefRowAssigner<T>(col, prop);
        }

        // Setter loop
        // Preset an array with rowCount as length
        T[] batchItems = new T[rowCount];

        // Materialize objects
        if (!targetType.IsValueType)
        {
            for (int i = 0; i < rowCount; i++)
            {
                batchItems[i] = Activator.CreateInstance<T>()!;
            }
        }

        // Columnar Loop
        for (int p = 0; p < setters.Length; p++)
        {
            var setter = setters[p];

            for (int i = 0; i < rowCount; i++)
            {
                setter(ref batchItems[i], i);
            }
        }

        // return results
        for (int i = 0; i < rowCount; i++)
        {
            yield return batchItems[i];
        }
    }

    // =============================================================
    // Accessor Factory
    // =============================================================
    public static Func<int, object?> CreateAccessor(IArrowArray array, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type targetType)
    {
        if (targetType == typeof(object))
        {
            targetType = WithNulls(array, ArrowTypeResolver.GetNetTypeFromArrowType(array.Data.DataType));
        }

        // A list with a null item among values that have no null of their own (numbers, dates): an array of nullable
        // items, also inside a list of lists. A list without one stays an array of the items' own type.
        static Type WithNulls(IArrowArray array, Type type)
        {
            IArrowArray? items = array switch
            {
                MapArray => null,
                ListArray list => list.Values,
                LargeListArray list => list.Values,
                FixedSizeListArray list => list.Values,
                _ => null,
            };
            if (items is null || !type.IsArray) return type;
            Type item = type.GetElementType()!;
            if (item.IsValueType && Nullable.GetUnderlyingType(item) is null && HasNull(items)) return typeof(Nullable<>).MakeGenericType(item).MakeArrayType();
            return item.IsArray ? WithNulls(items, item).MakeArrayType() : type;
        }

        // Direct check for FSharpOption<U>
        if (targetType.IsGenericType && targetType.GetGenericTypeDefinition() == typeof(FSharpOption<>))
        {
            var innerType = targetType.GetGenericArguments()[0];

            // Use Generic helper to construct specialized accessor
            var method = typeof(ArrowReader)
                .GetMethod(nameof(CreateFSharpOptionAccessor), BindingFlags.NonPublic | BindingFlags.Static)!
                .MakeGenericMethod(innerType);

            return (Func<int, object?>)method.Invoke(null, [array])!;
        }

        if (targetType.IsGenericType && targetType.GetGenericTypeDefinition() == typeof(FSharpValueOption<>))
        {
            var method = typeof(ArrowReader)
                .GetMethod(nameof(CreateFSharpValueOptionAccessor), BindingFlags.NonPublic | BindingFlags.Static)!
                .MakeGenericMethod(targetType.GetGenericArguments()[0]);

            return (Func<int, object?>)method.Invoke(null, [array])!;
        }

        Type underlyingType = Nullable.GetUnderlyingType(targetType) ?? targetType;
        return CreateCoreAccessor(array, underlyingType);
    }

    /// <summary>The Guids of a column: 16 bytes in .NET order, or, of a fixed size (a uuid), in RFC 4122 order.</summary>
    internal static Func<int, Guid?> CreateGuidGetter(IArrowArray array) => array switch
    {
        BinaryViewArray a => idx => a.IsNull(idx) ? null : new Guid(a.GetBytes(idx)),
        FixedSizeBinaryArray a => idx => a.IsNull(idx) ? null : new Guid(a.GetBytes(idx), bigEndian: true),
        BinaryArray a => idx => a.IsNull(idx) ? null : new Guid(a.GetBytes(idx)),
        LargeBinaryArray a => idx => a.IsNull(idx) ? null : new Guid(a.GetBytes(idx)),
        _ => _ => null,
    };

    // Specialized F# Option Accessor Builder
    private static Func<int, object?> CreateFSharpOptionAccessor<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] U>(IArrowArray array)
    {
        // 1. Create inner accessor for U
        var innerAccessor = CreateCoreAccessor(array, typeof(U));

        // 2. Wrap result in FSharpOption<U>
        return idx =>
        {
            var val = innerAccessor(idx);
            return val == null ? FSharpOption<U>.None : FSharpOption<U>.Some((U)val);
        };
    }

    private static Func<int, object?> CreateFSharpValueOptionAccessor<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] U>(IArrowArray array)
    {
        var innerAccessor = CreateCoreAccessor(array, typeof(U));
        // ValueNone is a value, which no null stands for.
        object none = FSharpValueOption<U>.ValueNone;
        return idx => innerAccessor(idx) is { } value ? FSharpValueOption<U>.NewValueSome((U)value) : none;
    }

    private static Func<int, object?> CreateCoreAccessor(IArrowArray array, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type type)
    {
        if (array is DictionaryArray dictArray)
            return CreateDictionaryAccessor(dictArray, type);
        if (array is StructArray sa) return CreateStructAccessor(sa, type);

        // Maps (and lists of key / value structs) read as dictionaries, as rows read them.
        if (MapAccessorTypes.TryGetKeyValue(type, out _, out _) && MapAccessorTypes.Entries(array.Data.DataType) is not null)
        {
            ColumnAccessor map = ColumnAccessorFactory.Create(new Field("value", array.Data.DataType, true), type);
            map.SetBatch(array);
            return idx => map.IsNull(idx) ? null : map.GetValue(idx);
        }

        if (array is ListArray || array is LargeListArray || array is FixedSizeListArray)
            return CreateListAccessor(array, type);

        return CreatePrimitiveAccessor(array, type);
    }

    // =============================================================
    // 1. Primitive Accessor (Optimized)
    // =============================================================
    private static Func<int, object?> CreatePrimitiveAccessor(IArrowArray array, Type type)
    {
        // String
        if (type == typeof(string)) return array.GetStringValue;

        // Char: the first character of a one-character string; an empty string has none
        if (type == typeof(char))
        {
            return idx => array.GetStringValue(idx) is { } s ? (s.Length == 0 ? '\0' : s[0]) : null;
        }

        // Boolean
        if (type == typeof(bool)) return idx => ((BooleanArray)array).GetValue(idx);

        // Integers (Unrolled for Performance)
        if (type == typeof(int))    return idx => (int?)array.GetInt64Value(idx);
        if (type == typeof(long))   return idx => array.GetInt64Value(idx);
        if (type == typeof(short))  return idx => (short?)array.GetInt64Value(idx);
        if (type == typeof(byte))   return idx => (byte?)array.GetInt64Value(idx);
        if (type == typeof(sbyte))  return idx => (sbyte?)array.GetInt64Value(idx);
        if (type == typeof(uint))   return idx => (uint?)array.GetInt64Value(idx);
        if (type == typeof(ulong))  return idx => (ulong?)array.GetInt64Value(idx);
        if (type == typeof(ushort)) return idx => (ushort?)array.GetInt64Value(idx);

        // Floats
        if (type == typeof(double)) return idx => array.GetDoubleValue(idx);
        if (type == typeof(float))  return idx => (float?)array.GetDoubleValue(idx);
        if (type == typeof(Half))   return idx => (Half?)array.GetDoubleValue(idx);

        // 128-bit integers (WideIntegers): the 16 bytes of a decimal(p, 0) as they are; unsigned ones as their bits
        if ((type == typeof(Int128) || type == typeof(UInt128)) && array is Decimal128Array { Data.DataType: Decimal128Type { Scale: 0 } } wide)
        {
            Int128 Raw(int idx) => System.Runtime.InteropServices.MemoryMarshal.Read<Int128>(wide.ValueBuffer.Span[((wide.Offset + idx) * 16)..]);
            return type == typeof(Int128)
                ? idx => wide.IsNull(idx) ? null : Raw(idx)
                : idx => wide.IsNull(idx) ? null : (UInt128)Raw(idx);
        }

        // Decimal
        if (type == typeof(decimal))
        {
            if (array is Decimal128Array decArr) return idx => decArr.GetValue(idx); // Fast path
            if (array is Decimal32Array or Decimal64Array or Decimal256Array) return idx => array.GetDecimalValue(idx);
            if (array is DoubleArray dArr) return idx => (decimal?)dArr.GetValue(idx);
            return _ => null;
        }

        // Dates & Times
        if (type == typeof(DateTime))
        {
            if (array is TimestampArray tsArr) return idx => tsArr.GetTimestamp(idx)?.DateTime;

            if (array is Date64Array d64Arr) return idx => d64Arr.GetDateTime(idx);

            if (array is Date32Array d32Arr) return idx => d32Arr.GetDateTime(idx);

            if (array is Int64Array i64Arr)
            {
                    return idx =>
                    {
                        long? v = i64Arr.GetValue(idx);
                        return v.HasValue ? DateTime.UnixEpoch.AddTicks(v.Value * 10) : null;
                    };
            }

            return _ => throw new NotSupportedException($"Cannot read DateTime from Arrow Array type: {array.GetType().Name}");
        }

        if (type == typeof(DateOnly)) return idx => array.GetDateOnly(idx);

        if (type == typeof(TimeOnly)) return idx => array.GetTimeOnly(idx);

        if (type == typeof(TimeSpan))
        {
            return idx => array.GetTimeSpan(idx);
        }

        if (type == typeof(DateTimeOffset))
        {
            // Prepare TimeZone Info ONCE, not per row
            TimeZoneInfo? tzi = null;
            if (array is TimestampArray tsArr && tsArr.Data.DataType is TimestampType tsType && !string.IsNullOrEmpty(tsType.Timezone))
            {
                try { tzi = TimeZoneInfo.FindSystemTimeZoneById(tsType.Timezone); } catch { }
            }
            return idx => array.GetDateTimeOffsetOptimized(idx, tzi);
        }

        // Binary
        if (type == typeof(byte[]))
        {
            // A null value reads null: GetBytes gives no bytes for it, which is an empty array, another value.
            if (array is BinaryViewArray bv) return idx => bv.IsNull(idx) ? null : bv.GetBytes(idx).ToArray();
            if (array is BinaryArray ba) return idx => ba.IsNull(idx) ? null : ba.GetBytes(idx).ToArray();
            if (array is LargeBinaryArray lba) return idx => lba.IsNull(idx) ? null : lba.GetBytes(idx).ToArray();
            if (array is FixedSizeBinaryArray fba) return idx => fba.IsNull(idx) ? null : fba.GetBytes(idx).ToArray();
        }

        if (type == typeof(Guid))
        {
            var guidAt = CreateGuidGetter(array);
            return idx => guidAt(idx);
        }

        // Enum: member names (the values of an engine Enum) or underlying integers
        if (type.IsEnum)
        {
            if (array is StringViewArray or StringArray or LargeStringArray)
            {
                // A [Flags] enum's .NET text; any other enum's member names exactly (EnumCategories).
                if (!EnumCategories.UsesEnumDataType(type)) return idx => array.GetStringValue(idx) is { } text ? Enum.Parse(type, text, ignoreCase: true) : null;
                return idx => array.GetStringValue(idx) is not { } name ? null
                    : EnumCategories.TryGetMember(type, name, out object? value) ? value : throw EnumCategories.NotAMemberName(type, name);
            }
            return idx => array.IsNull(idx) ? null : Enum.ToObject(type, array.GetInt64Value(idx)!.Value);
        }

        return _ => null;
    }
    // =============================================================
    // 2. Struct Accessor
    // =============================================================
    private static Func<int, object?> CreateStructAccessor(StructArray structArray, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type type)
    {
        if (type == typeof(Dictionary<string, object>) || type == typeof(object))
        {
            var fieldAccessors = new Dictionary<string, Func<int, object?>>();
            var fields = ((StructType)structArray.Data.DataType).Fields;

            for (int i = 0; i < fields.Count; i++)
            {
                var fieldName = fields[i].Name;
                var childArray = structArray.Fields[i];
                fieldAccessors[fieldName] = CreateAccessor(childArray, typeof(object));
            }

            return idx =>
            {
                if (structArray.IsNull(idx)) return null;
                var dict = new Dictionary<string, object?>(fieldAccessors.Count);
                foreach (var kv in fieldAccessors)
                {
                    dict[kv.Key] = kv.Value(idx);
                }
                return dict;
            };
        }

        // F# Record Struct Mapping
        if (ClrTypeHelper.IsFSharpRecord(type))
        {
            var fields = FSharpType.GetRecordFields(type, null);
            var structTypeRecord = (StructType)structArray.Data.DataType;
            var getters = new Func<int, object?>[fields.Length];

            for (int i = 0; i < fields.Length; i++)
            {
                var field = fields[i];
                var serializedName = ClrTypeHelper.GetSerializedName(field);
                int fieldIndex = ArrowNames.IndexOf(structTypeRecord.Fields, field.Name, serializedName);

                if (fieldIndex != -1)
                {
                    var childArray = structArray.Fields[fieldIndex];
                    getters[i] = CreateAccessor(childArray, field.PropertyType);
                }
                else
                {
                    var defaultVal = ClrTypeHelper.GetDefaultValue(field.PropertyType);
                    getters[i] = _ => defaultVal;
                }
            }

            var recordCtor = FSharpValue.PreComputeRecordConstructor(type, null);
            return idx =>
            {
                if (structArray.IsNull(idx)) return null;
                var args = new object?[fields.Length];
                for (int i = 0; i < fields.Length; i++)
                {
                    args[i] = getters[i](idx);
                }
                return recordCtor.Invoke(args);
            };
        }

        // C# Record or Class with primary/parameterized constructor
        var ctors = type.GetConstructors(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance);
        var primaryCtor = ctors
            .Where(c => !(c.GetParameters().Length == 1 && c.GetParameters()[0].ParameterType == type))
            .OrderByDescending(c => c.GetParameters().Length)
            .FirstOrDefault();
        bool hasParameterlessCtor = type.GetConstructor(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance, null, Type.EmptyTypes, null) != null;

        if (!hasParameterlessCtor && primaryCtor != null && primaryCtor.GetParameters().Length > 0)
        {
            var ctorParams = primaryCtor.GetParameters();
            var structTypeCtor = (StructType)structArray.Data.DataType;
            var getters = new Func<int, object?>[ctorParams.Length];

            for (int i = 0; i < ctorParams.Length; i++)
            {
                var p = ctorParams[i];
                var pName = p.Name?.TrimStart('@') ?? string.Empty;
                var serializedName = ClrTypeHelper.GetSerializedName(p);
                int fieldIndex = ArrowNames.IndexOf(structTypeCtor.Fields, pName, serializedName);

                if (fieldIndex != -1)
                {
                    var childArray = structArray.Fields[fieldIndex];
                    getters[i] = CreateAccessor(childArray, p.ParameterType);
                }
                else
                {
                    var defaultVal = ClrTypeHelper.GetDefaultValue(p.ParameterType);
                    getters[i] = _ => defaultVal;
                }
            }

            return idx =>
            {
                if (structArray.IsNull(idx)) return null;
                var args = new object?[ctorParams.Length];
                for (int i = 0; i < ctorParams.Length; i++)
                {
                    args[i] = getters[i](idx);
                }
                return primaryCtor.Invoke(args);
            };
        }

        // POCO 
        var props = type.GetProperties(BindingFlags.Public | BindingFlags.Instance)
                        .Where(p => p.CanWrite).ToArray();

        var structType = (StructType)structArray.Data.DataType;
        var setters = new List<Action<object, int>>();

        foreach (var prop in props)
        {
            var serializedName = ClrTypeHelper.GetSerializedName(prop);
            int fieldIndex = ArrowNames.IndexOf(structType.Fields, prop.Name, serializedName);
            if (fieldIndex == -1) continue;

            var childArray = structArray.Fields[fieldIndex];
            var childGetter = CreateAccessor(childArray, prop.PropertyType);

            setters.Add((obj, rowIdx) =>
            {
                var val = childGetter(rowIdx);
                if (val != null) prop.SetValue(obj, val);
            });
        }

        return idx =>
        {
            if (structArray.IsNull(idx)) return null;
            var instance = Activator.CreateInstance(type)!;
            foreach (var setter in setters) setter(instance, idx);
            return instance;
        };
    }

    // =============================================================
    // 3. List Accessor
    // =============================================================
    private static Func<int, object?> CreateListAccessor(IArrowArray array, Type type)
    {
        // Determine Element Type
        Type elementType = typeof(object);
        if (type.IsGenericType) elementType = type.GetGenericArguments()[0];
        else if (type.IsArray) elementType = type.GetElementType()!;

        bool isFSharpList = type.IsGenericType && type.GetGenericTypeDefinition() == typeof(FSharpList<>);

        // Normalize Array Access
        IArrowArray valuesArray;
        Func<int, long> getOffset;
        Func<int, bool> isNull;

        if (array is ListArray listArr)
        {
            valuesArray = listArr.Values;
            getOffset = i => listArr.ValueOffsets[i];
            isNull = listArr.IsNull;
        }
        else if (array is LargeListArray largeArr)
        {
            valuesArray = largeArr.Values;
            getOffset = i => largeArr.ValueOffsets[i];
            isNull = largeArr.IsNull;
        }
        else
        {
            var fixedArr = (FixedSizeListArray)array;
            valuesArray = fixedArr.Values;
            int width = ((FixedSizeListType)fixedArr.Data.DataType).ListSize;
            getOffset = i => (long)(i + array.Offset) * width; // Correct Offset logic
            isNull = fixedArr.IsNull;
        }

        var childGetter = CreateAccessor(valuesArray, elementType);

        if (isFSharpList)
        {
            var method = typeof(ArrowReader)
                .GetMethod(nameof(CreateFSharpListAccessor), BindingFlags.NonPublic | BindingFlags.Static)!
                .MakeGenericMethod(elementType);
            return (Func<int, object?>)method.Invoke(null, [getOffset, isNull, childGetter])!;
        }

        return idx =>
        {
            if (isNull(idx)) return null;

            long start = getOffset(idx);
            long end = getOffset(idx + 1);
            int count = (int)(end - start);

            // Create List<Element>
            var listType = typeof(List<>).MakeGenericType(elementType);
            var list = (IList)Activator.CreateInstance(listType, count)!;

            for (int k = 0; k < count; k++)
            {
                var val = childGetter((int)(start + k));
                list.Add(val);
            }

            if (type.IsArray)
            {
                var arr = System.Array.CreateInstance(elementType, list.Count);
                list.CopyTo(arr, 0);
                return arr;
            }

            // Wrap as IOrderedEnumerable<T> if requested by LINQ projection
            if (type.IsGenericType && type.GetGenericTypeDefinition() == typeof(IOrderedEnumerable<>))
            {
                var wrapperType = typeof(PresortedOrderedEnumerable<>).MakeGenericType(elementType);
                return Activator.CreateInstance(wrapperType, list);
            }

            return list;
        };
    }

    /// <summary>
    /// Lightweight wrapper to satisfy IOrderedEnumerable&lt;T&gt; when data is already sorted by the engine.
    /// </summary>
    private sealed class PresortedOrderedEnumerable<TElement>(IList<TElement> source) : IOrderedEnumerable<TElement>
    {
        public IOrderedEnumerable<TElement> CreateOrderedEnumerable<TKey>(
            Func<TElement, TKey> keySelector,
            IComparer<TKey>? comparer,
            bool descending)
        {
            return descending
                ? source.OrderByDescending(keySelector, comparer)
                : source.OrderBy(keySelector, comparer);
        }

        public IEnumerator<TElement> GetEnumerator() => source.GetEnumerator();
        IEnumerator IEnumerable.GetEnumerator() => source.GetEnumerator();
    }

    // Specialized F# List Accessor Builder
    private static Func<int, object?> CreateFSharpListAccessor<U>(
        Func<int, long> getOffset,
        Func<int, bool> isNull,
        Func<int, object?> childGetter)
    {
        return idx =>
        {
            if (isNull(idx)) return null; // or FSharpList<U>.Empty? Usually null for "Missing List"

            long start = getOffset(idx);
            long end = getOffset(idx + 1);
            int count = (int)(end - start);

            // Build IEnumerable
            var items = new U[count];
            for (int k = 0; k < count; k++)
            {
                var val = childGetter((int)(start + k));
                items[k] = val == null ? default! : (U)val;
            }

            // Call direct F# module (Fastest way)
            return ListModule.OfSeq(items);
        };
    }

    // --- Helper: Check whether is scalartype ---
    private static bool IsScalarType(Type t)
    {
        var underlying = Nullable.GetUnderlyingType(t) ?? t;
        if (ClrTypeHelper.GetOptionalInfo(t).Kind is OptionalKind.FSharpOption or OptionalKind.FSharpValueOption) return true;

        return underlying.IsPrimitive
            || underlying == typeof(string)
            || underlying == typeof(decimal)
            || underlying == typeof(DateTime)
            || underlying == typeof(DateOnly)
            || underlying == typeof(TimeOnly)
            || underlying == typeof(TimeSpan)
            || underlying == typeof(DateTimeOffset);
    }
    /// <summary>
    /// Create a high-performance accessor for a single Arrow Array.
    /// Used by Series.AsSeq().
    /// </summary>
    public static Func<int, object?> GetSeriesAccessor<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(IArrowArray array)
        => CreateAccessor(array, typeof(T));
    /// <summary>
    /// Read single Array index i item
    /// </summary>
    /// Whether an array has a null value (counted where the array does not say how many it has).
    private static bool HasNull(IArrowArray array)
    {
        if (array.Data.NullCount >= 0) return array.Data.NullCount > 0;
        for (int i = 0; i < array.Length; i++)
        {
            if (array.IsNull(i)) return true;
        }
        return false;
    }

    public static T? ReadItem<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(IArrowArray array, int index)
    {
        var accessor = CreateAccessor(array, typeof(T));
        var val = accessor(index);
        return val == null ? default : (T)val;
    }
    // =============================================================
    // Dictionary Accessor (Categorical)
    // =============================================================
    private static Func<int, object?> CreateDictionaryAccessor(DictionaryArray array, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type targetType)
    {
        // Get Indices
        var indices = array.Indices;
        // Get Dictionary
        var dictionary = array.Dictionary;

        // Build Value Accessor
        var dictAccessor = CreateAccessor(dictionary, targetType);

        // Build Indices Accessor

        Func<int, int?> indexGetter = indices switch
        {
            Int8Array   i8  => idx => i8.GetValue(idx),
            UInt8Array  u8  => idx => u8.GetValue(idx),
            Int16Array  i16 => idx => i16.GetValue(idx),
            UInt16Array u16 => idx => u16.GetValue(idx),
            Int32Array  i32 => i32.GetValue,
            UInt32Array u32 => idx => (int?)u32.GetValue(idx),
            Int64Array  i64 => idx => (int?)i64.GetValue(idx),
            _ => throw new NotSupportedException($"Unsupported Dictionary Index Type: {indices.GetType().Name}")
        };

        // Assemble Accessor
        return idx =>
        {
            var key = indexGetter(idx);

            if (key == null) return null;

            return dictAccessor(key.Value);
        };
    }
    // =============================================================
    // High Performance Span / Array Access
    // =============================================================

    /// <summary>
    /// Try access scalar via Span (Zero-Copy)。
    /// Notice：Only return true if there is no nulls in array.
    /// </summary>
    public static bool TryGetSpan<T>(IArrowArray array, out ReadOnlySpan<T> span)
        where T : struct
    {
        span = default;

        // 0. Null Check
        if (array.NullCount != 0) return false;

        // 1. Integers
        if (typeof(T) == typeof(int) && array is Int32Array i32) { span = MemoryMarshal.Cast<int, T>(i32.Values); return true; }
        if (typeof(T) == typeof(long) && array is Int64Array i64) { span = MemoryMarshal.Cast<long, T>(i64.Values); return true; }
        if (typeof(T) == typeof(short) && array is Int16Array i16) { span = MemoryMarshal.Cast<short, T>(i16.Values); return true; }
        if (typeof(T) == typeof(sbyte) && array is Int8Array i8) { span = MemoryMarshal.Cast<sbyte, T>(i8.Values); return true; }
        if (typeof(T) == typeof(byte) && array is UInt8Array u8) { span = MemoryMarshal.Cast<byte, T>(u8.Values); return true; }
        if (typeof(T) == typeof(ushort) && array is UInt16Array u16) { span = MemoryMarshal.Cast<ushort, T>(u16.Values); return true; }
        if (typeof(T) == typeof(uint) && array is UInt32Array u32) { span = MemoryMarshal.Cast<uint, T>(u32.Values); return true; }
        if (typeof(T) == typeof(ulong) && array is UInt64Array u64) { span = MemoryMarshal.Cast<ulong, T>(u64.Values); return true; }

        // 2. Floats
        if (typeof(T) == typeof(double) && array is DoubleArray dbl) { span = MemoryMarshal.Cast<double, T>(dbl.Values); return true; }
        if (typeof(T) == typeof(float) && array is FloatArray flt) { span = MemoryMarshal.Cast<float, T>(flt.Values); return true; }
        if (typeof(T) == typeof(Half) && array is HalfFloatArray half) { span = MemoryMarshal.Cast<Half, T>(half.Values); return true; }

        // 3. Date/Time (Internal Int32/Int64)
        if (typeof(T) == typeof(int) && array is Date32Array d32) { span = MemoryMarshal.Cast<int, T>(d32.Values); return true; }
        if (typeof(T) == typeof(long) && array is Date64Array d64) { span = MemoryMarshal.Cast<long, T>(d64.Values); return true; }

        return false;
    }

    /// <summary>
    /// Read Arrow Array by memcpy(non-null primitive types) or accessor.
    /// </summary>
    public static T[] ReadColumn<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(IArrowArray array)
    {
        // Memcpy
        var fastArray = PrimitiveArrayReader<T>.Read(array);
        if (fastArray != null)
        {
            return fastArray;
        }

        // Accessor
        int len = array.Length;
        var accessor = CreateAccessor(array, typeof(T));
        var result = new T[len];

        for (int i = 0; i < len; i++)
        {
            var val = accessor(i);
            result[i] = val == null ? default! : (T)val;
        }
        return result;
    }

    // =============================================================
    // Internal Infrastructure 
    // =============================================================

    private static T[]? ReadStructInternal<T>(IArrowArray array) where T : struct
    {
        if (TryGetSpan<T>(array, out var span))
        {
            return span.ToArray();
        }
        return null;
    }

    private static class PrimitiveArrayReader<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicParameterlessConstructor)] T>
    {
        public static readonly Func<IArrowArray, T[]?> Read;

        static PrimitiveArrayReader()
        {
            if (typeof(T).IsValueType && Nullable.GetUnderlyingType(typeof(T)) == null)
            {
                var method = typeof(ArrowReader)
                    .GetMethod(nameof(ReadStructInternal), BindingFlags.NonPublic | BindingFlags.Static)!
                    .MakeGenericMethod(typeof(T));

                Read = (Func<IArrowArray, T[]?>)Delegate.CreateDelegate(typeof(Func<IArrowArray, T[]?>), method);
            }
            else
            {
                // for string, Object, Nullable<int> 
                Read = _ => null;
            }
        }
    }
}

internal static class FastAccessorBuilder
{
    /// <summary>
    /// Convert Runtime PropertyInfo to Strong typed generic invoke in Compile Time
    /// </summary>
    public static RefRowAssigner<TEntity> BuildRefRowAssigner<TEntity>(IArrowArray array, PropertyInfo prop)
    {
        // Get real type
        Type propType = prop.PropertyType;

        var method = typeof(FastAccessorBuilder)
            .GetMethod(nameof(BuildRowAssignerInternal), BindingFlags.NonPublic | BindingFlags.Static)!
            .MakeGenericMethod(typeof(TEntity), propType);

        return (RefRowAssigner<TEntity>)method.Invoke(null, [array, prop])!;
    }

    /// <summary>
    /// AST merger
    /// </summary>
    private static RefRowAssigner<TEntity> BuildRowAssignerInternal<TEntity, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TProp>(IArrowArray array, PropertyInfo prop)
    {
        var entityParam = Expression.Parameter(typeof(TEntity).MakeByRefType(), "entity");
        var rowIdxParam = Expression.Parameter(typeof(int), "rowIdx");

        // Get Strong Type Getter
        Func<int, TProp> getter = CreateStrongGetter<TProp>(array);

        // Set this delegate to AST as constant
        var getterConst = Expression.Constant(getter, typeof(Func<int, TProp>));

        // getter.Invoke(rowIdx)
        var valueExp = Expression.Invoke(getterConst, rowIdxParam);

        // entity.Property
        var propExp = Expression.Property(entityParam, prop);

        // entity.Property = getter.Invoke(rowIdx)
        var assignExp = Expression.Assign(propExp, valueExp);

        return Expression.Lambda<RefRowAssigner<TEntity>>(assignExp, entityParam, rowIdxParam).Compile();
    }

    /// <summary>
    /// Strong Type Getter Factory
    /// </summary>
    private static Func<int, TProp> CreateStrongGetter<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TProp>(IArrowArray array)
    {
        Type type = typeof(TProp);
        Type underlyingType = Nullable.GetUnderlyingType(type) ?? type;

        bool isNullable = Nullable.GetUnderlyingType(type) != null || !type.IsValueType;

        // =========================================================
        // String and Char
        // =========================================================
        if (type == typeof(string) || type == typeof(IEnumerable<char>))
        {
            return (Func<int, TProp>)(object)array.GetStringValue;
        }

        if (underlyingType == typeof(char))
        {
            char? charGetter(int idx)
            {
                var s = array.GetStringValue(idx);
                return string.IsNullOrEmpty(s) ? null : s[0];
            }
            return CastGetter<char, TProp>(charGetter, isNullable);
        }

        // =========================================================
        // Binary Array and Guid
        // =========================================================
        if (type == typeof(byte[]))
        {
            byte[]? byteGetter(int idx)
            {
                if (array.IsNull(idx)) return null;
                if (array is BinaryViewArray bv) return bv.GetBytes(idx).ToArray();
                if (array is BinaryArray ba) return ba.GetBytes(idx).ToArray();
                if (array is LargeBinaryArray lba) return lba.GetBytes(idx).ToArray();
                if (array is FixedSizeBinaryArray fba) return fba.GetBytes(idx).ToArray();
                return null;
            }
            return (Func<int, TProp>)(object)(Func<int, byte[]?>)byteGetter;
        }

        if (underlyingType == typeof(Guid))
        {
            return CastGetter<Guid, TProp>(ArrowReader.CreateGuidGetter(array), isNullable);
        }

        // =========================================================
        // Primitive
        // =========================================================
        if (underlyingType == typeof(int)) return CastGetter<int, TProp>(idx => (int?)array.GetInt64Value(idx), isNullable);
        if (underlyingType == typeof(long)) return CastGetter<long, TProp>(array.GetInt64Value, isNullable);
        if (underlyingType == typeof(short)) return CastGetter<short, TProp>(idx => (short?)array.GetInt64Value(idx), isNullable);
        if (underlyingType == typeof(byte)) return CastGetter<byte, TProp>(idx => (byte?)array.GetInt64Value(idx), isNullable);
        if (underlyingType == typeof(sbyte)) return CastGetter<sbyte, TProp>(idx => (sbyte?)array.GetInt64Value(idx), isNullable);
        if (underlyingType == typeof(uint)) return CastGetter<uint, TProp>(idx => (uint?)array.GetInt64Value(idx), isNullable);
        if (underlyingType == typeof(ulong)) return CastGetter<ulong, TProp>(idx => (ulong?)array.GetInt64Value(idx), isNullable);
        if (underlyingType == typeof(ushort)) return CastGetter<ushort, TProp>(idx => (ushort?)array.GetInt64Value(idx), isNullable);

        if (underlyingType == typeof(bool)) return CastGetter<bool, TProp>(idx => ((BooleanArray)array).GetValue(idx), isNullable);
        if (underlyingType == typeof(double)) return CastGetter<double, TProp>(array.GetDoubleValue, isNullable);
        if (underlyingType == typeof(float)) return CastGetter<float, TProp>(idx => (float?)array.GetDoubleValue(idx), isNullable);
        if (underlyingType == typeof(Half)) return CastGetter<Half, TProp>(idx => (Half?)array.GetDoubleValue(idx), isNullable);

        // =========================================================
        // Decimal and DateTime
        // =========================================================
        if (underlyingType == typeof(decimal))
        {
            decimal? decGetter(int idx)
            {
                if (array.IsNull(idx)) return null;
                if (array is Decimal32Array or Decimal64Array or Decimal128Array or Decimal256Array) return array.GetDecimalValue(idx);
                if (array is DoubleArray dArr) return (decimal?)dArr.GetValue(idx);
                return null;
            }
        return CastGetter<decimal, TProp>(decGetter, isNullable);
        }

        if (underlyingType == typeof(DateTime))
        {
        DateTime? dtGetter(int idx)
        {
            if (array.IsNull(idx)) return null;
            if (array is TimestampArray tsArr) return tsArr.GetTimestamp(idx)?.DateTime;
            if (array is Date64Array d64Arr) return d64Arr.GetDateTime(idx);
            if (array is Date32Array d32Arr) return d32Arr.GetDateTime(idx);
            if (array is Int64Array i64Arr)
            {
                long? val = i64Arr.GetValue(idx);
                return val.HasValue ? DateTime.UnixEpoch.AddTicks(val.Value * 10) : null;
            }
            return null;
        }
        return CastGetter<DateTime, TProp>(dtGetter, isNullable);
        }
        if (underlyingType == typeof(DateOnly)) return CastGetter<DateOnly, TProp>(array.GetDateOnly, isNullable);
        if (underlyingType == typeof(TimeOnly)) return CastGetter<TimeOnly, TProp>(array.GetTimeOnly, isNullable);
        if (underlyingType == typeof(TimeSpan)) return CastGetter<TimeSpan, TProp>(array.GetTimeSpan, isNullable);
        if (underlyingType == typeof(DateTimeOffset))
        {
            TimeZoneInfo? tzi = null;
            if (array is TimestampArray tsArr && tsArr.Data.DataType is TimestampType tsType && !string.IsNullOrEmpty(tsType.Timezone))
            {
                try { tzi = TimeZoneInfo.FindSystemTimeZoneById(tsType.Timezone); } catch { }
            }
            return CastGetter<DateTimeOffset, TProp>(idx => array.GetDateTimeOffsetOptimized(idx, tzi), isNullable);
        }

        // =========================================================
        // Struct/Dict/F# Options
        // =========================================================
        // Use old reader
        var oldAccessor = ArrowReader.CreateAccessor(array, type);
        return idx =>
        {
            var val = oldAccessor(idx);
            return val == null ? default! : (TProp)val;
        };
    }

    /// <summary>
    /// A getter of <c>Nullable&lt;TValue&gt;</c> as one of <c>TProp</c> (the value type itself or its nullable form).
    /// </summary>
    private static Func<int, TProp> CastGetter<TValue, TProp>(Func<int, TValue?> getter, bool isNullable) where TValue : struct
    {
        if (isNullable)
        {
            return (Func<int, TProp>)(object)getter;
        }
        else
        {
            TValue nonNullGetter(int idx) => getter(idx) ?? default;
            return (Func<int, TProp>)(object)(Func<int, TValue>)nonNullGetter;
        }
    }
}
