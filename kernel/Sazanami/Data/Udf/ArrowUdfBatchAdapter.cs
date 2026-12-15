namespace Kaminari.Sazanami.Data.Udf;

using System.Diagnostics.CodeAnalysis;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Linq.Expressions;
using System.Reflection;
using Apache.Arrow;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Data.Mapping;
using Kaminari.Sazanami.Marshalling;

/// <summary>
/// Vectorized Arrow batch adapter for managed UDF callbacks invoked from the native engine.
/// Amortizes FFI call overhead by processing chunk arrays in-memory within .NET.
/// </summary>
public static class ArrowUdfBatchAdapter
{
    private static readonly ConcurrentDictionary<string, bool> s_warnedUdfs = new(StringComparer.Ordinal);

    /// <summary>
    /// Emits a warning to console and Trace when a managed UDF callback is pushed down to Rust.
    /// Deduplicates by method name / expression signature so each UDF site is reported only once.
    /// </summary>
    public static void WarnUdfDetected(string methodName, string expressionText)
    {
        string key = $"{methodName}:{expressionText}";
        if (s_warnedUdfs.TryAdd(key, true))
        {
            var prevColor = Console.ForegroundColor;
            try
            {
                Console.ForegroundColor = ConsoleColor.Yellow;
                Console.WriteLine(
                    $"[Kaminari Warning] .NET UDF callback detected: ('{methodName}': {expressionText})" +
                    "Pushdown into the engine remains active, but a row-by-row managed callback may be slower than native expressions." +
                    "Please make sure the UDF is thread safe or limit the engine to one thread");
            }
            finally
            {
                Console.ForegroundColor = prevColor;
            }

            System.Diagnostics.Trace.TraceWarning(
                $"[Kaminari Warning] .NET UDF callback detected: ('{methodName}': {expressionText}),Pushdown into the engine remains active but performance is affected.");
        }
    }

    /// <summary>
    /// Adapts a single-parameter delegate (object? -> object?) into an Arrow-to-Arrow batch mapping function.
    /// </summary>
    public static Func<IArrowArray, IArrowArray> CreateSingle(
        Func<object?, object?> userFunc,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)]
        Type inputType,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)]
        Type outputType)
    {
        bool isValueType = !ClrTypeHelper.AcceptsNull(inputType);

        return inputArray =>
        {
            int length = inputArray.Length;
            var accessor = ArrowReader.CreateAccessor(inputArray, inputType);
            var buffer = ArrowColumnBufferFactory.Create(outputType, length);

            for (int i = 0; i < length; i++)
            {
                if (isValueType && inputArray.IsNull(i))
                {
                    buffer.Add(null);
                }
                else
                {
                    object? inVal = accessor(i);
                    object? outVal = userFunc(inVal);
                    buffer.Add(outVal);
                }
            }

            return buffer.BuildArray();
        };
    }

    /// <summary>
    /// Adapts a multi-parameter delegate (object?[] -> object?) into a multi-column Arrow batch mapping function.
    /// </summary>
    public static Func<IReadOnlyList<IArrowArray>, IArrowArray> CreateMulti(
        Func<object?[], object?> userFunc,
        Type[] inputTypes,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)]
        Type outputType)
    {
        int colCount = inputTypes.Length;
        var isValueType = new bool[colCount];
        for (int c = 0; c < colCount; c++)
        {
            isValueType[c] = !ClrTypeHelper.AcceptsNull(inputTypes[c]);
        }

        return arrays =>
        {
            if (arrays.Count == 0)
                throw new ArgumentException("At least one input array is required for multi-column UDF.", nameof(arrays));

            // An input the plan knows to be one value (a constant, or one folded into one) comes as a single row beside the
            // others: it is that value in every row.
            int length = 0;
            for (int c = 0; c < arrays.Count; c++)
            {
                length = Math.Max(length, arrays[c].Length);
            }

            var accessors = new Func<int, object?>[colCount];
            var places = new int[colCount];
            for (int c = 0; c < colCount; c++)
            {
                if (arrays[c].Length != length && arrays[c].Length != 1)
                    throw new ArgumentException($"The inputs of a multi-column UDF have {arrays[c].Length} and {length} rows.", nameof(arrays));
                accessors[c] = ArrowReader.CreateAccessor(arrays[c], inputTypes[c]);
                places[c] = arrays[c].Length == 1 && length != 1 ? 0 : -1;
            }

            var buffer = ArrowColumnBufferFactory.Create(outputType, length);
            var rowArgs = new object?[colCount];

            for (int i = 0; i < length; i++)
            {
                bool hasNullValueType = false;
                for (int c = 0; c < colCount; c++)
                {
                    int at = places[c] == 0 ? 0 : i;
                    if (isValueType[c] && arrays[c].IsNull(at))
                    {
                        hasNullValueType = true;
                        break;
                    }
                    rowArgs[c] = accessors[c](at);
                }

                if (hasNullValueType)
                {
                    buffer.Add(null);
                }
                else
                {
                    object? outVal = userFunc(rowArgs);
                    buffer.Add(outVal);
                }
            }

            return buffer.BuildArray();
        };
    }

    private static readonly ConcurrentDictionary<Type, Func<IArrowArray, System.Array>> s_readColumnDelegates = new();

    private static Func<IArrowArray, System.Array> GetArrayReader([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type elementType)
    {
        return s_readColumnDelegates.GetOrAdd(elementType, static ([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] type) =>
        {
            var method = typeof(ArrowReader)
                .GetMethod(nameof(ArrowReader.ReadColumn), BindingFlags.Public | BindingFlags.Static)!
                .MakeGenericMethod(type);
            var param = Expression.Parameter(typeof(IArrowArray), "array");
            var call = Expression.Call(method, param);
            var cast = Expression.Convert(call, typeof(System.Array));
            return Expression.Lambda<Func<IArrowArray, System.Array>>(cast, param).Compile();
        });
    }

    /// <summary>
    /// Converts an Arrow array to an instance of the target sequence type (e.g. T[], List&lt;T&gt;, IEnumerable&lt;T&gt;, etc.).
    /// </summary>
    public static object? ConvertArrowToArgument(IArrowArray array, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.Interfaces)] Type targetType)
    {
        if (targetType == typeof(IArrowArray) || typeof(IArrowArray).IsAssignableFrom(targetType))
        {
            return array;
        }

        Type elementType = ClrTypeHelper.TryGetEnumerableElementType(targetType) ?? typeof(object);
        System.Array materializedArray = GetArrayReader(elementType)(array);

        if (targetType.IsArray ||
            targetType == typeof(IEnumerable<>) ||
            targetType.IsAssignableFrom(materializedArray.GetType()))
        {
            return materializedArray;
        }

        if (targetType.IsGenericType && targetType.GetGenericTypeDefinition() == typeof(List<>))
        {
            var listType = typeof(List<>).MakeGenericType(elementType);
            return Activator.CreateInstance(listType, materializedArray);
        }

        if (targetType.IsGenericType && targetType.GetGenericTypeDefinition() == typeof(HashSet<>))
        {
            var setType = typeof(HashSet<>).MakeGenericType(elementType);
            return Activator.CreateInstance(setType, materializedArray);
        }

        if (targetType.IsGenericType && targetType.GetGenericTypeDefinition() == typeof(IGrouping<,>))
        {
            var keyType = targetType.GetGenericArguments()[0];
            var groupingType = typeof(ArrowGrouping<,>).MakeGenericType(keyType, elementType);
            return Activator.CreateInstance(groupingType, materializedArray);
        }

        return materializedArray;
    }

    private sealed class ArrowGrouping<TKey, TElement>(IEnumerable<TElement> elements) : IGrouping<TKey, TElement>
    {
        // The callback gets the elements alone; a default here would pass for the key.
        public TKey Key => throw new NotSupportedException(
            "A method that takes a whole group cannot read its Key when the query calls it. Group by the key first and call the method on the result: .ToList().Select(g => Method(g)).");
        public IEnumerator<TElement> GetEnumerator() => elements.GetEnumerator();
        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => elements.GetEnumerator();
    }

    /// <summary>A result of one null: what the engine gets for the empty group it asks about to learn the output.</summary>
    private static IArrowArray NoGroup([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type outputType)
    {
        var buffer = ArrowColumnBufferFactory.Create(outputType, 1);
        buffer.Add(null);
        return buffer.BuildArray();
    }

    /// <summary>
    /// Adapts a single-parameter delegate (object? -> object?) into an Arrow group aggregation function.
    /// Receives an Arrow array representing group elements and returns a 1-element Arrow array containing the scalar result.
    /// With <paramref name="neverEmpty"/> (the input holds every element of the group, and a group has one at least), an
    /// empty input is the engine's call over no groups (a query of no rows), and the user's function is not called with it.
    /// </summary>
    public static Func<IArrowArray, IArrowArray> CreateGroupAggregationSingle(
        Func<object?, object?> userFunc,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.Interfaces)]
        Type inputArgType,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)]
        Type outputType,
        bool neverEmpty = false)
    {
        return inputArray =>
        {
            if (neverEmpty && inputArray.Length == 0)
                return NoGroup(outputType);
            object? arg = ConvertArrowToArgument(inputArray, inputArgType);
            object? result = userFunc(arg);
            if (result is IArrowArray arrowArr)
            {
                return arrowArr;
            }
            var buffer = ArrowColumnBufferFactory.Create(outputType, 1);
            buffer.Add(result);
            return buffer.BuildArray();
        };
    }

    /// <summary>
    /// Adapts a multi-parameter delegate (object?[] -> object?) into a multi-column Arrow group aggregation function.
    /// Receives Arrow arrays representing group elements for each column and returns a 1-element Arrow array containing the scalar result.
    /// </summary>
    /// With <paramref name="neverEmpty"/> (as in <see cref="CreateGroupAggregationSingle"/>, for every input), empty inputs
    /// are the engine's call over no groups.
    public static Func<IReadOnlyList<IArrowArray>, IArrowArray> CreateGroupAggregationMulti(
        Func<object?[], object?> userFunc,
        Type[] inputArgTypes,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)]
        Type outputType,
        bool neverEmpty = false)
    {
        int colCount = inputArgTypes.Length;
        return arrays =>
        {
            if (arrays.Count == 0)
                throw new ArgumentException("At least one input array is required for multi-column group aggregation UDF.", nameof(arrays));
            if (neverEmpty && arrays.All(static a => a.Length == 0))
                return NoGroup(outputType);

            var rowArgs = new object?[colCount];
            for (int c = 0; c < colCount; c++)
            {
                rowArgs[c] = ConvertArrowToArgument(arrays[c], inputArgTypes[c]);
            }

            object? result = userFunc(rowArgs);
            if (result is IArrowArray arrowArr)
            {
                return arrowArr;
            }
            var buffer = ArrowColumnBufferFactory.Create(outputType, 1);
            buffer.Add(result);
            return buffer.BuildArray();
        };
    }
}
