namespace Kaminari.Sazanami.Data.Udf;

using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Linq.Expressions;
using System.Reflection;
using Apache.Arrow;
using Kaminari.Sazanami.Concurrency;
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
            // others: it is that value in every row, and in none of no rows.
            int length = 1;
            for (int c = 0; c < arrays.Count; c++)
            {
                if (arrays[c].Length != 1) { length = arrays[c].Length; break; }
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
        return AsArgument(GetArrayReader(elementType)(array), targetType, elementType);
    }

    /// <summary>Elements read into an array, as an instance of the target sequence type (see <see cref="ConvertArrowToArgument"/>).</summary>
    private static object? AsArgument(System.Array materializedArray, Type targetType, Type elementType)
    {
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
    /// A user's method over the elements of a group, as the engine may call it: <see cref="PerGroup"/> with one group's
    /// elements at a time, or <see cref="OverLists"/> with a batch of groups, each a row of a list column (one call for
    /// many groups, one result for each row; no row, no call), on as many threads as given at most (the engine's).
    /// <see cref="OverLists"/> is null where the method takes or gives Arrow arrays itself.
    /// </summary>
    public sealed class GroupAggregation<TInput>(Func<TInput, IArrowArray> perGroup, Func<TInput, int, IArrowArray>? overLists)
    {
        public Func<TInput, IArrowArray> PerGroup { get; } = perGroup;
        public Func<TInput, int, IArrowArray>? OverLists { get; } = overLists;
    }

    private static bool IsArrow(Type type) => typeof(IArrowArray).IsAssignableFrom(type);

    /// <summary>
    /// The elements of a batch of groups, each a row of a list column; <see cref="Group"/> gives a group's as the argument
    /// type. A group is read from a slice of the list's child (whose offsets are positions in it), except where groups
    /// are small (a slice for each costs more than reading the child once: 1M rows in 100,000 groups 47 ms against 37)
    /// or the elements are structs (Apache.Arrow slices a struct's fields with it, a trap for readers that add the offset
    /// themselves; ArrowReader reads them right, kept apart as a precaution): then the batch's part of the child is read
    /// whole, once for the batch, and each group copied out of it.
    /// </summary>
    private sealed class GroupElements
    {
        private readonly IArrowArray _lists;
        private readonly ArrayData _child;
        private readonly System.Array? _all;
        private readonly int _first;
        private readonly Type _argType, _elementType;

        /// <summary>Elements of a group, on average, below which the groups of a batch are small.</summary>
        private const int SmallGroup = 64;

        public GroupElements(IArrowArray lists, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.Interfaces)] Type argType)
        {
            _lists = lists;
            _argType = argType;
            _elementType = ClrTypeHelper.TryGetEnumerableElementType(argType) ?? typeof(object);
            _child = lists switch
            {
                ListArray or LargeListArray => lists.Data.Children[0],
                _ => throw new ArgumentException($"A group's elements come as a list column, not {lists.Data.DataType.Name}.", nameof(lists)),
            };
            // The batch's elements, which may be a part of the child (a list column sliced).
            int end = 0;
            if (lists.Length > 0)
            {
                _first = Range(0).Start;
                end = Range(lists.Length - 1).End;
            }
            Count = end - _first;
            if (_child.DataType is Apache.Arrow.Types.StructType || Count < SmallGroup * (long)lists.Length)
                _all = GetArrayReader(_elementType)(ArrowArrayFactory.BuildArray(_child.Slice(_first, end - _first)));
        }

        /// <summary>How many elements the batch's groups hold in all.</summary>
        public long Count { get; }

        private (int Start, int End) Range(int row) => _lists switch
        {
            ListArray l => (l.ValueOffsets[row], l.ValueOffsets[row + 1]),
            LargeListArray l => (checked((int)l.ValueOffsets[row]), checked((int)l.ValueOffsets[row + 1])),
            _ => throw new UnreachableException(),
        };

        public object? Group(int row)
        {
            var (start, end) = Range(row);
            System.Array part;
            if (_all is null)
            {
                part = GetArrayReader(_elementType)(ArrowArrayFactory.BuildArray(_child.Slice(start, end - start)));
            }
            else
            {
                part = System.Array.CreateInstance(_elementType, end - start);
                System.Array.Copy(_all, start - _first, part, 0, end - start);
            }
            return AsArgument(part, _argType, _elementType);
        }
    }

    /// <summary>Elements, or groups, a part of a batch holds at most: a method's cost may be in the elements it reads or in
    /// each call. Parts are many and small, taken by the threads as they come free (100,000 rows in 1,000 groups, a method
    /// of 235 us a call: group by group on the engine's threads 19.8 ms, in 15 parts of 64 groups 26; 100 groups in 6 parts
    /// 4.35 against 3.85).</summary>
    private const long ElementsPerPart = 1 << 16, GroupsPerPart = 16;

    /// <summary>
    /// The results of a batch of groups in one array. The groups are computed in parts side by side on at most
    /// <paramref name="threads"/> threads (the engine's), as the engine calls the method on its threads group by group.
    /// </summary>
    private static IArrowArray Results(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type outputType, int rows, long elements, int threads, Func<int, object?> compute)
    {
        var results = new object?[rows];
        // At least four parts a thread where there are groups enough: a few groups of a costly method keep every thread busy.
        long wanted = Math.Max(Math.Max(elements / ElementsPerPart, rows / GroupsPerPart), 4L * threads);
        int parts = (int)Math.Clamp(wanted, 1, Math.Max(1, rows));
        if (parts == 1 || threads <= 1)
        {
            for (int row = 0; row < rows; row++)
                results[row] = compute(row);
        }
        else
        {
            WorkGroup.For(0, parts, Math.Min(threads, parts), part =>
            {
                for (int row = (int)((long)rows * part / parts), end = (int)((long)rows * (part + 1) / parts); row < end; row++)
                    results[row] = compute(row);
            });
        }
        var buffer = ArrowColumnBufferFactory.Create(outputType, rows);
        foreach (var result in results)
            buffer.Add(result);
        return buffer.BuildArray();
    }

    /// <summary>
    /// <see cref="CreateGroupAggregationSingle"/> as a <see cref="GroupAggregation{TInput}"/>: also over a batch of
    /// groups, each a row of a list column of their elements, with the results built into one array.
    /// </summary>
    public static GroupAggregation<IArrowArray> CreateGroupAggregation(
        Func<object?, object?> userFunc,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.Interfaces)]
        Type inputArgType,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)]
        Type outputType,
        bool neverEmpty)
    {
        if (IsArrow(inputArgType) || IsArrow(outputType))
            return new(CreateGroupAggregationSingle(userFunc, inputArgType, outputType, neverEmpty), null);
        return new(CreateGroupAggregationSingle(userFunc, inputArgType, outputType, neverEmpty), (lists, threads) =>
        {
            var elements = new GroupElements(lists, inputArgType);
            return Results(outputType, lists.Length, elements.Count, threads, row => userFunc(elements.Group(row)));
        });
    }

    /// <summary><see cref="CreateGroupAggregationMulti"/> as a <see cref="GroupAggregation{TInput}"/> (see the overload of one argument).</summary>
    public static GroupAggregation<IReadOnlyList<IArrowArray>> CreateGroupAggregation(
        Func<object?[], object?> userFunc,
        Type[] inputArgTypes,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)]
        Type outputType,
        bool neverEmpty)
    {
        if (inputArgTypes.Any(IsArrow) || IsArrow(outputType))
            return new(CreateGroupAggregationMulti(userFunc, inputArgTypes, outputType, neverEmpty), null);
        return new(CreateGroupAggregationMulti(userFunc, inputArgTypes, outputType, neverEmpty), (lists, threads) =>
        {
            GroupElements[] columns = [.. lists.Select((list, c) => new GroupElements(list, inputArgTypes[c]))];
            return Results(outputType, lists[0].Length, columns.Sum(static c => c.Count), threads, row =>
            {
                var args = new object?[columns.Length];
                for (int c = 0; c < args.Length; c++)
                    args[c] = columns[c].Group(row);
                return userFunc(args);
            });
        });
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
