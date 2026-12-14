// The LINQ provider builds generic code at run time (groups and rows of element types known only then): its public
// entry points carry RequiresDynamicCode / RequiresUnreferencedCode, so the analyzer's warnings inside it are silenced
// here.
#pragma warning disable IL2026, IL2060, IL2067, IL2070, IL2072, IL2075, IL2080, IL2087, IL2090, IL2091, IL3050, IL3051

using System.Collections;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Microsoft.FSharp.Collections;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Linq.Backend;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Core.Linq.Execution;

/// <summary>
/// Turning a collected native plan into the query's elements: packing join scopes before lowering, then materializing
/// rows, groups, chunks or AggregateBy pairs and applying the client residual.
/// </summary>
internal static class RowMaterialization
{
    /// <summary>Applies eager row shuffling (sample_frac = 1.0, without replacement) to a DataFrame.</summary>
    public static DataFrameHandle ApplyShuffle(DataFrameHandle df) =>
        PolarsWrapper.SampleFrac(df, PolarsWrapper.SeriesNew("", [1.0]), false, true, null);

    /// <summary>Collects the native plan, shuffling the rows when the pipeline asks for it.</summary>
    public static DataFrameHandle Collect(LazyFrameHandle nativeLf, FSharpList<LinqStage> stages)
    {
        var collected = PolarsWrapper.LazyCollect(nativeLf, PlEngine.Auto);
        return stages.Any(s => s.IsShuffle) ? ApplyShuffle(collected) : collected;
    }

    /// <summary>
    /// The type the rows of the native plan are materialized as, for a query of elements <paramref name="targetType"/>:
    /// the grouped element when the query yields groups, the source of AggregateBy, the element of Chunk's arrays,
    /// otherwise the query's element type.
    /// </summary>
    public static Type MaterializedRowType(Type targetType, FSharpList<LinqStage> stages)
    {
        // The groups are those of the last stage, which the plan's rows are to be grouped by.
        if (QueryCompiler.IsGroupingType(targetType))
        {
            return stages.Last() switch
            {
                LinqStage.GroupByKey k => k.Item.Parameters[0].Type,
                LinqStage.GroupByWithResult k => k.Item1.Parameters[0].Type,
                LinqStage.GroupJoin => JoinedPairType(targetType),
                _ => targetType,
            };
        }
        foreach (var stage in stages)
        {
            switch (stage)
            {
                case LinqStage.AggregateBy a: return a.keySelector.Parameters[0].Type;
                case LinqStage.Chunk when targetType.IsArray: return targetType.GetElementType()!;
            }
        }
        return targetType;
    }

    /// <summary>
    /// The rows of a GroupJoin whose groups are the result: an outer row, an inner one (or null) and the outer row's number.
    /// </summary>
    private static Type JoinedPairType(Type groupingType)
    {
        var types = groupingType.GetGenericArguments();
        var inner = types[1].IsValueType && Nullable.GetUnderlyingType(types[1]) is null ? typeof(Nullable<>).MakeGenericType(types[1]) : types[1];
        return typeof(ValueTuple<,,>).MakeGenericType(types[0], inner, typeof(int));
    }

    /// <summary>
    /// Packs the entities of the join scopes still in effect over the plan's rows into struct columns, so the rows
    /// materialize as their element type; escalates to LINQ-to-Objects when an entity has no columns.
    /// </summary>
    public static CompiledLogicalQuery ForMaterialization(Type targetType, FSharpList<LinqStage> stages, CompiledLogicalQuery compiled)
    {
        if (compiled.RowShape.IsEmpty) return compiled;
        return QueryCompiler.PackRow(compiled.RowShape, compiled.Plan, MaterializedRowType(targetType, stages)) switch
        {
            RowPacking.Packed packed => new CompiledLogicalQuery(packed.Item, compiled.Sources, compiled.Residual, RowShape.Empty, compiled.RowsMayBeMissing),
            { IsUnresolvable: true } => new CompiledLogicalQuery(compiled.Plan, compiled.Sources, ClientResidual.LinqToObjects, compiled.RowShape, compiled.RowsMayBeMissing),
            _ => compiled,
        };
    }

    /// <summary>Materializes flat native rows and applies the residual row operations in pipeline order.</summary>
    public static IEnumerable<T> MaterializeFlatRows<T>(IDataFrameMaterializer materializer, DataFrameHandle df, ClientResidual residual)
    {
        if (residual is ClientResidual.RowOps rowOps)
        {
            var rows = MaterializerInvokers.GetMaterializerInvoker(ClientResidualOps.rowType(rowOps.Ops)).Invoke(materializer, df);
            return ClientResidualOps.apply(rowOps.Ops, rows).Cast<T>();
        }
        return materializer.Materialize<T>(df);
    }

    /// <summary>Materializes a collected frame as the query's elements: groups, chunks, AggregateBy pairs, or rows.</summary>
    public static IEnumerable<T> Materialize<T>(IDataFrameMaterializer materializer, FSharpList<LinqStage> stages, ClientResidual residual, DataFrameHandle df)
    {
        var targetType = typeof(T);
        bool isGrouping = QueryCompiler.IsGroupingType(targetType);
        if (residual is ClientResidual.RowOps && !isGrouping) return MaterializeFlatRows<T>(materializer, df, residual);

        // Case 1: GroupBy & GroupJoin materialization (produces IEnumerable<IGrouping<TKey, TElement>>)
        if (isGrouping) return MaterializeGroups<T>(materializer, stages, df);

        // Case 2: Chunk slicing via stack-based cursor
        if (targetType.IsArray && stages.OfType<LinqStage.Chunk>().FirstOrDefault() is { } chunk)
            return MaterializerInvokers.GetMaterializerChunkInvoker(targetType.GetElementType()!).Invoke(materializer, df, chunk.size).Cast<T>();

        // Case 3: AggregateBy (produces IEnumerable<KeyValuePair<TKey, TAccum>>)
        if (stages.OfType<LinqStage.AggregateBy>().FirstOrDefault() is { } aggregateBy)
        {
            var genericArgs = targetType.GetGenericArguments();
            var (keyType, accumType) = (genericArgs[0], genericArgs[1]);
            var sourceElemType = aggregateBy.keySelector.Parameters[0].Type;
            var compiledKey = aggregateBy.keySelector.Compile();
            var compiledFunc = aggregateBy.func.Compile();
            IEnumerable result;
            if (aggregateBy.seedFactoryOpt.OrNull() is { } seedLambda)
            {
                result = MaterializerInvokers.GetMaterializerAggByFactoryInvoker(sourceElemType, keyType, accumType)
                    .Invoke(materializer, df, compiledKey, seedLambda.Compile(), compiledFunc, null!);
            }
            else
            {
                if (!QueryCompiler.TryEvaluate(aggregateBy.seedExpr, out var seed))
                    throw new InvalidOperationException("Failed to evaluate static seed for AggregateBy.");
                result = MaterializerInvokers.GetMaterializerAggBySeedInvoker(sourceElemType, keyType, accumType)
                    .Invoke(materializer, df, compiledKey, seed, compiledFunc, null!);
            }
            return result.Cast<T>();
        }

        // Case 4: Flat row materialization (standard records, anonymous types, DTOs)
        if (PolarsWrapper.DataFrameHeight(df) == 0L && stages.OfType<LinqStage.DefaultIfEmpty>().FirstOrDefault() is { } defaultIfEmpty)
        {
            T defaultItem = default!;
            if (defaultIfEmpty.defaultValExprOpt.OrNull() is { } defaultExpr && QueryCompiler.TryEvaluate(defaultExpr, out var value) && value is not null)
                defaultItem = (T)value;
            return [defaultItem];
        }
        return MaterializeFlatRows<T>(materializer, df, residual);
    }

    /// <summary>Groups the rows of the plan, which ends at the stage that makes the groups (the last one).</summary>
    private static IEnumerable<T> MaterializeGroups<T>(IDataFrameMaterializer materializer, FSharpList<LinqStage> stages, DataFrameHandle df)
    {
        var genericArgs = typeof(T).GetGenericArguments();
        var (keyType, elemType) = (genericArgs[0], genericArgs[1]);
        return stages.Last() switch
        {
            LinqStage.GroupByKey k => GroupBy(k.Item, null),
            LinqStage.GroupByWithResult r => GroupBy(r.Item1, r.Item2),
            LinqStage.GroupJoin => GroupsOfPairs(),
            var other => throw new InvalidOperationException($"The stage {other} makes no groups."),
        };

        IEnumerable<T> GroupBy(LambdaExpression key, LambdaExpression? element)
        {
            var rowType = key.Parameters[0].Type;
            var rows = MaterializerInvokers.GetMaterializerInvoker(rowType).Invoke(materializer, df);
            return (IEnumerable<T>)(element is null
                ? LinqReflectionCache.GetEnumerableMethod("GroupBy", 2, [rowType, keyType]).Invoke(null, [rows, key.Compile()])
                : LinqReflectionCache.GetEnumerableMethod("GroupBy", 3, [rowType, keyType, elemType]).Invoke(null, [rows, key.Compile(), element.Compile()]))!;
        }

        // A left join keeps the order of the outer rows: the pairs of one are next to each other.
        IEnumerable<T> GroupsOfPairs()
        {
            var ctor = typeof(MaterializedGrouping<,>).MakeGenericType(keyType, elemType).GetConstructors()[0];
            var toArray = LinqReflectionCache.GetEnumerableMethod("ToArray", 1, [elemType]);
            var cast = LinqReflectionCache.GetEnumerableMethod("Cast", 1, [elemType]);
            List<T> groups = [];
            List<object> members = [];
            (object Outer, int Number)? current = null;
            foreach (ITuple pair in MaterializerInvokers.GetMaterializerInvoker(JoinedPairType(typeof(T))).Invoke(materializer, df))
            {
                int number = (int)pair[2]!;
                if (current?.Number != number) Close();
                current = (pair[0]!, number);
                if (pair[1] is { } inner) members.Add(inner);
            }
            Close();
            return groups;

            void Close()
            {
                if (current is not { } row) return;
                groups.Add((T)ctor.Invoke([row.Outer, toArray.Invoke(null, [cast.Invoke(null, [members])])]));
                members = [];
            }
        }
    }
}
