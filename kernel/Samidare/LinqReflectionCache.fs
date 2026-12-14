namespace Kaminari.Samidare

open System
open System.Collections
open System.Collections.Generic
open System.Collections.Concurrent
open System.Linq
open System.Linq.Expressions
open System.Reflection
open Kaminari.Sazanami.Marshalling

/// Global reflection cache for LINQ / Enumerable / Queryable methods and managed delegate factories.
[<AbstractClass; Sealed>]
type LinqReflectionCache private () =
    static let enumerableMethods =
        typeof<Enumerable>.GetMethods(BindingFlags.Public ||| BindingFlags.Static)

    static let queryableMethods =
        typeof<Queryable>.GetMethods(BindingFlags.Public ||| BindingFlags.Static)

    static let queryProviderExecuteGenericMethod =
        typeof<IQueryProvider>.GetMethods()
        |> Array.find (fun m -> m.Name = "Execute" && m.IsGenericMethod)

    static let queryProviderExecuteCache =
        ConcurrentDictionary<Type, MethodInfo>()

    static let enumerableGenericCache =
        ConcurrentDictionary<string * int * string, MethodInfo>()

    // Separate from enumerableGenericCache: Enumerable and Queryable share method names and arities
    // (e.g. Count, Where), so a shared key space would return the wrong declaring type.
    static let queryableGenericCache =
        ConcurrentDictionary<string * int * string, MethodInfo>()

    static let aggOverload1Cache =
        ConcurrentDictionary<Type, Func<IEnumerable, Delegate, obj>>()

    static let aggOverload2Cache =
        ConcurrentDictionary<Type * Type, Func<IEnumerable, obj, Delegate, obj>>()

    static let aggOverload3Cache =
        ConcurrentDictionary<Type * Type * Type, Func<IEnumerable, obj, Delegate, Delegate, obj>>()

    static let composedPredicateCache =
        ConcurrentDictionary<struct (Type * Type), Func<Func<obj, obj>, Delegate, Delegate>>()

    /// Resolves and caches Enumerable methods for in-memory fallbacks
    static member GetEnumerableMethod(name: string, paramCount: int, typeArgs: Type array) : MethodInfo =
        let key =
            sprintf "%s_%d_%s" name paramCount (String.Join(",", typeArgs |> Array.map (fun t -> t.FullName)))

        enumerableGenericCache.GetOrAdd(
            (name, paramCount, key),
            fun _ ->
                let methodDef =
                    enumerableMethods
                    |> Array.find (fun m ->
                        m.Name = name
                        && m.GetParameters().Length = paramCount
                        && m.GetGenericArguments().Length = typeArgs.Length)

                methodDef.MakeGenericMethod(typeArgs)
        )

    /// Resolves and caches Queryable methods for in-memory fallbacks
    static member GetQueryableMethod(name: string, paramCount: int, typeArgs: Type array) : MethodInfo =
        let key =
            sprintf "%s_%d_%s" name paramCount (String.Join(",", typeArgs |> Array.map (fun t -> t.FullName)))

        queryableGenericCache.GetOrAdd(
            (name, paramCount, key),
            fun _ ->
                let methodDef =
                    queryableMethods
                    |> Array.find (fun m ->
                        m.Name = name
                        && m.GetParameters().Length = paramCount
                        && m.GetGenericArguments().Length = typeArgs.Length)

                methodDef.MakeGenericMethod(typeArgs)
        )

    /// Resolves and caches IQueryProvider.Execute<TResult> MethodInfo
    static member GetQueryProviderExecuteMethod(resultType: Type) : MethodInfo =
        queryProviderExecuteCache.GetOrAdd(resultType, fun t -> queryProviderExecuteGenericMethod.MakeGenericMethod t)

    /// Resolves a compiled invoker for Enumerable.Aggregate(source, func)
    static member GetAggregateInvoker(elemType: Type) : Func<IEnumerable, Delegate, obj> =
        aggOverload1Cache.GetOrAdd(
            elemType,
            fun t ->
                let methodInfo = LinqReflectionCache.GetEnumerableMethod("Aggregate", 2, [| t |])
                let srcParam = Expression.Parameter(typeof<IEnumerable>, "src")
                let delParam = Expression.Parameter(typeof<Delegate>, "del")

                let castSrc = Expression.Convert(srcParam, typedefof<seq<_>>.MakeGenericType(t))
                let funcType = typedefof<Func<_, _, _>>.MakeGenericType(t, t, t)
                let castDel = Expression.Convert(delParam, funcType)

                let callExpr = Expression.Call(null, methodInfo, castSrc, castDel)
                let boxResult = Expression.Convert(callExpr, typeof<obj>)

                Expression.Lambda<Func<IEnumerable, Delegate, obj>>(boxResult, srcParam, delParam).Compile()
        )

    /// Resolves a compiled invoker for Enumerable.Aggregate(source, seed, func)
    static member GetAggregateWithSeedInvoker(elemType: Type, accumType: Type) : Func<IEnumerable, obj, Delegate, obj> =
        aggOverload2Cache.GetOrAdd(
            (elemType, accumType),
            fun (tElem, tAcc) ->
                let methodInfo = LinqReflectionCache.GetEnumerableMethod("Aggregate", 3, [| tElem; tAcc |])
                let srcParam = Expression.Parameter(typeof<IEnumerable>, "src")
                let seedParam = Expression.Parameter(typeof<obj>, "seed")
                let delParam = Expression.Parameter(typeof<Delegate>, "del")

                let castSrc = Expression.Convert(srcParam, typedefof<seq<_>>.MakeGenericType(tElem))
                let castSeed = Expression.Convert(seedParam, tAcc)
                let funcType = typedefof<Func<_, _, _>>.MakeGenericType(tAcc, tElem, tAcc)
                let castDel = Expression.Convert(delParam, funcType)

                let callExpr = Expression.Call(null, methodInfo, castSrc, castSeed, castDel)
                let boxResult = Expression.Convert(callExpr, typeof<obj>)

                Expression
                    .Lambda<Func<IEnumerable, obj, Delegate, obj>>(boxResult, srcParam, seedParam, delParam)
                    .Compile()
        )

    /// Resolves a compiled invoker for Enumerable.Aggregate(source, seed, func, resultSelector)
    static member GetAggregateWithResultSelectorInvoker
        (elemType: Type, accumType: Type, resultType: Type)
        : Func<IEnumerable, obj, Delegate, Delegate, obj> =
        aggOverload3Cache.GetOrAdd(
            (elemType, accumType, resultType),
            fun (tElem, tAcc, tRes) ->
                let methodInfo = LinqReflectionCache.GetEnumerableMethod("Aggregate", 4, [| tElem; tAcc; tRes |])
                let srcParam = Expression.Parameter(typeof<IEnumerable>, "src")
                let seedParam = Expression.Parameter(typeof<obj>, "seed")
                let funcParam = Expression.Parameter(typeof<Delegate>, "func")
                let resSelParam = Expression.Parameter(typeof<Delegate>, "resSel")

                let castSrc = Expression.Convert(srcParam, typedefof<seq<_>>.MakeGenericType(tElem))
                let castSeed = Expression.Convert(seedParam, tAcc)
                let funcType = typedefof<Func<_, _, _>>.MakeGenericType(tAcc, tElem, tAcc)
                let castFunc = Expression.Convert(funcParam, funcType)
                let resSelType = typedefof<Func<_, _>>.MakeGenericType(tAcc, tRes)
                let castResSel = Expression.Convert(resSelParam, resSelType)

                let callExpr = Expression.Call(null, methodInfo, castSrc, castSeed, castFunc, castResSel)
                let boxResult = Expression.Convert(callExpr, typeof<obj>)

                Expression
                    .Lambda<Func<IEnumerable, obj, Delegate, Delegate, obj>>(
                        boxResult,
                        srcParam,
                        seedParam,
                        funcParam,
                        resSelParam
                    )
                    .Compile()
        )

    /// Composes a client projection (Func<obj, obj>) and a compiled predicate (Delegate)
    /// into a strongly-typed Func<TSource, bool> that can be passed directly to IDataFrameMaterializer.
    static member CreateComposedPredicate
        (sourceType: Type, projFunc: Func<obj, obj>, predDelegate: Delegate, predArgType: Type)
        : Delegate =
        let factory =
            composedPredicateCache.GetOrAdd(
                struct (sourceType, predArgType),
                Func<struct (Type * Type), Func<Func<obj, obj>, Delegate, Delegate>>(fun (struct (tSrc, predArgType)) ->
                    let projParam = Expression.Parameter(typeof<Func<obj, obj>>, "proj")
                    let predParam = Expression.Parameter(typeof<Delegate>, "pred")

                    let srcParam = Expression.Parameter(tSrc, "src")
                    let boxedSrc = Expression.Convert(srcParam, typeof<obj>)
                    let projInvoke = Expression.Invoke(projParam, boxedSrc)

                    let targetPredType = typedefof<Func<_, _>>.MakeGenericType(predArgType, typeof<bool>)
                    let typedPred = Expression.Convert(predParam, targetPredType)
                    let castProjected = Expression.Convert(projInvoke, predArgType)
                    let predCall = Expression.Invoke(typedPred, castProjected)

                    let innerLambdaType = typedefof<Func<_, _>>.MakeGenericType(tSrc, typeof<bool>)
                    let innerLambda = Expression.Lambda(innerLambdaType, predCall, srcParam)

                    Expression
                        .Lambda<Func<Func<obj, obj>, Delegate, Delegate>>(
                            Expression.Convert(innerLambda, typeof<Delegate>),
                            projParam,
                            predParam
                        )
                        .Compile())
            )

        factory.Invoke(projFunc, predDelegate)

    /// Creates the standard "empty/null" representation for a type,
    /// properly handling Reference Types, Nullable<T>, FSharpOption<'T>, and FSharpValueOption<'T>.
    static member GetEmptyOptionalValue(t: Type) : obj =
        if not (ClrTypeHelper.AcceptsNull t) then
            null
        else
            let struct (_, kind) = ClrTypeHelper.GetOptionalInfo t

            match kind with
            | OptionalKind.FSharpOption -> null
            | OptionalKind.FSharpValueOption -> Activator.CreateInstance(t)
            | OptionalKind.Nullable
            | _ -> null
