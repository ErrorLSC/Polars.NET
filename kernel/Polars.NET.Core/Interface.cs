using System.Diagnostics.CodeAnalysis;
using Apache.Arrow;
using Apache.Arrow.Types;
using Polars.NET.Core.Enums;

namespace Polars.NET.Core;

public interface IPolarsDataFrame : IDisposable
{
    long Height { get; }
    RecordBatch ToArrow();
    IPolarsSchema Schema { get; }
    Apache.Arrow.Ipc.IArrowArrayStream ToArrowStream(ReadOnlySpan<int> columnIndices = default, ulong? seed = null);
    IPolarsDataFrame Slice(long offset, ulong length);
}

public interface IPolarsDataType : IDisposable
{
    IArrowType GetArrowType();

    /// <summary>
    /// The fixed category list of an Enum type, in category (physical index) order; null for any other type.
    /// </summary>
    string[]? GetEnumCategories();
}
public interface IPolarsLazyFrame : IDisposable
{
    IPolarsDataFrame Collect(PlEngine engine = PlEngine.Auto);
}

public interface IPolarsSqlContext : IDisposable
{
    void Register(string tableName, IPolarsDataFrame df);
    void Register(string tableName, IPolarsLazyFrame lf);
    IPolarsLazyFrame Execute(string sql);
}

public interface IPolarsSchema : IDisposable, IReadOnlyDictionary<string, IPolarsDataType>;

public interface IDataFrameMaterializer
{
    /// <summary>
    /// The materializer for a query whose rows may stand for missing elements, or may not: a row whose columns are all null
    /// is read as null in the former, as an object of nulls in the latter.
    /// </summary>
    IDataFrameMaterializer WithRows(bool mayBeMissing);
    IEnumerable<T> Materialize<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(DataFrameHandle handle);
    T MaterializeScalar<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(DataFrameHandle handle);
    TAccum Aggregate<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource, TAccum>(
        DataFrameHandle handle,
        TAccum seed,
        Func<TAccum, TSource, TAccum> folder);
    IEnumerable<KeyValuePair<TKey, TAccum>> AggregateBy<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource, TKey, TAccum>(
        DataFrameHandle handle,
        Func<TSource, TKey> keySelector,
        TAccum seed,
        Func<TAccum, TSource, TAccum> folder,
        IEqualityComparer<TKey>? comparer = null)
        where TKey : notnull;
    IEnumerable<KeyValuePair<TKey, TAccum>> AggregateBy<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource, TKey, TAccum>(
        DataFrameHandle handle,
        Func<TSource, TKey> keySelector,
        Func<TKey, TAccum> seedSelector,
        Func<TAccum, TSource, TAccum> folder,
        IEqualityComparer<TKey>? comparer = null)
        where TKey : notnull;
    IEnumerable<T[]> Chunk<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(DataFrameHandle handle, int chunkSize);
    bool Any<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, Func<TSource, bool>? predicate = null);
    bool All<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, Func<TSource, bool> predicate);
    TSource First<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, Func<TSource, bool>? predicate = null);
    TSource? FirstOrDefault<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, Func<TSource, bool>? predicate = null, TSource? defaultValue = default);
    TSource Last<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, Func<TSource, bool>? predicate = null);
    TSource? LastOrDefault<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, Func<TSource, bool>? predicate = null, TSource? defaultValue = default);
    long Count<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, Func<TSource, bool>? predicate = null);
    TSource Single<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, Func<TSource, bool>? predicate = null);
    TSource? SingleOrDefault<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, Func<TSource, bool>? predicate = null, TSource? defaultValue = default);
    TSource ElementAt<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, long index);
    TSource? ElementAtOrDefault<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, long index);
    bool Contains<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, TSource item, IEqualityComparer<TSource>? comparer = null);
    bool SequenceEqual<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle1, DataFrameHandle handle2, IEqualityComparer<TSource>? comparer = null);
    bool SequenceEqual<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, IEnumerable<TSource> second, IEqualityComparer<TSource>? comparer = null);
    TSource MinBy<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource, TKey>(DataFrameHandle handle, Func<TSource, TKey> keySelector, IComparer<TKey>? comparer = null);
    TSource MaxBy<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource, TKey>(DataFrameHandle handle, Func<TSource, TKey> keySelector, IComparer<TKey>? comparer = null);
}
