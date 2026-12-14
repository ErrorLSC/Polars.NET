using System.Diagnostics.CodeAnalysis;
using System.Runtime.InteropServices;
using Polars.NET.Core;
using Polars.NET.Core.Helpers;
using Kaminari.Sazanami.Data.Mapping;
using Kaminari.Sazanami.Marshalling;

namespace Polars.CSharp.Linq;

/// <summary>
/// Bridges Polars.NET.Core DataFrameHandle to the strongly-typed zero-allocation C# Row Cursor.
/// </summary>
internal sealed class CSharpRowCursorMaterializer(NullFolding folding) : IDataFrameMaterializer
{
    private static readonly CSharpRowCursorMaterializer RowsPresent = new(NullFolding.Nested);

    public static readonly CSharpRowCursorMaterializer Instance = new(NullFolding.All);

    public IDataFrameMaterializer WithRows(bool mayBeMissing) => mayBeMissing ? Instance : RowsPresent;

    public IEnumerable<T> Materialize<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(DataFrameHandle handle)
    {
        var df = new DataFrame(handle);

        // Return lazy, O(1) memory row stream
        return new PolarsRowEnumerable<T>(df, folding);
    }
    public T MaterializeScalar<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(DataFrameHandle handle)
    {
        var df = new DataFrame(handle);
        if (df.Height == 0 || df.Width == 0)
        {
            return default!;
        }

        // Retrieve scalar from row 0, column 0 without creating Arrow buffers
        return df.GetValue<T>(0L, df.ColumnNames[0])!;
    }
    public TAccum Aggregate<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource, TAccum>(
        DataFrameHandle handle,
        TAccum seed,
        Func<TAccum, TSource, TAccum> folder)
    {
        var df = new DataFrame(handle);
        using var enumerator = new DataFrameRowEnumerator<TSource>(df, folding);

        TAccum acc = seed;
        while (enumerator.MoveNext())
        {
            acc = folder(acc, enumerator.Current);
        }
        return acc;
    }
    public IEnumerable<KeyValuePair<TKey, TAccum>> AggregateBy<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource, TKey, TAccum>(
        DataFrameHandle handle,
        Func<TSource, TKey> keySelector,
        TAccum seed,
        Func<TAccum, TSource, TAccum> folder,
        IEqualityComparer<TKey>? comparer = null)
        where TKey : notnull
    {
        var df = new DataFrame(handle);
        var dict = new Dictionary<TKey, TAccum>(comparer);

        using var enumerator = new DataFrameRowEnumerator<TSource>(df, folding);
        while (enumerator.MoveNext())
        {
            TSource current = enumerator.Current;
            TKey key = keySelector(current);

            ref TAccum? valRef = ref CollectionsMarshal.GetValueRefOrAddDefault(dict, key, out bool exists);
            if (!exists)
            {
                valRef = folder(seed, current);
            }
            else
            {
                valRef = folder(valRef!, current);
            }
        }

        return dict;
    }
    /// <summary>
    /// Aggregates rows grouped by key using a zero-allocation stack row enumerator and a per-key seed factory.
    /// </summary>
    public IEnumerable<KeyValuePair<TKey, TAccum>> AggregateBy<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource, TKey, TAccum>(
        DataFrameHandle handle,
        Func<TSource, TKey> keySelector,
        Func<TKey, TAccum> seedSelector,
        Func<TAccum, TSource, TAccum> folder,
        IEqualityComparer<TKey>? comparer = null)
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(keySelector);
        ArgumentNullException.ThrowIfNull(seedSelector);
        ArgumentNullException.ThrowIfNull(folder);

        var df = new DataFrame(handle);
        var dict = new Dictionary<TKey, TAccum>(comparer);

        if (df.Height == 0)
        {
            return dict;
        }

        // Stream rows using zero-heap ref struct enumerator
        using var enumerator = new DataFrameRowEnumerator<TSource>(df, folding);
        while (enumerator.MoveNext())
        {
            TSource current = enumerator.Current;
            TKey key = keySelector(current);

            ref TAccum? valRef = ref CollectionsMarshal.GetValueRefOrAddDefault(dict, key, out bool exists);
            if (!exists)
            {
                // Key first seen: generate initial seed via factory, then fold the first row
                TAccum initialSeed = seedSelector(key);
                valRef = folder(initialSeed, current);
            }
            else
            {
                // Key already exists: fold with the existing accumulated value
                valRef = folder(valRef!, current);
            }
        }

        return dict;
    }
    /// <summary>
    /// Slices the DataFrame into chunks of the specified size using a zero-allocation stack row enumerator.
    /// </summary>
    public IEnumerable<T[]> Chunk<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(DataFrameHandle handle, int chunkSize)
    {
        if (chunkSize <= 0)
            throw new ArgumentOutOfRangeException(nameof(chunkSize), "Chunk size must be greater than zero.");

        DataFrame df = new(handle);
        long totalRows = df.Height;

        if (totalRows == 0)
            yield break;

        // Iterate chunk by chunk to avoid CS4007 (ref struct across yield boundary)
        for (long offset = 0; offset < totalRows; offset += chunkSize)
        {
            int currentBatchSize = (int)Math.Min(chunkSize, totalRows - offset);
            yield return ReadChunkBatch<T>(df, offset, currentBatchSize);
        }

    }
    public long Count<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, Func<TSource, bool>? predicate = null)
    {
        var df = new DataFrame(handle);
        long height = df.Height;

        if (predicate == null)
            return height;

        if (height == 0)
            return 0L;

        using var enumerator = new DataFrameRowEnumerator<TSource>(df, folding);
        long count = 0L;

        while (enumerator.MoveNext())
        {
            if (predicate(enumerator.Current))
                count++;
        }

        return count;
    }

    /// <summary>
    /// Reads a single chunk batch directly into an array in a dedicated stack frame without crossing yield boundaries.
    /// </summary>
    private T[] ReadChunkBatch<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(DataFrame df, long offset, int count)
    {
        var chunkArray = new T[count];

        // Slice the DataFrame for the current batch or initialize enumerator for this range
        using var batchDf = df.Slice(offset, (ulong)count);
        using var enumerator = new DataFrameRowEnumerator<T>(batchDf, folding);

        int idx = 0;
        while (enumerator.MoveNext() && idx < count)
        {
            chunkArray[idx++] = enumerator.Current;
        }

        return chunkArray;
    }
    public bool Any<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, Func<TSource, bool>? predicate = null)
    {
        var df = new DataFrame(handle);
        if (df.Height == 0)
            return false;

        using var enumerator = new DataFrameRowEnumerator<TSource>(df, folding);

        // Case 1: Any() without predicate - simply checks if there is at least one row
        if (predicate == null)
            return enumerator.MoveNext();

        // Case 2: Any(predicate) - short-circuit scan on stack
        while (enumerator.MoveNext())
        {
            if (predicate(enumerator.Current))
                return true;
        }

        return false;
    }
    public bool All<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, Func<TSource, bool> predicate)
    {
        ArgumentNullException.ThrowIfNull(predicate);

        var df = new DataFrame(handle);
        if (df.Height == 0)
            return true;

        using var enumerator = new DataFrameRowEnumerator<TSource>(df, folding);
        while (enumerator.MoveNext())
        {
            // Early exit if any row violates the predicate
            if (!predicate(enumerator.Current))
                return false;
        }

        return true;
    }
    public TSource First<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, Func<TSource, bool>? predicate = null)
    {
        var df = new DataFrame(handle);
        using var enumerator = new DataFrameRowEnumerator<TSource>(df, folding);

        if (predicate == null)
        {
            return enumerator.First();
        }

        while (enumerator.MoveNext())
        {
            if (predicate(enumerator.Current))
                return enumerator.Current;
        }

        throw new InvalidOperationException("Sequence contains no matching element.");
    }

    public TSource? FirstOrDefault<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, Func<TSource, bool>? predicate = null, TSource? defaultValue = default)
    {
        var df = new DataFrame(handle);
        using var enumerator = new DataFrameRowEnumerator<TSource>(df, folding);

        if (predicate == null)
        {
            return enumerator.FirstOrDefault(defaultValue);
        }

        while (enumerator.MoveNext())
        {
            if (predicate(enumerator.Current))
                return enumerator.Current;
        }

        return defaultValue;
    }
    public TSource Last<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, Func<TSource, bool>? predicate = null)
    {
        var df = new DataFrame(handle);

        using var enumerator = new DataFrameRowEnumerator<TSource>(df, folding);

        if (predicate == null)
        {
            return enumerator.Last();
        }

        bool found = false;
        TSource lastMatch = default!;

        while (enumerator.MoveNext())
        {
            if (predicate(enumerator.Current))
            {
                lastMatch = enumerator.Current;
                found = true;
            }
        }

        if (found)
            return lastMatch;

        throw new InvalidOperationException("Sequence contains no matching element.");
    }

    public TSource? LastOrDefault<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, Func<TSource, bool>? predicate = null, TSource? defaultValue = default)
    {
        var df = new DataFrame(handle);

        using var enumerator = new DataFrameRowEnumerator<TSource>(df, folding);

        if (predicate == null)
        {
            return enumerator.LastOrDefault(defaultValue);
        }

        bool found = false;
        TSource? lastMatch = defaultValue;

        while (enumerator.MoveNext())
        {
            if (predicate(enumerator.Current))
            {
                lastMatch = enumerator.Current;
                found = true;
            }
        }

        return found ? lastMatch : defaultValue;
    }
    public TSource Single<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, Func<TSource, bool>? predicate = null)
    {
        var df = new DataFrame(handle);
        long height = df.Height;

        if (predicate == null)
        {
            if (height == 0)
                throw new InvalidOperationException("Sequence contains no elements.");
            if (height > 1)
                throw new InvalidOperationException("Sequence contains more than one element.");

            using var enumerator = new DataFrameRowEnumerator<TSource>(df, folding);
            return enumerator.ElementAt(0);
        }

        if (height == 0)
            throw new InvalidOperationException("Sequence contains no matching element.");

        using var scanEnumerator = new DataFrameRowEnumerator<TSource>(df, folding);
        bool found = false;
        TSource match = default!;

        while (scanEnumerator.MoveNext())
        {
            if (predicate(scanEnumerator.Current))
            {
                if (found)
                    throw new InvalidOperationException("Sequence contains more than one matching element.");

                match = scanEnumerator.Current;
                found = true;
            }
        }

        if (found)
            return match;

        throw new InvalidOperationException("Sequence contains no matching element.");
    }

    public TSource? SingleOrDefault<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, Func<TSource, bool>? predicate = null, TSource? defaultValue = default)
    {
        var df = new DataFrame(handle);
        long height = df.Height;

        if (predicate == null)
        {
            if (height == 0)
                return defaultValue;
            if (height > 1)
                throw new InvalidOperationException("Sequence contains more than one element.");

            using var enumerator = new DataFrameRowEnumerator<TSource>(df, folding);
            return enumerator.ElementAt(0);
        }

        if (height == 0)
            return defaultValue;

        using var scanEnumerator = new DataFrameRowEnumerator<TSource>(df, folding);
        bool found = false;
        TSource? match = defaultValue;

        while (scanEnumerator.MoveNext())
        {
            if (predicate(scanEnumerator.Current))
            {
                if (found)
                    throw new InvalidOperationException("Sequence contains more than one matching element.");

                match = scanEnumerator.Current;
                found = true;
            }
        }

        return found ? match : defaultValue;
    }
    public TSource ElementAt<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, long index)
    {
        if (index < 0)
            throw new ArgumentOutOfRangeException(nameof(index), "Index was out of range.");

        var df = new DataFrame(handle);

        using var enumerator = new DataFrameRowEnumerator<TSource>(df, folding);
        return enumerator.ElementAt(index);
    }

    public TSource? ElementAtOrDefault<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, long index)
    {
        if (index < 0)
            return default;

        var df = new DataFrame(handle);

        using var enumerator = new DataFrameRowEnumerator<TSource>(df, folding);
        return enumerator.ElementAtOrDefault(index);
    }
    public bool Contains<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, TSource item, IEqualityComparer<TSource>? comparer = null)
    {
        var df = new DataFrame(handle);
        if (df.Height == 0)
            return false;

        var comp = comparer ?? EqualityComparer<TSource>.Default;
        using var enumerator = new DataFrameRowEnumerator<TSource>(df, folding);

        while (enumerator.MoveNext())
        {
            if (comp.Equals(enumerator.Current, item))
                return true;
        }

        return false;
    }
    public bool SequenceEqual<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle1, DataFrameHandle handle2, IEqualityComparer<TSource>? comparer = null)
    {
        var df1 = new DataFrame(handle1);
        var df2 = new DataFrame(handle2);

        if (df1.Height != df2.Height)
            return false;

        if (df1.Height == 0)
            return true;

        var comp = comparer ?? EqualityComparer<TSource>.Default;

        using var enum1 = new DataFrameRowEnumerator<TSource>(df1, folding);
        using var enum2 = new DataFrameRowEnumerator<TSource>(df2, folding);

        while (enum1.MoveNext() && enum2.MoveNext())
        {
            if (!comp.Equals(enum1.Current, enum2.Current))
                return false;
        }

        return true;
    }

    public bool SequenceEqual<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource>(DataFrameHandle handle, IEnumerable<TSource> second, IEqualityComparer<TSource>? comparer = null)
    {
        ArgumentNullException.ThrowIfNull(second);

        var df = new DataFrame(handle);
        var comp = comparer ?? EqualityComparer<TSource>.Default;

        if (second is ICollection<TSource> col && df.Height != col.Count)
            return false;
        if (second is IReadOnlyCollection<TSource> rCol && df.Height != rCol.Count)
            return false;

        using var enum1 = new DataFrameRowEnumerator<TSource>(df, folding);
        using var enum2 = second.GetEnumerator();

        while (enum1.MoveNext())
        {
            if (!enum2.MoveNext() || !comp.Equals(enum1.Current, enum2.Current))
                return false;
        }

        return !enum2.MoveNext();
    }
    private static TSource HandleEmptySequence<TSource>()
    {
        if (ClrTypeHelper.AcceptsNull(typeof(TSource)))
            return default!;

        throw new InvalidOperationException("Sequence contains no elements.");
    }

    public TSource MinBy<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource, TKey>(DataFrameHandle handle, Func<TSource, TKey> keySelector, IComparer<TKey>? comparer = null)
    {
        ArgumentNullException.ThrowIfNull(keySelector);
        var df = new DataFrame(handle);
        if (df.Height == 0)
            return HandleEmptySequence<TSource>();

        var comp = comparer ?? Comparer<TKey>.Default;
        using var enumerator = new DataFrameRowEnumerator<TSource>(df, folding);

        if (!enumerator.MoveNext())
            return HandleEmptySequence<TSource>();

        var minRow = enumerator.Current;
        var minKey = keySelector(minRow);

        while (enumerator.MoveNext())
        {
            var curRow = enumerator.Current;
            var curKey = keySelector(curRow);

            if (comp.Compare(curKey, minKey) < 0)
            {
                minKey = curKey;
                minRow = curRow;
            }
        }

        return minRow;
    }

    public TSource MaxBy<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource, TKey>(DataFrameHandle handle, Func<TSource, TKey> keySelector, IComparer<TKey>? comparer = null)
    {
        ArgumentNullException.ThrowIfNull(keySelector);
        var df = new DataFrame(handle);
        if (df.Height == 0)
            return HandleEmptySequence<TSource>();

        var comp = comparer ?? Comparer<TKey>.Default;
        using var enumerator = new DataFrameRowEnumerator<TSource>(df, folding);

        if (!enumerator.MoveNext())
            return HandleEmptySequence<TSource>();

        var maxRow = enumerator.Current;
        var maxKey = keySelector(maxRow);

        while (enumerator.MoveNext())
        {
            var curRow = enumerator.Current;
            var curKey = keySelector(curRow);

            if (comp.Compare(curKey, maxKey) > 0)
            {
                maxKey = curKey;
                maxRow = curRow;
            }
        }

        return maxRow;
    }
}
