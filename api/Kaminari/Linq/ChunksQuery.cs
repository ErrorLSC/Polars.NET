using System.Collections;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;
using Kaminari.Samidare;

namespace Kaminari.Linq;

/// <summary>A query whose elements are chunks (<c>Chunk(size)</c>): the engine gives the rows, and each <paramref name="size"/> of them are handed on as an array as they are read.</summary>
internal sealed class ChunksQuery<TElement>(IBoundQuery rows, int size) : IBoundQuery
{
    public void EnsureRuns() => rows.EnsureRuns();

    public async ValueTask<IEnumerable> ElementsAsync(bool async, CancellationToken cancellationToken) =>
        await ListAsync<TElement[]>(async, cancellationToken).ConfigureAwait(false);

    public IEnumerator<TAs> Elements<TAs>()
    {
        // (Compiled and refused here, not as the first chunk is asked for.)
        return Chunks(rows.Elements<TElement>(), size);

        static IEnumerator<TAs> Chunks(IEnumerator<TElement> rows, int size)
        {
            using (rows)
            {
                List<TElement> chunk = [];
                while (rows.MoveNext())
                {
                    chunk.Add(rows.Current);
                    if (chunk.Count == size) yield return Taken<TAs>(chunk);
                }
                if (chunk.Count > 0) yield return Taken<TAs>(chunk);
            }
        }
    }

    public async IAsyncEnumerable<TAs> ElementsAsync<TAs>([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        List<TElement> chunk = [];
        await foreach (TElement row in rows.ElementsAsync<TElement>(cancellationToken).ConfigureAwait(false))
        {
            chunk.Add(row);
            if (chunk.Count == size) yield return Taken<TAs>(chunk);
        }
        if (chunk.Count > 0) yield return Taken<TAs>(chunk);
    }

    public async ValueTask<List<TAs>> ListAsync<TAs>(bool async, CancellationToken cancellationToken) =>
        [.. (await rows.ListAsync<TElement>(async, cancellationToken).ConfigureAwait(false)).Chunk(size).Select(static chunk => (TAs)(object)chunk)];

    // The rows of a chunk, which the next one starts without.
    private static TAs Taken<TAs>(List<TElement> chunk)
    {
        TElement[] taken = [.. chunk];
        chunk.Clear();
        return (TAs)(object)taken;
    }
}

internal static class ChunksQuery
{
    /// <summary>The query <paramref name="expression"/> run as one of chunks; null where its last step is no <c>Chunk</c>.</summary>
    /// <exception cref="ArgumentOutOfRangeException">The size of a chunk is below 1.</exception>
    public static IBoundQuery? TryCreate(QueryProvider provider, Expression expression)
    {
        if (expression is not MethodCallExpression { Method: { Name: nameof(Queryable.Chunk) } method, Arguments: [var source, var given] } || method.DeclaringType != typeof(Queryable)
            || PartialEvaluator.tryEvaluate(given)?.Value is not int size)
            return null;
        ArgumentOutOfRangeException.ThrowIfLessThan(size, 1, nameof(size));
        return (IBoundQuery)Activator.CreateInstance(
            typeof(ChunksQuery<>).MakeGenericType(method.GetGenericArguments()), BindingFlags.Instance | BindingFlags.Public | BindingFlags.DoNotWrapExceptions, null, [provider.CreateQuery(source), size], null)!;
    }
}
