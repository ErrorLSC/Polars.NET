using System.Net;
using Kaminari.Sazanami.Network;

namespace Kaminari.Seseragi.Lakehouse.Storage.Http;

/// <summary>
/// Sends requests to object stores, asynchronously or on the calling thread, over one connection pool shared by every
/// store, retrying what can be retried (see <see cref="HttpSender"/>). No time limit applies to a single request
/// (uploads of large files take as long as they take); connecting is limited to five minutes.
/// </summary>
internal static class HttpTransport
{
    // One pair of clients (stores, and instance metadata services) per set of connection options, for the whole
    // process: stores are opened per table operation, connections are pooled per client.
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, (HttpClient Store, HttpClient Metadata)> Clients =
        new(StringComparer.Ordinal);

    private static (HttpClient Store, HttpClient Metadata) ClientsFor(HttpOptions options) =>
        Clients.GetOrAdd(options.Key, _ => (
            new HttpClient(options.Handler(TimeSpan.FromMinutes(5))) { Timeout = Timeout.InfiniteTimeSpan },
            // Instance metadata services answer at once or not at all (off the cloud nothing listens there): a short
            // connect timeout gives quick feedback.
            new HttpClient(options.Handler(TimeSpan.FromSeconds(1))) { Timeout = Timeout.InfiniteTimeSpan }));

    /// <summary>Runs <paramref name="action"/> and counts the requests it sends on this flow (diagnostics and tests).</summary>
    internal static int CountRequests(Action action) => HttpSender.CountRequests(action);

    /// <summary>
    /// Sends the request <paramref name="build"/> makes (afresh for every attempt) and reads its whole answer, one
    /// implementation for both modes. Network failures and answers 408, 429 and 5xx but 501 are retried, as are answers
    /// <paramref name="alsoRetry"/> names; anything else is returned.
    /// </summary>
    /// <param name="build">Makes the request.</param>
    /// <param name="retry">Retry settings.</param>
    /// <param name="alsoRetry">Further answers to retry.</param>
    /// <param name="metadata">Whether it goes to an instance metadata service (connecting is limited to one second).</param>
    /// <param name="http">Connection options (proxy, certificate checks); null for the defaults.</param>
    /// <param name="async">Whether to run asynchronously (false: on the calling thread, complete when it returns).</param>
    /// <param name="cancellationToken">Cancels the request.</param>
    public static async ValueTask<HttpAnswer> SendAsync(
        Func<HttpRequestMessage> build, RetrySettings retry, Func<HttpStatusCode, bool>? alsoRetry, bool metadata, HttpOptions? http,
        bool async, CancellationToken cancellationToken)
    {
        var (store, metadataClient) = ClientsFor(http ?? HttpOptions.Default);
        try
        {
            return await new HttpSender(metadata ? metadataClient : store, retry).SendAsync(build, alsoRetry, async, cancellationToken).ConfigureAwait(false);
        }
        catch (HttpRetriesExhaustedException e)
        {
            throw new StorageException(e.Message, inner: e.InnerException);
        }
    }

    /// <summary>
    /// Sends the request <paramref name="build"/> makes and hands the answer (its body not read) to
    /// <paramref name="read"/> with whether an earlier attempt was made and the mode to read in. Answers
    /// <paramref name="alsoRetry"/> names are retried too; an <see cref="IOException"/> <paramref name="read"/> throws (other
    /// than <see cref="HttpAnswerException"/>) counts as a network failure and sends the request again.
    /// </summary>
    public static async ValueTask<T> SendAsync<T>(
        Func<HttpRequestMessage> build, Func<HttpResponseMessage, bool, bool, CancellationToken, ValueTask<T>> read, RetrySettings retry,
        Func<HttpStatusCode, bool>? alsoRetry, HttpOptions? http, bool async, CancellationToken cancellationToken)
    {
        var (store, _) = ClientsFor(http ?? HttpOptions.Default);
        try
        {
            return await new HttpSender(store, retry).SendAsync(build, read, alsoRetry, async, cancellationToken).ConfigureAwait(false);
        }
        catch (HttpRetriesExhaustedException e)
        {
            throw new StorageException(e.Message, inner: e.InnerException);
        }
    }
}
