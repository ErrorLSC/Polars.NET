using System.Net;
using System.Text;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Catalog;
using Kaminari.Seseragi.Lakehouse.Catalog.Http;

namespace Seseragi.Lakehouse.Tests;

/// <summary>
/// The catalog transport: what is retried (only what is safe to send again), how failures read, and that the request
/// goes out as given.
/// </summary>
public class CatalogTransportTests
{
    private const string Url = "http://catalog.test/api/things?x=1";

    private static readonly RetrySettings Fast = new(2, TimeSpan.FromSeconds(30), TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(2));

    /// <summary>
    /// Answers each attempt from a script (by its number, from 0), after <paramref name="delay"/> (cut short by a
    /// cancellation, as a real handler's wait is), and records what was sent.
    /// </summary>
    private sealed class ScriptHandler(Func<int, HttpResponseMessage> answer, TimeSpan delay = default) : HttpMessageHandler
    {
        private readonly Lock _gate = new();

        public List<(HttpRequestMessage Request, byte[] Body, bool Sync)> Seen { get; } = [];

        private int Record(HttpRequestMessage request, byte[] body, bool sync)
        {
            lock (_gate)
            {
                Seen.Add((request, body, sync));
                return Seen.Count - 1;
            }
        }

        protected override HttpResponseMessage Send(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            byte[] body = [];
            if (request.Content is not null)
            {
                using var buffer = new MemoryStream();
                request.Content.ReadAsStream(cancellationToken).CopyTo(buffer);
                body = buffer.ToArray();
            }
            int attempt = Record(request, body, sync: true);
            if (delay > TimeSpan.Zero && cancellationToken.WaitHandle.WaitOne(delay)) throw new OperationCanceledException(cancellationToken);
            return answer(attempt);
        }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            byte[] body = request.Content is null ? [] : await request.Content.ReadAsByteArrayAsync(cancellationToken);
            int attempt = Record(request, body, sync: false);
            if (delay > TimeSpan.Zero) await Task.Delay(delay, cancellationToken);
            return answer(attempt);
        }
    }

    private static HttpResponseMessage Answer(HttpStatusCode status, string body = "{}") =>
        new(status) { Content = new StringContent(body, Encoding.UTF8, "application/json") };

    private static (CatalogTransport Transport, ScriptHandler Handler) Make(Func<int, HttpResponseMessage> answer, ICatalogAuth? auth = null,
        TimeSpan? timeout = null, TimeSpan delay = default)
    {
        var handler = new ScriptHandler(answer, delay);
        var client = new HttpClient(handler);
        if (timeout is { } t) client.Timeout = t;
        return (new CatalogTransport(auth, client, Fast), handler);
    }

    private static HttpAnswer Send(CatalogTransport transport, HttpMethod method, bool async, ReadOnlyMemory<byte>? body = null, bool idempotent = false,
        IReadOnlyList<KeyValuePair<string, string>>? headers = null, string url = Url) =>
        transport.SendAsync(method, url, body, async, default, idempotent, headers).AsTask().GetAwaiter().GetResult();

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Reads_that_fail_on_the_server_are_sent_again(bool async)
    {
        var (transport, handler) = Make(n => n < 2 ? Answer(HttpStatusCode.ServiceUnavailable) : Answer(HttpStatusCode.OK, """{"ok":1}"""));

        using HttpAnswer answer = Send(transport, HttpMethod.Get, async);

        Assert.Equal(3, handler.Seen.Count);
        Assert.Equal("""{"ok":1}""", Encoding.UTF8.GetString(answer.Body));
        Assert.All(handler.Seen, s => Assert.Equal(!async, s.Sync));
    }

    [Theory]
    [InlineData("POST", false)]
    [InlineData("POST", true)]
    [InlineData("DELETE", false)]
    [InlineData("PATCH", true)]
    public void Writes_are_sent_once_whatever_the_answer(string method, bool async)
    {
        var (transport, handler) = Make(_ => Answer(HttpStatusCode.ServiceUnavailable, """{"error":"busy"}"""));

        var e = Assert.Throws<CatalogException>(() => Send(transport, new HttpMethod(method), async, "{}"u8.ToArray()));

        Assert.Single(handler.Seen);
        Assert.Equal(HttpStatusCode.ServiceUnavailable, e.StatusCode);
    }

    [Fact]
    public void A_head_is_a_read_and_sent_again()
    {
        var (transport, handler) = Make(n => n == 0 ? new HttpResponseMessage(HttpStatusCode.ServiceUnavailable) : new HttpResponseMessage(HttpStatusCode.NoContent));

        using HttpAnswer answer = Send(transport, HttpMethod.Head, async: false);

        Assert.Equal(2, handler.Seen.Count);
        Assert.Equal(HttpStatusCode.NoContent, answer.Status);
    }

    [Fact]
    public void A_write_the_server_deduplicates_is_sent_again()
    {
        var (transport, handler) = Make(n => n == 0 ? Answer(HttpStatusCode.BadGateway) : Answer(HttpStatusCode.OK));

        using HttpAnswer answer = Send(transport, HttpMethod.Post, async: false, "{}"u8.ToArray(), idempotent: true);

        Assert.Equal(2, handler.Seen.Count);
        Assert.Equal("{}", Encoding.UTF8.GetString(handler.Seen[1].Body)); // the same body, again
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_network_failure_retries_a_read_and_not_a_write(bool async)
    {
        var (reads, readHandler) = Make(n => n == 0 ? throw new HttpRequestException("connection reset") : Answer(HttpStatusCode.OK));
        using (Send(reads, HttpMethod.Get, async)) { }
        Assert.Equal(2, readHandler.Seen.Count);

        var (writes, writeHandler) = Make(_ => throw new HttpRequestException("connection reset"));
        var e = Assert.Throws<CatalogException>(() => Send(writes, HttpMethod.Post, async, "{}"u8.ToArray()));
        Assert.Single(writeHandler.Seen);
        Assert.Null(e.StatusCode); // no answer came
        Assert.Equal("POST /api/things failed: connection reset", e.Message);
        Assert.IsType<HttpRequestException>(e.InnerException);
    }

    [Fact]
    public void Reads_that_keep_failing_end_with_the_last_answer()
    {
        var (transport, handler) = Make(_ => Answer(HttpStatusCode.InternalServerError, """{"error":"down"}"""));

        var e = Assert.Throws<CatalogException>(() => Send(transport, HttpMethod.Get, async: false));

        Assert.Equal(3, handler.Seen.Count); // two retries
        Assert.Equal(HttpStatusCode.InternalServerError, e.StatusCode);
        Assert.Equal("""{"error":"down"}""", e.ResponseBody);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void An_error_answer_names_the_request_its_status_and_body(bool async)
    {
        var (transport, _) = Make(_ => Answer(HttpStatusCode.NotFound, """{"error_code":"TABLE_DOES_NOT_EXIST"}"""));

        var e = Assert.Throws<CatalogException>(() => Send(transport, HttpMethod.Get, async));

        Assert.Equal("""GET /api/things failed with status 404 (Not Found), response body: {"error_code":"TABLE_DOES_NOT_EXIST"}""", e.Message);
        Assert.Equal(HttpStatusCode.NotFound, e.StatusCode);
        Assert.Equal("""{"error_code":"TABLE_DOES_NOT_EXIST"}""", e.ResponseBody);
    }

    [Fact]
    public void A_long_error_body_is_cut()
    {
        string body = new('x', 5000);
        var (transport, _) = Make(_ => Answer(HttpStatusCode.BadRequest, body));

        var e = Assert.Throws<CatalogException>(() => Send(transport, HttpMethod.Get, async: false));

        Assert.Equal(new string('x', 4096) + "...", e.ResponseBody);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_request_without_an_answer_in_time_times_out(bool async)
    {
        var (transport, handler) = Make(_ => Answer(HttpStatusCode.OK), timeout: TimeSpan.FromMilliseconds(100), delay: TimeSpan.FromSeconds(10));

        var e = Assert.Throws<CatalogException>(() => Send(transport, HttpMethod.Post, async, "{}"u8.ToArray()));

        Assert.Equal("POST /api/things timed out.", e.Message);
        Assert.Null(e.StatusCode);
        Assert.IsAssignableFrom<OperationCanceledException>(e.InnerException);
        Assert.Single(handler.Seen); // a write: not sent again
    }

    [Fact]
    public async Task A_cancellation_by_the_caller_is_thrown_as_it_is()
    {
        var (transport, _) = Make(_ => Answer(HttpStatusCode.OK));
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            transport.SendAsync(HttpMethod.Get, Url, null, async: true, cancelled.Token).AsTask());
    }

    [Fact]
    public void The_request_goes_out_as_given()
    {
        var (transport, handler) = Make(_ => Answer(HttpStatusCode.OK), new BearerAuth("tok"));
        byte[] body = """{"name":"t","note":"ü"}"""u8.ToArray();

        using (Send(transport, HttpMethod.Post, async: false, body, headers: [new("X-Iceberg-Access-Delegation", "vended-credentials")])) { }

        var (request, sent, _) = Assert.Single(handler.Seen);
        Assert.Equal(body, sent);
        Assert.Equal("application/json; charset=utf-8", request.Content!.Headers.ContentType!.ToString());
        Assert.Equal("Bearer tok", request.Headers.Authorization!.ToString());
        Assert.Equal("application/json", request.Headers.Accept.ToString());
        Assert.Equal(CatalogTransport.UserAgent, request.Headers.UserAgent.ToString());
        Assert.Equal("vended-credentials", Assert.Single(request.Headers.GetValues("X-Iceberg-Access-Delegation")));
        Assert.Equal(Url, request.RequestUri!.ToString());
    }

    [Fact]
    public void Escapes_in_the_url_are_sent_as_written()
    {
        var (transport, handler) = Make(_ => Answer(HttpStatusCode.OK));

        const string url = "http://catalog.test/v1/namespaces/sales%2Eeu/tables/a%2Fb?parent=x%2Ey&k=%7E";
        using (Send(transport, HttpMethod.Get, async: false, url: url)) { }

        Assert.Equal("/v1/namespaces/sales%2Eeu/tables/a%2Fb?parent=x%2Ey&k=%7E", Assert.Single(handler.Seen).Request.RequestUri!.PathAndQuery);
    }

    [Fact]
    public void Without_auth_or_body_none_is_sent()
    {
        var (transport, handler) = Make(_ => Answer(HttpStatusCode.OK));

        using (Send(transport, HttpMethod.Get, async: false)) { }

        var (request, sent, _) = Assert.Single(handler.Seen);
        Assert.Null(request.Headers.Authorization);
        Assert.Null(request.Content);
        Assert.Empty(sent);
    }

    [Fact]
    public void Each_attempt_is_authorized_afresh_with_its_body()
    {
        var auth = new CountingAuth();
        var (transport, _) = Make(n => n == 0 ? Answer(HttpStatusCode.ServiceUnavailable) : Answer(HttpStatusCode.OK), auth);

        using (Send(transport, HttpMethod.Post, async: false, "{\"a\":1}"u8.ToArray(), idempotent: true)) { }

        Assert.Equal(["{\"a\":1}", "{\"a\":1}"], auth.Bodies);
    }

    private sealed class CountingAuth : ICatalogAuth
    {
        public List<string> Bodies { get; } = [];

        public void Authorize(HttpRequestMessage request, ReadOnlySpan<byte> body) => Bodies.Add(Encoding.UTF8.GetString(body));
    }
}
