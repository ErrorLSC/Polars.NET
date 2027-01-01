# Kaminari.Sazanami.Network

HTTP for the kernel's object stores and catalogs: sending with retries, answers read into native memory, a gate
that bounds the requests in flight, and URLs percent-encoded. Every entry point works in both modes, blocking and asynchronous (`DualMode`).
Look here before writing a retry loop, a backoff or a request limiter of your own.

## Which one to use

| You need | Use |
|---|---|
| A request sent with retries, its answer's body read whole into native memory | `HttpSender.Send` / `SendAsync` → `HttpAnswer` |
| A request sent with retries, its answer read by your own code (a body streamed) | `HttpSender.Send<T>` / `SendAsync<T>` with a `read` function |
| How failed requests are retried | `RetrySettings` (`Default`) |
| The waits of one request's retries, outside `HttpSender` | `Backoff` (`CanRetry`, `Wait` / `WaitAsync`) |
| The wait before a whole operation is tried again (a commit that lost to another writer) | `Backoff.Doubling` |
| An answer's body read whole into native memory | `HttpSender.ReadBody` / `ReadBodyAsync`; with its status and headers, `BufferAsync` |
| A failure the answer decided, never to be retried | `HttpAnswerException` (or `FileNotFoundException`) |
| At most a number of requests at once, let in by order | `RequestGate` (`Enter` / `EnterAsync` → `Lease`) |
| A URL path or query value percent-encoded (strict, as `Uri.EscapeDataString`, `/` or `=` kept on request; returned as it is when nothing needs it); a query string of pairs, or added to a URL; a path quoted as `java.net.URI` quotes one (Spark's Delta log paths) | `PercentEncoding` (`Encode`, `Query`, `AppendQuery`, `JavaUriPath`) |
| The `Uri` of a URL encoded already, sent exactly as written | `PercentEncoding.AsWritten` |
| The number of requests a piece of code sends (diagnostics, tests) | `HttpSender.CountRequests` / `CountRequestsAsync` |

## HttpSender

`HttpSender(client, retry)` sends over an `HttpClient` with `RetrySettings`.

* **Retried**: network failures (a failed read of the body included) and answers 408, 429 and 5xx but 501, plus the
  answers `alsoRetry` names. `retryOnly`, when given, replaces that list: for a request whose failure has another way
  out than sending it again.
* **Never retried**: a cancellation by the caller (other cancellations, such as a connect timeout, are), and an
  `HttpAnswerException` or `FileNotFoundException` thrown while reading an answer.
* **The request is built afresh for each attempt** (`build`), and a `read` function must start afresh each time.
* **When the retries run out**, an answer is returned whatever its status; a network failure becomes an
  `HttpRetriesExhaustedException` (`Retries`), the last failure its inner exception.
* A `Retry-After` header makes the wait longer, up to `RetrySettings.MaxBackoff`. Blocking calls block on their waits;
  asynchronous calls wait on timers.
* No time limit applies to a single request here (an upload takes as long as it takes): the client's handler sets the
  connect timeout.

## HttpAnswer

The status, headers and body of an answer, the body in a `NativeBufferWriter` (none for a HEAD or an empty body).

* `Body` is valid until the answer is disposed; **dispose it** to give the memory back. `TakeBody()` hands the body
  over: the answer then no longer frees it.
* `IsSuccess`, `Header(name)`, and `Retried`: whether an earlier attempt was made (a "precondition failed" may then
  answer our own write).

## RetrySettings

`RetrySettings(MaxRetries, Budget, InitialBackoff, MaxBackoff)` retries up to `MaxRetries` times while `Budget` has not
run out, waiting a random time between `InitialBackoff` and twice the previous wait, never more than `MaxBackoff`. The
budget limits the retrying, not a single request: a long upload is not cut off by it. `RetrySettings.Default` is the
setting used when none is given.

## RequestGate

`RequestGate(capacity)` lets at most `capacity` requests in at once; those waiting are let in by `order` (lowest first,
then first come). A reader that consumes its sources in order gives each request its source's position, so the source
it waits for is served before those it reads ahead.

* **`EnterAsync(order)`** waits asynchronously; a token cancelled already gives a cancelled wait, never a throw.
* **`Enter(order)`** blocks this thread, waiting only for a request another thread is making to end, never for a pool
  worker.
* **`EnterAsync(order, async, cancellationToken)`** is either one, by mode.
* The `Lease` gives the place back when disposed: dispose it once. `Inside` and `PeakInside` are for tests.
