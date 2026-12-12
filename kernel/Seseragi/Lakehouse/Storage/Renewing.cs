using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Lakehouse.Storage;

/// <summary>
/// The renewal rule of credentials that expire (vended storage credentials, a catalog's OAuth2 token): a value is
/// fetched when first needed, and again once less than a margin of its life is left (half its life, at most five
/// minutes). When fetching fails while the value held is still valid, that one is used until it expires, and fetching
/// is tried again at most once a second. A value without an expiry is kept until it is dropped. Thread-safe: one
/// asynchronous fetch at a time, which those arriving meanwhile await.
/// </summary>
/// <param name="fetch">Fetches a fresh value, asynchronously or (false) on the calling thread.</param>
/// <param name="expiresOf">When a value stops working; null when it does not expire.</param>
/// <param name="clock">The current time (tests move it).</param>
internal sealed class Renewing<T>(Func<bool, CancellationToken, ValueTask<T>> fetch, Func<T, DateTimeOffset?> expiresOf, Func<DateTimeOffset> clock)
    where T : class
{
    private static readonly TimeSpan MaxMargin = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan RetryAfterFailure = TimeSpan.FromSeconds(1);

    private readonly object _lock = new();
    private readonly SemaphoreSlim _renewing = new(1, 1); // one asynchronous renewal at a time
    private T? _current;
    private DateTimeOffset _renewAt;

    /// <summary>Takes a value fetched elsewhere when it lasts longer than the one held (or none is held).</summary>
    public void Offer(T value)
    {
        lock (_lock)
        {
            if (_current is null || Later(expiresOf(value), expiresOf(_current))) Accept(value, clock());
        }
    }

    /// <summary>The value held (due for renewal or not), or null.</summary>
    public T? Held
    {
        get
        {
            lock (_lock) return _current;
        }
    }

    /// <summary>Drops the value held (the service refused it): the next use fetches one.</summary>
    public void Drop()
    {
        lock (_lock) _current = null;
    }

    /// <summary>The value to use now, fetched on the calling thread when due.</summary>
    /// <param name="renewAt">When it is due for renewal; null when it never expires.</param>
    public T Current(out DateTimeOffset? renewAt)
    {
        lock (_lock)
        {
            DateTimeOffset now = clock();
            if (_current is null || now >= _renewAt)
            {
                try
                {
                    Accept(DualMode.Sync(fetch(false, CancellationToken.None)), now);
                }
                catch (Exception) when (_current is { } held && expiresOf(held) is { } expires && expires > now)
                {
                    // Still valid: keep it until it expires, and do not ask the failing source at every request.
                    _renewAt = Min(now + RetryAfterFailure, expires);
                }
            }
            renewAt = expiresOf(_current!) is null ? null : _renewAt;
            return _current!;
        }
    }

    /// <summary>
    /// <see cref="Current"/>, asynchronously: a renewal due is awaited (one at a time; those arriving meanwhile take its
    /// result) without holding a thread.
    /// </summary>
    public async ValueTask<T> CurrentAsync(CancellationToken cancellationToken)
    {
        if (Fresh(out T? held)) return held!;
        await _renewing.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (Fresh(out held)) return held!;
            DateTimeOffset now = clock();
            try
            {
                T fresh = await fetch(true, cancellationToken).ConfigureAwait(false);
                lock (_lock)
                {
                    Accept(fresh, now);
                    return _current!;
                }
            }
            catch (Exception) when (!cancellationToken.IsCancellationRequested && StillValid(now) is { } valid)
            {
                return valid;
            }
        }
        finally
        {
            _renewing.Release();
        }
    }

    /// <summary>Whether the value held needs no renewal now (asking does not fetch).</summary>
    public bool Fresh(out T? current)
    {
        lock (_lock)
        {
            current = _current;
            return _current is not null && clock() < _renewAt;
        }
    }

    /// <summary>After a failed renewal: the value held when it still works (asked for again at most once a second), else null.</summary>
    private T? StillValid(DateTimeOffset now)
    {
        lock (_lock)
        {
            if (_current is null || expiresOf(_current) is not { } expires || expires <= now) return null;
            _renewAt = Min(now + RetryAfterFailure, expires);
            return _current;
        }
    }

    private void Accept(T value, DateTimeOffset now)
    {
        _current = value;
        if (expiresOf(value) is not { } expires)
        {
            _renewAt = DateTimeOffset.MaxValue;
            return;
        }
        TimeSpan life = expires - now;
        TimeSpan margin = life <= TimeSpan.Zero ? TimeSpan.Zero : TimeSpan.FromTicks(Math.Min(MaxMargin.Ticks, life.Ticks / 2));
        _renewAt = expires - margin;
    }

    private static bool Later(DateTimeOffset? a, DateTimeOffset? b) => a is null ? b is not null : b is not null && a > b;

    private static DateTimeOffset Min(DateTimeOffset a, DateTimeOffset b) => a < b ? a : b;
}
