using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Files.IO;

/// <summary>
/// What is opened once per key and kept (the store, client or file system of each bucket a table's files lie in),
/// disposed with this. A value is opened outside the lock: opening may ask the store where its bucket is (an S3 region
/// lookup), which holds up no other key. Two first uses of one key may both open it: the first kept is used, the other
/// disposed. Thread-safe.
/// </summary>
/// <param name="open">Opens the value of a key, asynchronously or (false) on the calling thread.</param>
/// <param name="dispose">Disposes a value no longer kept (by default, the value when it is <see cref="IDisposable"/>).</param>
internal sealed class OpenedOnce<T>(Func<string, bool, CancellationToken, ValueTask<T>> open, Action<T>? dispose = null) : IDisposable
{
    private readonly object _lock = new();
    private readonly Dictionary<string, T> _opened = new(StringComparer.Ordinal);
    private bool _disposed;

    /// <param name="open">Opens the value of a key on the calling thread.</param>
    /// <param name="dispose">Disposes a value no longer kept (by default, the value when it is <see cref="IDisposable"/>).</param>
    public OpenedOnce(Func<string, T> open, Action<T>? dispose = null)
        : this((key, _, _) => ValueTask.FromResult(open(key)), dispose)
    {
    }

    /// <summary>The value of <paramref name="key"/>, opened when first asked for.</summary>
    /// <exception cref="ObjectDisposedException">This was disposed.</exception>
    public async ValueTask<T> GetAsync(string key, bool async, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_opened.TryGetValue(key, out T? known)) return known;
        }
        T opened = await open(key, async, cancellationToken).ConfigureAwait(false);
        T? kept;
        bool keep;
        lock (_lock)
        {
            keep = !_disposed;
            if (!keep) kept = default;
            else if (!_opened.TryGetValue(key, out kept)) _opened[key] = kept = opened;
        }
        if (!keep || !EqualityComparer<T>.Default.Equals(kept, opened)) Dispose(opened);
        return keep ? kept! : throw new ObjectDisposedException(nameof(OpenedOnce<T>));
    }

    /// <summary>The value of <paramref name="key"/>, opened on the calling thread when first asked for.</summary>
    /// <exception cref="ObjectDisposedException">This was disposed.</exception>
    public T Get(string key) => DualMode.Sync(GetAsync(key, async: false, default));

    /// <summary>Disposes every value kept (all of them: their failures are thrown together); later uses throw.</summary>
    public void Dispose()
    {
        T[] values;
        lock (_lock)
        {
            if (_disposed) return;
            _disposed = true;
            values = [.. _opened.Values];
            _opened.Clear();
        }
        List<Exception> errors = [];
        foreach (T value in values)
        {
            try
            {
                Dispose(value);
            }
            catch (Exception e)
            {
                errors.Add(e);
            }
        }
        if (errors.Count > 0) throw new AggregateException(errors);
    }

    private void Dispose(T value)
    {
        if (dispose is not null) dispose(value);
        else (value as IDisposable)?.Dispose();
    }
}
