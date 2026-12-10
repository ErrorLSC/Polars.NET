namespace Kaminari.Sazanami.Concurrency;

/// <summary>
/// Threads of their own, not the thread pool's, for work that may block a long while on something other than the pool:
/// a producer reading a pipe ahead of its consumer, a native writer waiting while its output pushes back, a call into
/// the engine an asynchronous caller awaits. A blocking caller may wait for such work: it always has a thread at it.
/// The threads are reused: one that finishes its work waits a while for the next before it ends, so starting work costs
/// a hand-over rather than the creation of a thread (made per operation, the creation and end of a thread slowed the
/// pool's work around it measurably: about 1 ms each beside an Arrow IPC read's parallel decompression).
/// </summary>
/// <remarks>
/// The work runs in the caller's execution context (its <see cref="AsyncLocal{T}"/> values), as
/// <c>Task.Factory.StartNew</c> would run it. Its task completes on the pool, never on the dedicated thread: an awaiting
/// caller's continuation does not hold it.
/// </remarks>
internal static class DedicatedThreads
{
    /// <summary>How long a thread without work waits for more before it ends.</summary>
    private static readonly TimeSpan IdleFor = TimeSpan.FromSeconds(10);

    private static readonly object _lock = new();
    private static readonly List<Worker> _idle = [];
    private static int _created;

    /// <summary>The threads made so far (tests).</summary>
    internal static int Created => Volatile.Read(ref _created);

    /// <summary>Runs <paramref name="body"/> on a thread of its own (an idle one, else a new one); the task tells when it ends and how.</summary>
    public static Task Run(Action body)
    {
        ArgumentNullException.ThrowIfNull(body);
        return Run(() =>
        {
            body();
            return true;
        });
    }

    /// <inheritdoc cref="Run(Action)"/>
    public static Task<T> Run<T>(Func<T> body)
    {
        ArgumentNullException.ThrowIfNull(body);
        var job = new Job<T>(body, ExecutionContext.Capture());
        Start(job);
        return job.Task;
    }

    private static void Start(Job job)
    {
        Worker? worker = null;
        lock (_lock)
        {
            if (_idle.Count > 0)
            {
                worker = _idle[^1];
                _idle.RemoveAt(_idle.Count - 1);
            }
        }
        if (worker is not null)
        {
            worker.Hand(job);
            return;
        }
        Interlocked.Increment(ref _created);
        new Worker(job).Start();
    }

    private abstract class Job
    {
        public abstract void Execute();
    }

    private sealed class Job<T>(Func<T> body, ExecutionContext? context) : Job
    {
        private readonly TaskCompletionSource<T> _done = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<T> Task => _done.Task;

        public override void Execute()
        {
            if (context is null) Invoke();
            else ExecutionContext.Run(context, static job => ((Job<T>)job!).Invoke(), this);
        }

        private void Invoke()
        {
            try
            {
                _done.TrySetResult(body());
            }
            catch (Exception e)
            {
                _done.TrySetException(e);
            }
        }
    }

    private sealed class Worker(Job first)
    {
        private readonly SemaphoreSlim _handed = new(0);
        private Job? _next = first;

        public void Start() => new Thread(Loop) { IsBackground = true, Name = "Sazanami dedicated" }.Start();

        public void Hand(Job job)
        {
            Volatile.Write(ref _next, job);
            _handed.Release();
        }

        private void Loop()
        {
            while (true)
            {
                Interlocked.Exchange(ref _next, null)!.Execute();
                lock (_lock) _idle.Add(this);
                if (_handed.Wait(IdleFor)) continue;
                lock (_lock)
                {
                    // Still idle: it ends. Taken meanwhile: its work is being handed over.
                    if (_idle.Remove(this)) return;
                }
                _handed.Wait();
            }
        }
    }
}
