namespace Kaminari.Sazanami.Concurrency;

/// <summary>
/// The threads the decodes of one read share (a dataset's files read side by side, say): at most <see cref="Threads"/>
/// at work at once, counted by <see cref="Work"/>, and one queue of decodes forked across the files, taken in the
/// read's order: each forked by the number of the unit it decodes (<see cref="WorkGroup.Fork(Action, long)"/>), the
/// helpers and the threads waiting for theirs do the first unit's first (the work on few units at once, their data in
/// cache, the unit the consumer waits for done first, whatever the order the units' reads ended in). Owned by the
/// read; the readers it drives only use it.
/// </summary>
internal sealed class DecodeThreads(int threads)
{
    private WorkGroup? _decodes;
    private int _decoding, _peakDecoding, _helping, _peakHelping;

    /// <summary>The threads decoding at once.</summary>
    public int Threads { get; } = Math.Max(1, threads);

    /// <summary>The threads busy: the decodes running (and whatever else the read counts in).</summary>
    public WorkBudget Work { get; } = new(Math.Max(1, threads));

    /// <summary>
    /// Blocking: the decodes forked by every reader of the read, one queue ordered by unit, run by helpers of the pool
    /// while <see cref="Work"/> has a thread for them and by the threads that wait for them, the first unit's first.
    /// </summary>
    public WorkGroup Decodes => LazyInitializer.EnsureInitialized(ref _decodes, () => new WorkGroup(Work, ordered: true)); // readers open on several threads

    /// <summary>The most decodes running at once: units decoding their columns in turn, or columns of a unit side by side (for tests).</summary>
    public int PeakDecoding => Volatile.Read(ref _peakDecoding);

    /// <summary>
    /// The most decodes running at once on helpers of <see cref="Decodes"/> (each holding a thread of <see cref="Work"/>,
    /// so at most <see cref="Threads"/>); the others ran on threads that joined them (for tests).
    /// </summary>
    public int PeakHelperDecoding => Volatile.Read(ref _peakHelping);

    /// <summary>A decode starts on a thread (counted for <see cref="PeakDecoding"/> and <see cref="PeakHelperDecoding"/>).</summary>
    public void DecodeStarts()
    {
        Raise(ref _peakDecoding, Interlocked.Increment(ref _decoding));
        if (_decodes?.OnHelper == true) Raise(ref _peakHelping, Interlocked.Increment(ref _helping));

        static void Raise(ref int peak, int now)
        {
            int seen;
            while (now > (seen = Volatile.Read(ref peak)) && Interlocked.CompareExchange(ref peak, now, seen) != seen) { }
        }
    }

    /// <summary>That decode is done (on the thread it started on).</summary>
    public void DecodeEnds()
    {
        Interlocked.Decrement(ref _decoding);
        if (_decodes?.OnHelper == true) Interlocked.Decrement(ref _helping);
    }
}
