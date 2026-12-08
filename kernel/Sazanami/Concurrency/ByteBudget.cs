namespace Kaminari.Sazanami.Concurrency;

/// <summary>
/// The bytes several pieces of work may hold at once (pages read ahead of the columns decoding them, say), counted as
/// they are taken and given back: a hint for whoever adds more, not a wait. One that finds no room left does the work
/// itself, later, instead of queuing it. Never below zero, never more than <see cref="Max"/> plus the last amount let
/// in (that amount comes in whole whenever there is room at all, so a piece larger than the budget still goes ahead
/// when nothing else is held).
/// </summary>
internal sealed class ByteBudget(long max)
{
    private long _held, _peak;

    public long Max => max;

    /// <summary>The bytes held now.</summary>
    public long Held => Volatile.Read(ref _held);

    /// <summary>The most bytes held at once (for tests).</summary>
    public long Peak => Volatile.Read(ref _peak);

    /// <summary>Whether more may be taken now (a hint: another thread may take the room first).</summary>
    public bool HasRoom => Volatile.Read(ref _held) < max;

    /// <summary>Counts <paramref name="bytes"/> in (whether or not there is room: the caller checked <see cref="HasRoom"/>).</summary>
    public void Take(long bytes)
    {
        long now = Interlocked.Add(ref _held, bytes);
        long seen;
        while (now > (seen = Volatile.Read(ref _peak)) && Interlocked.CompareExchange(ref _peak, now, seen) != seen) { }
    }

    /// <summary>Gives back <paramref name="bytes"/> taken before.</summary>
    public void Give(long bytes) => Interlocked.Add(ref _held, -bytes);
}
