using System.Buffers.Binary;
using System.Security.Cryptography;

namespace Kaminari.Sazanami.Identifiers;

/// <summary>
/// UUID version 7 (RFC 9562 §5.7): the Unix time in milliseconds (48 bits, big-endian), then random bits, with the
/// version and variant set. .NET 9 has <c>Guid.CreateVersion7</c>; the libraries target .NET 8.
/// </summary>
internal static class Uuid7
{
    /// <summary>A new UUIDv7 for the current time.</summary>
    public static Guid New() => At(DateTimeOffset.UtcNow);

    /// <summary>A new UUIDv7 for <paramref name="time"/> (random bits fresh).</summary>
    public static Guid At(DateTimeOffset time)
    {
        long ms = time.ToUnixTimeMilliseconds();
        ArgumentOutOfRangeException.ThrowIfNegative(ms, nameof(time));
        Span<byte> bytes = stackalloc byte[16];
        RandomNumberGenerator.Fill(bytes);
        for (int i = 0; i < 6; i++) bytes[i] = (byte)(ms >> (8 * (5 - i)));
        bytes[6] = (byte)((bytes[6] & 0x0F) | 0x70); // version 7
        bytes[8] = (byte)((bytes[8] & 0x3F) | 0x80); // variant 10
        return new Guid(bytes, bigEndian: true);
    }

    /// <summary>The bits of a stamp that divide a millisecond: a million parts, more than are made in one.</summary>
    private const int PartBits = 20;

    private static long s_last;

    /// <summary>
    /// The first of <paramref name="count"/> stamps, one behind another, each greater than every one given before in this process: the time in milliseconds and <see cref="PartBits"/> bits of its
    /// fraction (RFC 9562 §6.2, method 3). Where more are asked for than time passes they run ahead of it.
    /// </summary>
    public static long Reserve(int count)
    {
        (long milliseconds, long ticks) = Math.DivRem((DateTime.UtcNow - DateTime.UnixEpoch).Ticks, TimeSpan.TicksPerMillisecond);
        long now = milliseconds << PartBits | (ticks << PartBits) / TimeSpan.TicksPerMillisecond;
        while (true)
        {
            long last = Volatile.Read(ref s_last), first = Math.Max(now, last + 1);
            if (Interlocked.CompareExchange(ref s_last, first + count - 1, last) == last) return first;
        }
    }

    /// <summary>Makes a UUIDv7 of 16 random bytes: those of <paramref name="stamp"/> (<see cref="Reserve"/>) in their first ten, which order it, with the version and the variant.</summary>
    public static void Stamp(long stamp, Span<byte> uuid)
    {
        int part = (int)(stamp & (1 << PartBits) - 1);
        BinaryPrimitives.WriteUInt64BigEndian(uuid, (ulong)(stamp >> PartBits) << 16 | 0x7000 | (uint)part >> 8);
        uuid[8] = (byte)(0x80 | part >> 2 & 0x3F);
        uuid[9] = (byte)(part << 6 | uuid[9] & 0x3F);
    }

    /// <summary>The time a UUIDv7 (16 bytes, big end first) was made at, in microseconds from 1970 on; false for another version, and for a time beyond the year 9999.</summary>
    public static bool TryTime(ReadOnlySpan<byte> uuid, out long micros)
    {
        ulong first = BinaryPrimitives.ReadUInt64BigEndian(uuid);
        micros = (long)(first >> 16) * 1000;
        return (first >> 12 & 0xF) == 7 && micros <= 253_402_300_799_999_000;
    }
}
