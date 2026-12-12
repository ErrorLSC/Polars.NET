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
}
