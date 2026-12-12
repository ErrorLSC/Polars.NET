using Kaminari.Sazanami.Identifiers;

namespace Sazanami.Tests;

/// <summary><see cref="Uuid7"/> against .NET's own UUIDv7 (<c>Guid.CreateVersion7</c>) as the oracle.</summary>
public class Uuid7Tests
{
    [Fact]
    public void Version_variant_and_time_are_those_of_dotnets_uuid7()
    {
        var time = new DateTimeOffset(2026, 11, 29, 12, 34, 56, 789, TimeSpan.Zero);

        Guid ours = Uuid7.At(time), theirs = Guid.CreateVersion7(time);

        Assert.Equal((7, theirs.Version), (ours.Version, 7));
        // The RFC variant: the top two bits of byte 8 are 10 (Guid.Variant is the top four, the other two random).
        Assert.Equal(theirs.Variant & 0b1100, ours.Variant & 0b1100);
        Assert.Equal(0b1000, ours.Variant & 0b1100);
        Assert.Equal(theirs.ToString()[..13], ours.ToString()[..13]); // the 48 time bits (12 hex digits and a dash)
        Assert.Equal(36, ours.ToString().Length);
    }

    [Fact]
    public void Each_is_new()
    {
        HashSet<Guid> seen = [];
        for (int i = 0; i < 1000; i++) Assert.True(seen.Add(Uuid7.New()));
    }

    [Fact]
    public void A_time_before_1970_is_refused() =>
        Assert.Throws<ArgumentOutOfRangeException>(() => Uuid7.At(new DateTimeOffset(1969, 12, 31, 0, 0, 0, TimeSpan.Zero)));
}
