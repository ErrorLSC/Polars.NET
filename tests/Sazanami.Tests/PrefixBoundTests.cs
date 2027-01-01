using Kaminari.Sazanami.Kernels;

namespace Sazanami.Tests;

/// <summary><see cref="PrefixBound"/>: the least bytes above every string with a prefix.</summary>
public class PrefixBoundTests
{
    [Theory]
    [InlineData("0102", "0103")]
    [InlineData("01FF", "02")]
    [InlineData("01FFFF", "02")]
    [InlineData("FF00FF", "FF01")]
    [InlineData("FFFF", null)]
    [InlineData("", null)]
    public void The_last_byte_that_can_rise_rises_and_those_after_it_go(string prefix, string? bound)
    {
        byte[] bytes = Convert.FromHexString(prefix);
        Assert.Equal(bound, PrefixBound.Above(bytes) is { } above ? Convert.ToHexString(above) : null);
        Span<byte> into = stackalloc byte[bytes.Length];
        int length = PrefixBound.Above(bytes, into);
        Assert.Equal(bound, length < 0 ? null : Convert.ToHexString(into[..length]));
    }
}
