using System.Globalization;
using System.Numerics;
using System.Text;
using Kaminari.Sazanami.Text;

namespace Sazanami.Tests;

/// <summary><see cref="DecimalText.TryParse"/> against exact arithmetic on random texts, exponents and the 38-digit edge included.</summary>
public class DecimalTextTests
{
    [Fact]
    public void TryParse_agrees_with_exact_arithmetic()
    {
        var random = new Random(1211);
        for (int round = 0; round < 200_000; round++)
        {
            int precision = random.Next(1, 39), scale = random.Next(0, precision + 1);
            string text = RandomText(random);
            bool ok = DecimalText.TryParse(Encoding.ASCII.GetBytes(text), precision, scale, out Int128 value);
            BigInteger? expected = Reference(text, precision, scale);
            Assert.True(ok == expected is not null && (!ok || (BigInteger)value == expected), $"'{text}' at ({precision}, {scale}): {ok} {value}, expected {expected?.ToString() ?? "refused"}");
            // UTF-16 text reads as its UTF-8 does.
            Assert.Equal(ok, DecimalText.TryParse(text.AsSpan(), precision, scale, out Int128 fromChars));
            Assert.Equal(value, fromChars);
        }
    }

    [Fact]
    public void Precisions_past_38_read_38_digits_and_negative_ones_nothing()
    {
        // A table's metadata may declare decimal(39, 0) or worse: no value has more than 38 digits here.
        Assert.True(DecimalText.TryParse(new string('9', 38), 39, 0, out Int128 most));
        Assert.Equal(Int128.Parse(new string('9', 38), CultureInfo.InvariantCulture), most);
        Assert.False(DecimalText.TryParse("1" + new string('0', 38), 76, 0, out _));
        Assert.False(DecimalText.TryParse("1", -1, 0, out _));
        Assert.False(DecimalText.TryParse("0", -1, 0, out _));
    }

    [Fact]
    public void Utf16_text_is_read_as_ASCII_only()
    {
        Assert.True(DecimalText.TryParse("-12.5", 10, 2, out Int128 value));
        Assert.Equal(-1250, value);
        Assert.False(DecimalText.TryParse("１2.5", 10, 2, out _)); // a full-width digit
        Assert.False(DecimalText.TryParse("12.5\u00A0", 10, 2, out _));
        Assert.False(DecimalText.TryParse(" 12.5", 10, 2, out _));
        // Past the stack's 128 characters, in native memory.
        Assert.True(DecimalText.TryParse(new string('0', 300) + "12.50" + new string('0', 300), 10, 2, out Int128 padded));
        Assert.Equal(1250, padded);
        Assert.False(DecimalText.TryParse(new string('0', 300) + "１", 10, 2, out _));
    }

    [Theory]
    [InlineData("6.90641732e+38", 38, 0)] // 10^38 * 6.9: scaling past the limit used to wrap around
    [InlineData("005676886156857.0780870290088e+28", 38, 0)]
    [InlineData("99999999999999999999999999999999999999e1", 38, 0)]
    [InlineData("1e38", 38, 0)]
    public void Values_of_more_digits_than_the_precision_are_refused(string text, int precision, int scale) =>
        Assert.False(DecimalText.TryParse(Encoding.ASCII.GetBytes(text), precision, scale, out _));

    [Fact]
    public void The_largest_values_are_read()
    {
        // 38 digits and zeros after them: the zeros take no room.
        Assert.True(DecimalText.TryParse("22034035152574815890874606773890043989.000"u8, 38, 0, out Int128 zeros));
        Assert.Equal(Int128.Parse("22034035152574815890874606773890043989", CultureInfo.InvariantCulture), zeros);
        Assert.True(DecimalText.TryParse("1.0000000000000000000000000000000000000000"u8, 10, 2, out Int128 one));
        Assert.Equal(100, one);
        Assert.True(DecimalText.TryParse("12345678901234567890123456789012345678000e-3"u8, 38, 0, out Int128 shifted));
        Assert.Equal(Int128.Parse("12345678901234567890123456789012345678", CultureInfo.InvariantCulture), shifted);
        Assert.True(DecimalText.TryParse("9.9999999999999999999999999999999999999e37"u8, 38, 0, out Int128 most));
        Assert.Equal(Int128.Parse(new string('9', 38), CultureInfo.InvariantCulture), most);
        Assert.True(DecimalText.TryParse("-1.7e37"u8, 38, 0, out Int128 negative));
        Assert.Equal(-Int128.Parse("17" + new string('0', 36), CultureInfo.InvariantCulture), negative);
    }

    private static string RandomText(Random r)
    {
        var b = new StringBuilder();
        int sign = r.Next(5);
        if (sign == 0) b.Append('-');
        else if (sign == 1) b.Append('+');
        int whole = r.Next(5) == 0 ? 0 : r.Next(1, 42);
        for (int i = 0; i < whole; i++) b.Append((char)('0' + (r.Next(4) == 0 ? 0 : r.Next(10))));
        if (r.Next(2) == 0)
        {
            b.Append('.');
            for (int i = r.Next(0, 22); i > 0; i--) b.Append((char)('0' + (r.Next(3) == 0 ? 0 : r.Next(10))));
        }
        if (r.Next(4) == 0)
        {
            b.Append(r.Next(2) == 0 ? 'e' : 'E');
            int es = r.Next(3);
            if (es == 0) b.Append('-');
            else if (es == 1) b.Append('+');
            b.Append(r.Next(0, 45));
        }
        return b.ToString();
    }

    // Sign, digits with at most one point, an optional exponent; at most 38 significant digits; exact at the scale; below 10^precision.
    private static BigInteger? Reference(string text, int precision, int scale)
    {
        ReadOnlySpan<char> s = text;
        bool negative = s.StartsWith("-");
        if (negative || s.StartsWith("+")) s = s[1..];
        int exponent = 0;
        int e = s.IndexOfAny('e', 'E');
        if (e >= 0)
        {
            if (!int.TryParse(s[(e + 1)..], NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out exponent) || Math.Abs(exponent) > 400) return null;
            s = s[..e];
        }
        int dot = s.IndexOf('.');
        ReadOnlySpan<char> whole = dot < 0 ? s : s[..dot], fraction = dot < 0 ? [] : s[(dot + 1)..];
        if (whole.IsEmpty && fraction.IsEmpty) return null;
        if (whole.ContainsAnyExceptInRange('0', '9') || fraction.ContainsAnyExceptInRange('0', '9')) return null;
        string digits = string.Concat(whole, fraction).TrimStart('0');
        if (digits.TrimEnd('0').Length > 38) return null; // zeros at the end are not digits to keep
        BigInteger value = digits.Length == 0 ? BigInteger.Zero : BigInteger.Parse(digits, CultureInfo.InvariantCulture);
        int shift = exponent - fraction.Length + scale;
        if (shift >= 0) value *= BigInteger.Pow(10, shift);
        else
        {
            BigInteger divisor = BigInteger.Pow(10, -shift);
            if (!(value % divisor).IsZero) return null;
            value /= divisor;
        }
        if (value >= BigInteger.Pow(10, precision)) return null;
        return negative ? -value : value;
    }
}
