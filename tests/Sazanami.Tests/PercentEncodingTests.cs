using Kaminari.Sazanami.Network;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="PercentEncoding"/>: strict encoding is <see cref="Uri.EscapeDataString(string)"/>'s, with <c>/</c> and
/// <c>=</c> kept on request; a value with nothing to encode comes back as it is; query strings in order.
/// </summary>
public class PercentEncodingTests
{
    public static TheoryData<string> Values() =>
    [
        "",
        "plain-key_0.9~",
        "t/_delta_log/00000000000000000001.json",
        "p=東京 50%/c.json",
        "a b+c&d=e?f#g[h]i@j!k$l'm(n)o*p,q;r:s",
        "emoji 😀/x",
        "lone \ud800 high and \udc00 low",
        "trailing \ud83d",
        "\u0000\u001f\u007f\u0080߿ࠀ￿",
        new string('x', 300) + "/" + new string('é', 300),
        "/",
        "==/=",
    ];

    [Theory]
    [MemberData(nameof(Values))]
    public void Strict_encoding_is_EscapeDataStrings_with_slash_and_equals_kept_on_request(string value)
    {
        string strict = Uri.EscapeDataString(value);
        Assert.Equal(strict, PercentEncoding.Encode(value, encodeSlash: true));
        Assert.Equal(strict.Replace("%2F", "/", StringComparison.Ordinal), PercentEncoding.Encode(value, encodeSlash: false));
        Assert.Equal(strict.Replace("%2F", "/", StringComparison.Ordinal).Replace("%3D", "=", StringComparison.Ordinal),
            PercentEncoding.Encode(value, encodeSlash: false, encodeEquals: false));
        Assert.Equal(strict.Replace("%3D", "=", StringComparison.Ordinal), PercentEncoding.Encode(value, encodeSlash: true, encodeEquals: false));
    }

    [Fact]
    public void A_value_with_nothing_to_encode_is_returned_as_it_is()
    {
        string key = "t/_delta_log/00000000000000000001.json";
        Assert.Same(key, PercentEncoding.Encode(key, encodeSlash: false));
        Assert.NotSame(key, PercentEncoding.Encode(key, encodeSlash: true));
        string partition = "t/p=1/part-0.parquet";
        Assert.Same(partition, PercentEncoding.Encode(partition, encodeSlash: false, encodeEquals: false));
    }

    [Fact]
    public void Query_strings_keep_their_order_and_encode_names_and_values()
    {
        KeyValuePair<string, string>[] pairs = [new("b", "x/y"), new("a b", ""), new("c", "é=&")];
        Assert.Equal("b=x%2Fy&a%20b=&c=%C3%A9%3D%26", PercentEncoding.Query(pairs));
        Assert.Equal("https://h/p?b=x%2Fy&a%20b=&c=%C3%A9%3D%26", PercentEncoding.AppendQuery("https://h/p", pairs));
        Assert.Equal("https://h/p?k=v&b=x%2Fy&a%20b=&c=%C3%A9%3D%26", PercentEncoding.AppendQuery("https://h/p?k=v", pairs));
        Assert.Equal("https://h/p", PercentEncoding.AppendQuery("https://h/p", []));
    }
}
