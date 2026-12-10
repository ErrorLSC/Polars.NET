using System.Text;
using Kaminari.Sazanami.Json;

namespace Sazanami.Tests;

/// <summary>One byte escaped for a JSON string: by name where JSON has one, else <c>\u00xx</c> in the case asked for.</summary>
public class JsonStringsEscapeTests
{
    [Fact]
    public void EveryByteToEscape_IsEscapedByNameOrNumber()
    {
        Dictionary<byte, string> named = new() { [(byte)'"'] = "\\\"", [(byte)'\\'] = "\\\\", [8] = "\\b", [9] = "\\t", [10] = "\\n", [12] = "\\f", [13] = "\\r" };
        Span<byte> room = stackalloc byte[JsonStrings.MaxEscapeBytes];
        foreach (byte b in (byte[])[.. Enumerable.Range(0, 0x20).Select(i => (byte)i), (byte)'"', (byte)'\\'])
        {
            string lower = named.TryGetValue(b, out string? name) ? name : $"\\u{b:x4}";
            string upper = named.TryGetValue(b, out name) ? name : $"\\u{b:X4}";
            Assert.Equal(lower, Encoding.ASCII.GetString(room[..JsonStrings.Escape(b, room)]));
            Assert.Equal(upper, Encoding.ASCII.GetString(room[..JsonStrings.Escape(b, room, upperHex: true)]));
        }
    }
}
