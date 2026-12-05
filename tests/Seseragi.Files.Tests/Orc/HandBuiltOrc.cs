namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// Builds small uncompressed ORC files (version 0.12, one stripe) from a type tree and, per column, its encoding and
/// streams, written as given: for layouts and damage no writer produces. The values of the streams are built with the
/// helpers below (run-length version 2 direct runs, byte runs, PRESENT bits).
/// </summary>
internal static class HandBuiltOrc
{
    /// <summary>A type of the tree (ORC <c>Type.Kind</c> numbers), in column id order (preorder).</summary>
    public sealed record Node(int Kind, int[]? Subtypes = null, string[]? Names = null, int? Precision = null, int? Scale = null,
        (string Key, string Value)[]? Attributes = null);

    /// <summary>
    /// A stream of the stripe (ORC <c>Stream.Kind</c> numbers: 0 PRESENT, 1 DATA, 2 LENGTH, 3 DICTIONARY_DATA, 5
    /// SECONDARY); <paramref name="AsIs"/>: its bytes written as given in a compressed file too (chunks built by hand).
    /// </summary>
    public sealed record Part(int Column, int Kind, byte[] Bytes, bool AsIs = false);

    public const int Boolean = 0, Int = 3, Long = 4, Utf8 = 7, Binary = 8, Timestamp = 9, List = 10, Map = 11, Struct = 12, Dec = 14;
    public const int Present = 0, Data = 1, Length = 2, DictionaryData = 3, Secondary = 5;
    public const int DirectV2 = 2, DictionaryV2 = 3;

    /// <summary>
    /// The file: <paramref name="types"/>, one stripe of <paramref name="rows"/> rows holding <paramref name="streams"/>
    /// in order, each column encoded as <paramref name="encodings"/> says (DIRECT_V2 for those it leaves out). With
    /// <paramref name="chunk"/>, a ZLIB file whose streams and footers are chunks of that many bytes stored as they are
    /// (a compressed file's layout without a compressor: a reader goes through every chunk).
    /// </summary>
    public static byte[] File(Node[] types, int rows, Part[] streams, Dictionary<int, (int Kind, int DictionarySize)>? encodings = null, int chunk = 0)
    {
        if (chunk > 0) streams = [.. streams.Select(s => s.AsIs ? s : s with { Bytes = Chunked(s.Bytes, chunk) })];
        List<byte> file = [.. "ORC"u8];
        byte[] data = [.. streams.SelectMany(s => s.Bytes)];
        byte[] stripeFooter =
        [
            .. streams.SelectMany(s => Message(1, [.. Field(1, (ulong)s.Kind), .. Field(2, (ulong)s.Column), .. Field(3, (ulong)s.Bytes.Length)])),
            .. Enumerable.Range(0, types.Length).SelectMany(c =>
            {
                // (GetValueOrDefault would give the columns left out (0, 0): DIRECT, version 1)
                var (kind, size) = encodings is not null && encodings.TryGetValue(c, out var given) ? given : (DirectV2, 0);
                return Message(2, [.. Field(1, (ulong)kind), .. Field(2, (ulong)size)]);
            }),
            .. Message(3, [.. "UTC"u8]),
        ];
        if (chunk > 0) stripeFooter = Chunked(stripeFooter, chunk);
        file.AddRange(data);
        file.AddRange(stripeFooter);
        byte[] footer =
        [
            .. Field(1, 3),
            .. Field(2, (ulong)(file.Count - 3)),
            .. Message(3, [.. Field(1, 3), .. Field(2, 0), .. Field(3, (ulong)data.Length), .. Field(4, (ulong)stripeFooter.Length), .. Field(5, (ulong)rows)]),
            .. types.SelectMany(t => Message(4,
            [
                .. Field(1, (ulong)t.Kind),
                .. (t.Subtypes ?? []).SelectMany(s => Field(2, (ulong)s)),
                .. (t.Names ?? []).SelectMany(n => Message(3, [.. System.Text.Encoding.UTF8.GetBytes(n)])),
                .. t.Precision is { } p ? Field(5, (ulong)p) : [],
                .. t.Scale is { } sc ? Field(6, (ulong)sc) : [],
                .. (t.Attributes ?? []).SelectMany(a => Message(7, [.. Message(1, [.. System.Text.Encoding.UTF8.GetBytes(a.Key)]),
                    .. Message(2, [.. System.Text.Encoding.UTF8.GetBytes(a.Value)])])),
            ])),
            .. Field(6, (ulong)rows),
            .. Field(8, 0),
        ];
        if (chunk > 0) footer = Chunked(footer, chunk);
        file.AddRange(footer);
        byte[] postScript =
        [
            .. Field(1, (ulong)footer.Length),
            .. Field(2, chunk > 0 ? 1UL : 0),
            .. Field(3, chunk > 0 ? (ulong)chunk : 262144),
            .. Field(4, 0), .. Field(4, 12),
            .. Field(5, 0),
            .. Message(8000, [.. "ORC"u8]),
        ];
        file.AddRange(postScript);
        file.Add((byte)postScript.Length);
        return [.. file];
    }

    /// <summary>
    /// <paramref name="bytes"/> as a compressed stream of chunks of <paramref name="chunk"/> bytes, each stored as it is
    /// (a 3-byte header: its length times two, plus one).
    /// </summary>
    public static byte[] Chunked(byte[] bytes, int chunk)
    {
        List<byte> chunks = [];
        for (int at = 0; at < bytes.Length; at += chunk)
        {
            int n = Math.Min(chunk, bytes.Length - at);
            int header = n << 1 | 1;
            chunks.AddRange([(byte)header, (byte)(header >> 8), (byte)(header >> 16)]);
            chunks.AddRange(bytes.AsSpan(at, n));
        }
        return [.. chunks];
    }

    /// <summary>A run-length version 2 stream of DIRECT runs of 64-bit values (zigzag-encoded where <paramref name="signed"/>).</summary>
    public static byte[] Integers(bool signed, params long[] values)
    {
        List<byte> bytes = [];
        for (int start = 0; start < values.Length; start += 512)
        {
            int n = Math.Min(512, values.Length - start);
            // DIRECT, width code 31 (64 bits), length - 1 in 9 bits.
            bytes.Add((byte)(1 << 6 | 31 << 1 | (n - 1) >> 8));
            bytes.Add((byte)((n - 1) & 0xFF));
            for (int i = 0; i < n; i++)
            {
                long v = values[start + i];
                ulong raw = signed ? (ulong)((v << 1) ^ (v >> 63)) : (ulong)v;
                for (int b = 7; b >= 0; b--) bytes.Add((byte)(raw >> (b * 8)));
            }
        }
        return [.. bytes];
    }

    /// <summary>A PRESENT stream: one bit per slot (most significant first), as byte literals.</summary>
    public static byte[] Bits(params bool[] present)
    {
        byte[] packed = new byte[(present.Length + 7) / 8];
        for (int i = 0; i < present.Length; i++)
        {
            if (present[i]) packed[i / 8] |= (byte)(0x80 >> (i % 8));
        }
        return Bytes(packed);
    }

    /// <summary>A byte run-length stream of literals.</summary>
    public static byte[] Bytes(params byte[] values)
    {
        List<byte> bytes = [];
        for (int start = 0; start < values.Length; start += 128)
        {
            int n = Math.Min(128, values.Length - start);
            bytes.Add((byte)(256 - n));
            bytes.AddRange(values.AsSpan(start, n).ToArray());
        }
        return [.. bytes];
    }

    /// <summary>Zigzag varints of up to 128 bits (a DECIMAL column's DATA stream).</summary>
    public static byte[] Varints(params Int128[] values)
    {
        List<byte> bytes = [];
        foreach (Int128 v in values)
        {
            UInt128 raw = (UInt128)((v << 1) ^ (v >> 127));
            do
            {
                byte b = (byte)(raw & 0x7F);
                raw >>= 7;
                bytes.Add(raw != 0 ? (byte)(b | 0x80) : b);
            } while (raw != 0);
        }
        return [.. bytes];
    }

    private static byte[] Field(int field, ulong value) => [.. Varint((ulong)field << 3), .. Varint(value)];

    private static byte[] Message(int field, byte[] payload) => [.. Varint((ulong)field << 3 | 2), .. Varint((ulong)payload.Length), .. payload];

    private static byte[] Varint(ulong value)
    {
        List<byte> bytes = [];
        do
        {
            byte b = (byte)(value & 0x7F);
            value >>= 7;
            bytes.Add(value != 0 ? (byte)(b | 0x80) : b);
        } while (value != 0);
        return [.. bytes];
    }
}
