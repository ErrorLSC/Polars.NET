using System.Text;
using Kaminari.Sazanami.Encodings;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>The compression codec of an ORC file (its postscript's <c>compression</c>).</summary>
public enum OrcCompression
{
    /// <summary>Not compressed.</summary>
    None = 0,
    /// <summary>DEFLATE (raw, without zlib framing).</summary>
    Zlib = 1,
    /// <summary>Snappy.</summary>
    Snappy = 2,
    /// <summary>LZO1X.</summary>
    Lzo = 3,
    /// <summary>LZ4 blocks.</summary>
    Lz4 = 4,
    /// <summary>Zstandard.</summary>
    Zstd = 5,
}

/// <summary>The kind of an ORC type (<c>Type.Kind</c>).</summary>
internal enum OrcTypeKind
{
    /// <summary>Booleans.</summary>
    Boolean = 0,
    /// <summary>8-bit integers.</summary>
    Byte = 1,
    /// <summary>16-bit integers.</summary>
    Short = 2,
    /// <summary>32-bit integers.</summary>
    Int = 3,
    /// <summary>64-bit integers.</summary>
    Long = 4,
    /// <summary>32-bit floats.</summary>
    Float = 5,
    /// <summary>64-bit floats.</summary>
    Double = 6,
    /// <summary>UTF-8 strings.</summary>
    String = 7,
    /// <summary>Bytes.</summary>
    Binary = 8,
    /// <summary>Timestamps of the writer's wall clock.</summary>
    Timestamp = 9,
    /// <summary>Lists.</summary>
    List = 10,
    /// <summary>Maps.</summary>
    Map = 11,
    /// <summary>Structs.</summary>
    Struct = 12,
    /// <summary>Unions: a value of one of several types.</summary>
    Union = 13,
    /// <summary>Decimals.</summary>
    Decimal = 14,
    /// <summary>Dates (days since 1970-01-01).</summary>
    Date = 15,
    /// <summary>Strings of a maximum length.</summary>
    Varchar = 16,
    /// <summary>Strings of a fixed length (padded).</summary>
    Char = 17,
    /// <summary>Instants (timestamps in UTC).</summary>
    TimestampInstant = 18,
}

/// <summary>The kind of a stream of a stripe (<c>Stream.Kind</c>).</summary>
internal enum OrcStreamKind
{
    Present = 0,
    Data = 1,
    Length = 2,
    DictionaryData = 3,
    DictionaryCount = 4,
    Secondary = 5,
    RowIndex = 6,
    BloomFilter = 7,
    BloomFilterUtf8 = 8,
    EncryptedIndex = 9,
    EncryptedData = 10,
    StripeStatistics = 100,
    FileStatistics = 101,
}

/// <summary>How a column of a stripe is encoded (<c>ColumnEncoding.Kind</c>).</summary>
internal enum OrcEncodingKind
{
    Direct = 0,
    Dictionary = 1,
    DirectV2 = 2,
    DictionaryV2 = 3,
}

/// <summary>The postscript: the uncompressed end of the file that says how to read the rest.</summary>
internal sealed record OrcPostScript(ulong FooterLength, OrcCompression Compression, ulong CompressionBlockSize, uint[] Version, ulong MetadataLength,
    uint? WriterVersion, ulong StripeStatisticsLength, string? Magic);

/// <summary>A stripe's place in the file and its rows (<c>StripeInformation</c>).</summary>
internal readonly record struct OrcStripeInfo(ulong Offset, ulong IndexLength, ulong DataLength, ulong FooterLength, ulong Rows);

/// <summary>A type of the file's type tree (<c>Type</c>); its column id is its position in the tree (preorder).</summary>
internal sealed record OrcType(OrcTypeKind Kind, int[] Subtypes, string[] FieldNames, uint? MaximumLength, uint? Precision, uint? Scale,
    KeyValuePair<string, string>[] Attributes);

/// <summary>A column's encryption: the key that encrypts it and the mask that hides it from readers without the key.</summary>
internal readonly record struct OrcEncryptedColumn(int Root, string? Key, string? Mask);

/// <summary>The file footer: stripes, types, user metadata and the row count.</summary>
internal sealed record OrcFooter(ulong HeaderLength, ulong ContentLength, OrcStripeInfo[] Stripes, OrcType[] Types,
    KeyValuePair<string, byte[]>[] UserMetadata, ulong? Rows, ulong? RowIndexStride, uint? Writer, OrcEncryptedColumn[] Encrypted, int? Calendar,
    string? SoftwareVersion);

/// <summary>A stream of a stripe: its kind, column and length (<c>Stream</c>); streams lie one after another in the stripe.</summary>
internal readonly record struct OrcStreamInfo(OrcStreamKind Kind, int Column, ulong Length);

/// <summary>A column's encoding in a stripe and, for dictionaries, the dictionary's size (<c>ColumnEncoding</c>).</summary>
internal readonly record struct OrcColumnEncoding(OrcEncodingKind Kind, uint DictionarySize);

/// <summary>A stripe's footer: its streams in order, each column's encoding, the zone its writer wrote timestamps in.</summary>
internal sealed record OrcStripeFooter(OrcStreamInfo[] Streams, OrcColumnEncoding[] Encodings, string? WriterTimezone);

/// <summary>Parsing of the ORC metadata messages (<c>orc_proto.proto</c>); unknown fields are skipped.</summary>
internal static class OrcProto
{
    public static OrcPostScript PostScript(ReadOnlySpan<byte> bytes) => Parse(bytes, "postscript", static bytes =>
    {
        ulong footer = 0, block = 256 * 1024, metadata = 0, stripeStatistics = 0;
        OrcCompression compression = OrcCompression.None;
        uint? writerVersion = null;
        string? magic = null;
        List<uint> version = [];
        var reader = new ProtobufReader(bytes);
        while (reader.TryNext(out int field, out var type))
        {
            switch (field)
            {
                case 1: footer = reader.ReadVarint(); break;
                case 2: compression = (OrcCompression)reader.ReadUInt32(); break;
                case 3: block = reader.ReadVarint(); break;
                case 4: Repeated(ref reader, type, version); break;
                case 5: metadata = reader.ReadVarint(); break;
                case 6: writerVersion = reader.ReadUInt32(); break;
                case 7: stripeStatistics = reader.ReadVarint(); break;
                case 8000: magic = Encoding.UTF8.GetString(reader.ReadBytes()); break;
                default: reader.Skip(type); break;
            }
        }
        return new OrcPostScript(footer, compression, block, [.. version], metadata, writerVersion, stripeStatistics, magic);
    });

    public static OrcFooter Footer(ReadOnlySpan<byte> bytes) => Parse(bytes, "footer", static bytes =>
    {
        ulong header = 0, content = 0;
        ulong? rows = null, stride = null;
        uint? writer = null;
        int? calendar = null;
        string? software = null;
        List<OrcStripeInfo> stripes = [];
        List<OrcType> types = [];
        List<KeyValuePair<string, byte[]>> user = [];
        OrcEncryptedColumn[] encrypted = [];
        var reader = new ProtobufReader(bytes);
        while (reader.TryNext(out int field, out var type))
        {
            switch (field)
            {
                case 1: header = reader.ReadVarint(); break;
                case 2: content = reader.ReadVarint(); break;
                case 3: stripes.Add(Stripe(reader.ReadBytes())); break;
                case 4: types.Add(Type(reader.ReadBytes())); break;
                case 5: user.Add(UserMetadata(reader.ReadBytes())); break;
                case 6: rows = reader.ReadVarint(); break;
                case 8: stride = reader.ReadVarint(); break;
                case 9: writer = reader.ReadUInt32(); break;
                case 10: encrypted = Encryption(reader.ReadBytes()); break;
                case 11: calendar = reader.ReadInt32(); break;
                case 12: software = Encoding.UTF8.GetString(reader.ReadBytes()); break;
                default: reader.Skip(type); break;
            }
        }
        return new OrcFooter(header, content, [.. stripes], [.. types], [.. user], rows, stride, writer, encrypted, calendar, software);
    });

    public static OrcStripeFooter StripeFooter(ReadOnlySpan<byte> bytes) => Parse(bytes, "stripe footer", static bytes =>
    {
        List<OrcStreamInfo> streams = [];
        List<OrcColumnEncoding> encodings = [];
        string? zone = null;
        var reader = new ProtobufReader(bytes);
        while (reader.TryNext(out int field, out var type))
        {
            switch (field)
            {
                case 1: streams.Add(Stream(reader.ReadBytes())); break;
                case 2: encodings.Add(ColumnEncoding(reader.ReadBytes())); break;
                case 3: zone = Encoding.UTF8.GetString(reader.ReadBytes()); break;
                default: reader.Skip(type); break;
            }
        }
        return new OrcStripeFooter([.. streams], [.. encodings], zone);
    });

    private static OrcStripeInfo Stripe(ReadOnlySpan<byte> bytes)
    {
        ulong offset = 0, index = 0, data = 0, footer = 0, rows = 0;
        var reader = new ProtobufReader(bytes);
        while (reader.TryNext(out int field, out var type))
        {
            switch (field)
            {
                case 1: offset = reader.ReadVarint(); break;
                case 2: index = reader.ReadVarint(); break;
                case 3: data = reader.ReadVarint(); break;
                case 4: footer = reader.ReadVarint(); break;
                case 5: rows = reader.ReadVarint(); break;
                default: reader.Skip(type); break;
            }
        }
        return new OrcStripeInfo(offset, index, data, footer, rows);
    }

    private static OrcType Type(ReadOnlySpan<byte> bytes)
    {
        OrcTypeKind kind = 0;
        List<uint> subtypes = [];
        List<string> names = [];
        List<KeyValuePair<string, string>> attributes = [];
        uint? maximumLength = null, precision = null, scale = null;
        var reader = new ProtobufReader(bytes);
        while (reader.TryNext(out int field, out var type))
        {
            switch (field)
            {
                case 1: kind = (OrcTypeKind)reader.ReadUInt32(); break;
                case 2: Repeated(ref reader, type, subtypes); break;
                case 3: names.Add(Encoding.UTF8.GetString(reader.ReadBytes())); break;
                case 4: maximumLength = reader.ReadUInt32(); break;
                case 5: precision = reader.ReadUInt32(); break;
                case 6: scale = reader.ReadUInt32(); break;
                case 7: attributes.Add(Pair(reader.ReadBytes())); break;
                default: reader.Skip(type); break;
            }
        }
        return new OrcType(kind, [.. subtypes.Select(s => s > int.MaxValue ? -1 : (int)s)], [.. names], maximumLength, precision, scale, [.. attributes]);
    }

    private static KeyValuePair<string, string> Pair(ReadOnlySpan<byte> bytes)
    {
        string key = "", value = "";
        var reader = new ProtobufReader(bytes);
        while (reader.TryNext(out int field, out var type))
        {
            if (field == 1) key = Encoding.UTF8.GetString(reader.ReadBytes());
            else if (field == 2) value = Encoding.UTF8.GetString(reader.ReadBytes());
            else reader.Skip(type);
        }
        return new(key, value);
    }

    private static KeyValuePair<string, byte[]> UserMetadata(ReadOnlySpan<byte> bytes)
    {
        string name = "";
        byte[] value = [];
        var reader = new ProtobufReader(bytes);
        while (reader.TryNext(out int field, out var type))
        {
            if (field == 1) name = Encoding.UTF8.GetString(reader.ReadBytes());
            else if (field == 2) value = reader.ReadBytes().ToArray();
            else reader.Skip(type);
        }
        return new(name, value);
    }

    /// <summary>The encrypted columns (<c>Encryption</c>: masks, keys, and the variants that encrypt column subtrees).</summary>
    private static OrcEncryptedColumn[] Encryption(ReadOnlySpan<byte> bytes)
    {
        List<(string? Name, List<uint> Columns)> masks = [];
        List<string?> keys = [];
        List<(int Root, int Key)> variants = [];
        var reader = new ProtobufReader(bytes);
        while (reader.TryNext(out int field, out var type))
        {
            switch (field)
            {
                case 1: masks.Add(Mask(reader.ReadBytes())); break;
                case 2: keys.Add(KeyName(reader.ReadBytes())); break;
                case 3: variants.Add(Variant(reader.ReadBytes())); break;
                default: reader.Skip(type); break;
            }
        }
        return [.. variants.Select(v => new OrcEncryptedColumn(v.Root,
            (uint)v.Key < (uint)keys.Count ? keys[v.Key] : null,
            masks.FirstOrDefault(m => m.Columns.Contains((uint)v.Root)).Name))];

        static (string?, List<uint>) Mask(ReadOnlySpan<byte> bytes)
        {
            string? name = null;
            List<uint> columns = [];
            var reader = new ProtobufReader(bytes);
            while (reader.TryNext(out int field, out var type))
            {
                if (field == 1) name = Encoding.UTF8.GetString(reader.ReadBytes());
                else if (field == 3) Repeated(ref reader, type, columns);
                else reader.Skip(type);
            }
            return (name, columns);
        }

        static string? KeyName(ReadOnlySpan<byte> bytes)
        {
            var reader = new ProtobufReader(bytes);
            string? name = null;
            while (reader.TryNext(out int field, out var type))
            {
                if (field == 1) name = Encoding.UTF8.GetString(reader.ReadBytes());
                else reader.Skip(type);
            }
            return name;
        }

        static (int, int) Variant(ReadOnlySpan<byte> bytes)
        {
            var reader = new ProtobufReader(bytes);
            int root = -1, key = -1;
            while (reader.TryNext(out int field, out var type))
            {
                if (field == 1) root = (int)reader.ReadUInt32();
                else if (field == 2) key = (int)reader.ReadUInt32();
                else reader.Skip(type);
            }
            return (root, key);
        }
    }

    private static OrcStreamInfo Stream(ReadOnlySpan<byte> bytes)
    {
        OrcStreamKind kind = 0;
        uint column = 0;
        ulong length = 0;
        var reader = new ProtobufReader(bytes);
        while (reader.TryNext(out int field, out var type))
        {
            switch (field)
            {
                case 1: kind = (OrcStreamKind)reader.ReadUInt32(); break;
                case 2: column = reader.ReadUInt32(); break;
                case 3: length = reader.ReadVarint(); break;
                default: reader.Skip(type); break;
            }
        }
        return new OrcStreamInfo(kind, column > int.MaxValue ? -1 : (int)column, length);
    }

    private static OrcColumnEncoding ColumnEncoding(ReadOnlySpan<byte> bytes)
    {
        OrcEncodingKind kind = 0;
        uint size = 0;
        var reader = new ProtobufReader(bytes);
        while (reader.TryNext(out int field, out var type))
        {
            if (field == 1) kind = (OrcEncodingKind)reader.ReadUInt32();
            else if (field == 2) size = reader.ReadUInt32();
            else reader.Skip(type);
        }
        return new OrcColumnEncoding(kind, size);
    }

    /// <summary>A repeated uint32 field, packed or not (readers must take both).</summary>
    private static void Repeated(ref ProtobufReader reader, ProtobufWireType type, List<uint> into)
    {
        if (type == ProtobufWireType.Varint)
        {
            into.Add(reader.ReadUInt32());
            return;
        }
        var items = new ProtobufReader(reader.ReadBytes());
        while (!items.End) into.Add(items.ReadUInt32());
    }

    private delegate T Parser<T>(ReadOnlySpan<byte> bytes);

    private static T Parse<T>(ReadOnlySpan<byte> bytes, string what, Parser<T> parse)
    {
        try
        {
            return parse(bytes);
        }
        catch (InvalidDataException e)
        {
            throw new OrcFormatException($"The ORC {what} is damaged: {e.Message}", e);
        }
    }
}
