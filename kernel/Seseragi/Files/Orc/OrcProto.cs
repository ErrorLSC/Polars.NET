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
    string? SoftwareVersion, OrcColumnStatistics[] Statistics);

/// <summary>
/// A column's statistics over a stripe or the whole file (<c>ColumnStatistics</c>), as its writer stored them; null
/// where it stored none (a writer leaves out what it does not know: a string bound it cut, a sum that overflowed).
/// The values are the stored ones, uninterpreted: strings as their UTF-8 bytes, decimals as their text, dates as days
/// from 1970, timestamps as milliseconds (<see cref="TimestampMin"/> and <see cref="TimestampMax"/> on the writer's
/// wall clock, the UTC ones as instants) and the nanoseconds within them as stored (ORC Java stores them plus one).
/// </summary>
internal sealed record OrcColumnStatistics
{
    /// <summary>The values that are not null (<c>numberOfValues</c>).</summary>
    public ulong? Values { get; init; }

    public bool? HasNull { get; init; }

    /// <summary>The bytes of the column's data streams (<c>bytesOnDisk</c>: ORC Java's and ours; null where none were stored).</summary>
    public ulong? BytesOnDisk { get; init; }

    public long? IntMin { get; init; }

    public long? IntMax { get; init; }

    /// <summary>The integers' sum (none once it overflowed).</summary>
    public long? IntSum { get; init; }

    public double? DoubleMin { get; init; }

    public double? DoubleMax { get; init; }

    /// <summary>The doubles' sum.</summary>
    public double? DoubleSum { get; init; }

    public byte[]? StringMin { get; init; }

    public byte[]? StringMax { get; init; }

    /// <summary>A bound at or below every string where the least was too long to keep (<c>lowerBound</c>).</summary>
    public byte[]? StringLower { get; init; }

    /// <summary>A bound at or above every string where the greatest was too long to keep (<c>upperBound</c>).</summary>
    public byte[]? StringUpper { get; init; }

    /// <summary>A boolean column's counts (<c>BucketStatistics.count</c>: the first, the true values).</summary>
    public ulong[]? Buckets { get; init; }

    public string? DecimalMin { get; init; }

    public string? DecimalMax { get; init; }

    public int? DateMin { get; init; }

    public int? DateMax { get; init; }

    public long? TimestampMin { get; init; }

    public long? TimestampMax { get; init; }

    public long? TimestampMinUtc { get; init; }

    public long? TimestampMaxUtc { get; init; }

    public int? TimestampMinNanos { get; init; }

    public int? TimestampMaxNanos { get; init; }
}

/// <summary>A stream of a stripe: its kind, column and length (<c>Stream</c>); streams lie one after another in the stripe.</summary>
internal readonly record struct OrcStreamInfo(OrcStreamKind Kind, int Column, ulong Length);

/// <summary>
/// A column's encoding in a stripe and, for dictionaries, the dictionary's size; the encoding of its Bloom filters
/// (0: the original's, 1: UTF-8 ones with UTC timestamps) (<c>ColumnEncoding</c>).
/// </summary>
internal readonly record struct OrcColumnEncoding(OrcEncodingKind Kind, uint DictionarySize, uint BloomEncoding = 0);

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
        List<OrcColumnStatistics> statistics = [];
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
                case 7: statistics.Add(ColumnStatistics(reader.ReadBytes())); break;
                case 8: stride = reader.ReadVarint(); break;
                case 9: writer = reader.ReadUInt32(); break;
                case 10: encrypted = Encryption(reader.ReadBytes()); break;
                case 11: calendar = reader.ReadInt32(); break;
                case 12: software = Encoding.UTF8.GetString(reader.ReadBytes()); break;
                default: reader.Skip(type); break;
            }
        }
        return new OrcFooter(header, content, [.. stripes], [.. types], [.. user], rows, stride, writer, encrypted, calendar, software, [.. statistics]);
    });

    /// <summary>The metadata section (<c>Metadata</c>): per stripe, its columns' statistics by column id.</summary>
    public static OrcColumnStatistics[][] StripeStatistics(ReadOnlySpan<byte> bytes) => Parse<OrcColumnStatistics[][]>(bytes, "metadata", static bytes =>
    {
        List<OrcColumnStatistics[]> stripes = [];
        var reader = new ProtobufReader(bytes);
        while (reader.TryNext(out int field, out var type))
        {
            if (field != 1)
            {
                reader.Skip(type);
                continue;
            }
            List<OrcColumnStatistics> columns = [];
            var stripe = new ProtobufReader(reader.ReadBytes());
            while (stripe.TryNext(out int inner, out var innerType))
            {
                if (inner == 1) columns.Add(ColumnStatistics(stripe.ReadBytes()));
                else stripe.Skip(innerType);
            }
            stripes.Add([.. columns]);
        }
        return [.. stripes];
    });

    /// <summary>
    /// A column's row index in a stripe (<c>RowIndex</c>): per row group, in order, its statistics (null where the
    /// entry holds none). The positions of the entries (where each group starts in the column's streams) are skipped.
    /// </summary>
    public static OrcColumnStatistics?[] RowIndex(ReadOnlySpan<byte> bytes) => Parse<OrcColumnStatistics?[]>(bytes, "row index", static bytes =>
    {
        List<OrcColumnStatistics?> groups = [];
        var reader = new ProtobufReader(bytes);
        while (reader.TryNext(out int field, out var type))
        {
            if (field != 1)
            {
                reader.Skip(type);
                continue;
            }
            OrcColumnStatistics? statistics = null;
            var entry = new ProtobufReader(reader.ReadBytes());
            while (entry.TryNext(out int inner, out var innerType))
            {
                if (inner == 2) statistics = ColumnStatistics(entry.ReadBytes());
                else entry.Skip(innerType);
            }
            groups.Add(statistics);
        }
        return [.. groups];
    });

    /// <summary>
    /// A column's Bloom filters in a stripe (<c>BloomFilterIndex</c>): per row group, in order, its hash functions and
    /// where its <c>utf8bitset</c> lies in <paramref name="bytes"/> (length 0: none; the <c>bitset</c> of the original
    /// filters is not read).
    /// </summary>
    public static (int Functions, int Start, int Length)[] BloomFilterIndex(ReadOnlySpan<byte> bytes) =>
        Parse<(int, int, int)[]>(bytes, "Bloom filter index", static bytes =>
        {
            List<(int, int, int)> groups = [];
            var reader = new ProtobufReader(bytes);
            while (reader.TryNext(out int field, out var type))
            {
                if (field != 1)
                {
                    reader.Skip(type);
                    continue;
                }
                ReadOnlySpan<byte> filter = reader.ReadBytes();
                int offset = reader.Position - filter.Length; // where the message lies in the stream
                int functions = 0, start = 0, length = 0;
                var inner = new ProtobufReader(filter);
                while (inner.TryNext(out int f, out var t))
                {
                    if (f == 1) functions = inner.ReadInt32();
                    else if (f == 3)
                    {
                        ReadOnlySpan<byte> bits = inner.ReadBytes();
                        (start, length) = (offset + inner.Position - bits.Length, bits.Length);
                    }
                    else inner.Skip(t);
                }
                groups.Add((functions, start, length));
            }
            return [.. groups];
        });

    internal static OrcColumnStatistics ColumnStatistics(ReadOnlySpan<byte> bytes)
    {
        var statistics = new OrcColumnStatistics();
        var reader = new ProtobufReader(bytes);
        while (reader.TryNext(out int field, out var type))
        {
            statistics = field switch
            {
                1 => statistics with { Values = reader.ReadVarint() },
                2 => Integers(statistics, reader.ReadBytes()),
                3 => Doubles(statistics, reader.ReadBytes()),
                4 => Strings(statistics, reader.ReadBytes()),
                5 => statistics with { Buckets = Buckets(reader.ReadBytes()) },
                6 => Decimals(statistics, reader.ReadBytes()),
                7 => Dates(statistics, reader.ReadBytes()),
                9 => Timestamps(statistics, reader.ReadBytes()),
                10 => statistics with { HasNull = reader.ReadVarint() != 0 },
                11 => statistics with { BytesOnDisk = reader.ReadVarint() },
                _ => Skipped(ref reader, type, statistics),
            };
        }
        return statistics;

        static OrcColumnStatistics Skipped(ref ProtobufReader reader, ProtobufWireType type, OrcColumnStatistics statistics)
        {
            reader.Skip(type);
            return statistics;
        }

        static OrcColumnStatistics Integers(OrcColumnStatistics s, ReadOnlySpan<byte> bytes)
        {
            var reader = new ProtobufReader(bytes);
            while (reader.TryNext(out int field, out var type))
            {
                if (field == 1) s = s with { IntMin = reader.ReadSInt64() };
                else if (field == 2) s = s with { IntMax = reader.ReadSInt64() };
                else if (field == 3) s = s with { IntSum = reader.ReadSInt64() };
                else reader.Skip(type);
            }
            return s;
        }

        static OrcColumnStatistics Doubles(OrcColumnStatistics s, ReadOnlySpan<byte> bytes)
        {
            var reader = new ProtobufReader(bytes);
            while (reader.TryNext(out int field, out var type))
            {
                if (field == 1 && type == ProtobufWireType.Fixed64) s = s with { DoubleMin = reader.ReadDouble() };
                else if (field == 2 && type == ProtobufWireType.Fixed64) s = s with { DoubleMax = reader.ReadDouble() };
                else if (field == 3 && type == ProtobufWireType.Fixed64) s = s with { DoubleSum = reader.ReadDouble() };
                else reader.Skip(type);
            }
            return s;
        }

        static OrcColumnStatistics Strings(OrcColumnStatistics s, ReadOnlySpan<byte> bytes)
        {
            var reader = new ProtobufReader(bytes);
            while (reader.TryNext(out int field, out var type))
            {
                s = field switch
                {
                    1 => s with { StringMin = reader.ReadBytes().ToArray() },
                    2 => s with { StringMax = reader.ReadBytes().ToArray() },
                    4 => s with { StringLower = reader.ReadBytes().ToArray() },
                    5 => s with { StringUpper = reader.ReadBytes().ToArray() },
                    _ => Skipped(ref reader, type, s),
                };
            }
            return s;
        }

        static ulong[] Buckets(ReadOnlySpan<byte> bytes)
        {
            List<ulong> counts = [];
            var reader = new ProtobufReader(bytes);
            while (reader.TryNext(out int field, out var type))
            {
                if (field != 1) reader.Skip(type);
                else if (type == ProtobufWireType.Varint) counts.Add(reader.ReadVarint());
                else
                {
                    var packed = new ProtobufReader(reader.ReadBytes());
                    while (!packed.End) counts.Add(packed.ReadVarint());
                }
            }
            return [.. counts];
        }

        static OrcColumnStatistics Decimals(OrcColumnStatistics s, ReadOnlySpan<byte> bytes)
        {
            var reader = new ProtobufReader(bytes);
            while (reader.TryNext(out int field, out var type))
            {
                if (field == 1) s = s with { DecimalMin = Encoding.UTF8.GetString(reader.ReadBytes()) };
                else if (field == 2) s = s with { DecimalMax = Encoding.UTF8.GetString(reader.ReadBytes()) };
                else reader.Skip(type);
            }
            return s;
        }

        static OrcColumnStatistics Dates(OrcColumnStatistics s, ReadOnlySpan<byte> bytes)
        {
            var reader = new ProtobufReader(bytes);
            while (reader.TryNext(out int field, out var type))
            {
                if (field == 1) s = s with { DateMin = (int)reader.ReadSInt64() };
                else if (field == 2) s = s with { DateMax = (int)reader.ReadSInt64() };
                else reader.Skip(type);
            }
            return s;
        }

        static OrcColumnStatistics Timestamps(OrcColumnStatistics s, ReadOnlySpan<byte> bytes)
        {
            var reader = new ProtobufReader(bytes);
            while (reader.TryNext(out int field, out var type))
            {
                s = field switch
                {
                    1 => s with { TimestampMin = reader.ReadSInt64() },
                    2 => s with { TimestampMax = reader.ReadSInt64() },
                    3 => s with { TimestampMinUtc = reader.ReadSInt64() },
                    4 => s with { TimestampMaxUtc = reader.ReadSInt64() },
                    5 => s with { TimestampMinNanos = reader.ReadInt32() },
                    6 => s with { TimestampMaxNanos = reader.ReadInt32() },
                    _ => Skipped(ref reader, type, s),
                };
            }
            return s;
        }
    }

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
        uint size = 0, bloom = 0;
        var reader = new ProtobufReader(bytes);
        while (reader.TryNext(out int field, out var type))
        {
            if (field == 1) kind = (OrcEncodingKind)reader.ReadUInt32();
            else if (field == 2) size = reader.ReadUInt32();
            else if (field == 3) bloom = reader.ReadUInt32();
            else reader.Skip(type);
        }
        return new OrcColumnEncoding(kind, size, bloom);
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
