using System.Buffers;
using System.Text;
using Kaminari.Sazanami.Variants;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="VariantBuilder"/>, <see cref="VariantValue"/> and <see cref="VariantMetadata"/> against a model: random
/// trees of every kind (objects of up to 300 fields, ids and offsets of every width, long strings, metadata sorted or
/// not) written by the builder, checked whole, read back field by field and element by element; flipped bytes are
/// refused with <see cref="InvalidDataException"/> or read without any other exception.
/// </summary>
public class VariantValueTests
{
    /// <summary>A model value: a primitive (kind, CLR value, decimal scale), an object (name → value) or an array.</summary>
    private sealed record Node(VariantKind Kind, object? Value = null, int Scale = 0, (string Name, Node Value)[]? Fields = null, Node[]? Elements = null);

    private static readonly string[] Pool = [.. Enumerable.Range(0, 600).Select(i => i switch
    {
        0 => "",
        1 => "東京",
        2 => "naïve",
        3 => "z",
        _ => $"f{i:D3}",
    })];

    private static Node Primitive(Random r) => r.Next(19) switch
    {
        0 => new(VariantKind.Null),
        1 => new(VariantKind.Boolean, r.Next(2) == 0),
        2 => new(VariantKind.Int8, (long)(sbyte)r.Next()),
        3 => new(VariantKind.Int16, (long)(short)r.Next()),
        4 => new(VariantKind.Int32, (long)r.Next(int.MinValue, int.MaxValue)),
        5 => new(VariantKind.Int64, r.NextInt64(long.MinValue, long.MaxValue)),
        6 => new(VariantKind.Double, r.NextDouble() * 1e6),
        7 => new(VariantKind.Float, (float)r.NextDouble()),
        8 => new(VariantKind.Decimal4, (Int128)r.Next(-999_999_999, 999_999_999), r.Next(10)),
        9 => new(VariantKind.Decimal8, (Int128)r.NextInt64(-999_999_999_999_999_999, 999_999_999_999_999_999), r.Next(19)),
        10 => new(VariantKind.Decimal16, (Int128)r.NextInt64() * r.NextInt64(), r.Next(39)),
        11 => new(VariantKind.Date, (long)r.Next(-100_000, 100_000)),
        12 => new(VariantKind.Timestamp, r.NextInt64()),
        13 => new(VariantKind.TimestampNtz, r.NextInt64()),
        14 => new(VariantKind.Time, r.NextInt64(0, 86_400_000_000)),
        15 => new(VariantKind.TimestampNanos, r.NextInt64()),
        16 => new(VariantKind.Binary, Enumerable.Range(0, r.Next(70)).Select(_ => (byte)r.Next(256)).ToArray()),
        17 => new(VariantKind.String, new string('あ', r.Next(3)) + new string('x', r.Next(r.Next(2) == 0 ? 70 : 10))),
        _ => new(VariantKind.Uuid, new Guid(Enumerable.Range(0, 16).Select(_ => (byte)r.Next(256)).ToArray())),
    };

    private static Node Tree(Random r, int depth) => (depth > 3 ? 0 : r.Next(5)) switch
    {
        // Large containers (more than 255 entries: 4-byte counts, 2-byte ids and offsets) only at the root.
        3 => new(VariantKind.Object, Fields: [.. Pool.OrderBy(_ => r.Next()).Take(depth == 0 && r.Next(4) == 0 ? r.Next(250, 300) : r.Next(6)).Select(n => (n, Tree(r, depth + 1)))]),
        4 => new(VariantKind.Array, Elements: [.. Enumerable.Range(0, depth == 0 && r.Next(4) == 0 ? r.Next(256, 270) : r.Next(5)).Select(_ => Tree(r, depth + 1))]),
        _ => Primitive(r),
    };

    private static void Write(VariantBuilder b, Node n, Dictionary<string, int> ids, in VariantMetadata metadata)
    {
        switch (n.Kind)
        {
            case VariantKind.Null: b.Null(); break;
            case VariantKind.Boolean: b.Boolean((bool)n.Value!); break;
            case VariantKind.Int8: b.Int8((sbyte)(long)n.Value!); break;
            case VariantKind.Int16: b.Int16((short)(long)n.Value!); break;
            case VariantKind.Int32: b.Int32((int)(long)n.Value!); break;
            case VariantKind.Int64: b.Int64((long)n.Value!); break;
            case VariantKind.Double: b.Double((double)n.Value!); break;
            case VariantKind.Float: b.Float((float)n.Value!); break;
            case VariantKind.Decimal4: b.Decimal4((int)(Int128)n.Value!, n.Scale); break;
            case VariantKind.Decimal8: b.Decimal8((long)(Int128)n.Value!, n.Scale); break;
            case VariantKind.Decimal16: b.Decimal16((Int128)n.Value!, n.Scale); break;
            case VariantKind.Date: b.Date((int)(long)n.Value!); break;
            case VariantKind.Timestamp: b.Timestamp((long)n.Value!); break;
            case VariantKind.TimestampNtz: b.TimestampNtz((long)n.Value!); break;
            case VariantKind.Time: b.Time((long)n.Value!); break;
            case VariantKind.TimestampNanos: b.TimestampNanos((long)n.Value!); break;
            case VariantKind.Binary: b.Binary((byte[])n.Value!); break;
            case VariantKind.String: b.String((string)n.Value!); break;
            case VariantKind.Uuid: b.Uuid((Guid)n.Value!); break;
            case VariantKind.Object:
                int obj = b.BeginObject();
                foreach (var (name, value) in n.Fields!)
                {
                    b.Field(ids[name]);
                    Write(b, value, ids, metadata);
                }
                b.EndObject(obj, metadata);
                break;
            default:
                int arr = b.BeginArray();
                foreach (Node e in n.Elements!) Write(b, e, ids, metadata);
                b.EndArray(arr);
                break;
        }
    }

    private static void AssertSame(Node n, VariantValue v)
    {
        Assert.Equal(n.Kind, v.Kind);
        switch (n.Kind)
        {
            case VariantKind.Null: break;
            case VariantKind.Boolean: Assert.Equal((bool)n.Value!, v.GetBoolean()); break;
            case VariantKind.Int8 or VariantKind.Int16 or VariantKind.Int32 or VariantKind.Int64: Assert.Equal((long)n.Value!, v.GetInt64()); break;
            case VariantKind.Double: Assert.Equal((double)n.Value!, v.GetDouble()); break;
            case VariantKind.Float: Assert.Equal((float)n.Value!, v.GetFloat()); break;
            case VariantKind.Decimal4 or VariantKind.Decimal8 or VariantKind.Decimal16:
                Assert.Equal((Int128)n.Value!, v.GetDecimal(out int scale));
                Assert.Equal(n.Scale, scale);
                break;
            case VariantKind.Date: Assert.Equal((long)n.Value!, v.GetDate()); break;
            case VariantKind.Timestamp or VariantKind.TimestampNtz or VariantKind.Time or VariantKind.TimestampNanos: Assert.Equal((long)n.Value!, v.GetTemporal()); break;
            case VariantKind.Binary: Assert.Equal((byte[])n.Value!, v.GetBytes().ToArray()); break;
            case VariantKind.String: Assert.Equal((string)n.Value!, Encoding.UTF8.GetString(v.GetBytes())); break;
            case VariantKind.Uuid: Assert.Equal((Guid)n.Value!, v.GetUuid()); break;
            case VariantKind.Object:
                var sorted = n.Fields!.OrderBy(f => Encoding.UTF8.GetBytes(f.Name), ByteOrder.Instance).ToArray();
                Assert.Equal(sorted.Length, v.Count);
                for (int i = 0; i < sorted.Length; i++)
                {
                    Assert.Equal(sorted[i].Name, Encoding.UTF8.GetString(v.FieldName(i)));
                    AssertSame(sorted[i].Value, v.FieldValue(i));
                    Assert.True(v.TryGetField(sorted[i].Name, out VariantValue byName));
                    AssertSame(sorted[i].Value, byName);
                }
                Assert.False(v.TryGetField("no such field", out _));
                break;
            default:
                Assert.Equal(n.Elements!.Length, v.Count);
                for (int i = 0; i < n.Elements.Length; i++) AssertSame(n.Elements[i], v[i]);
                break;
        }
    }

    private sealed class ByteOrder : IComparer<byte[]>
    {
        public static readonly ByteOrder Instance = new();

        public int Compare(byte[]? x, byte[]? y) => x.AsSpan().SequenceCompareTo(y);
    }

    private static byte[] Metadata(IReadOnlyList<string> names)
    {
        var output = new ArrayBufferWriter<byte>();
        VariantMetadataWriter.Write(names, output);
        return output.WrittenSpan.ToArray();
    }

    [Fact]
    public void BuiltValues_ValidateAndReadAsTheModel()
    {
        var random = new Random(20261129);
        using var builder = new VariantBuilder();
        for (int round = 0; round < 400; round++)
        {
            string[] names = round % 2 == 0 ? [.. Pool.Order(StringComparer.Ordinal)] : [.. Pool.OrderBy(_ => random.Next())];
            byte[] metadata = Metadata(names);
            var dictionary = new VariantMetadata(metadata);
            Assert.Equal(round % 2 == 0, dictionary.IsSorted);
            Dictionary<string, int> ids = names.Select((n, i) => (n, i)).ToDictionary(p => p.n, p => p.i);
            Node tree = Tree(random, 0);
            builder.Clear();
            Write(builder, tree, ids, dictionary);
            byte[] value = builder.Written.ToArray();
            VariantValue.Validate(metadata, value);
            var read = new VariantValue(dictionary, value);
            Assert.Equal(value.Length, read.Length);
            AssertSame(tree, read);
            VariantJson.ToJson(metadata, value);
        }
    }

    [Fact]
    public void FlippedBytes_AreRefusedOrRead_NeverCrash()
    {
        var random = new Random(5);
        using var builder = new VariantBuilder();
        byte[] metadata = Metadata([.. Pool.Take(40)]);
        var dictionary = new VariantMetadata(metadata);
        Dictionary<string, int> ids = Pool.Take(40).Select((n, i) => (n, i)).ToDictionary(p => p.n, p => p.i);
        int refused = 0, read = 0;
        for (int round = 0; round < 3000; round++)
        {
            builder.Clear();
            Node tree = Tree(random, 1);
            if (tree.Kind == VariantKind.Object) tree = tree with { Fields = [.. tree.Fields!.Where(f => ids.ContainsKey(f.Name))] };
            if (!Fits(tree)) continue;
            Write(builder, tree, ids, dictionary);
            byte[] value = builder.Written.ToArray();
            int at = random.Next(value.Length);
            value[at] ^= (byte)(1 << random.Next(8));
            try
            {
                VariantValue.Validate(metadata, value);
            }
            catch (InvalidDataException)
            {
                refused++;
                continue;
            }
            Walk(new VariantValue(dictionary, value)); // valid: every read succeeds
            VariantJson.ToJson(metadata, value);
            read++;
        }
        Assert.True(refused > 500 && read > 500, $"refused {refused}, read {read}");

        bool Fits(Node n) => n.Fields is null && n.Elements is null || n.Fields?.All(f => ids.ContainsKey(f.Name) && Fits(f.Value)) == true || n.Elements?.All(Fits) == true;
    }

    private static void Walk(VariantValue v)
    {
        switch (v.Kind)
        {
            case VariantKind.Object:
                for (int i = 0; i < v.Count; i++)
                {
                    _ = v.FieldName(i);
                    Walk(v.FieldValue(i));
                }
                break;
            case VariantKind.Array:
                for (int i = 0; i < v.Count; i++) Walk(v[i]);
                break;
            case VariantKind.Binary or VariantKind.String:
                _ = v.GetBytes();
                break;
        }
        _ = v.Bytes;
    }

    [Fact]
    public void Builders_RefuseMisuse()
    {
        byte[] metadata = Metadata(["a", "b"]);
        var dictionary = new VariantMetadata(metadata);
        using var b = new VariantBuilder();
        Assert.Throws<InvalidOperationException>(() => b.Field(0)); // no object open
        int obj = b.BeginObject();
        Assert.Throws<InvalidOperationException>(b.Null); // value without its field
        b.Field(0);
        Assert.Throws<InvalidOperationException>(() => b.Field(1)); // the previous field has no value
        b.Int8(1);
        b.Field(0);
        b.Int8(2);
        Assert.Throws<InvalidOperationException>(() => b.EndObject(obj, new VariantMetadata(metadata))); // "a" twice
        b.Clear();
        obj = b.BeginObject();
        b.Field(1);
        int arr = b.BeginArray();
        Assert.Throws<InvalidOperationException>(() => b.EndObject(obj, new VariantMetadata(metadata))); // not the innermost
        b.EndArray(arr);
        Assert.Throws<InvalidOperationException>(() => b.EndArray(arr));
        b.Clear();
        obj = b.BeginObject();
        b.Field(7);
        b.Null();
        Assert.Throws<InvalidDataException>(() => b.EndObject(obj, new VariantMetadata(metadata))); // no name 7
        Assert.Throws<ArgumentOutOfRangeException>(() => b.Decimal4(1, 10));
        Assert.Throws<ArgumentOutOfRangeException>(() => b.Time(86_400_000_000));
        Assert.Throws<ArgumentOutOfRangeException>(() => b.Time(-1));
        Assert.Equal(2, dictionary.Count);
    }

    [Fact]
    public void Metadata_FindsNames_AndValidates()
    {
        foreach (string[] names in (string[][])[["a", "b", "c"], ["c", "a", "b"], []])
        {
            byte[] bytes = Metadata(names);
            var m = new VariantMetadata(bytes);
            Assert.Equal(names.Length, m.Count);
            Assert.Equal(bytes.Length, m.Length);
            for (int i = 0; i < names.Length; i++) Assert.Equal(i, m.Find(Encoding.UTF8.GetBytes(names[i])));
            Assert.Equal(-1, m.Find("d"u8));
        }
        // Declared sorted, but not.
        byte[] liar = Metadata(["c", "a"]);
        liar[0] |= 0x10;
        Assert.Throws<InvalidDataException>(() => VariantValue.Validate(liar, [0]));
        // A name that is not UTF-8.
        byte[] notUtf8 = Metadata(["é"]);
        notUtf8[^1] = 0xFF;
        Assert.Throws<InvalidDataException>(() => VariantValue.Validate(notUtf8, [0]));
        // Trailing bytes; more names than the bytes hold; version 2.
        Assert.Throws<InvalidDataException>(() => VariantValue.Validate([.. Metadata(["a"]), 0], [0]));
        Assert.Throws<InvalidDataException>(() => new VariantMetadata([1, 0xFF, 0]));
        Assert.Throws<InvalidDataException>(() => new VariantMetadata([2, 0, 0]));
        Assert.Throws<InvalidDataException>(() => new VariantMetadata([]));
        Assert.Throws<InvalidDataException>(() => new VariantMetadata([1, 1, 0, 9, 0x61]));
        // A name whose bounds pass the end of the names (offsets 0, 5; names 1 byte), with bytes after the metadata.
        Assert.Throws<InvalidDataException>(() => new VariantMetadata([1, 2, 0, 5, 1, 0x61, 0, 0, 0, 0, 0]).Name(0));
        // Declared sorted with a name twice.
        byte[] twice = Metadata(["a", "a"]);
        Assert.False(new VariantMetadata(twice).IsSorted);
        twice[0] |= 0x10;
        Assert.Throws<InvalidDataException>(() => VariantValue.Validate(twice, [0]));
        // 300 empty names: the offsets are as wide as the count needs.
        var empty = new VariantMetadata(Metadata([.. Enumerable.Repeat("", 300)]));
        Assert.Equal(300, empty.Count);
        Assert.True(empty.Name(299).IsEmpty);
    }

    public static TheoryData<string, byte[], string> DamagedValues => new()
    {
        { "unknown type", [21 << 2], "primitive type 21 is not supported" },
        { "short", [6 << 2, 1, 2], "needs 9 bytes, 3 are there" },
        { "trailing", [0, 0], "takes 1 bytes and is followed by 1 more" },
        { "decimal scale", [8 << 2, 10, 0, 0, 0, 0], "scale 10, more than its 9 digits" },
        { "time", [17 << 2, 0x00, 0x60, 0xDD, 0x1D, 0x14, 0, 0, 0], "outside a day" }, // 86 400 000 000 µs: midnight of the next day
        { "string not UTF-8", [1 << 2 | 1, 0xFF], "not UTF-8" },
        { "shared offsets", [2, 2, 0, 1, 0, 0, 1, 4], "shares the bytes at offset 0 between two entries" },
        { "gap", [3, 1, 0, 2, 0, 0], "gives entry 0 2 bytes, it takes 1" },
        { "overlap", [3, 2, 0, 1, 2, 4, 0x0C], "needs 2 bytes, 1 are there" },
        { "unsorted fields", [2, 2, 1, 0, 0, 1, 2, 0, 0], "lists field 1 out of the order of names" },
        { "unknown field", [2, 1, 5, 0, 1, 0], "names field 5 of 2" },
        { "too many elements", [3, 0xFF, 0], "declares 255 elements" },
        { "long string not UTF-8", [16 << 2, 1, 0, 0, 0, 0xFF], "not UTF-8" },
        { "bytes before the first entry", [3, 1, 1, 2, 0, 0], "leaves bytes before its first entry" },
        { "empty with bytes", [3, 0, 1, 0], "leaves bytes before its first entry" },
        { "entry past the values", [3, 1, 1, 1, 0], "puts entry 0 at offset 1, outside its 1 bytes of values" },
    };

    [Theory]
    [MemberData(nameof(DamagedValues))]
    public void DamagedValues_AreRefused(string what, byte[] value, string message)
    {
        byte[] metadata = Metadata(["a", "b"]);
        var error = Assert.Throws<InvalidDataException>(() => VariantValue.Validate(metadata, value));
        Assert.True(error.Message.Contains(message, StringComparison.Ordinal), $"{what}: {error.Message}");
    }

    [Fact]
    public void DeepValues_AreRefusedPastTheLimit()
    {
        byte[] Nested(int depth)
        {
            // [[[ … null … ]]]: each array of one element whose offsets fit one byte until the values grow.
            using var b = new VariantBuilder();
            Span<int> marks = new int[depth];
            for (int i = 0; i < depth; i++) marks[i] = b.BeginArray();
            b.Null();
            for (int i = depth - 1; i >= 0; i--) b.EndArray(marks[i]);
            return b.Written.ToArray();
        }
        byte[] metadata = Metadata([]);
        VariantValue.Validate(metadata, Nested(VariantValue.MaxDepth));
        Assert.Throws<InvalidDataException>(() => VariantValue.Validate(metadata, Nested(VariantValue.MaxDepth + 1)));
    }

    [Fact]
    public void Accessors_RefuseTheWrongKind()
    {
        byte[] metadata = Metadata([]);
        var v = new VariantValue(new VariantMetadata(metadata), [5 << 2, 1, 0, 0, 0]);
        Assert.Equal(VariantKind.Int32, v.Kind);
        Assert.Equal(1, v.GetInt64());
        Assert.Throws<InvalidOperationException>(() => new VariantValue(new VariantMetadata(metadata), [5 << 2, 1, 0, 0, 0]).GetDouble());
        Assert.Throws<InvalidOperationException>(() => new VariantValue(new VariantMetadata(metadata), [5 << 2, 1, 0, 0, 0]).Count);
        Assert.Throws<InvalidOperationException>(() => new VariantValue(new VariantMetadata(metadata), [0]).GetBytes().Length);
        Assert.Throws<InvalidDataException>(() => new VariantValue(new VariantMetadata(metadata), [5 << 2, 1]).GetInt64());
    }

    [Fact]
    public void WideEntries_UseThreeByteIdsAndOffsets()
    {
        // 70 000 names (3-byte ids and metadata offsets) and 70 000 bytes of values (3-byte offsets).
        string[] names = [.. Enumerable.Range(0, 70_000).Select(i => $"n{i:D5}")];
        byte[] metadata = Metadata(names);
        Assert.Equal(2, metadata[0] >> 6); // offset size 3
        var dictionary = new VariantMetadata(metadata);
        using var b = new VariantBuilder();
        int obj = b.BeginObject();
        b.Field(69_999);
        b.String(new string('x', 70_000));
        b.Field(3);
        b.Int8(7);
        b.EndObject(obj, dictionary);
        byte[] value = b.Written.ToArray();
        Assert.Equal(2, (value[0] >> 2 >> 2) & 0x3); // id size 3
        Assert.Equal(2, (value[0] >> 2) & 0x3); // offset size 3
        VariantValue.Validate(metadata, value);
        var v = new VariantValue(dictionary, value);
        Assert.Equal("n00003", Encoding.UTF8.GetString(v.FieldName(0)));
        Assert.Equal(7, v.FieldValue(0).GetInt64());
        Assert.True(v.TryGetField("n69999", out VariantValue text));
        Assert.Equal(70_000, text.GetBytes().Length);
        Assert.Equal(69_999, dictionary.Find("n69999"u8));
    }

    [Fact]
    public void Objects_NamingOneNameTwice_AreRefused()
    {
        // Ids 0 and 1 are both "a" (metadata not sorted): one name twice in an object.
        byte[] metadata = Metadata(["a", "a"]);
        Assert.Throws<InvalidDataException>(() => VariantValue.Validate(metadata, [2, 2, 0, 1, 0, 1, 2, 0, 0]));
        using var b = new VariantBuilder();
        int obj = b.BeginObject();
        b.Field(0);
        b.Null();
        b.Field(1);
        b.Null();
        Assert.Throws<InvalidOperationException>(() => b.EndObject(obj, new VariantMetadata(metadata)));
    }

    [Fact]
    public void A_decimal_of_a_damaged_scale_does_not_cast_to_an_integer()
    {
        // Decimal4 (primitive type 8) of 1 at scale 39, past a decimal's 38: no integer (and no exception); at scale 2, 0.
        byte[] metadata = [0x01, 0x00, 0x00], value = [8 << 2, 39, 1, 0, 0, 0];
        Assert.False(VariantCast.TryInteger(new VariantValue(new VariantMetadata(metadata), value), long.MinValue, long.MaxValue, out _));
        value[1] = 2;
        Assert.True(VariantCast.TryInteger(new VariantValue(new VariantMetadata(metadata), value), long.MinValue, long.MaxValue, out long result));
        Assert.Equal(0, result);
    }
}
