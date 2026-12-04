using System.Text;
using Kaminari.Sazanami.Encodings;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="ProtobufReader"/> on messages built by hand from the wire format specification: every wire type, nested
/// messages, packed and unpacked repeated fields, unknown fields and groups skipped, and damaged messages refused.
/// </summary>
public class ProtobufReaderTests
{
    private static byte[] Tag(int field, ProtobufWireType type) => Varint((ulong)field << 3 | (ulong)type);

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

    private static byte[] Delimited(int field, byte[] payload) => [.. Tag(field, ProtobufWireType.LengthDelimited), .. Varint((ulong)payload.Length), .. payload];

    [Fact]
    public void Reads_every_wire_type_and_nested_messages()
    {
        byte[] inner = [.. Tag(1, ProtobufWireType.Varint), .. Varint(42), .. Delimited(2, "hé"u8.ToArray())];
        byte[] message =
        [
            .. Tag(1, ProtobufWireType.Varint), .. Varint(300),
            .. Tag(2, ProtobufWireType.Varint), .. Varint(Kaminari.Sazanami.Encodings.Varint.ToZigZag(-5)),
            .. Tag(3, ProtobufWireType.Fixed64), .. BitConverter.GetBytes(2.5),
            .. Tag(4, ProtobufWireType.Fixed32), .. BitConverter.GetBytes(7u),
            .. Delimited(5, inner),
            .. Tag(6, ProtobufWireType.Varint), .. Varint(unchecked((ulong)-3L)),
            .. Tag(8000, ProtobufWireType.Varint), .. Varint(1),
        ];
        var reader = new ProtobufReader(message);
        List<string> seen = [];
        while (reader.TryNext(out int field, out var type))
        {
            seen.Add(field switch
            {
                1 => $"1={reader.ReadVarint()}",
                2 => $"2={reader.ReadSInt64()}",
                3 => $"3={reader.ReadDouble()}",
                4 => $"4={reader.ReadFixed32()}",
                5 => $"5={Inner(reader.ReadBytes())}",
                6 => $"6={reader.ReadInt32()}",
                _ => $"{field}:{type}={reader.ReadVarint()}",
            });
        }
        Assert.Equal(["1=300", "2=-5", "3=2.5", "4=7", "5=(42,hé)", "6=-3", "8000:Varint=1"], seen);
        Assert.True(reader.End);

        static string Inner(ReadOnlySpan<byte> bytes)
        {
            var nested = new ProtobufReader(bytes);
            ulong number = 0;
            string text = "";
            while (nested.TryNext(out int field, out var type))
            {
                if (field == 1) number = nested.ReadVarint();
                else if (field == 2) text = Encoding.UTF8.GetString(nested.ReadBytes());
                else nested.Skip(type);
            }
            return $"({number},{text})";
        }
    }

    [Fact]
    public void Packed_and_unpacked_repeated_fields_read_alike()
    {
        byte[] packed = Delimited(2, [.. Varint(1), .. Varint(200), .. Varint(3)]);
        byte[] unpacked = [.. Tag(2, ProtobufWireType.Varint), .. Varint(1), .. Tag(2, ProtobufWireType.Varint), .. Varint(200), .. Tag(2, ProtobufWireType.Varint), .. Varint(3)];
        Assert.Equal([1UL, 200, 3], Repeated(packed));
        Assert.Equal([1UL, 200, 3], Repeated(unpacked));

        static List<ulong> Repeated(byte[] message)
        {
            List<ulong> values = [];
            var reader = new ProtobufReader(message);
            while (reader.TryNext(out _, out var type))
            {
                if (type == ProtobufWireType.Varint) values.Add(reader.ReadVarint());
                else
                {
                    var items = new ProtobufReader(reader.ReadBytes());
                    while (!items.End) values.Add(items.ReadVarint());
                }
            }
            return values;
        }
    }

    [Fact]
    public void Skips_unknown_fields_of_every_type_and_groups()
    {
        byte[] message =
        [
            .. Tag(9, ProtobufWireType.Varint), .. Varint(ulong.MaxValue),
            .. Tag(10, ProtobufWireType.Fixed64), 1, 2, 3, 4, 5, 6, 7, 8,
            .. Tag(11, ProtobufWireType.Fixed32), 1, 2, 3, 4,
            .. Delimited(12, [9, 9, 9]),
            .. Tag(13, ProtobufWireType.StartGroup), .. Tag(1, ProtobufWireType.Varint), 5,
            .. Tag(14, ProtobufWireType.StartGroup), .. Tag(14, ProtobufWireType.EndGroup), .. Tag(13, ProtobufWireType.EndGroup),
            .. Tag(1, ProtobufWireType.Varint), .. Varint(77),
        ];
        var reader = new ProtobufReader(message);
        ulong found = 0;
        while (reader.TryNext(out int field, out var type))
        {
            if (field == 1) found = reader.ReadVarint();
            else reader.Skip(type);
        }
        Assert.Equal(77UL, found);
    }

    public static TheoryData<byte[]> Damaged() =>
    [
        [0x08],                                  // a varint field without its value
        [0x08, 0x80],                            // a truncated varint
        [0x12, 0x05, 1, 2],                      // a length past the end
        [0x11, 1, 2, 3],                         // a fixed64 past the end
        [0x00, 0x01],                            // field number 0
        [0x0E, 0x01],                            // wire type 6
        [0x0B, 0x08, 0x01],                      // a group without its end
        [0x0C],                                  // the end of a group without its start
    ];

    [Theory]
    [MemberData(nameof(Damaged))]
    public void Refuses_damaged_messages(byte[] message)
    {
        Assert.Throws<InvalidDataException>(() =>
        {
            var reader = new ProtobufReader(message);
            while (reader.TryNext(out _, out var type)) reader.Skip(type);
        });
    }
}
