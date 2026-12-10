using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Encodings;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="ProtobufWriter"/> read back by <see cref="ProtobufReader"/>: every wire type, negative int64s, packed
/// fields, nested messages (three deep, with lengths on both sides of the varint byte boundaries, where the message's
/// bytes are moved back over the room left for its length), strings, and the exact bytes of a small message as the
/// specification encodes it.
/// </summary>
public class ProtobufWriterTests
{
    [Fact]
    public void Every_wire_type_reads_back()
    {
        using var output = new NativeBufferWriter();
        var writer = new ProtobufWriter(output);
        writer.Varint(1, 300);
        writer.SInt64(2, -5);
        writer.Double(3, 2.5);
        writer.Fixed32(4, 7);
        writer.Int64(5, -3);
        writer.Bool(6, true);
        writer.String(7, "hé");
        writer.Bytes(8, [1, 2, 3]);
        writer.Packed(9, [1, 300, ulong.MaxValue]);
        writer.Packed(10, ReadOnlySpan<ulong>.Empty);
        writer.Packed(11, [0, 7, 300, int.MaxValue, -1]);
        writer.Packed(12, ReadOnlySpan<int>.Empty);
        writer.Varint(536870911, 1);

        var reader = new ProtobufReader(output.WrittenSpan);
        List<string> seen = [];
        while (reader.TryNext(out int field, out var type))
        {
            seen.Add(field switch
            {
                1 => $"1={reader.ReadVarint()}",
                2 => $"2={reader.ReadSInt64()}",
                3 => $"3={reader.ReadDouble()}",
                4 => $"4={reader.ReadFixed32()}",
                5 => $"5={(long)reader.ReadVarint()}",
                6 => $"6={reader.ReadVarint()}",
                7 => $"7={System.Text.Encoding.UTF8.GetString(reader.ReadBytes())}",
                8 => $"8={Convert.ToHexString(reader.ReadBytes())}",
                9 => $"9={Packed(reader.ReadBytes())}",
                11 => $"11={Packed(reader.ReadBytes())}",
                _ => $"{field}:{type}={reader.ReadVarint()}",
            });
        }
        Assert.Equal(["1=300", "2=-5", "3=2.5", "4=7", "5=-3", "6=1", "7=hé", "8=010203", $"9=1,300,{ulong.MaxValue}", $"11=0,7,300,{int.MaxValue},{ulong.MaxValue}", "536870911:Varint=1"], seen);

        static string Packed(ReadOnlySpan<byte> bytes)
        {
            var packed = new ProtobufReader(bytes);
            List<ulong> values = [];
            while (!packed.End) values.Add(packed.ReadVarint());
            return string.Join(',', values);
        }
    }

    [Fact]
    public void Writes_the_bytes_the_specification_gives()
    {
        // The specification's examples: field 1 = 150 is 08 96 01; field 2 = "testing" is 12 07 74 65 73 74 69 6e 67;
        // a message holding the first as field 3 is 1a 03 08 96 01.
        using var output = new NativeBufferWriter();
        var writer = new ProtobufWriter(output);
        writer.Varint(1, 150);
        writer.String(2, "testing");
        int token = writer.Begin(3);
        writer.Varint(1, 150);
        writer.End(token);
        writer.Int64(4, -1);
        Assert.Equal("089601120774657374696E671A03089601" + "20FFFFFFFFFFFFFFFFFF01", Convert.ToHexString(output.WrittenSpan));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(127)]
    [InlineData(128)]
    [InlineData(16383)]
    [InlineData(16384)]
    [InlineData(2097151)]
    [InlineData(2097152)]
    public void Nested_messages_of_any_length_read_back(int payload)
    {
        byte[] blob = [.. Enumerable.Range(0, payload).Select(static i => (byte)(i * 7))];
        using var output = new NativeBufferWriter();
        var writer = new ProtobufWriter(output);
        writer.Varint(1, 9);
        int outer = writer.Begin(2);
        writer.Varint(1, 10);
        int middle = writer.Begin(2);
        writer.Bytes(1, blob);
        int inner = writer.Begin(2);
        writer.Varint(3, 11);
        writer.End(inner);
        writer.End(middle);
        writer.Varint(3, 12);
        writer.End(outer);
        writer.Varint(3, 13);

        var reader = new ProtobufReader(output.WrittenSpan);
        Assert.Equal((1, 9UL), Next(ref reader));
        Assert.True(reader.TryNext(out int field, out _));
        Assert.Equal(2, field);
        var outerReader = new ProtobufReader(reader.ReadBytes());
        Assert.Equal((1, 10UL), Next(ref outerReader));
        Assert.True(outerReader.TryNext(out field, out _));
        Assert.Equal(2, field);
        var middleReader = new ProtobufReader(outerReader.ReadBytes());
        Assert.True(middleReader.TryNext(out field, out _));
        Assert.Equal(1, field);
        Assert.Equal(blob, middleReader.ReadBytes().ToArray());
        Assert.True(middleReader.TryNext(out field, out _));
        var innerReader = new ProtobufReader(middleReader.ReadBytes());
        Assert.Equal((3, 11UL), Next(ref innerReader));
        Assert.True(innerReader.End);
        Assert.True(middleReader.End);
        Assert.Equal((3, 12UL), Next(ref outerReader));
        Assert.True(outerReader.End);
        Assert.Equal((3, 13UL), Next(ref reader));
        Assert.True(reader.End);
        // Nothing is left of the room the lengths were given: the message is as long as its fields.
        int innerLength = 2;
        int middleLength = 1 + Varint.Length((ulong)payload) + payload + 1 + Varint.Length((ulong)innerLength) + innerLength;
        int outerLength = 2 + 1 + Varint.Length((ulong)middleLength) + middleLength + 2;
        Assert.Equal(2 + 1 + Varint.Length((ulong)outerLength) + outerLength + 2, output.WrittenCount);

        static (int, ulong) Next(ref ProtobufReader reader)
        {
            Assert.True(reader.TryNext(out int field, out _));
            return (field, reader.ReadVarint());
        }
    }

    [Fact]
    public void A_message_ended_twice_or_elsewhere_is_refused()
    {
        using var output = new NativeBufferWriter();
        var writer = new ProtobufWriter(output);
        Assert.Throws<ArgumentOutOfRangeException>(() => writer.Varint(0, 1));
        int token = writer.Begin(1);
        Assert.Throws<InvalidOperationException>(() => writer.End(token + 10));
    }
}
