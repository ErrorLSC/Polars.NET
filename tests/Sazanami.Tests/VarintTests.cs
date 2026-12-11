using Kaminari.Sazanami.Encodings;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="Varint"/>: every length from 1 to 10 bytes on every path (one byte inline, the 8-byte load, byte by byte
/// near the end of the data; written with the 8-byte store and byte by byte), the zigzag mapping, and refusals of
/// truncated, overlong and overflowing varints.
/// </summary>
public class VarintTests
{
    private static byte[] Encode(ulong value)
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

    public static TheoryData<ulong> Values() =>
    [
        0, 1, 127, 128, 300, 16_383, 16_384, (1UL << 21) - 1, 1UL << 28, (1UL << 35) + 5, (1UL << 49) - 1, 1UL << 49,
        (1UL << 56) - 1, 1UL << 56, (1UL << 63) - 1, 1UL << 63, ulong.MaxValue,
    ];

    [Theory]
    [MemberData(nameof(Values))]
    public void Reads_every_length_at_the_end_of_the_data_and_before_more(ulong value)
    {
        byte[] encoded = Encode(value);
        // Alone (byte by byte: fewer than 8 bytes left), then followed by padding (the 8-byte load where it fits).
        byte[][] inputs = [encoded, [.. encoded, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]];
        foreach (byte[] data in inputs)
        {
            Assert.Equal((value, encoded.Length), Varint.Read(data, 0));
        }
    }

    [Fact]
    public void Reads_a_sequence_from_an_offset()
    {
        var random = new Random(7);
        ulong[] values = [.. Enumerable.Range(0, 2000).Select(_ => (ulong)random.NextInt64() >> random.Next(64))];
        byte[] data = [0xAA, .. values.SelectMany(Encode)];
        int position = 1;
        foreach (ulong value in values)
        {
            (ulong read, position) = Varint.Read(data, position);
            Assert.Equal(value, read);
        }
        Assert.Equal(data.Length, position);
    }

    [Fact]
    public void Refuses_truncated_overlong_and_overflowing_varints()
    {
        byte[][] bad =
        [
            [],
            [0x80],
            [0xFF, 0xFF, 0xFF],
            [0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01], // 11 bytes
            [0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x02],       // 65 bits
            [0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00, 0x00],
            [0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80],             // ten bytes, none the last: too long
            [0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80],                   // nine: cut short
        ];
        bool[] endsInside = [true, true, true, false, false, false, false, true];
        for (int i = 0; i < bad.Length; i++)
        {
            Assert.Equal((0UL, -1), Varint.Read(bad[i], 0));
            Assert.Equal(endsInside[i], Varint.EndsInside(bad[i], 0));
            // At an offset too, on the 8-byte load where the data leaves room.
            byte[] padded = [0x05, .. bad[i]];
            Assert.Equal((0UL, -1), Varint.Read(padded, 1));
        }
        // A position past the end reads nothing.
        Assert.Equal((0UL, -1), Varint.Read([0x01], 5));
    }

    [Fact]
    public void Reads_128_bit_varints_and_refuses_overflow()
    {
        UInt128[] values = [0, 1, ulong.MaxValue, (UInt128)ulong.MaxValue + 1, UInt128.MaxValue >> 1, UInt128.MaxValue];
        foreach (UInt128 value in values)
        {
            List<byte> bytes = [];
            UInt128 v = value;
            do
            {
                byte b = (byte)(v & 0x7F);
                v >>= 7;
                bytes.Add(v != 0 ? (byte)(b | 0x80) : b);
            } while (v != 0);
            Assert.Equal((value, bytes.Count), Varint.Read128([.. bytes], 0));
        }
        Assert.Equal(19, Encoded128(UInt128.MaxValue));
        // A nineteenth byte above 3 holds bits past the 128th; a twentieth byte is too many; cut short is refused.
        byte[] overflow = [.. Enumerable.Repeat((byte)0xFF, 18), 0x04];
        byte[] tooLong = [.. Enumerable.Repeat((byte)0x80, 19), 0x00];
        Assert.Equal(((UInt128)0, -1), Varint.Read128(overflow, 0));
        Assert.Equal(((UInt128)0, -1), Varint.Read128(tooLong, 0));
        Assert.Equal(((UInt128)0, -1), Varint.Read128([0xFF, 0xFF], 0));
        // Zigzag of 128 bits.
        Assert.Equal(Int128.MinValue, Varint.ZigZag(UInt128.MaxValue));
        Assert.Equal((Int128)(-3), Varint.ZigZag((UInt128)5));

        static int Encoded128(UInt128 value)
        {
            int n = 1;
            while ((value >>= 7) != 0) n++;
            return n;
        }
    }

    [Fact]
    public void Zigzag_maps_signed_values_both_ways()
    {
        (long Value, ulong Encoded)[] pairs = [(0, 0), (-1, 1), (1, 2), (-2, 3), (2, 4), (long.MaxValue, ulong.MaxValue - 1), (long.MinValue, ulong.MaxValue)];
        foreach (var (value, encoded) in pairs)
        {
            Assert.Equal(encoded, Varint.ToZigZag(value));
            Assert.Equal(value, Varint.ZigZag(encoded));
        }
    }

    [Theory]
    [MemberData(nameof(Values))]
    public void Written_varints_read_back_and_take_their_length(ulong value)
    {
        int length = Math.Max(1, (64 - System.Numerics.BitOperations.LeadingZeroCount(value) + 6) / 7);
        Assert.Equal(length, Varint.Length(value));
        Assert.Equal(Encode(value), Written(Varint.MaxLength));
        // Every room from the varint's length up: one 8-byte store once there are 8 bytes (beyond the varint, at most
        // up to the eighth byte overwritten), byte by byte below.
        for (int room = length; room <= 12; room++)
            Assert.Equal(Encode(value), Written(room));
        Assert.Equal((value, length), Varint.Read(Written(Varint.MaxLength), 0));

        byte[] Written(int room)
        {
            byte[] buffer = [.. Enumerable.Repeat((byte)0xEE, 16)];
            int n = Varint.Write(buffer.AsSpan(0, room), value);
            Assert.Equal(length, n);
            Assert.All(buffer[Math.Max(n, 8)..], b => Assert.Equal(0xEE, b));
            if (room < 8) Assert.All(buffer[n..], b => Assert.Equal(0xEE, b));
            return buffer[..n];
        }
    }

    [Fact]
    public void Written_128_bit_varints_and_their_zigzag_read_back()
    {
        Int128[] values = [0, 1, -1, 63, -64, 64, long.MaxValue, long.MinValue, (Int128)long.MaxValue + 1, (Int128)ulong.MaxValue + 1,
            Int128.Parse("99999999999999999999999999999999999999"), Int128.Parse("-99999999999999999999999999999999999999"), Int128.MaxValue, Int128.MinValue];
        Span<byte> buffer = stackalloc byte[Varint.MaxLength128];
        foreach (Int128 value in values)
        {
            UInt128 encoded = Varint.ToZigZag(value);
            Assert.Equal(value, Varint.ZigZag(encoded));
            int n = Varint.Write128(buffer, encoded);
            Assert.Equal((encoded, n), Varint.Read128(buffer[..n], 0));
        }
    }
}
