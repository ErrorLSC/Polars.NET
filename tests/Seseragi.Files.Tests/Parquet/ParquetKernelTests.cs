using System.Buffers;
using System.Runtime.InteropServices;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Compression;
using Kaminari.Sazanami.Encodings;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Kernels;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Codecs;
using Kaminari.Seseragi.Files.Parquet.Encodings;
using Kaminari.Seseragi.Files.Parquet.Metadata;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>The fast decoding kernels against their bounds-checked reference paths, over every width, offset and length.</summary>
public class ParquetKernelTests
{
    [Fact]
    public void BitUnpack_EqualsTheCheckedPath_ForEveryWidthOffsetAndLength()
    {
        // Values wider than the destination are refused (above 32 bits: 64-bit integers only).
        Assert.Throws<ArgumentOutOfRangeException>(() => BitUnpacking.Unpack(new byte[64], 0, 33, new int[8].AsSpan()));
        Assert.Throws<ArgumentOutOfRangeException>(() => BitUnpacking.Unpack(new byte[64], 0, 65, new long[8].AsSpan()));
        var random = new Random(7);
        for (int width = 0; width <= 64; width++)
        {
            foreach (int bytes in (int[])[0, 1, 7, 9, 64, 300, 700])
            {
                byte[] packed = new byte[bytes];
                random.NextBytes(packed);
                long capacity = bytes * 8L / Math.Max(1, width);
                foreach (int first in (int[])[0, 1, 5, 8, 13, 16])
                {
                    for (int length = 0; length <= 70 && first + length <= Math.Max(capacity, width == 0 ? 100 : 0); length += length < 20 ? 1 : 7)
                    {
                        if (width <= 32)
                        {
                            Check<int>(packed, first, width, length);
                            Check<uint>(packed, first, width, length);
                        }
                        if (width <= 8) Check<byte>(packed, first, width, length);
                        Check<long>(packed, first, width, length);
                        Check<ulong>(packed, first, width, length);
                    }
                }
            }
        }

        static void Check<T>(byte[] packed, int first, int width, int length) where T : unmanaged, System.Numerics.IBinaryInteger<T>
        {
            var fast = new T[length];
            var reference = new T[length];
            BitUnpacking.Unpack(packed, first, width, fast.AsSpan());
            BitUnpacking.UnpackChecked(packed, first, width, reference.AsSpan());
            Assert.True(fast.AsSpan().SequenceEqual(reference), $"width {width}, first {first}, length {length}, {packed.Length} bytes, {typeof(T).Name}");
            // Both against values assembled bit by bit (bits past the end read as zeros).
            for (int i = 0; i < length; i++)
            {
                ulong value = 0;
                for (int b = 0; b < width; b++)
                {
                    long bit = (long)(first + i) * width + b;
                    if (bit >> 3 < packed.Length && (packed[bit >> 3] >> (int)(bit & 7) & 1) != 0) value |= 1UL << b;
                }
                Assert.True(reference[i] == T.CreateTruncating(value), $"bit by bit: width {width}, value {first + i}, {typeof(T).Name}");
            }
        }
    }

    [Fact]
    public unsafe void Bitmap_AppendMaskAndAppendBits_EqualBitByBitAppends()
    {
        var random = new Random(11);
        for (int before = 0; before < 10; before++)
        {
            foreach (int length in (int[])[0, 1, 7, 8, 15, 16, 17, 31, 32, 33, 64, 100, 257])
            {
                byte[] mask = new byte[length];
                for (int i = 0; i < length; i++) mask[i] = (byte)(random.Next(3) == 0 ? 0 : random.Next(1, 256));
                byte[] packed = new byte[(length + 16) / 8 + 2];
                random.NextBytes(packed);
                foreach (int firstBit in (int[])[0, 3, 8, 13])
                {
                    if (firstBit + length > packed.Length * 8) continue;
                    var fast = new NativeBitmap();
                    var slow = new NativeBitmap();
                    try
                    {
                        for (int i = 0; i < before; i++)
                        {
                            fast.Append(i % 3 == 0);
                            slow.Append(i % 3 == 0);
                        }
                        fast.AppendMask(mask);
                        foreach (byte m in mask) slow.Append(m != 0);
                        fast.AppendBits(packed, firstBit, length);
                        for (int i = 0; i < length; i++) slow.Append((packed[(firstBit + i) >> 3] >> ((firstBit + i) & 7) & 1) != 0);
                        Assert.Equal(slow.Length, fast.Length);
                        Assert.Equal(slow.UnsetCount, fast.UnsetCount);
                        long bytes = (slow.Length + 7) / 8;
                        byte* f = fast.Detach(out long fb);
                        byte* s = slow.Detach(out long sb);
                        Assert.True(new ReadOnlySpan<byte>(f, (int)bytes).SequenceEqual(new ReadOnlySpan<byte>(s, (int)bytes)), $"before {before}, length {length}, first {firstBit}");
                        NativeMemoryPool.Free(f);
                        NativeMemoryPool.Free(s);
                    }
                    finally
                    {
                        fast.Free();
                        slow.Free();
                    }
                }
            }
        }
    }

    [Fact]
    public void MaskExpand_EqualsTheSlotBySlotSpread_ForEveryLengthPatternAndWidth()
    {
        var random = new Random(13);
        foreach (int length in (int[])[0, 1, 7, 63, 64, 65, 127, 128, 129, 191, 200, 1000])
        {
            foreach (string pattern in (string[])["valid", "null", "random", "sparse", "dense", "leading", "trailing", "blocks", "lastnull", "firstnull"])
            {
                byte[] mask = new byte[length];
                for (int i = 0; i < length; i++)
                {
                    bool valid = pattern switch
                    {
                        "valid" => true,
                        "null" => false,
                        "sparse" => random.Next(10) == 0,
                        "dense" => random.Next(10) != 0,
                        "leading" => i >= length / 3,          // nulls first, then valid
                        "trailing" => i < length - length / 3, // valid, then nulls
                        "blocks" => i / 64 % 3 != 1,           // whole words valid and whole words null
                        "lastnull" => i != length - 1,         // a null slot reads the value after the last: there is none
                        "firstnull" => i != 0,
                        _ => random.Next(2) == 0,
                    };
                    mask[i] = valid ? (byte)random.Next(1, 256) : (byte)0;
                }
                Check<byte>(mask, random);
                Check<short>(mask, random);
                Check<int>(mask, random);
                Check<long>(mask, random);
                Check<Int128>(mask, random);
                Check<Triple>(mask, random);
                CheckBits(mask, random);
            }
        }

        // Bits laid over the slots: against the slot-by-slot reference, from any source bit, the mask as bytes and as
        // bits, and through the boolean builder after a few slots already in it (any bit position).
        static void CheckBits(byte[] mask, Random random)
        {
            int valid = mask.Count(m => m != 0);
            int first = random.Next(0, 70);
            byte[] source = new byte[(first + valid + 7) / 8];
            random.NextBytes(source);
            bool Source(int k) => (source[(first + k) >> 3] >> ((first + k) & 7) & 1) != 0;
            var expected = new bool[mask.Length];
            for (int i = 0, j = 0; i < mask.Length; i++) expected[i] = mask[i] != 0 && Source(j++);
            string what = $"bits: {mask.Length} slots, {valid} valid, from bit {first}";

            int words = (mask.Length + 63) / 64;
            ulong[] slots = new ulong[words + 1];
            random.NextBytes(System.Runtime.InteropServices.MemoryMarshal.AsBytes(slots.AsSpan()));
            ulong past = slots[^1];
            MaskExpand.Bits(source, first, slots, mask);
            for (int i = 0; i < words * 64; i++)
                Assert.True((slots[i >> 6] >> (i & 63) & 1) == (i < mask.Length && expected[i] ? 1UL : 0), $"{what}, slot {i}");
            Assert.Equal(past, slots[^1]);

            int offset = random.Next(0, 13);
            byte[] bitmap = new byte[(offset + mask.Length + 7) / 8 + 1];
            for (int i = 0; i < mask.Length; i++)
            {
                if (mask[i] != 0) bitmap[(offset + i) >> 3] |= (byte)(1 << ((offset + i) & 7));
            }
            ulong[] fromBits = new ulong[words];
            MaskExpand.Bits(source, first, fromBits, SlotMask.FromBits(bitmap, offset, mask.Length));
            Assert.True(fromBits.AsSpan().SequenceEqual(slots.AsSpan(0, words)), $"{what}, mask as bits");

            if (valid > 0) Assert.Throws<ArgumentOutOfRangeException>(() => MaskExpand.Bits(source.AsSpan(0, (first + valid - 1) / 8), first, new ulong[words], mask));
            if (mask.Length > 64) Assert.Throws<ArgumentOutOfRangeException>(() => MaskExpand.Bits(source, first, new ulong[words - 1], mask));
            if (mask.Length == 0) return;

            int before = random.Next(0, 9);
            using var builder = new NativeBooleanBuilder();
            for (int i = 0; i < before; i++) builder.Append(i % 2 == 0);
            builder.AppendBits(System.Runtime.InteropServices.MemoryMarshal.AsBytes(slots.AsSpan(0, words)), 0, (SlotMask)mask);
            using var array = (Apache.Arrow.BooleanArray)builder.ExportArray();
            Assert.Equal(before + mask.Length, array.Length);
            Assert.Equal(mask.Length - valid, array.NullCount);
            for (int i = 0; i < mask.Length; i++)
                Assert.Equal(mask[i] != 0 ? expected[i] : null, array.GetValue(before + i));
        }

        static void Check<T>(byte[] mask, Random random) where T : unmanaged, IEquatable<T>
        {
            int valid = mask.Count(m => m != 0);
            T[] values = Random<T>(valid, random);
            T[] dictionary = Random<T>(17, random);
            int[] indices = [.. Enumerable.Range(0, valid).Select(_ => random.Next(dictionary.Length))];
            T[] expected = new T[mask.Length], gathered = new T[mask.Length];
            for (int i = 0, j = 0; i < mask.Length; i++)
            {
                if (mask[i] == 0) continue;
                gathered[i] = dictionary[indices[j]];
                expected[i] = values[j++];
            }
            string what = $"{typeof(T).Name}, {mask.Length} slots, {valid} valid";

            // The same mask as bits of a bitmap, from an odd offset, with garbage around it.
            int offset = random.Next(0, 13);
            byte[] bitmap = new byte[(offset + mask.Length + 7) / 8];
            random.NextBytes(bitmap);
            for (int i = 0; i < mask.Length; i++)
            {
                int bit = offset + i;
                bitmap[bit >> 3] = (byte)(mask[i] != 0 ? bitmap[bit >> 3] | 1 << (bit & 7) : bitmap[bit >> 3] & ~(1 << (bit & 7)));
            }
            SlotMask bits = SlotMask.FromBits(bitmap, offset, mask.Length);
            Assert.Equal(valid, bits.CountValid());
            Assert.True(bits.ToBytes(new byte[mask.Length]).SequenceEqual(mask.Select(m => m != 0 ? (byte)1 : (byte)0).ToArray()));
            for (int at = 0; at < mask.Length; at += 64)
            {
                int count = Math.Min(64, mask.Length - at);
                SlotMask bytes = mask;
                Assert.Equal(count == 64 ? bytes.Word(at) : bytes.PartialWord(at, count), count == 64 ? bits.Word(at) : bits.PartialWord(at, count));
            }
            T[] fromBits = Random<T>(mask.Length, random);
            values.CopyTo(fromBits, 0);
            MaskExpand.InPlace(fromBits.AsSpan(), valid, SlotMask.FromBits(bitmap, offset, mask.Length));
            Assert.True(fromBits.AsSpan().SequenceEqual(expected), $"in place from bits: {what}");
            fromBits = Random<T>(mask.Length, random);
            MaskExpand.Scatter<T>(values, fromBits, SlotMask.FromBits(bitmap, offset, mask.Length));
            Assert.True(fromBits.AsSpan().SequenceEqual(expected), $"scatter from bits: {what}");
            fromBits = Random<T>(mask.Length, random);
            MaskExpand.Gather<T>(dictionary, indices, fromBits, SlotMask.FromBits(bitmap, offset, mask.Length));
            Assert.True(fromBits.AsSpan().SequenceEqual(gathered), $"gather from bits: {what}");

            // The slots start as garbage and the one past the mask must stay untouched.
            T[] slots = Random<T>(mask.Length + 1, random);
            T past = slots[^1];
            values.CopyTo(slots, 0);
            MaskExpand.InPlace(slots.AsSpan(), valid, mask);
            Assert.True(slots.AsSpan(0, mask.Length).SequenceEqual(expected), $"in place: {what}");
            Assert.Equal(past, slots[^1]);

            slots = Random<T>(mask.Length + 1, random);
            past = slots[^1];
            MaskExpand.Scatter<T>(values, slots, mask);
            Assert.True(slots.AsSpan(0, mask.Length).SequenceEqual(expected), $"scatter: {what}");
            Assert.Equal(past, slots[^1]);

            slots = Random<T>(mask.Length + 1, random);
            past = slots[^1];
            MaskExpand.Gather<T>(dictionary, indices, slots, mask);
            Assert.True(slots.AsSpan(0, mask.Length).SequenceEqual(gathered), $"gather: {what}");
            Assert.Equal(past, slots[^1]);

            // A count of values other than the mask's valid slots is refused.
            T[] more = Random<T>(valid + 1, random);
            int[] moreIndices = [.. indices, 0];
            if (valid < mask.Length) Assert.Throws<ArgumentException>(() => MaskExpand.InPlace(Random<T>(mask.Length, random).AsSpan(), valid + 1, mask));
            Assert.Throws<ArgumentException>(() => MaskExpand.Scatter<T>(more, new T[mask.Length], mask));
            Assert.Throws<ArgumentException>(() => MaskExpand.Gather<T>(dictionary, moreIndices, new T[mask.Length], mask));
            if (valid == 0) return;
            Assert.Throws<ArgumentException>(() => MaskExpand.InPlace(Random<T>(mask.Length, random).AsSpan(), valid - 1, mask));
            Assert.Throws<ArgumentException>(() => MaskExpand.Scatter<T>(values.AsSpan(0, valid - 1), new T[mask.Length], mask));
            Assert.Throws<ArgumentException>(() => MaskExpand.Gather<T>(dictionary, indices.AsSpan(0, valid - 1), new T[mask.Length], mask));
        }

        static T[] Random<T>(int count, Random random) where T : unmanaged
        {
            var values = new T[count];
            random.NextBytes(System.Runtime.InteropServices.MemoryMarshal.AsBytes(values.AsSpan()));
            return values;
        }
    }

    private readonly record struct Triple(int A, int B, int C);

    [Fact]
    public void RleBitPacked_LevelsAsBytes_EncodeAsTheirUintsDo()
    {
        var random = new Random(255);
        for (int width = 0; width <= 8; width++)
        {
            for (int round = 0; round < 20; round++)
            {
                // Runs of 1 to 40 equal values: both RLE runs and bit-packed groups, with the group boundaries anywhere.
                List<byte> levels = [];
                while (levels.Count < 3000) levels.AddRange(Enumerable.Repeat((byte)random.Next(0, 1 << width), random.Next(1, 41)));
                var asBytes = new ArrayBufferWriter<byte>();
                var asUints = new ArrayBufferWriter<byte>();
                RleBitPackedEncoder.Encode<byte>([.. levels], width, asBytes);
                RleBitPackedEncoder.Encode<uint>([.. levels.Select(l => (uint)l)], width, asUints);
                Assert.Equal(asUints.WrittenSpan.ToArray(), asBytes.WrittenSpan.ToArray());
                var decoder = new RleBitPackedDecoder(asBytes.WrittenSpan, width);
                int[] read = new int[levels.Count];
                Assert.Equal(levels.Count, decoder.Read(read));
                Assert.Equal(levels.Select(l => (int)l), read);
            }
        }
    }

    private static T[] ReadAtOnce<T>(byte[] encoded, int width, int count, int most) where T : unmanaged, System.Numerics.IBinaryInteger<T>, System.Numerics.IMinMaxValue<T>
    {
        var read = new T[count + 1];
        read[count] = T.MaxValue;
        var decoder = new RleBitPackedDecoder(encoded, width);
        for (int done = 0; done < count;)
        {
            int chunk = Math.Min(most, count - done);
            Assert.Equal(chunk, decoder.Read(read.AsSpan(done, chunk)));
            done += chunk;
        }
        Assert.Equal(T.MaxValue, read[count]);
        return read[..count];
    }

    [Fact]
    public void RleBitPacked_ManyShortRunsOfBothKinds_ReadInAnyChunks()
    {
        var random = new Random(17);
        foreach (int width in (int[])[1, 2, 3, 7, 8, 9, 15, 20, 32])
        {
            for (int round = 0; round < 20; round++)
            {
                // Short runs, as writers emit for random levels: bit-packed groups and RLE runs of a few values.
                List<byte> data = [];
                List<int> expected = [];
                long limit = width == 32 ? uint.MaxValue : (1L << width) - 1;
                for (int run = 0; run < 60; run++)
                {
                    if (random.Next(2) == 0)
                    {
                        // Now and then long runs too (more than a 64-bit word of bits).
                        int count = random.Next(8) == 0 ? random.Next(60, 300) : random.Next(1, 20);
                        int value = (int)random.NextInt64(limit + 1);
                        Varint(data, (ulong)count << 1);
                        for (int k = 0; k < (width + 7) / 8; k++) data.Add((byte)((uint)value >> (8 * k)));
                        expected.AddRange(Enumerable.Repeat(value, count));
                    }
                    else
                    {
                        int groups = random.Next(8) == 0 ? random.Next(7, 40) : random.Next(1, 4);
                        int[] values = [.. Enumerable.Range(0, groups * 8).Select(_ => (int)random.NextInt64(limit + 1))];
                        Varint(data, ((ulong)groups << 1) | 1);
                        data.AddRange(Pack(values, width));
                        expected.AddRange(values);
                    }
                }
                if (round % 2 == 1)
                {
                    // A last bit-packed run cut short: two groups declared, the bytes of 5 values there.
                    int[] values = [.. Enumerable.Range(0, 16).Select(_ => (int)random.NextInt64(limit + 1))];
                    Varint(data, (2UL << 1) | 1);
                    data.AddRange(Pack(values, width).Take(5 * width / 8));
                    expected.AddRange(values.Take(5 * width / 8 * 8 / width));
                }

                byte[] encoded = [.. data];
                var decoder = new RleBitPackedDecoder(encoded, width);
                var read = new int[expected.Count + 5];
                int done = 0;
                while (true)
                {
                    int chunk = Math.Min(random.Next(1, 50), read.Length - done);
                    int got = decoder.Read(read.AsSpan(done, chunk));
                    done += got;
                    if (got < chunk || done == read.Length) break;
                }
                Assert.Equal(expected.Count, done);
                Assert.True(read.AsSpan(0, done).SequenceEqual(expected.ToArray()), $"width {width}, round {round}");

                // Many at once: whole short runs are taken by a loop of their own where there is room for them. What lies behind the values read is left alone.
                foreach (int room in (int[])[expected.Count, expected.Count - 1, random.Next(64, expected.Count)])
                {
                    Assert.Equal(expected.Take(room), ReadAtOnce<int>(encoded, width, room, 700));
                    if (width <= 8) Assert.Equal(expected.Take(room), ReadAtOnce<byte>(encoded, width, room, 700).Select(static v => (int)v));
                }

                // Gone on with by another decoder after every few values, read or skipped.
                RleBitPackedDecoder.Place place = default;
                Span<int> some = new int[50];
                for (int at = 0; at < expected.Count;)
                {
                    int chunk = Math.Min(random.Next(1, 50), expected.Count - at);
                    var next = new RleBitPackedDecoder(encoded, width, place);
                    if (random.Next(2) == 0) Assert.Equal(chunk, next.Skip(chunk));
                    else
                    {
                        Assert.Equal(chunk, next.Read(some[..chunk]));
                        Assert.Equal(expected.GetRange(at, chunk), some[..chunk].ToArray());
                    }
                    at += chunk;
                    place = next.At;
                }
                Assert.Equal(0, new RleBitPackedDecoder(encoded, width, place).Read(some));

                if (width == 1)
                {
                    // As bits, from an odd offset, in chunks: the same values, the bits before the offset kept.
                    int offset = random.Next(0, 13);
                    byte[] bitmap = new byte[(offset + expected.Count + 5 + 7) / 8 + 1];
                    random.NextBytes(bitmap);
                    byte[] before = (byte[])bitmap.Clone();
                    var bits = new RleBitPackedDecoder(encoded, 1);
                    int got = 0;
                    while (true)
                    {
                        int chunk = random.Next(1, 50);
                        int n = bits.ReadBits(bitmap, offset + got, Math.Min(chunk, expected.Count + 5 - got));
                        got += n;
                        if (n < chunk || got >= expected.Count + 5) break;
                    }
                    Assert.Equal(expected.Count, got);
                    for (int i = 0; i < offset; i++) Assert.Equal(Bits.Get(before, i), Bits.Get(bitmap, i));
                    for (int i = 0; i < got; i++) Assert.True(Bits.Get(bitmap, offset + i) == (expected[i] != 0), $"round {round}, bit {i}");

                    // All at once into a fresh bitmap: everything, or a prefix; the bits after it kept, the ones counted.
                    foreach (int want in (int[])[expected.Count + 5, expected.Count, random.Next(0, expected.Count + 1)])
                    {
                        byte[] all = new byte[(want + 7) / 8 + random.Next(0, 3)];
                        random.NextBytes(all);
                        byte[] old = (byte[])all.Clone();
                        int gotAll = RleBitPackedDecoder.ReadAllBits(encoded, all, want, out long ones);
                        int n = Math.Min(want, expected.Count);
                        Assert.Equal(n, gotAll);
                        Assert.Equal(expected.Take(n).Count(v => v != 0), ones);
                        for (int i = 0; i < n; i++) Assert.True(Bits.Get(all, i) == (expected[i] != 0), $"all at once: round {round}, bit {i} of {want}");
                        for (int i = n; i < all.Length * 8; i++) Assert.Equal(Bits.Get(old, i), Bits.Get(all, i));
                    }
                }
            }
        }

        // Damaged data is refused as a fresh decoder refuses it.
        Assert.Throws<ParquetFormatException>(() => RleBitPackedDecoder.ReadAllBits([4 << 1, 2], new byte[1], 4, out _));        // an RLE value wider than 1 bit
        Assert.Throws<ParquetFormatException>(() => RleBitPackedDecoder.ReadAllBits([4 << 1], new byte[1], 4, out _));           // an RLE run without its value
        Assert.Throws<ParquetFormatException>(() => RleBitPackedDecoder.ReadAllBits([0x81, 0x80], new byte[1], 4, out _));       // a header cut short
        Assert.Throws<ParquetFormatException>(() => RleBitPackedDecoder.ReadAllBits([.. Enumerable.Repeat((byte)0xFF, 11)], new byte[1], 4, out _)); // a header too long
        byte[] overflow = [.. Enumerable.Repeat((byte)0x80, 9), 0x02, 0x00]; // past 64 bits (it read as an empty run)
        Assert.Throws<ParquetFormatException>(() => RleBitPackedDecoder.ReadAllBits(overflow, new byte[1], 4, out _));
        Assert.Throws<ParquetFormatException>(() => new RleBitPackedDecoder(overflow, 1).Read(new int[4].AsSpan()));
        Assert.Throws<ArgumentOutOfRangeException>(() => RleBitPackedDecoder.ReadAllBits([2, 1], new byte[1], 9, out _));        // no room for the bits
        // A long varint header (a run of 200 ones) is read like a short one.
        byte[] ones200 = new byte[25];
        Assert.Equal(200, RleBitPackedDecoder.ReadAllBits([0x90, 0x03, 1], ones200, 200, out long set200));
        Assert.Equal(200, set200);
        Assert.All(ones200, b => Assert.Equal(0xFF, b));

        static void Varint(List<byte> data, ulong value)
        {
            for (; value >= 0x80; value >>= 7) data.Add((byte)(value | 0x80));
            data.Add((byte)value);
        }

        static byte[] Pack(int[] values, int width)
        {
            var packed = new byte[values.Length * width / 8];
            for (int i = 0; i < values.Length; i++)
            {
                for (int k = 0; k < width; k++)
                {
                    long bit = (long)i * width + k;
                    if (((uint)values[i] >> k & 1) != 0) packed[bit >> 3] |= (byte)(1 << (int)(bit & 7));
                }
            }
            return packed;
        }
    }

    [Fact]
    public void NativeMemoryPool_SizeClasses_AreTheSmallestThatFit()
    {
        Assert.Equal(-1, NativeMemoryPool.ClassOf(0));
        Assert.Equal(-1, NativeMemoryPool.ClassOf(64 * 1024 - 1));
        Assert.Equal(-1, NativeMemoryPool.ClassOf((1L << 30) + 1));
        long previous = 0;
        for (int c = 0; c < 57; c++)
        {
            long size = NativeMemoryPool.ClassSize(c);
            Assert.True(size > previous && size <= previous + previous / 4 + 1 || c == 0, $"class {c}: {size} after {previous}");
            Assert.Equal(c, NativeMemoryPool.ClassOf(size));
            if (c > 0) Assert.Equal(c, NativeMemoryPool.ClassOf(previous + 1));
            previous = size;
        }
        Assert.Equal(1L << 30, previous);
        Assert.Equal(64 * 1024, NativeMemoryPool.ClassSize(0));
    }

    [Fact]
    public void NonTemporal_CopyAndGather_EqualPlainWrites_AtEveryAlignment()
    {
        var random = new Random(23);
        foreach (int length in (int[])[0, 1, 31, 255, 256, 257, 300, 1000, 4096 + 17])
        {
            byte[] source = new byte[length + 8];
            random.NextBytes(source);
            for (int sourceOffset = 0; sourceOffset < 8; sourceOffset += 3)
            {
                for (int offset = 0; offset < 64; offset++)
                {
                    byte[] destination = new byte[length + 128];
                    random.NextBytes(destination);
                    byte[] before = (byte[])destination.Clone();
                    NonTemporal.Copy(source.AsSpan(sourceOffset, length), destination.AsSpan(offset, length));
                    Assert.True(destination.AsSpan(offset, length).SequenceEqual(source.AsSpan(sourceOffset, length)), $"copy of {length} at {offset}");
                    Assert.True(destination.AsSpan(0, offset).SequenceEqual(before.AsSpan(0, offset)));
                    Assert.True(destination.AsSpan(offset + length).SequenceEqual(before.AsSpan(offset + length)));
                }
            }
        }
        Assert.Throws<ArgumentException>(() => NonTemporal.Copy(new byte[10], new byte[9]));

        foreach (int n in (int[])[0, 1, 3, 15, 16, 17, 63, 64, 65, 1000])
        {
            Check<int>(n, random);
            Check<long>(n, random);
            Check<Int128>(n, random);
            Check<Triple>(n, random); // 12 bytes: plain writes
            Check<Half>(n, random);
        }

        static void Check<T>(int n, Random random) where T : unmanaged, IEquatable<T>
        {
            T[] dictionary = Random<T>(37, random);
            int[] indices = [.. Enumerable.Range(0, n).Select(_ => random.Next(dictionary.Length))];
            for (int offset = 0; offset < 4; offset++)
            {
                T[] destination = Random<T>(n + 8, random);
                T[] before = (T[])destination.Clone();
                NonTemporal.Gather<T>(dictionary, indices, destination.AsSpan(offset, n));
                for (int i = 0; i < destination.Length; i++)
                {
                    T expected = i >= offset && i < offset + n ? dictionary[indices[i - offset]] : before[i];
                    Assert.True(expected.Equals(destination[i]), $"{typeof(T).Name}: {n} values at {offset}, slot {i}");
                }
            }
            if (n > 0) Assert.Throws<ArgumentException>(() => NonTemporal.Gather<T>(dictionary, indices, new T[n - 1]));

            // The same, last to first.
            T[] turned = [.. indices.Reverse().Select(i => dictionary[i])];
            byte[] raw = [0, .. System.Runtime.InteropServices.MemoryMarshal.AsBytes<T>([.. indices.Select(i => dictionary[i])])]; // read from no alignment
            for (int offset = 0; offset < 33; offset++)
            {
                T[] before = Random<T>(n + 40, random), gathered = [.. before], copied = [.. before];
                NonTemporal.GatherTurned<T>(dictionary, indices, gathered.AsSpan(offset, n));
                NonTemporal.CopyTurned(raw.AsSpan(1), copied.AsSpan(offset, n));
                T[] expected = [.. before.AsSpan(0, offset), .. turned, .. before.AsSpan(offset + n)];
                Assert.True(expected.AsSpan().SequenceEqual(gathered), $"{typeof(T).Name}: {n} gathered at {offset}");
                Assert.True(expected.AsSpan().SequenceEqual(copied), $"{typeof(T).Name}: {n} copied at {offset}");
            }
            Assert.Throws<ArgumentException>(() => NonTemporal.GatherTurned<T>(dictionary, indices, new T[n + 1]));
            Assert.Throws<ArgumentException>(() => NonTemporal.CopyTurned<T>(raw.AsSpan(1), new T[n + 1]));
        }

        static T[] Random<T>(int count, Random random) where T : unmanaged
        {
            var values = new T[count];
            random.NextBytes(System.Runtime.InteropServices.MemoryMarshal.AsBytes(values.AsSpan()));
            return values;
        }
    }

    [Fact]
    public void BinaryViewBuilder_WritesPastCaches_BuildsTheSameViews()
    {
        var random = new Random(29);
        foreach (int rows in (int[])[0, 1, 255, 256, 257, 1000, 3000])
        {
            foreach (bool nulls in (bool[])[false, true])
            {
                // Lengths: inline (≤ 12), long, and now and then larger than a staging block (16 KiB).
                byte[] mask = nulls ? [.. Enumerable.Range(0, rows).Select(_ => (byte)(random.Next(4) == 0 ? 0 : 1))] : [];
                int valid = nulls ? mask.Count(m => m != 0) : rows;
                int[] lengths = [.. Enumerable.Range(0, valid).Select(_ => random.Next(10) switch { 0 => random.Next(20_000, 40_000), < 5 => random.Next(0, 13), _ => random.Next(13, 200) })];
                var source = new List<byte>();
                int[] starts = new int[valid];
                for (int j = 0; j < valid; j++)
                {
                    source.AddRange(new byte[3]); // gaps, as length prefixes leave in a page
                    starts[j] = source.Count;
                    byte[] value = new byte[lengths[j]];
                    random.NextBytes(value);
                    source.AddRange(value);
                }
                byte[] bytes = [.. source];
                long longBytes = lengths.Where(l => l > NativeBinaryViewBuilder.MaxInline).Sum(l => (long)l);

                string[] Build(bool pastCaches)
                {
                    using var builder = new NativeBinaryViewBuilder(Apache.Arrow.Types.BinaryViewType.Default) { WritesPastCaches = pastCaches };
                    builder.AppendValues(bytes, starts, lengths, mask, longBytes);
                    using var array = (Apache.Arrow.BinaryViewArray)builder.ExportArray();
                    Assert.Equal(rows, array.Length);
                    return [.. Enumerable.Range(0, rows).Select(i => array.IsNull(i) ? "null" : Convert.ToHexString(array.GetBytes(i)))];
                }

                Assert.Equal(Build(false), Build(true));
            }
        }
    }

    [Fact]
    public void Bits_CopyFillCountAndWord_EqualBitByBit()
    {
        var random = new Random(31);
        foreach (int length in (int[])[1, 2, 8, 9, 17, 40])
        {
            byte[] source = new byte[length];
            random.NextBytes(source);
            int bitsIn = length * 8;
            for (int from = 0; from < Math.Min(bitsIn, 20); from += 3)
            {
                // Word: the bits from `from`, those past the bitmap reading as 0.
                ulong expectedWord = 0;
                for (int k = 0; k < 64 && from + k < bitsIn; k++) expectedWord |= (Bit(source, from + k) ? 1UL : 0) << k;
                Assert.Equal(expectedWord, Bits.Word(source, from));
                for (int count = 0; from + count <= bitsIn; count += count < 20 ? 1 : 13)
                {
                    Assert.Equal(Enumerable.Range(from, count).Count(i => Bit(source, i)), Bits.Count(source, from, count));
                    foreach (int to in (int[])[0, 1, 7, 8, 13])
                    {
                        // Destinations exactly as long as needed (the slow ends) and with room to spare.
                        foreach (int spare in (int[])[0, 9])
                        {
                            byte[] destination = new byte[(to + count + 7) / 8 + spare];
                            random.NextBytes(destination);
                            byte[] expected = (byte[])destination.Clone();
                            for (int i = 0; i < count; i++) SetBit(expected, to + i, Bit(source, from + i));
                            Bits.Copy(source, from, destination, to, count);
                            Assert.True(expected.AsSpan().SequenceEqual(destination), $"copy {count} bits {from} → {to} ({length} bytes, spare {spare})");

                            bool value = random.Next(2) == 0;
                            for (int i = 0; i < count; i++) SetBit(expected, to + i, value);
                            Bits.Fill(destination, to, count, value);
                            Assert.True(expected.AsSpan().SequenceEqual(destination), $"fill {count} bits at {to} with {value}");
                        }
                    }
                }
            }
        }
        Assert.Throws<ArgumentOutOfRangeException>(() => Bits.Copy(new byte[1], 4, new byte[2], 0, 5));
        Assert.Throws<ArgumentOutOfRangeException>(() => Bits.Fill(new byte[1], 4, 5, true));

        static bool Bit(byte[] bitmap, int i) => (bitmap[i >> 3] >> (i & 7) & 1) != 0;
        static void SetBit(byte[] bitmap, int i, bool value) =>
            bitmap[i >> 3] = (byte)(value ? bitmap[i >> 3] | 1 << (i & 7) : bitmap[i >> 3] & ~(1 << (i & 7)));
    }

    [Fact]
    public void SnappyBlock_DecodesWhatSnappierEncodes_AndRejectsDamage()
    {
        var random = new Random(5);
        List<byte[]> inputs = [[], [42], "abcabcabcabcabcabcabcabcabcabcabcabcabcabcabc"u8.ToArray()];
        foreach (int size in (int[])[1, 7, 15, 16, 17, 63, 64, 65, 1000, 70_000, 300_000])
        {
            byte[] noise = new byte[size];
            random.NextBytes(noise);
            inputs.Add(noise);
            byte[] text = new byte[size];
            for (int i = 0; i < size; i++) text[i] = (byte)"lorem ipsum dolor sit amet "[(i * 7 + i / 13) % 27];
            inputs.Add(text);
            byte[] runs = new byte[size];
            for (int i = 0; i < size; i++) runs[i] = (byte)(i / (1 + i % 9) % 3); // short periods: overlapping copies
            inputs.Add(runs);
        }
        foreach (byte[] input in inputs)
        {
            byte[] compressed = new byte[Snappier.Snappy.GetMaxCompressedLength(input.Length)];
            int n = Snappier.Snappy.Compress(input, compressed);
            byte[] output = new byte[input.Length];
            Assert.Equal(input.Length, SnappyBlock.UncompressedLength(compressed.AsSpan(0, n)));
            Assert.Equal(input.Length, SnappyBlock.Decompress(compressed.AsSpan(0, n), output));
            Assert.True(output.AsSpan().SequenceEqual(input), $"{input.Length} bytes");

            if (n < 2) continue;
            for (int round = 0; round < 50; round++)
            {
                byte[] damaged = compressed[..n];
                damaged[random.Next(n)] ^= (byte)random.Next(1, 256);
                int cut = random.Next(2) == 0 ? n : random.Next(n);
                try
                {
                    SnappyBlock.Decompress(damaged.AsSpan(0, cut), new byte[input.Length]);
                }
                catch (InvalidDataException)
                {
                }
            }
        }
    }

    /// <summary>A block in parts gives what it gives whole, damaged or not; one whose 64 KB are not by themselves is left to be decoded whole.</summary>
    [Fact]
    public void SnappyParts_DecodeWhatTheWholeBlockHolds_OrNothing()
    {
        Random random = new(11);
        byte[] text = new byte[400_000], parted = new byte[text.Length], whole = new byte[text.Length];
        for (int i = 0; i < text.Length; i++) text[i] = random.Next(6) > 0 && i > 50 ? text[i - 50] : (byte)random.Next('a', 'z');
        byte[] compressed = Compressed(text);
        foreach (int parts in (int[])[1, 3, 5, 16])
        {
            parted.AsSpan().Clear();
            Assert.True(SnappyParts.TryDecompress(compressed, parted, parts, null), $"{parts} parts");
            Assert.True(parted.AsSpan().SequenceEqual(text), $"{parts} parts");
        }

        // Damaged: refused, or exactly what the whole block gives.
        for (int round = 0; round < 300; round++)
        {
            byte[] damaged = [.. compressed];
            damaged[random.Next(3, damaged.Length)] ^= (byte)random.Next(1, 256);
            ReadOnlySpan<byte> read = damaged.AsSpan(0, round % 3 == 0 ? random.Next(100, damaged.Length) : damaged.Length);
            if (!SnappyParts.TryDecompress(read, parted, 4, null)) continue;
            SnappyBlock.Decompress(read, whole);
            Assert.True(parted.AsSpan().SequenceEqual(whole), $"round {round}");
        }

        // Written in blocks of another size (two of them one after the other, no element at a boundary), and with copies from before one.
        byte[] uneven = [.. Length(text.Length), .. Elements(text.AsSpan(0, 100_001)), .. Elements(text.AsSpan(100_001))];
        Assert.False(SnappyParts.TryDecompress(uneven, parted, 4, null));
        SnappyBlock.Decompress(uneven, whole);
        Assert.True(whole.AsSpan().SequenceEqual(text));
        List<byte> back = [.. Length(6 * 65536)];
        for (int f = 0; f < 6; f++)
        {
            int literal = f == 0 ? 65536 : 65536 - 60;
            if (f > 0) back.AddRange([59 << 2 | 2, 1000 & 0xFF, 1000 >> 8]);
            back.AddRange([61 << 2, (byte)(literal - 1), (byte)(literal - 1 >> 8), .. text.AsSpan(f * 1000, literal)]);
        }
        Assert.False(SnappyParts.TryDecompress(CollectionsMarshal.AsSpan(back), parted.AsSpan(0, 6 * 65536), 3, null));
        Assert.Equal(6 * 65536, SnappyBlock.Decompress(CollectionsMarshal.AsSpan(back), whole.AsSpan(0, 6 * 65536)));

        static byte[] Compressed(ReadOnlySpan<byte> plain)
        {
            byte[] into = new byte[Snappier.Snappy.GetMaxCompressedLength(plain.Length)];
            return into[..Snappier.Snappy.Compress(plain, into)];
        }

        static byte[] Elements(ReadOnlySpan<byte> plain) => Compressed(plain)[Length(plain.Length).Length..];

        static byte[] Length(int n) => [.. n >= 1 << 14 ? (byte[])[(byte)(n | 0x80), (byte)(n >> 7 | 0x80), (byte)(n >> 14)] : throw new ArgumentOutOfRangeException(nameof(n))];
    }

    // Bytes after an operation: around the fast loop's margin (80) on both buffers, the operation lands in the fast loop
    // or in the checked tail. Filled by a literal, the input and output ends are close; by copies, the input ends
    // first (3 bytes in for 64 out).
    private static readonly int[] SnappyAfter = [0, 1, 7, 8, 15, 16, 40, 63, 64, 65, 71, 72, 73, 79, 80, 81, 100, 200, 600];

    [Fact]
    public void SnappyBlock_DecodesEveryCopyAndLiteral_InTheFastLoopAndTheCheckedTail()
    {
        var random = new Random(11);
        int[] lengths = [.. Enumerable.Range(1, 20), 24, 31, 32, 33, 47, 48, 49, 63, 64];
        foreach (int kind in (int[])[1, 2, 4])
        {
            foreach (int offset in (int[])[1, 2, 3, 4, 5, 6, 7, 8, 9, 12, 15, 16, 17, 31, 64, 100])
            {
                foreach (int n in kind == 1 ? Enumerable.Range(4, 8) : lengths)
                {
                    foreach (int after in SnappyAfter)
                    {
                        foreach (bool copies in (bool[])[false, true])
                        {
                            var block = new SnappyStream(random);
                            block.Literal(Math.Max(offset, 20));
                            block.Copy(kind, offset, n);
                            block.Fill(after, copies);
                            AssertSnappyDecodes(block);
                        }
                    }
                }
            }
        }

        // Literals: short ones up to 60, long ones with their length in 1-4 bytes (a short length written long too).
        foreach (int length in (int[])[1, 15, 16, 17, 33, 48, 49, 60, 61, 62, 100, 256, 257, 1000, 70_000])
        {
            foreach (int lengthBytes in (int[])[0, 1, 2, 3, 4])
            {
                if (lengthBytes == 0 ? length > 60 : length - 1 >= 1L << (8 * lengthBytes)) continue;
                foreach (int after in SnappyAfter)
                {
                    foreach (bool copies in (bool[])[false, true])
                    {
                        var block = new SnappyStream(random);
                        block.Literal(30);
                        block.Literal(length, lengthBytes);
                        block.Fill(after, copies);
                        AssertSnappyDecodes(block);
                    }
                }
            }
        }
    }

    [Fact]
    public void SnappyBlock_RejectsBadOffsetsAndLengths_InTheFastLoopAndTheCheckedTail()
    {
        var random = new Random(13);
        foreach (int before in (int[])[20, 300])
        {
            foreach (int after in SnappyAfter)
            {
                foreach (bool copies in (bool[])[false, true])
                {
                    Rejects(block => block.Copy(2, 0, 8, apply: false)); // offset 0
                    Rejects(block => block.Copy(1, before + 1, 8, apply: false)); // one byte before the start
                    Rejects(block => block.Copy(2, before + 1, 64, apply: false));
                    Rejects(block => block.Copy(4, 1L << 31, 8, apply: false));
                    Rejects(block => block.Copy(4, uint.MaxValue, 8, apply: false));
                    Rejects(block => block.Copy(2, before + 1, 17, apply: false)); // over 16 bytes: not the fast path's
                    Rejects(block => block.Copy(4, before + 1, 8, apply: false));
                    Rejects(block => block.Copy(4, 0x800000 + before, 8, apply: false)); // what marks a copy as not the fast path's, as an offset
                    Rejects(block => block.Copy(4, 0x800000 + 8, 64, apply: false));
                    Rejects(block => { block.Literal(3); block.Copy(1, before + 4, 8, apply: false); }); // right after a short literal
                    Rejects(block => { block.Literal(7); block.Copy(2, 0, 4, apply: false); });
                    // One byte more than declared, wherever the overrun falls.
                    Rejects(block => block.Copy(2, 1, 64), shortBy: 1);
                    Rejects(block => block.Literal(60), shortBy: 1);
                    Rejects(block => block.Literal(200, 2), shortBy: 1);
                    // A long literal longer than the input left.
                    Rejects(block => block.LiteralHeader(1000 + after, 2));
                    Rejects(block => block.LiteralHeader(int.MaxValue, 4));

                    void Rejects(Action<SnappyStream> write, int shortBy = 0)
                    {
                        var block = new SnappyStream(random);
                        block.Literal(before);
                        write(block);
                        block.Fill(after, copies);
                        byte[] encoded = block.Encode(block.Plain.Count - shortBy);
                        Assert.Throws<InvalidDataException>(() => SnappyBlock.Decompress(encoded, new byte[block.Plain.Count - shortBy]));
                        if (!OperatingSystem.IsLinux()) return;
                        using var source = GuardedMemory.Block.Copy(encoded);
                        using var destination = new GuardedMemory.Block(block.Plain.Count - shortBy);
                        Assert.Throws<InvalidDataException>(() => SnappyBlock.Decompress(source.GetSpan(), destination.GetSpan()));
                    }
                }
            }
        }
    }

    /// <summary>
    /// A copy over 16 bytes whose 2-byte offset reaches before the start, by every amount the table's mark for such
    /// copies could hide (the offset less the mark must not pass for one inside the bytes written).
    /// </summary>
    [Fact]
    public void SnappyBlock_RejectsFarOffsetsOfLongCopies()
    {
        var random = new Random(17);
        foreach (int before in (int[])[0x1100, 0x8100])
        {
            foreach (int offset in (int[])[before + 1, 0x8008, 0x9000, 0xFFFF])
            {
                if (offset <= before) continue;
                foreach (int n in (int[])[16, 17, 64])
                {
                    var block = new SnappyStream(random);
                    block.Literal(before);
                    block.Copy(2, offset, n, apply: false);
                    block.Fill(300, copies: false);
                    byte[] encoded = block.Encode(block.Plain.Count);
                    Assert.Throws<InvalidDataException>(() => SnappyBlock.Decompress(encoded, new byte[block.Plain.Count]));
                }
            }
        }
    }

    /// <summary>
    /// Bytes that repeat: every offset from 1 to 17 (16 and 17 repeat nothing within a block) with every length, alone and right after a literal of 1 to 8 bytes
    /// (up to 7 run straight into the copy), in the fast loop and in the checked tail.
    /// </summary>
    [Fact]
    public void SnappyBlock_RepeatsEveryPeriod_AfterEveryShortLiteral()
    {
        var random = new Random(19);
        foreach (int offset in Enumerable.Range(1, 17))
        {
            foreach (int n in Enumerable.Range(1, 64))
            {
                foreach (int literal in Enumerable.Range(0, 9))
                {
                    foreach (int after in (int[])[0, 90, 600])
                    {
                        var block = new SnappyStream(random);
                        block.Literal(Math.Max(offset, 20));
                        if (literal > 0) block.Literal(literal);
                        block.Copy(n is >= 4 and <= 11 && random.Next(2) == 0 ? 1 : random.Next(4) == 0 ? 4 : 2, offset, n);
                        block.Fill(after, copies: random.Next(2) == 0);
                        AssertSnappyDecodes(block);
                    }
                }
            }
        }
    }

    /// <summary>
    /// The step that writes furthest in the fast loop (a literal of 1 to 7 bytes run straight into a copy of four
    /// blocks, or of a repeated word) with every number of bytes after it around the margin: just inside the fast
    /// loop, just outside it.
    /// </summary>
    [Fact]
    public void SnappyBlock_ShortLiteralThenCopy_AtEveryDistanceFromTheMargin()
    {
        var random = new Random(29);
        foreach (var (kind, offset, n) in ((int, int, int)[])[(4, 20, 1), (2, 20, 17), (2, 20, 64), (2, 20, 8), (1, 20, 11), (2, 3, 64), (2, 9, 57), (2, 8, 64), (2, 1, 1)])
        {
            foreach (int literal in (int[])[1, 6, 7, 8])
            {
                for (int after = 56; after <= 100; after++)
                {
                    var block = new SnappyStream(random);
                    block.Literal(20);
                    block.Literal(literal);
                    block.Copy(kind, offset, n);
                    block.Literal(after);
                    AssertSnappyDecodes(block);
                }
            }
        }
    }

    /// <summary>
    /// Copies from far back are decoded, not only refused: 2-byte offsets with their top bit set (up to 16 bytes, and
    /// over 16, which the table marks) and 4-byte offsets past 64 KiB, in the fast loop and in the checked tail.
    /// </summary>
    [Fact]
    public void SnappyBlock_DecodesFarCopies()
    {
        var random = new Random(31);
        foreach (int before in (int[])[0x9000, 0xFFFF, 70_000])
        {
            foreach (int after in (int[])[0, 300])
            {
                foreach (int n in (int[])[1, 8, 16, 17, 64])
                {
                    foreach (var (kind, offset) in ((int, int)[])[(2, 0x8000), (2, 0x8008), (2, 0xFFFF), (4, 0x8008), (4, 0x10001), (4, before)])
                    {
                        if (offset > before) continue;
                        var block = new SnappyStream(random);
                        block.Literal(before);
                        block.Copy(kind, offset, n);
                        block.Literal(3);
                        block.Copy(kind, offset, n); // right after a short literal
                        block.Fill(after, copies: false);
                        AssertSnappyDecodes(block);
                    }
                }
            }
        }
    }

    /// <summary>
    /// Streams of random operations (literals of every class of length, copies of every kind, near and far, short
    /// periods) decode to what the naive decoder gives, whole and by prefixes; damaged, they are refused or decoded
    /// without touching memory outside the buffers (guard pages on Linux).
    /// </summary>
    [Fact]
    public void SnappyBlock_DecodesRandomOperations_AndSurvivesTheirDamage()
    {
        var random = new Random(23);
        for (int round = 0; round < 4000; round++)
        {
            var block = new SnappyStream(random);
            int size = random.Next(4) == 0 ? random.Next(200) : random.Next(200, 3000);
            while (block.Plain.Count < size)
            {
                if (block.Plain.Count == 0 || random.Next(5) < 2)
                {
                    int length = random.Next(8) switch { < 4 => random.Next(1, 8), 4 or 5 => random.Next(8, 17), 6 => random.Next(17, 61), _ => random.Next(61, 400) };
                    block.Literal(length, random.Next(6) == 0 ? random.Next(length <= 256 ? 1 : 2, 5) : -1);
                }
                else
                {
                    int written = block.Plain.Count;
                    int offset = random.Next(3) switch { 0 => random.Next(1, Math.Min(written, 17) + 1), 1 => random.Next(1, Math.Min(written, 200) + 1), _ => random.Next(1, written + 1) };
                    int kind = random.Next(8) == 0 ? 4 : offset < 2048 && random.Next(2) == 0 ? 1 : 2;
                    block.Copy(kind, offset, kind == 1 ? random.Next(4, 12) : random.Next(3) == 0 ? random.Next(17, 65) : random.Next(1, 17));
                }
            }
            AssertSnappyDecodes(block);
            if (round % 40 == 0) AssertSnappyPrefixes(block);

            byte[] encoded = block.Encode(block.Plain.Count);
            for (int k = 0; k < 4; k++)
            {
                byte[] damaged = [.. encoded];
                for (int flips = random.Next(1, 4); flips > 0; flips--) damaged[random.Next(damaged.Length)] ^= (byte)(1 << random.Next(8));
                int cut = random.Next(4) == 0 ? random.Next(damaged.Length + 1) : damaged.Length;
                using GuardedMemory.Block? source = OperatingSystem.IsLinux() ? GuardedMemory.Block.Copy(damaged.AsSpan(0, cut)) : null;
                using GuardedMemory.Block? destination = OperatingSystem.IsLinux() ? new GuardedMemory.Block(block.Plain.Count) : null;
                try
                {
                    SnappyBlock.Decompress(source is null ? damaged.AsSpan(0, cut) : source.GetSpan(), destination is null ? new byte[block.Plain.Count] : destination.GetSpan());
                }
                catch (InvalidDataException)
                {
                }
            }
        }
    }

    /// <summary>
    /// A prefix of every length decodes to at least that many leading bytes of the whole, wherever it ends: inside a
    /// literal (short or long), an overlapping copy, the fast loop or the checked tail; from and into memory ending at
    /// a guard page on Linux.
    /// </summary>
    [Fact]
    public void SnappyBlock_Prefix_OfEveryLength_IsTheWholesStart()
    {
        var random = new Random(17);
        foreach (int kind in (int[])[1, 2, 4])
        {
            foreach (int offset in (int[])[1, 3, 7, 8, 16, 64])
            {
                foreach (int n in kind == 1 ? (int[])[4, 11] : [4, 11, 17, 33, 64])
                {
                    foreach (int after in (int[])[0, 40, 79, 80, 81, 200])
                    {
                        var block = new SnappyStream(random);
                        block.Literal(Math.Max(offset, 20));
                        block.Copy(kind, offset, n);
                        block.Fill(after, copies: after % 2 == 0);
                        AssertSnappyPrefixes(block);
                    }
                }
            }
        }
        foreach (int length in (int[])[16, 60, 61, 257, 1000])
        {
            foreach (int after in (int[])[0, 81, 200])
            {
                var block = new SnappyStream(random);
                block.Literal(30);
                block.Literal(length);
                block.Fill(after, copies: true);
                AssertSnappyPrefixes(block);
            }
        }

        // Pages as a writer compresses them: prefixes at chosen lengths.
        byte[] text = new byte[300_000];
        for (int i = 0; i < text.Length; i++) text[i] = (byte)"lorem ipsum dolor sit amet "[(i * 7 + i / 13) % 27];
        byte[] noise = new byte[70_000];
        random.NextBytes(noise);
        foreach (byte[] input in (byte[][])[text, noise])
        {
            byte[] compressed = new byte[Snappier.Snappy.GetMaxCompressedLength(input.Length)];
            compressed = compressed[..Snappier.Snappy.Compress(input, compressed)];
            foreach (int minimum in (int[])[0, 1, 4, 100, 4096, 65_535, input.Length / 2, input.Length - 1, input.Length])
            {
                byte[] output = new byte[input.Length];
                int written = SnappyBlock.DecompressPrefix(compressed, output, minimum);
                Assert.InRange(written, minimum, input.Length);
                Assert.True(output.AsSpan(0, written).SequenceEqual(input.AsSpan(0, written)), $"{minimum} of {input.Length}");
            }
            // Damaged or cut data: refused, or a prefix decoded; never a read or write outside the buffers.
            for (int round = 0; round < 200; round++)
            {
                byte[] damaged = [.. compressed];
                damaged[random.Next(damaged.Length)] ^= (byte)random.Next(1, 256);
                damaged = damaged[..(random.Next(2) == 0 ? damaged.Length : random.Next(damaged.Length))];
                int minimum = random.Next(input.Length + 1);
                try
                {
                    if (OperatingSystem.IsLinux())
                    {
                        using var source = GuardedMemory.Block.Copy(damaged);
                        using var destination = new GuardedMemory.Block(input.Length);
                        Assert.InRange(SnappyBlock.DecompressPrefix(source.GetSpan(), destination.GetSpan(), minimum), minimum, input.Length);
                    }
                    else Assert.InRange(SnappyBlock.DecompressPrefix(damaged, new byte[input.Length], minimum), minimum, input.Length);
                }
                catch (InvalidDataException)
                {
                }
            }
        }
        Assert.Throws<ArgumentOutOfRangeException>(() => SnappyBlock.DecompressPrefix(new byte[] { 3, 8, 1, 2, 3 }, new byte[3], 4));
    }

    /// <summary>
    /// The start of a page of every codec offered read alone is the start of the whole page, at least the bytes asked
    /// for (two gzip members too; inside the first Zstandard block, at its end or past it, the thread's decoder ready
    /// for whole pages after it); Brotli and the deprecated LZ4 are not offered; damage in the part decoded is refused.
    /// </summary>
    [Fact]
    public void PageCodecs_Prefix_IsTheWholePagesStart()
    {
        var random = new Random(19);
        byte[] text = new byte[300_000];
        for (int i = 0; i < text.Length; i++) text[i] = (byte)"lorem ipsum dolor sit amet "[(i * 7 + i / 13) % 27];
        byte[] noise = new byte[70_000];
        random.NextBytes(noise);
        CompressionCodec[] codecs = [CompressionCodec.Uncompressed, CompressionCodec.Snappy, CompressionCodec.Gzip, CompressionCodec.Zstd, CompressionCodec.Lz4Raw];
        foreach (CompressionCodec codec in (CompressionCodec[])[CompressionCodec.Brotli, CompressionCodec.Lz4, CompressionCodec.Lzo])
        {
            Assert.False(PageCodecs.CanDecompressPrefix(codec));
            Assert.Throws<ParquetFormatException>(() => PageCodecs.DecompressPrefix(codec, new byte[8], new byte[8], 4));
        }
        foreach (CompressionCodec codec in codecs)
        {
            Assert.True(PageCodecs.CanDecompressPrefix(codec));
            foreach (byte[] input in (byte[][])[text, noise, [1, 2, 3, 4, 5]])
            {
                byte[] page = Compress(codec, input);
                if (codec == CompressionCodec.Gzip) page = [.. page, .. Compress(codec, input)]; // two members, as some writers concatenate
                int length = codec == CompressionCodec.Gzip ? 2 * input.Length : input.Length;
                byte[] whole = new byte[length];
                PageCodecs.Decompress(codec, page, whole);
                foreach (int minimum in (int[])[0, 1, 4, 100, 131_071, 131_072, 131_073, 200_000, length / 2, length - 1, length])
                {
                    if (minimum < 0 || minimum > length) continue;
                    byte[] output = new byte[length];
                    int written = PageCodecs.DecompressPrefix(codec, page, output, minimum);
                    Assert.InRange(written, minimum, length);
                    Assert.True(output.AsSpan(0, written).SequenceEqual(whole.AsSpan(0, written)), $"{codec} {minimum} of {length}");
                    byte[] again = new byte[length];
                    PageCodecs.Decompress(codec, page, again); // the thread's decoder is ready for a whole page
                    Assert.Equal(whole, again);
                }
            }
            if (codec == CompressionCodec.Uncompressed) continue;
            byte[] compressed = Compress(codec, text);
            int refused = 0;
            for (int round = 0; round < 50; round++)
            {
                byte[] damaged = [.. compressed];
                for (int k = 0; k < 8; k++) damaged[random.Next(Math.Min(64, damaged.Length))] ^= (byte)random.Next(1, 256); // in the part decoded
                try
                {
                    PageCodecs.DecompressPrefix(codec, damaged, new byte[text.Length], 1000);
                }
                catch (ParquetFormatException)
                {
                    refused++;
                }
            }
            Assert.True(refused > 0, $"{codec}: no damaged page refused");
        }

        static byte[] Compress(CompressionCodec codec, byte[] input)
        {
            byte[] page = new byte[PageCodecs.MaxCompressedLength(codec, input.Length)];
            return page[..PageCodecs.Compress(codec, input, page)];
        }
    }

    private static void AssertSnappyPrefixes(SnappyStream block)
    {
        byte[] encoded = block.Encode(block.Plain.Count);
        byte[] expected = [.. block.Plain];
        using GuardedMemory.Block? source = OperatingSystem.IsLinux() ? GuardedMemory.Block.Copy(encoded) : null;
        using GuardedMemory.Block? destination = OperatingSystem.IsLinux() ? new GuardedMemory.Block(expected.Length) : null;
        byte[] array = new byte[expected.Length];
        for (int minimum = 0; minimum <= expected.Length; minimum++)
        {
            Span<byte> output = destination is null ? array : destination.GetSpan();
            output.Fill(0xCD);
            int written = SnappyBlock.DecompressPrefix(source is null ? encoded : source.GetSpan(), output, minimum);
            Assert.InRange(written, minimum, expected.Length);
            Assert.True(output[..written].SequenceEqual(expected.AsSpan(0, written)), $"{minimum} of {expected.Length}");
        }
    }

    /// <summary>Decodes into a poisoned array, and on Linux from and into memory ending at a guard page (an over-read or over-write faults).</summary>
    private static void AssertSnappyDecodes(SnappyStream block)
    {
        byte[] encoded = block.Encode(block.Plain.Count);
        byte[] expected = [.. block.Plain];
        byte[] output = new byte[expected.Length];
        output.AsSpan().Fill(0xCD);
        Assert.Equal(expected.Length, SnappyBlock.Decompress(encoded, output));
        Assert.True(output.AsSpan().SequenceEqual(expected));
        if (!OperatingSystem.IsLinux()) return;
        using var source = GuardedMemory.Block.Copy(encoded);
        using var destination = new GuardedMemory.Block(expected.Length);
        destination.GetSpan().Fill(0xCD);
        Assert.Equal(expected.Length, SnappyBlock.Decompress(source.GetSpan(), destination.GetSpan()));
        Assert.True(destination.GetSpan().SequenceEqual(expected));
    }

    /// <summary>A hand-written raw Snappy stream, and its bytes decoded the naive way (byte by byte).</summary>
    private sealed class SnappyStream(Random random)
    {
        private readonly List<byte> _ops = [];

        public List<byte> Plain { get; } = [];

        /// <summary>
        /// A literal of random bytes, its length - 1 in the tag (<paramref name="lengthBytes"/> 0) or in 1-4 bytes after
        /// it; by default the shortest way.
        /// </summary>
        public void Literal(int length, int lengthBytes = -1)
        {
            LiteralHeader(length, lengthBytes);
            for (int i = 0; i < length; i++)
            {
                byte b = (byte)random.Next(256);
                _ops.Add(b);
                Plain.Add(b);
            }
        }

        /// <summary>A literal's tag and length alone.</summary>
        public void LiteralHeader(long length, int lengthBytes)
        {
            if (lengthBytes < 0) lengthBytes = length <= 60 ? 0 : length <= 256 ? 1 : length <= 65536 ? 2 : 3;
            if (lengthBytes == 0)
            {
                _ops.Add((byte)((length - 1) << 2));
                return;
            }
            _ops.Add((byte)((59 + lengthBytes) << 2));
            for (int i = 0; i < lengthBytes; i++) _ops.Add((byte)((length - 1) >> (8 * i)));
        }

        /// <summary>A copy with a 1-, 2- or 4-byte offset (<paramref name="kind"/>); unless <paramref name="apply"/>, the plain bytes get zeros.</summary>
        public void Copy(int kind, long offset, int n, bool apply = true)
        {
            switch (kind)
            {
                case 1:
                    _ops.Add((byte)(1 | (n - 4) << 2 | (int)(offset >> 8) << 5));
                    _ops.Add((byte)offset);
                    break;
                case 2:
                    _ops.Add((byte)(2 | (n - 1) << 2));
                    _ops.Add((byte)offset);
                    _ops.Add((byte)(offset >> 8));
                    break;
                default:
                    _ops.Add((byte)(3 | (n - 1) << 2));
                    for (int i = 0; i < 4; i++) _ops.Add((byte)(offset >> (8 * i)));
                    break;
            }
            for (int i = 0; i < n; i++) Plain.Add(apply ? Plain[^(int)offset] : (byte)0);
        }

        /// <summary><paramref name="bytes"/> more bytes: one literal, or copies of 20 bytes back.</summary>
        public void Fill(int bytes, bool copies)
        {
            if (!copies)
            {
                if (bytes > 0) Literal(bytes);
                return;
            }
            for (; bytes > 0; bytes -= 64) Copy(2, 20, Math.Min(bytes, 64));
        }

        /// <summary>The stream: <paramref name="declared"/> as the uncompressed length, then the operations.</summary>
        public byte[] Encode(int declared)
        {
            List<byte> bytes = [];
            for (uint v = (uint)declared; ; v >>= 7)
            {
                if (v < 0x80)
                {
                    bytes.Add((byte)v);
                    break;
                }
                bytes.Add((byte)(v | 0x80));
            }
            return [.. bytes, .. _ops];
        }
    }

    [Fact]
    public unsafe void ExportedBatch_KeepsItsMemory_UntilTheExportIsReleased_ThoughDisposed()
    {
        using var file = Kaminari.Seseragi.Files.Parquet.ParquetFile.Open(ParquetFixtures.FullPath("writers/pyarrow.parquet"));
        using var reader = file.OpenReader(new() { MaxDegreeOfParallelism = 1 });
        Apache.Arrow.RecordBatch batch = reader.ReadBatches().First();
        Assert.True(System.Runtime.InteropServices.MemoryMarshal.TryGetMemoryManager(batch.Column(0).Data.Buffers[1].Memory, out NativeBufferMemory? memory));
        NativeMemoryOwner owner = memory!.Owner;

        Apache.Arrow.C.CArrowArray* exported = Apache.Arrow.C.CArrowArray.Create();
        Kaminari.Sazanami.Arrow.Interop.ArrowCExport.ExportRecordBatch(batch, exported);
        batch.Dispose();
        Assert.False(owner.IsFreed); // the export's pins hold it
        Apache.Arrow.C.CArrowArray.Free(exported); // releases the export
        Assert.True(owner.IsFreed);

        // A pin alone (what any consumer handing the memory on takes) keeps it too.
        Apache.Arrow.RecordBatch pinned = reader.ReadBatches().First();
        Assert.True(System.Runtime.InteropServices.MemoryMarshal.TryGetMemoryManager(pinned.Column(0).Data.Buffers[1].Memory, out NativeBufferMemory? pinnedMemory));
        System.Buffers.MemoryHandle handle = pinned.Column(0).Data.Buffers[1].Memory.Pin();
        pinned.Dispose();
        Assert.False(pinnedMemory!.Owner.IsFreed);
        handle.Dispose();
        Assert.True(pinnedMemory.Owner.IsFreed);

        // Without an export, disposing frees it at once.
        Apache.Arrow.RecordBatch other = reader.ReadBatches().First();
        Assert.True(System.Runtime.InteropServices.MemoryMarshal.TryGetMemoryManager(other.Column(0).Data.Buffers[1].Memory, out NativeBufferMemory? otherMemory));
        other.Dispose();
        Assert.True(otherMemory!.Owner.IsFreed);
    }

    [Fact]
    public void RleBitPacked_FindsTheRunsTheValueScanFound()
    {
        // The encoder looks for runs of 8 equal values 64 at a time; the scan it replaced looked at every value. Both
        // write the same bytes: runs of 7, 8 and 9 anywhere (across the 58-value steps of the search too), long runs,
        // literals, every width, as bytes and as uints.
        var random = new Random(61);
        for (int round = 0; round < 600; round++)
        {
            int width = 1 + round % 8, length = random.Next(round % 7 == 0 ? 3000 : 200);
            var values = new byte[length];
            for (int at = 0; at < length;)
            {
                int run = random.Next(10) switch { 0 => random.Next(6, 11), 1 => random.Next(20, 200), _ => random.Next(1, 4) };
                byte value = (byte)random.Next(1 << width);
                for (int k = 0; k < run && at < length; k++) values[at++] = value;
            }
            var bytes = new ArrayBufferWriter<byte>();
            RleBitPackedEncoder.Encode<byte>(values, width, bytes);
            Assert.True(Scanned(values, width).AsSpan().SequenceEqual(bytes.WrittenSpan), $"bytes, width {width}, {length} values (round {round})");
            uint[] wide = [.. values.Select(v => (uint)(v * 4099 % (1 << Math.Min(20, width + 12))))];
            var uints = new ArrayBufferWriter<byte>();
            RleBitPackedEncoder.Encode<uint>(wide, width + 12, uints);
            Assert.True(Scanned(wide, width + 12).AsSpan().SequenceEqual(uints.WrittenSpan), $"uints, width {width + 12}, {length} values (round {round})");
        }

        // A run of 8 to 14 at every position among 300 literals (wherever the search's 64-value windows put it), and
        // runs of 7 and of 8 one after the other.
        for (int run = 7; run <= 14; run++)
        {
            for (int at = 0; at + run <= 300; at++)
            {
                byte[] values = [.. Enumerable.Range(0, 300).Select(i => i >= at && i < at + run ? (byte)3 : (byte)(i & 1))];
                var bytes = new ArrayBufferWriter<byte>();
                RleBitPackedEncoder.Encode<byte>(values, 2, bytes);
                Assert.True(Scanned(values, 2).AsSpan().SequenceEqual(bytes.WrittenSpan), $"a run of {run} at {at}");
            }
        }

        // A run too short once the bit-packed group before it is filled (skipped: the search then starts where the
        // groups do not), then a run of 8 at every position: aligned with the groups wherever the search's windows are.
        for (int skipped = 8; skipped <= 12; skipped++)
        {
            for (int at = 3 + skipped + 1; at + 8 <= 300; at++)
            {
                byte[] values = [.. Enumerable.Range(0, 300).Select(i => i >= 3 && i < 3 + skipped ? (byte)2 : i >= at && i < at + 8 ? (byte)3 : (byte)(i & 1))];
                var bytes = new ArrayBufferWriter<byte>();
                RleBitPackedEncoder.Encode<byte>(values, 2, bytes);
                Assert.True(Scanned(values, 2).AsSpan().SequenceEqual(bytes.WrittenSpan), $"a run of {skipped} skipped, a run of 8 at {at}");
            }
        }

        // The encoder before: each value's run measured, runs of 8 or more written as such.
        static byte[] Scanned<T>(T[] values, int bitWidth) where T : unmanaged, System.Numerics.IBinaryInteger<T>
        {
            var output = new List<byte>();
            int n = values.Length, i = 0, literals = 0;
            while (i < n)
            {
                T value = values[i];
                int run = 1;
                while (i + run < n && values[i + run] == value) run++;
                if (run >= 8)
                {
                    int fill = (8 - (i - literals) % 8) % 8;
                    if (fill > 0)
                    {
                        if (run - fill < 8)
                        {
                            i += run;
                            continue;
                        }
                        i += fill;
                        run -= fill;
                    }
                    Packed(values[literals..i]);
                    Varint((ulong)run << 1);
                    for (int b = 0; b < (bitWidth + 7) / 8; b++) output.Add((byte)(uint.CreateTruncating(value) >> (8 * b)));
                    i += run;
                    literals = i;
                }
                else i += run;
            }
            Packed(values[literals..n]);
            return [.. output];

            void Packed(T[] some)
            {
                if (some.Length == 0) return;
                int groups = (some.Length + 7) / 8;
                Varint(((ulong)groups << 1) | 1);
                var packed = new byte[groups * bitWidth];
                ulong pending = 0;
                int bits = 0, o = 0;
                foreach (T v in some)
                {
                    pending |= ulong.CreateTruncating(v) << bits;
                    for (bits += bitWidth; bits >= 8; bits -= 8, pending >>= 8) packed[o++] = (byte)pending;
                }
                if (bits > 0) packed[o] = (byte)pending;
                output.AddRange(packed);
            }

            void Varint(ulong v)
            {
                for (; v >= 0x80; v >>= 7) output.Add((byte)(v | 0x80));
                output.Add((byte)v);
            }
        }
    }

    [Fact]
    public void BitPacker_BytesEightAtATime_PackAsTheirUints_AndTouchNothingPast()
    {
        var random = new Random(62);
        for (int width = 1; width <= 8; width++)
        {
            for (int length = 0; length <= 140; length++)
            {
                byte[] values = [.. Enumerable.Range(0, length).Select(_ => (byte)random.Next(1 << width))];
                int bytes = (int)BitPacker.Bytes(length, width);
                byte[] expected = new byte[bytes];
                BitPacker.Pack([.. values.Select(v => (uint)v)], width, expected);
                // Room to spare past the packed bytes: left as it was.
                byte[] destination = new byte[bytes + 9];
                destination.AsSpan().Fill(0xA5);
                destination.AsSpan(0, bytes).Clear();
                BitPacker.Pack(values, width, destination);
                Assert.True(expected.AsSpan().SequenceEqual(destination.AsSpan(0, bytes)), $"width {width}, {length} values");
                Assert.All(destination[bytes..], b => Assert.Equal(0xA5, b));
            }
        }
    }

    [Fact]
    public void Masks_ToBytes_EqualBitByBit_AndTouchNothingPast()
    {
        var random = new Random(63);
        for (int length = 0; length <= 300; length++)
        {
            ulong[] mask = [.. Enumerable.Range(0, Kaminari.Sazanami.Filters.Masks.Words(length) + 1).Select(_ => (ulong)random.NextInt64() ^ ((ulong)random.Next() << 40))];
            byte[] bytes = new byte[length + 5];
            bytes.AsSpan().Fill(7);
            Kaminari.Sazanami.Filters.Masks.ToBytes(mask, length, bytes);
            for (int i = 0; i < length; i++) Assert.Equal((byte)((mask[i >> 6] >> (i & 63)) & 1), bytes[i]);
            Assert.All(bytes[length..], b => Assert.Equal(7, b));
        }
    }
}
