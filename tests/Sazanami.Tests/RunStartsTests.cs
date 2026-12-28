using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Joining;
using Kaminari.Sazanami.Ordering;
using static Sazanami.Tests.FilterTestData;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="MergeKeys.RunStarts"/> against the model values row by row: a row starts a run where it has not the key of the row
/// above it (a null with a null, NaN with NaN, -0.0 with 0.0, key by key), for every kind of key plain and as dictionary values
/// (sorted, out of order, with null entries), one to three keys, arrays that are slices, any first row and count (around bitmap
/// words and the pairs asked about at a time), long runs and none; and which kinds have their rows compared many at a time.
/// </summary>
public sealed class RunStartsTests
{
    private static readonly int[] Sizes = [0, 1, 2, 3, 62, 63, 64, 65, 66, 127, 128, 129, 130, 200, 1000];

    private static readonly int[] LongSizes = [4095, 4096, 4097, 4159, 4160, 4161, 8200];

    private const ulong Garbage = 0xA5A5_5A5A_DEAD_BEEFUL;

    private static bool Tie(object?[][] columns, int a, int b)
    {
        foreach (object?[] column in columns)
        {
            if (column[a] is null || column[b] is null)
            {
                if (column[a] is not null || column[b] is not null) return false;
            }
            else if (Compare(column[a]!, column[b]!) != 0) return false;
        }
        return true;
    }

    /// <summary>Rows whose keys repeat those of the row above with a chance: all of them (a run), or the leading ones only.</summary>
    private static object?[][] Rows(Random random, ColumnKind[] kinds, int n, double nulls, double repeat)
    {
        object?[][] columns = [.. kinds.Select(_ => new object?[n])];
        for (int i = 0; i < n; i++)
        {
            bool run = i > 0 && random.NextDouble() < repeat;
            for (int k = 0; k < kinds.Length; k++)
            {
                columns[k][i] = run || i > 0 && k + 1 < kinds.Length && random.Next(2) == 0 ? columns[k][i - 1]
                    : random.NextDouble() < nulls ? null : kinds[k].Pool[random.Next(kinds[k].Pool.Length)];
            }
        }
        return columns;
    }

    /// <summary>The values as a dictionary whose entries are distinct and ascending where the kind's values allow: read by its indices.</summary>
    private static IArrowArray SortedDictionary(Random random, ColumnKind kind, object?[] values)
    {
        object[] entries = [.. kind.Pool.Order(Comparer<object>.Create(Compare))];
        IArrowArray dictionary = Build(random, kind, entries);
        var validity = new byte[(values.Length + 7) / 8 + 1];
        var raw = new byte[values.Length * 4];
        int nulls = 0;
        for (int i = 0; i < values.Length; i++)
        {
            int entry = values[i] is null ? random.Next(entries.Length) : System.Array.FindIndex(entries, e => ReferenceEquals(e, values[i]));
            BitConverter.TryWriteBytes(raw.AsSpan(4 * i), entry);
            if (values[i] is null) nulls++;
            else validity[i >> 3] |= (byte)(1 << (i & 7));
        }
        return ArrowArrayFactory.BuildArray(new ArrayData(new DictionaryType(Int32Type.Default, kind.Type, false), values.Length, nulls, 0,
            [nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(validity), new ArrowBuffer(raw)], [], dictionary.Data));
    }

    /// <summary>What <see cref="MergeKeys.RunStarts"/> gives for some rows of a batch, checked against the model and against <see cref="MergeKeys.Ties"/>.</summary>
    private static void Check(MergeKeys keys, object?[][] columns, int offset, int from, int n, string where)
    {
        int words = (n + 63) >> 6;
        ulong[] starts = new ulong[words + 2];
        starts.AsSpan().Fill(Garbage);
        // The span as long as need be, or longer: what lies past the rows' words is not written.
        if ((from + n) % 2 == 0) keys.RunStarts(from, n, starts);
        else keys.RunStarts(from, n, starts.AsSpan(0, words));
        for (int i = 0; i < n; i++)
        {
            int row = from + i;
            bool expected = row > 0 && !Tie(columns, offset + row, offset + row - 1);
            bool got = (starts[i >> 6] >> (i & 63) & 1) != 0;
            if (got != expected) Assert.Fail($"{where}, rows {from} +{n}: row {row} starts a run: {got}, the model {expected}");
            if (row > 0 && keys.Ties(row, keys, row - 1) == expected) Assert.Fail($"{where}: row {row} ties with the one above as it starts a run");
        }
        if (from < keys.Length)
        {
            int last = keys.Length - 1;
            while (last > from && Tie(columns, offset + last, offset + last - 1)) last--;
            Assert.True(last == keys.LastRun(from), $"{where}: the last run from row {from} on starts at {last}, not {keys.LastRun(from)}");
        }
        if ((n & 63) != 0) Assert.True(starts[words - 1] >> (n & 63) == 0, $"{where}, rows {from} +{n}: bits past the last row are set");
        Assert.Equal([Garbage, Garbage], starts[words..]);
    }

    private static void CheckAll(Random random, IArrowArray[] whole, object?[][] columns, string where)
    {
        int rows = columns[0].Length;
        // The arrays as they are, and slices of them: a batch that starts at an offset.
        int offset = rows > 1 && random.Next(2) == 0 ? random.Next(1, Math.Min(rows, 70)) : 0;
        IArrowArray[] arrays = offset == 0 ? whole : [.. whole.Select(w => ArrowArrayFactory.BuildArray(w.Data.Slice(offset, rows - offset)))];
        int length = rows - offset;
        MergeKeys plain = new(arrays), general = new(arrays, plain: false);
        Assert.Equal(0, general.Width);
        (int From, int Count)[] asked =
        [
            (0, length), (0, 0), (length, 0), (0, random.Next(length + 1)), (Math.Min(1, length), length - Math.Min(1, length)),
            (Math.Min(63, length), length - Math.Min(63, length)), (Math.Min(64, length), length - Math.Min(64, length)),
            .. Enumerable.Range(0, 4).Select(_ => random.Next(length + 1)).Select(from => (from, random.Next(length - from + 1))),
        ];
        foreach (var (from, count) in asked)
        {
            Check(plain, columns, offset, from, count, $"{where}, offset {offset}");
            Check(general, columns, offset, from, count, $"{where}, offset {offset}, not plain");
        }
    }

    public static TheoryData<string, string> KindsData()
    {
        TheoryData<string, string> data = [];
        foreach (ColumnKind kind in Kinds)
        {
            data.Add(kind.Name, "plain");
            if (!kind.Dictionaries) continue;
            data.Add(kind.Name, "dictionary");
            data.Add(kind.Name, "sorted dictionary");
        }
        return data;
    }

    [Theory]
    [MemberData(nameof(KindsData))]
    public void ARowStartsARun_WhereItHasNotTheKeyOfTheRowAbove(string name, string layout)
    {
        ColumnKind kind = Kinds.Single(k => k.Name == name);
        var random = new Random(name.Length * 7919 + name[0] * 31 + name[^1] + layout.Length + 20261225);
        for (int round = 0; round < 40; round++)
        {
            int n = round % 8 == 0 ? LongSizes[random.Next(LongSizes.Length)] : Sizes[random.Next(Sizes.Length)];
            double nulls = random.Next(3) * 0.15, repeat = random.Next(4) switch { 0 => 0, 1 => 0.5, 2 => 0.95, _ => 0.999 };
            object?[][] columns = Rows(random, [kind], n, nulls, repeat);
            IArrowArray array = layout switch
            {
                "plain" => Build(random, kind, columns[0]),
                "dictionary" => BuildDictionary(random, kind, columns[0]),
                _ => SortedDictionary(random, kind, columns[0]),
            };
            CheckAll(random, [array], columns, $"{name} {layout} round {round} ({n} rows)");
        }
    }

    [Fact]
    public void RowsOfSeveralKeys_StartARun_WhereAnyKeyChanges()
    {
        var random = new Random(20261226);
        for (int round = 0; round < 150; round++)
        {
            ColumnKind[] kinds = [.. Enumerable.Range(0, random.Next(2, 4)).Select(_ => Kinds[random.Next(Kinds.Length)])];
            int n = round % 10 == 0 ? LongSizes[random.Next(LongSizes.Length)] : Sizes[random.Next(Sizes.Length)];
            object?[][] columns = Rows(random, kinds, n, random.Next(3) * 0.15, random.Next(4) switch { 0 => 0, 1 => 0.5, 2 => 0.95, _ => 0.999 });
            IArrowArray[] arrays = [.. kinds.Select((kind, k) => kind.Dictionaries && random.Next(4) == 0 ? BuildDictionary(random, kind, columns[k]) : Build(random, kind, columns[k]))];
            CheckAll(random, arrays, columns, $"{string.Join(",", kinds.Select(static k => k.Name))} round {round} ({n} rows)");
        }
    }

    /// <summary>One key of 32- or 64-bit whole numbers without nulls is read as plain numbers; a null, or another key, and it is not.</summary>
    [Fact]
    public void PlainNumbers_AreReadPlainly()
    {
        var random = new Random(5);
        foreach (var (name, width) in ((string, int)[])[("i64", 8), ("i32", 4), ("date32", 4), ("ts", 8), ("duration", 8), ("i16", 0), ("u64", 0), ("f64", 0), ("utf8", 0)])
        {
            ColumnKind kind = Kinds.Single(k => k.Name == name);
            object?[][] columns = Rows(random, [kind], 300, 0, 0.5);
            IArrowArray array = Build(random, kind, columns[0]);
            Assert.Equal(width, new MergeKeys([array]).Width);
            Assert.Equal(0, new MergeKeys([array, array]).Width);
            columns[0][7] = null;
            Assert.Equal(0, new MergeKeys([Build(random, kind, columns[0])]).Width);
        }
    }

    /// <summary>Every NaN is one value whatever its bits, and a zero is one whatever its sign: neither starts a run under its like.</summary>
    [Fact]
    public void NaNsOfAnyBits_AndZerosOfEitherSign_AreOneRun()
    {
        double[] doubles = [double.NaN, BitConverter.Int64BitsToDouble(0x7FF8_0000_0000_0001), BitConverter.Int64BitsToDouble(-1), -double.NaN, 0.0, -0.0, 0.0, 1.0, 1.0, double.NegativeInfinity, double.NaN];
        ulong expected = 0b110_1001_0000; // rows 4 (a zero), 7 (1.0), 9 (-inf), 10 (NaN)
        using DoubleArray d = new DoubleArray.Builder().AppendRange(doubles).Build(PooledArrowAllocator.Instance);
        using FloatArray f = new FloatArray.Builder().AppendRange(doubles.Select(static x => double.IsNaN(x) ? BitConverter.Int32BitsToSingle((int)(BitConverter.DoubleToInt64Bits(x) >> 32) | 1) : (float)x)).Build(PooledArrowAllocator.Instance);
        using HalfFloatArray h = new HalfFloatArray.Builder().AppendRange(doubles.Select(static x => double.IsNaN(x) ? BitConverter.UInt16BitsToHalf((ushort)(0x7E01 | (BitConverter.DoubleToInt64Bits(x) < 0 ? 0x8000 : 0))) : (Half)x)).Build(PooledArrowAllocator.Instance);
        foreach (IArrowArray array in (IArrowArray[])[d, f, h])
        {
            ulong[] starts = [Garbage];
            new MergeKeys([array]).RunStarts(0, doubles.Length, starts);
            Assert.Equal(expected, starts[0]);
            new MergeKeys([array, array]).RunStarts(1, doubles.Length - 1, starts);
            Assert.Equal(expected >> 1, starts[0]);
        }
    }

    /// <summary>Row 0 of a batch has no row above it: its bit is the caller's, whatever the row before the slice held.</summary>
    [Fact]
    public void TheFirstRowOfABatch_IsLeftToTheCaller()
    {
        using Int64Array whole = new Int64Array.Builder().AppendRange([1, 2, 2, 3]).Build(PooledArrowAllocator.Instance);
        using StringArray texts = new StringArray.Builder().AppendRange(["a", "b", "b", "c"]).Build(PooledArrowAllocator.Instance);
        foreach (IArrowArray array in (IArrowArray[])[whole, texts])
        {
            // From row 1 on: (2, 2, 3) after a 1 that is not looked at; from row 2 on: (2, 3) after a 2 that is not either.
            foreach (var (offset, expected) in ((int, ulong)[])[(0, 0b1010), (1, 0b100), (2, 0b10)])
            {
                MergeKeys keys = new([ArrowArrayFactory.BuildArray(array.Data.Slice(offset, 4 - offset))]);
                ulong[] starts = [Garbage];
                keys.RunStarts(0, 4 - offset, starts);
                Assert.Equal(expected, starts[0]);
            }
        }
    }

    [Fact]
    public void RowsOutsideTheBatch_AreRefused()
    {
        using Int64Array array = new Int64Array.Builder().AppendRange([1, 2, 3]).Build(PooledArrowAllocator.Instance);
        MergeKeys keys = new([array]);
        ulong[] starts = new ulong[2];
        Assert.Throws<ArgumentOutOfRangeException>(() => keys.RunStarts(-1, 1, starts));
        Assert.Throws<ArgumentOutOfRangeException>(() => keys.RunStarts(0, -1, starts));
        Assert.Throws<ArgumentOutOfRangeException>(() => keys.RunStarts(0, 4, starts));
        Assert.Throws<ArgumentOutOfRangeException>(() => keys.RunStarts(3, 1, starts));
        Assert.Throws<ArgumentOutOfRangeException>(() => keys.RunStarts(4, 0, starts));
        keys.RunStarts(3, 0, starts); // no row: nothing written
        Assert.Equal([0UL, 0UL], starts);
    }

    private static IArrowArray Decimals256(params BigInteger[] values)
    {
        var bytes = new byte[values.Length * 32];
        for (int i = 0; i < values.Length; i++)
        {
            Span<byte> slot = bytes.AsSpan(i * 32, 32);
            slot.Fill(values[i].Sign < 0 ? (byte)0xFF : (byte)0);
            values[i].ToByteArray().CopyTo(slot);
        }
        return ArrowArrayFactory.BuildArray(new ArrayData(new Decimal256Type(76, 0), values.Length, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(bytes)]));
    }

    /// <summary>
    /// The kinds whose rows are compared in a loop of their own, and those that take a call for each pair (16-bit floats, decimals of
    /// 32 bytes, dictionaries of either): the latter still give the same starts.
    /// </summary>
    [Fact]
    public void KindsComparedACallAPair_SayItThemselves()
    {
        var random = new Random(11);
        foreach (ColumnKind kind in Kinds)
        {
            object?[][] columns = Rows(random, [kind], 100, 0.15, 0.5);
            IArrowArray plain = Build(random, kind, columns[0]);
            bool atOnce = kind.Name != "f16";
            Assert.True(new MergeKeys([plain]).TiesAtOnce == atOnce, kind.Name);
            if (kind.Dictionaries)
            {
                Assert.True(new MergeKeys([BuildDictionary(random, kind, columns[0])]).TiesAtOnce == atOnce, kind.Name + " in a dictionary");
                Assert.True(new MergeKeys([SortedDictionary(random, kind, columns[0])]).TiesAtOnce == atOnce, kind.Name + " in a sorted dictionary");
            }
            // One slow key among others is enough.
            IArrowArray halves = Build(random, Kinds.Single(static k => k.Name == "f16"), Rows(random, [Kinds.Single(static k => k.Name == "f16")], 100, 0, 0.5)[0]);
            Assert.False(new MergeKeys([plain, halves]).TiesAtOnce);
        }
        BigInteger big = BigInteger.One << 200;
        IArrowArray wide = Decimals256(-big, -big, -1, -1, 0, 1, 1, (BigInteger.One << 128) + 1, BigInteger.One << 128, big, big);
        MergeKeys keys = new([wide]);
        Assert.False(keys.TiesAtOnce);
        ulong[] starts = [Garbage];
        keys.RunStarts(0, 11, starts);
        Assert.Equal(0b0011_1011_0100UL, starts[0]);
    }
}
