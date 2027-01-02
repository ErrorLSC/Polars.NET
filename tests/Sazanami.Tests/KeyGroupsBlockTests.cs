using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Grouping;

namespace Sazanami.Tests;

/// <summary>Groups of keys given as column blocks, against a dictionary of the rows; the keys read back.</summary>
public sealed class KeyGroupsBlockTests
{
    private sealed record Keyed(int? I, long? L, byte? B, bool? F, double? D, string? S, Guid? G, decimal? M);

    private static readonly string[] Names = ["I", "L", "B", "F", "D", "S", "G", "M"];

    private static object? Of(Keyed row, string name) => name switch
    {
        "I" => row.I, "L" => row.L, "B" => row.B, "F" => row.F, "D" => row.D, "S" => row.S, "G" => row.G, _ => row.M,
    };

    /// <param name="distinct">About how many keys there are; below 2048 the table of short codes holds them.</param>
    /// <param name="length">The longest string.</param>
    private static Keyed Row(Random random, int distinct, int length, bool nulls)
    {
        int n = random.Next(distinct);
        return new(Or<int>(n - 2), Or((long)n << 33), Or((byte)n), Or(n % 2 == 0), Or(n switch { 0 => -0.0, 1 => 0.0, 2 => double.NaN, 3 => BitConverter.Int64BitsToDouble(-1), _ => n / 4.0 }),
            nulls && random.Next(9) == 0 ? null : $"{n}".PadLeft(1 + n % length, 'x'), Or(new Guid(n, 0, 0, [1, 2, 3, 4, 5, 6, 7, 8])), Or((decimal)n));

        T? Or<T>(T value) where T : struct => nulls && random.Next(9) == 0 ? null : value;
    }

    private sealed class Same : IEqualityComparer<object?[]>
    {
        public bool Equals(object?[]? x, object?[]? y) => x!.AsSpan().SequenceEqual(y);

        public int GetHashCode(object?[] key) => key.Aggregate(0, HashCode.Combine);
    }

    [Fact]
    public void RowsOfEqualKeys_AreOneGroup_NumberedAsTheyCome()
    {
        for (int round = 0; round < 200; round++)
        {
            Random random = new(round);
            string[] names = [.. Names.OrderBy(_ => random.Next()).Take(random.Next(1, 4))];
            int distinct = random.Next(4) switch { 0 => 3, 1 => 100, 2 => 1000, _ => 6000 }, longest = random.Next(3) switch { 0 => 3, 1 => 7, _ => 30 };
            using KeyGroups groups = new(names.Length), apart = new(names.Length);
            using ArrowBlocks blocks = new();
            using BlockScratch scratch = new();
            Dictionary<object?[], int> expected = new(new Same());
            IArrowType[] types = [];
            StorageType[] storages = [];
            for (int b = 0; b < 8; b++)
            {
                // Nulls come late at times: codes that had room for none are of no use then.
                Keyed[] rows = [.. Enumerable.Range(0, random.Next(1, 2000)).Select(_ => Row(random, distinct, longest, b > round % 4))];
                // Every third time the same key for some rows on end, which are looked up once.
                for (int i = 1; round % 3 == 0 && i < rows.Length; i++) rows[i] = random.Next(8) == 0 ? rows[i] : rows[i - 1];
                using ArrowRowBuilder<Keyed> builder = new();
                builder.AppendRange(rows);
                using RecordBatch batch = builder.ExportBatch();
                using IArrowArray guids = Guids(rows);
                IArrowArray[] columns = [.. names.Select(n => n == "G" ? guids : batch.Column(batch.Schema.GetFieldIndex(n)))];
                types = [.. columns.Select(static c => c.Data.DataType)];
                blocks.Open(columns, views: true);
                scratch.Reset();
                ColumnBlock[] keys = [.. Enumerable.Range(0, names.Length).Select(c => blocks.Block(c, 0, rows.Length, scratch))];
                storages = [.. types.Select(static t => t is FixedSizeBinaryType and not Decimal128Type ? StorageType.Views : StorageTypes.Of(t))];
                var ids = new int[rows.Length];
                // Rows grouped apart, then taken in, are numbered as they would have been here; a table is used again.
                if (random.Next(2) == 0) groups.Assign(keys, types, ids, scratch);
                else
                {
                    apart.Clear();
                    apart.Assign(keys, types, ids, scratch);
                    var here = new int[apart.Count];
                    groups.Merge(apart, here);
                    for (int i = 0; i < ids.Length; i++) ids[i] = here[ids[i]];
                }
                for (int i = 0; i < rows.Length; i++)
                {
                    object?[] key = [.. names.Select(n => Of(rows[i], n))];
                    if (!expected.TryGetValue(key, out int id)) expected.Add(key, id = expected.Count);
                    if (ids[i] != id) Assert.Fail($"round {round}, batch {b}, row {i} ({string.Join(", ", key)}): group {ids[i]}, not {id}");
                }
                Assert.Equal(expected.Count, groups.Count);
            }
            Assert.Equal([.. expected.Keys.Select(static k => string.Join("|", k.Select(static v => v is 0.0 ? 0.0 : v ?? "null")))], Read(groups, names, types, storages, scratch));
        }
    }

    /// <summary>The Guids as binaries of 16 bytes, which blocks hold as views.</summary>
    private static IArrowArray Guids(Keyed[] rows)
    {
        Schema schema = new([new Field("G", new FixedSizeBinaryType(16), true)], null);
        using NativeStructBuilder builder = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
        var guids = (NativeFixedSizeBinaryBuilder)builder.Children[0];
        foreach (Keyed row in rows)
        {
            if (row.G is { } g) guids.Append(g.ToByteArray());
            else guids.AppendNull();
        }
        builder.EndStructs(rows.Length);
        return builder.ExportBatch(schema).Column(0);
    }

    private static List<string> Read(KeyGroups groups, string[] names, IArrowType[] types, StorageType[] storages, BlockScratch scratch)
    {
        using BlockAppender result = new(new Schema([.. names.Select((n, c) => new Field(n, types[c], true))], null));
        for (int first = 0; first < groups.Count; first += 100)
        {
            scratch.Reset();
            int count = Math.Min(100, groups.Count - first);
            ColumnBlock[] keys = [.. names.Select((_, c) => groups.Keys(c, first, count, storages[c], scratch))];
            result.Append(keys, count, scratch);
        }
        using RecordBatch batch = result.Take();
        return [.. Enumerable.Range(0, batch.Length).Select(i => string.Join("|", names.Select((n, c) => batch.Column(c) is var a && a.IsNull(i) ? "null" : Convert.ToString(a switch
        {
            Int32Array x => x.GetValue(i),
            Int64Array x => x.GetValue(i),
            UInt8Array x => x.GetValue(i),
            BooleanArray x => x.GetValue(i),
            DoubleArray x => x.GetValue(i),
            StringViewArray x => x.GetString(i),
            Decimal128Array x => (object?)x.GetValue(i) is decimal m ? m / 1.0000000000000000000000000000m : null,
            FixedSizeBinaryArray x => new Guid(x.GetBytes(i)),
            _ => throw new NotSupportedException(a.Data.DataType.Name),
        }))))];
    }

    /// <summary>A source may give a batch of a column as nulls without a type.</summary>
    [Theory]
    [InlineData(4)]
    [InlineData(5)]
    [InlineData(16)]
    public unsafe void BinariesOfAFixedWidth_AndNullsAlone_AreOfOneColumn(int width)
    {
        FixedSizeBinaryType type = new(width);
        Schema schema = new([new Field("v", type, true)], null);
        using NativeStructBuilder builder = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
        ((NativeFixedSizeBinaryBuilder)builder.Children[0]).Append(Enumerable.Repeat((byte)7, width).ToArray());
        builder.EndStructs(1);
        using RecordBatch batch = builder.ExportBatch(schema);
        using ArrowBlocks blocks = new();
        blocks.Open([batch.Column(0)], views: true);
        foreach (bool nullsFirst in (bool[])[true, false])
        {
            using KeyGroups groups = new(1);
            using BlockScratch scratch = new();
            var ids = new int[1];
            for (int i = 0; i < 4; i++)
            {
                bool nulls = i % 2 == 0 == nullsFirst;
                groups.Assign([nulls ? ColumnBlock.Nulls(1) : blocks.Block(0, 0, 1, scratch)], [type], ids, scratch);
                Assert.Equal(i % 2, ids[0]);
            }
        }
    }

    [Fact]
    public void ATableTakesOneTypeAColumn()
    {
        using KeyGroups groups = new(1);
        using BlockScratch scratch = new();
        ColumnBlock nulls = ColumnBlock.Nulls(3);
        var ids = new int[3];
        groups.Assign([nulls], [Int32Type.Default], ids, scratch);
        Assert.Equal([0, 0, 0], ids);
        Assert.Throws<ArgumentException>(() => groups.Assign([ColumnBlock.Nulls(3)], [Int64Type.Default], ids, scratch));
        using KeyGroups others = new(1), pairs = new(2);
        groups.Merge(others, []); // nothing there, of no type yet
        others.Assign([nulls], [Int64Type.Default], ids, scratch);
        Assert.Throws<ArgumentException>(() => groups.Merge(others, new int[1]));
        Assert.Throws<ArgumentException>(() => groups.Merge(pairs, []));
        Assert.Throws<ArgumentException>(() => groups.Merge(groups, []));
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Keys listed as their groups begin (KeyGroups.Append): found by nothing, stored as those found by hashing are

    /// <summary>What a block of keys read back holds for a group: whether it is null, and its value as stored (a string in a view whole, its padding too; a longer one by its bytes).</summary>
    private static unsafe string Stored(in ColumnBlock block, int i, StorageType storage)
    {
        if (storage == StorageType.Null) return "null";
        string valid = block.Valid == null || (block.Valid[i >> 6] >> (i & 63) & 1) != 0 ? "" : "null ";
        switch (storage)
        {
            case StorageType.Bit:
                return valid + (block.Bits[i >> 6] >> (i & 63) & 1);
            case StorageType.Views:
            {
                ReadOnlySpan<byte> view = new((byte*)block.Values + 16L * i, 16);
                return valid + (BitConverter.ToInt32(view) <= 12 ? Convert.ToHexString(view) : "long " + Convert.ToHexString(block.Bytes(i)));
            }
            default:
            {
                int size = StorageTypes.Size(storage);
                return valid + Convert.ToHexString(new ReadOnlySpan<byte>((byte*)block.Values + (long)size * i, size));
            }
        }
    }

    /// <summary>
    /// Rows of any keys, some of them listed as groups (in any order, a key more than once: nothing looks whether it is there), over
    /// several batches and calls: each listed key is stored as the key of its row's group is where the rows are grouped by hashing, bit
    /// for bit (a zero without its sign, one NaN, the padding of a short string zeroed), and the bytes of the strings are counted.
    /// </summary>
    [Fact]
    public unsafe void KeysListedAsGroupsBegin_AreStoredAsKeysFoundByHashing()
    {
        for (int round = 0; round < 150; round++)
        {
            Random random = new(770000 + round);
            string[] names = [.. Names.OrderBy(_ => random.Next()).Take(random.Next(1, 4))];
            int distinct = random.Next(3) switch { 0 => 3, 1 => 100, _ => 6000 }, longest = random.Next(3) switch { 0 => 3, 1 => 7, _ => 30 };
            using KeyGroups hashed = new(names.Length), listed = new(names.Length);
            using ArrowBlocks blocks = new();
            using BlockScratch scratch = new();
            List<int> groupOf = []; // of each listed key: the group its row has by hashing
            IArrowType[] types = [];
            StorageType[] storages = [];
            if (round % 3 == 0) listed.Reserve(random.Next(1, 3000));
            for (int b = 0; b < 5; b++)
            {
                Keyed[] rows = [.. Enumerable.Range(0, random.Next(1, 1500)).Select(_ => Row(random, distinct, longest, b > round % 3))];
                using ArrowRowBuilder<Keyed> builder = new();
                builder.AppendRange(rows);
                using RecordBatch batch = builder.ExportBatch();
                using IArrowArray guids = Guids(rows);
                IArrowArray[] columns = [.. names.Select(n => n == "G" ? guids : batch.Column(batch.Schema.GetFieldIndex(n)))];
                types = [.. columns.Select(static c => c.Data.DataType)];
                storages = [.. types.Select(static t => t is FixedSizeBinaryType and not Decimal128Type ? StorageType.Views : StorageTypes.Of(t))];
                blocks.Open(columns, views: true);
                scratch.Reset();
                ColumnBlock[] keys = [.. Enumerable.Range(0, names.Length).Select(c => blocks.Block(c, 0, rows.Length, scratch))];
                var ids = new int[rows.Length];
                hashed.Assign(keys, types, ids, scratch);
                int[] chosen = random.Next(4) switch
                {
                    0 => [.. Enumerable.Range(0, rows.Length)],
                    1 => [.. Enumerable.Range(0, rows.Length).Where(_ => random.Next(3) == 0)],
                    2 => [.. Enumerable.Range(0, random.Next(40)).Select(_ => random.Next(rows.Length))],
                    _ => [],
                };
                int cut = random.Next(chosen.Length + 1);
                listed.Append(keys, types, chosen.AsSpan(0, cut), scratch);
                Assert.Equal(groupOf.Count + cut, listed.Count);
                listed.Append(keys, types, chosen.AsSpan(cut), scratch);
                groupOf.AddRange(chosen.Select(r => ids[r]));
                Assert.Equal(groupOf.Count, listed.Count);
            }
            scratch.Reset();
            long text = 0;
            for (int c = 0; c < names.Length && groupOf.Count > 0; c++)
            {
                ColumnBlock found = hashed.Keys(c, 0, hashed.Count, storages[c], scratch), got = listed.Keys(c, 0, listed.Count, storages[c], scratch);
                for (int j = 0; j < groupOf.Count; j++)
                {
                    string expected = Stored(found, groupOf[j], storages[c]), stored = Stored(got, j, storages[c]);
                    if (expected != stored) Assert.Fail($"round {round}, column {names[c]}, listed key {j}: {stored}, by hashing {expected}");
                    if (storages[c] == StorageType.Views && !stored.StartsWith("null")) text += *(int*)((byte*)got.Values + 16L * j);
                }
            }
            Assert.Equal(text, listed.TextBytes);
        }
    }

    /// <summary>
    /// What a listed key is stored as, value by value: a zero without its sign and every NaN as one; a boolean as 0 or 1; a short string
    /// with what lay behind it in its view zeroed, a long one by its bytes; a null as nothing, whatever lay under it; the value of a
    /// constant block for each of its rows; a block of nulls of no type among blocks of the column's type.
    /// </summary>
    [Fact]
    public unsafe void ListedKeys_AreStoredAsKeysAreCompared()
    {
        using BlockScratch scratch = new();
        ulong nan = 0x7FF8_0000_0000_0000UL;

        double* d = scratch.RentPointer<double>(6);
        new Span<double>(d, 6).Clear();
        (d[0], d[1], d[2], d[3], d[4], d[5]) = (-0.0, double.NaN, BitConverter.Int64BitsToDouble(0x7FF8_0000_0000_0001), BitConverter.Int64BitsToDouble(-1), 1.5, 42.0);
        ulong* valid = scratch.RentPointer<ulong>(1);
        *valid = 0b01_1111;
        using KeyGroups doubles = new(1);
        doubles.Append([ColumnBlock.Flat(StorageType.Float64, d, valid, 6)], [DoubleType.Default], [0, 1, 2, 3, 4, 5], scratch);
        ColumnBlock read = doubles.Keys(0, 0, 6, StorageType.Float64, scratch);
        Assert.Equal([0UL, nan, nan, nan, BitConverter.DoubleToUInt64Bits(1.5), 0UL], read.As<ulong>().ToArray());
        Assert.Equal(0b01_1111UL, read.Valid[0]);

        float* f = scratch.RentPointer<float>(3);
        (f[0], f[1], f[2]) = (-0.0f, BitConverter.Int32BitsToSingle(-1), -2.5f);
        using KeyGroups floats = new(1);
        floats.Append([ColumnBlock.Flat(StorageType.Float32, f, null, 3)], [FloatType.Default], [2, 1, 0], scratch);
        read = floats.Keys(0, 0, 3, StorageType.Float32, scratch);
        Assert.Equal([BitConverter.SingleToUInt32Bits(-2.5f), 0x7FC0_0000U, 0U], read.As<uint>().ToArray());
        Assert.True(read.Valid == null);

        ulong* bits = scratch.RentPointer<ulong>(1);
        *bits = 0b0110;
        using KeyGroups booleans = new(1);
        booleans.Append([ColumnBlock.Flat(StorageType.Bit, bits, null, 4)], [BooleanType.Default], [0, 1, 2, 3, 1], scratch);
        Assert.Equal(0b1_0110UL, booleans.Keys(0, 0, 5, StorageType.Bit, scratch).Bits[0] & 0x1F);

        // Views: what lies behind a short string is whatever its writer left there.
        byte* data = scratch.RentPointer<byte>(32);
        for (int i = 0; i < 32; i++) data[i] = (byte)('A' + i);
        BytesBuffer* buffers = scratch.RentPointer<BytesBuffer>(1);
        *buffers = new(data, 32);
        byte* views = (byte*)scratch.RentPointer<UInt128>(4);
        new Span<byte>(views, 64).Fill(0xEE);
        Short(0, "abc"u8);
        Short(1, "abcdefghijkl"u8);
        Short(2, "hello"u8);
        (*(int*)(views + 48), *(int*)(views + 56), *(int*)(views + 60)) = (20, 0, 2);
        new ReadOnlySpan<byte>(data + 2, 4).CopyTo(new Span<byte>(views + 52, 4));
        ColumnBlock texts = ColumnBlock.Flat(StorageType.Views, views, null, 4);
        texts.Buffers = buffers;
        texts.BufferCount = 1;
        using KeyGroups strings = new(1);
        strings.Append([texts], [StringType.Default], [0, 1, 2, 3], scratch);
        read = strings.Keys(0, 0, 4, StorageType.Views, scratch);
        Assert.Equal("03000000" + "616263" + "000000000000000000", Stored(read, 0, StorageType.Views));
        Assert.Equal("0C000000" + Convert.ToHexString("abcdefghijkl"u8), Stored(read, 1, StorageType.Views));
        Assert.Equal("05000000" + "68656C6C6F" + "00000000000000", Stored(read, 2, StorageType.Views));
        Assert.Equal("long " + Convert.ToHexString("CDEFGHIJKLMNOPQRSTUV"u8), Stored(read, 3, StorageType.Views));
        Assert.Equal(3 + 12 + 5 + 20, strings.TextBytes);

        // A block of nulls of no type, then the column's own; a constant block's one value for every row.
        int* numbers = scratch.RentPointer<int>(2);
        (numbers[0], numbers[1]) = (7, 8);
        using KeyGroups ints = new(1);
        ints.Append([ColumnBlock.Nulls(3)], [Int32Type.Default], [0, 2], scratch);
        ints.Append([ColumnBlock.Flat(StorageType.Int32, numbers, null, 2)], [Int32Type.Default], [1], scratch);
        ints.Append([ColumnBlock.Flat(StorageType.Int32, numbers, null, 1) with { Encoding = BlockEncoding.Constant, Length = 9 }], [Int32Type.Default], [0, 8], scratch);
        ints.Append([ColumnBlock.Nulls(1)], [Int32Type.Default], [0], scratch);
        read = ints.Keys(0, 0, 6, StorageType.Int32, scratch);
        Assert.Equal([0, 0, 8, 7, 7, 0], read.As<int>().ToArray());
        Assert.Equal(0b01_1100UL, read.Valid[0]);
        Assert.Equal(6, ints.Count);

        using KeyGroups nullsFirst = new(1);
        nullsFirst.Append([ColumnBlock.Nulls(2)], [StringType.Default], [1], scratch);
        nullsFirst.Append([texts], [StringType.Default], [3, 0], scratch);
        read = nullsFirst.Keys(0, 0, 3, StorageType.Views, scratch);
        Assert.Equal(["null 00000000000000000000000000000000", "long " + Convert.ToHexString("CDEFGHIJKLMNOPQRSTUV"u8), "03000000616263000000000000000000"],
            [Stored(read, 0, StorageType.Views), Stored(read, 1, StorageType.Views), Stored(read, 2, StorageType.Views)]);
        Assert.Equal(23, nullsFirst.TextBytes);

        void Short(int at, ReadOnlySpan<byte> bytes)
        {
            *(int*)(views + 16 * at) = bytes.Length;
            bytes.CopyTo(new Span<byte>(views + 16 * at + 4, 12));
        }
    }

    /// <summary>Binaries of 8 bytes are bytes in a block, not numbers of 8: they are stored and read back so; and a dictionary's rows by the values their indices name.</summary>
    [Fact]
    public unsafe void ListedBinariesOfEightBytes_AndDictionaryRows_AreReadBackByTheirBytes()
    {
        FixedSizeBinaryType type = new(8);
        Schema schema = new([new Field("v", type, true)], null);
        using NativeStructBuilder builder = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
        var binaries = (NativeFixedSizeBinaryBuilder)builder.Children[0];
        binaries.Append("12345678"u8.ToArray());
        binaries.AppendNull();
        binaries.Append((byte[])[0, 0, 0, 0, 0, 0, 0, 9]);
        builder.EndStructs(3);
        using RecordBatch batch = builder.ExportBatch(schema);
        using ArrowBlocks blocks = new();
        using BlockScratch scratch = new();
        blocks.Open([batch.Column(0)], views: true);
        using KeyGroups listed = new(1);
        listed.Append([blocks.Block(0, 0, 3, scratch)], [type], [2, 1, 0], scratch);
        Assert.Equal(16, listed.TextBytes);
        ColumnBlock read = listed.Keys(0, 0, 3, StorageType.Views, scratch);
        Assert.Equal(["08000000" + "0000000000000009" + "00000000", "null 00000000000000000000000000000000", "08000000" + Convert.ToHexString("12345678"u8) + "00000000"],
            [Stored(read, 0, StorageType.Views), Stored(read, 1, StorageType.Views), Stored(read, 2, StorageType.Views)]);

        Random random = new(3);
        ColumnKind kind = FilterTestData.Kinds.Single(static k => k.Name == "utf8");
        object?[] values = FilterTestData.Values(random, kind, 300, 0.2);
        IArrowArray dictionary = FilterTestData.BuildDictionary(random, kind, values);
        blocks.Open([dictionary], views: true);
        scratch.Reset();
        ColumnBlock rows = blocks.Block(0, 0, 300, scratch);
        Assert.Equal(BlockEncoding.Dictionary, rows.Encoding);
        using KeyGroups texts = new(1);
        int[] all = [.. Enumerable.Range(0, 300)];
        texts.Append([rows], [StringType.Default], all.AsSpan(0, 100), scratch);
        texts.Append([rows], [StringType.Default], all.AsSpan(100), scratch);
        read = texts.Keys(0, 0, 300, StorageType.Views, scratch);
        for (int i = 0; i < 300; i++)
        {
            bool isNull = read.Valid != null && (read.Valid[i >> 6] >> (i & 63) & 1) == 0;
            Assert.Equal(values[i] is null, isNull);
            if (values[i] is byte[] bytes) Assert.True(read.Bytes(i).SequenceEqual(bytes), $"row {i}");
        }
        Assert.Equal(values.Sum(static v => v is byte[] b ? (long)b.Length : 0), texts.TextBytes);
    }

    /// <summary>A table's keys are listed or found by their hashes, one way for its life: the other is refused, and so is making room once a key is there.</summary>
    [Fact]
    public unsafe void KeysAreListedOrFoundByTheirHashes_NeverBoth()
    {
        using BlockScratch scratch = new();
        int* numbers = scratch.RentPointer<int>(3);
        (numbers[0], numbers[1], numbers[2]) = (1, 2, 3);
        ColumnBlock[] keys = [ColumnBlock.Flat(StorageType.Int32, numbers, null, 3)];
        IArrowType[] types = [Int32Type.Default];
        using Int32Array array = new Int32Array.Builder().AppendRange([1, 2, 3]).Build(PooledArrowAllocator.Instance);
        int[] ids = new int[3], some = new int[3], first = new int[3], starts = new int[KeyGroups.Partitions + 1];

        using KeyGroups listed = new(1), hashed = new(1), others = new(1);
        listed.Reserve(100); // before the first key: room
        listed.Append(keys, types, [], scratch);
        Assert.Equal(0, listed.Count);
        listed.Append(keys, types, [0, 2], scratch);
        listed.Append(keys, types, [], scratch);
        Assert.Equal(2, listed.Count);
        hashed.Assign(keys, types, ids, scratch);
        others.Assign(keys, types, ids, scratch);

        Assert.Throws<InvalidOperationException>(() => listed.Assign(keys, types, ids, scratch));
        Assert.Throws<InvalidOperationException>(() => listed.Assign([array], ids, some, first));
        Assert.Throws<InvalidOperationException>(() => listed.Find([array], true, some));
        Assert.Throws<InvalidOperationException>(() => listed.Merge(hashed, some));
        Assert.Throws<InvalidOperationException>(() => hashed.Merge(listed, some.AsSpan(0, 2)));
        Assert.Throws<InvalidOperationException>(() => listed.Partition(some.AsSpan(0, 2), starts));
        Assert.Throws<InvalidOperationException>(() => listed.Partition(keys, types, ids, starts, scratch));
        Assert.Throws<InvalidOperationException>(() => hashed.Append(keys, types, [1], scratch));
        Assert.Throws<InvalidOperationException>(() => hashed.Append(keys, types, [], scratch));
        Assert.Throws<InvalidOperationException>(() => hashed.Reserve(10));
        Assert.Throws<InvalidOperationException>(() => listed.Reserve(10));
        Assert.Throws<ArgumentException>(() => listed.Append(keys, [], [0], scratch));
        Assert.Throws<ArgumentException>(() => listed.Append(keys, [Int64Type.Default], [0], scratch));

        // What was refused changed nothing: both still take keys their own way.
        hashed.Merge(others, some);
        Assert.Equal([0, 1, 2], some);
        listed.Append(keys, types, [1], scratch);
        Assert.Equal([1, 3, 2], listed.Keys(0, 0, 3, StorageType.Int32, scratch).As<int>().ToArray());

        // Cleared, it has forgotten how its keys came too: it finds the next ones by their hashes, or lists them.
        listed.Clear();
        Assert.Equal(0, listed.Count);
        listed.Assign(keys, types, ids, scratch);
        listed.Assign(keys, types, ids, scratch);
        Assert.Equal((3, 2), (listed.Count, ids[2]));
        listed.Clear();
        listed.Append(keys, types, [2, 2], scratch);
        Assert.Equal([3, 3], listed.Keys(0, 0, 2, StorageType.Int32, scratch).As<int>().ToArray());
    }

    /// <summary>
    /// Where some columns tell the partition (<see cref="KeyLead"/>), keys equal in those are in one, whatever the others and whichever table they are in, rows not grouped yet too; the groups
    /// are the same as without.
    /// </summary>
    [Fact]
    public unsafe void KeysOfOneLead_AreInOnePartition()
    {
        const int Rows = 6000;
        Random random = new(9);
        using BlockScratch scratch = new();
        IArrowType[] types = [Int32Type.Default, Int64Type.Default, Int32Type.Default];
        int* a = scratch.RentPointer<int>(Rows), c = scratch.RentPointer<int>(Rows);
        long* b = scratch.RentPointer<long>(Rows);
        for (int i = 0; i < Rows; i++) (a[i], b[i], c[i]) = (random.Next(40), random.Next(30), random.Next(9));
        ColumnBlock[] keys = [ColumnBlock.Flat(StorageType.Int32, a, null, Rows), ColumnBlock.Flat(StorageType.Int64, b, null, Rows), ColumnBlock.Flat(StorageType.Int32, c, null, Rows)];
        KeyLead lead = new();
        int asked = 0;
        lead.Decide(() => { asked++; return [2, 0]; });
        lead.Decide(() => { asked++; return [1]; });
        Assert.Equal((1, true), (asked, lead.IsDecided));
        using KeyGroups plain = new(3), led = new(3) { Lead = lead }, merged = new(3) { Lead = lead }, hashing = new(3) { Lead = lead };
        int[] groups = new int[Rows], same = new int[Rows], order = new int[Rows], starts = new int[KeyGroups.Partitions + 1];
        plain.Assign(keys, types, groups, scratch);
        led.Assign(keys, types, same, scratch);
        Assert.Equal(groups, same);
        merged.Merge(led, new int[led.Count]);

        Dictionary<(int, int), int> partitions = [];
        merged.Partition(order.AsSpan(0, merged.Count), starts);
        int[] firsts = [.. Enumerable.Range(0, merged.Count).Select(g => System.Array.IndexOf(same, g))];
        Check([.. order.AsSpan(0, merged.Count).ToArray().Select(g => firsts[g])]);
        Assert.True(partitions.Count == 360 && partitions.Values.Distinct().Count() > 200, $"{partitions.Count} leads in {partitions.Values.Distinct().Count()} partitions");
        hashing.Partition(keys, types, order, starts, scratch);
        Check(order);

        void Check(int[] rows)
        {
            for (int p = 0; p < KeyGroups.Partitions; p++)
            {
                for (int at = starts[p]; at < starts[p + 1]; at++)
                {
                    if (!partitions.TryAdd((a[rows[at]], c[rows[at]]), p)) Assert.Equal(p, partitions[(a[rows[at]], c[rows[at]])]);
                }
            }
        }
    }
}
