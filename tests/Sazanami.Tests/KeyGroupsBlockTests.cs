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
}
