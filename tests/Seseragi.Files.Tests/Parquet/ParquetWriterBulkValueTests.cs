using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using static Seseragi.Files.Tests.TestBatches;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// The writer's bulk value paths against what the data says: booleans kept as bits (nulls, slices from any bit, lists,
/// PLAIN and RLE) read back with every page's bounds; decimals narrowed a run of values at once (every width, negative
/// values, a null slot's bytes passed, a value too wide refused); and string bounds found by 8-byte prefixes (shared
/// prefixes, zero bytes, short and empty values, mapped and plain pages) as a sort finds them.
/// </summary>
public sealed class ParquetWriterBulkValueTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("seseragi-bulk-values").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    /// <summary>Writes a batch; returns the file's bytes and its first row group's chunks.</summary>
    private (string Path, byte[] Bytes, ColumnChunk[] Chunks) Write(RecordBatch batch, ParquetWriteOptions options)
    {
        string path = Path.Combine(_dir, $"{Guid.NewGuid():N}.parquet");
        ParquetWriter.Write(path, batch.Schema, [batch], options);
        using var file = ParquetFile.Open(path);
        Assert.Single(file.Metadata.Thrift!.RowGroups);
        return (path, File.ReadAllBytes(path), [.. file.Metadata.Thrift!.RowGroups[0].Columns]);
    }

    private static ColumnIndex PageBounds(byte[] bytes, ColumnChunk chunk) => ColumnIndex.Parse(bytes.AsSpan((int)chunk.ColumnIndexOffset!.Value, chunk.ColumnIndexLength!.Value));

    /// <summary>Every column's arrays of a file, its batches joined (disposed by the caller's <see cref="RecordBatch"/>es).</summary>
    private static List<RecordBatch> Read(string path)
    {
        using var file = ParquetFile.Open(path);
        using var reader = file.OpenReader(new ParquetReadOptions { VerifyChecksums = true });
        return [.. reader.ReadBatches()];
    }

    private static IArrowArray Booleans(bool?[] values)
    {
        byte[] bits = new byte[(values.Length + 7) / 8];
        for (int i = 0; i < values.Length; i++)
            if (values[i] == true) bits[i >> 3] |= (byte)(1 << (i & 7));
        int nulls = values.Count(v => v is null);
        return ArrowArrayFactory.BuildArray(new ArrayData(BooleanType.Default, values.Length, nulls, 0,
            [nulls == 0 ? ArrowBuffer.Empty : Validity([.. values.Select(v => v is not null)]), new ArrowBuffer(bits)]));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Booleans_ReadBack_WithTheBoundsOfEveryPage(bool rle)
    {
        // Pages of 700 rows: one all true, one all false, one all null, the others mixed; the arrays sliced from bit
        // 11 (no byte boundary); a list of booleans with null and empty lists and null items.
        const int rows = 5000, pageRows = 700, skip = 11;
        var random = new Random(rle ? 12 : 11);
        bool?[] Model(bool nullable) => [.. Enumerable.Range(0, rows + skip).Select(i => ((i - skip) / pageRows) switch
        {
            1 => (bool?)true,
            2 => false,
            3 when nullable => null,
            _ => nullable && random.Next(5) == 0 ? null : random.Next(2) == 0,
        })];
        bool?[] sparse = Model(true), dense = Model(false);
        // Few nulls: pages with some, and whole words of 64 values without (taken at once).
        bool?[] few = [.. Enumerable.Range(0, rows + skip).Select(i => i % 257 == 5 ? null : (bool?)(random.Next(3) != 0))];
        var listValid = new bool[rows];
        int[] offsets = new int[rows + 1];
        List<bool?> items = [];
        for (int i = 0; i < rows; i++)
        {
            listValid[i] = random.Next(8) != 0;
            int n = listValid[i] ? random.Next(5) : 0;
            for (int k = 0; k < n; k++) items.Add(random.Next(6) == 0 ? null : random.Next(2) == 0);
            offsets[i + 1] = items.Count;
        }
        var listType = new ListType(new Field("item", BooleanType.Default, true));
        RecordBatch batch = Batch(
            ("b", ArrowArrayFactory.Slice(Booleans(sparse), skip, rows), true),
            ("dense", ArrowArrayFactory.Slice(Booleans(dense), skip, rows), false),
            ("lb", List(listType, offsets, Booleans([.. items]), listValid), true),
            ("few", ArrowArrayFactory.Slice(Booleans(few), skip, rows), true));
        var options = new ParquetWriteOptions { DataPageRows = pageRows };
        if (rle)
        {
            options = options with
            {
                Columns = new Dictionary<string, ParquetColumnOptions>
                {
                    ["b"] = new() { Encoding = ParquetValueEncoding.Rle },
                    ["dense"] = new() { Encoding = ParquetValueEncoding.Rle },
                    ["few"] = new() { Encoding = ParquetValueEncoding.Rle },
                },
            };
        }
        var (path, bytes, chunks) = Write(batch, options);

        List<RecordBatch> read = Read(path);
        try
        {
            int row = 0;
            foreach (RecordBatch part in read)
            {
                var b = (BooleanArray)part.Column(0);
                var d = (BooleanArray)part.Column(1);
                var l = (ListArray)part.Column(2);
                var values = (BooleanArray)l.Values;
                var f = (BooleanArray)part.Column(3);
                for (int i = 0; i < part.Length; i++, row++)
                {
                    Assert.Equal(sparse[skip + row], b.GetValue(i));
                    Assert.Equal(dense[skip + row], d.GetValue(i));
                    Assert.Equal(few[skip + row], f.GetValue(i));
                    Assert.Equal(listValid[row], l.IsValid(i));
                    if (!listValid[row]) continue;
                    Assert.Equal(offsets[row + 1] - offsets[row], l.GetValueLength(i));
                    for (int k = 0; k < l.GetValueLength(i); k++)
                        Assert.Equal(items[offsets[row] + k], values.GetValue(l.ValueOffsets[i] + k));
                }
            }
            Assert.Equal(rows, row);
        }
        finally
        {
            foreach (RecordBatch part in read) part.Dispose();
        }

        // Each page's bounds and the chunk's: false below true; a page of nulls has none.
        foreach (var (column, model) in (ReadOnlySpan<(int, bool?[])>)[(0, sparse), (1, dense), (3, few)])
        {
            ColumnIndex index = PageBounds(bytes, chunks[column]);
            Assert.Equal((rows + pageRows - 1) / pageRows, index.NullPages.Length);
            for (int page = 0; page < index.NullPages.Length; page++)
            {
                bool[] present = [.. model.Skip(skip + page * pageRows).Take(pageRows).Where(v => v is not null).Select(v => v!.Value)];
                Assert.Equal(present.Length == 0, index.NullPages[page]);
                if (present.Length == 0) continue;
                Assert.Equal([present.All(v => v) ? (byte)1 : (byte)0], index.MinValues[page]!);
                Assert.Equal([present.Any(v => v) ? (byte)1 : (byte)0], index.MaxValues[page]!);
            }
            Statistics statistics = chunks[column].MetaData!.Statistics!;
            Assert.Equal([(byte)0], statistics.MinValue!);
            Assert.Equal([(byte)1], statistics.MaxValue!);
        }
    }

    /// <summary>A decimal column of <paramref name="width"/> bytes a value (little-endian two's complement); a null slot holds <paramref name="nullBytes"/>.</summary>
    private static IArrowArray Decimals(IArrowType type, int width, BigInteger?[] values, byte nullBytes = 0x7F)
    {
        byte[] raw = new byte[values.Length * width];
        for (int i = 0; i < values.Length; i++)
        {
            Span<byte> slot = raw.AsSpan(i * width, width);
            if (values[i] is not { } value)
            {
                slot.Fill(nullBytes);
                continue;
            }
            slot.Fill(value.Sign < 0 ? (byte)0xFF : (byte)0);
            Assert.True(value.TryWriteBytes(slot, out _, isUnsigned: false, isBigEndian: false), $"{value} in {width} bytes");
        }
        int nulls = values.Count(v => v is null);
        return ArrowArrayFactory.BuildArray(new ArrayData(type, values.Length, nulls, 0,
            [nulls == 0 ? ArrowBuffer.Empty : Validity([.. values.Select(v => v is not null)]), new ArrowBuffer(raw)]));
    }

    public static TheoryData<string, int> DecimalTypes() => new()
    {
        { "decimal32(9, 2)", 4 }, { "decimal64(18, 3)", 8 }, { "decimal128(7, 1)", 16 }, { "decimal128(12, 2)", 16 }, { "decimal256(15, 0)", 32 },
    };

    private static (IArrowType Type, int Precision) DecimalType(string name) => name switch
    {
        "decimal32(9, 2)" => (new Decimal32Type(9, 2), 9),
        "decimal64(18, 3)" => (new Decimal64Type(18, 3), 18),
        "decimal128(7, 1)" => (new Decimal128Type(7, 1), 7),
        "decimal128(12, 2)" => (new Decimal128Type(12, 2), 12),
        _ => (new Decimal256Type(15, 0), 15),
    };

    [Theory]
    [MemberData(nameof(DecimalTypes))]
    public void Decimals_NarrowedAtOnce_ReadBack_AndOneDigitMoreIsRefused(string name, int width)
    {
        // Values of every size up to the precision's largest, of both signs; a null slot's bytes (too wide) passed.
        var (type, precision) = DecimalType(name);
        BigInteger largest = BigInteger.Pow(10, precision) - 1;
        var random = new Random(width * 31 + precision);
        BigInteger?[] values = [.. Enumerable.Range(0, 3000).Select(i => i switch
        {
            0 => largest,
            1 => -largest,
            2 => BigInteger.Zero,
            _ when random.Next(10) == 0 => (BigInteger?)null,
            _ => BigInteger.Min(largest, (BigInteger)(random.NextDouble() * Math.Pow(10, random.Next(precision + 1)))) * (random.Next(2) == 0 ? 1 : -1),
        })];
        RecordBatch batch = Batch(("d", Decimals(type, width, values), true));
        var (path, _, _) = Write(batch, new ParquetWriteOptions { DataPageRows = 500 });
        List<RecordBatch> read = Read(path);
        try
        {
            int row = 0;
            foreach (RecordBatch part in read)
            {
                var array = (FixedSizeBinaryArray)part.Column(0);
                for (int i = 0; i < part.Length; i++, row++)
                {
                    Assert.Equal(values[row] is null, array.IsNull(i));
                    if (values[row] is { } value) Assert.Equal(value, new BigInteger(array.GetBytes(i), isUnsigned: false, isBigEndian: false));
                }
            }
            Assert.Equal(values.Length, row);
        }
        finally
        {
            foreach (RecordBatch part in read) part.Dispose();
        }

        // One digit more, either sign, anywhere among the values; and (wider than 8 bytes) a value whose low word
        // fits but whose higher bytes are not its sign.
        // Without nulls: a null slot's bytes (too wide) would send the values the slow way, value by value.
        List<BigInteger?[]> refused = [Replaced(1234, largest + 1), Replaced(0, -largest - 1), Replaced(2999, largest + 7)];
        foreach (BigInteger?[] wrong in refused)
        {
            RecordBatch bad = Batch(("d", Decimals(type, width, wrong), true));
            var e = Assert.Throws<NotSupportedException>(() => Write(bad, new ParquetWriteOptions()));
            Assert.Contains("more digits", e.Message, StringComparison.Ordinal);
        }
        if (width > 8)
        {
            IArrowArray high = Decimals(type, width, Replaced(77, 5));
            byte[] raw = high.Data.Buffers[1].Span.ToArray();
            raw[77 * width + width - 1] = 1; // the top byte of a positive value
            IArrowArray odd = ArrowArrayFactory.BuildArray(new ArrayData(type, values.Length, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(raw)]));
            Assert.Throws<NotSupportedException>(() => Write(Batch(("d", odd, true)), new ParquetWriteOptions()));
        }

        BigInteger?[] Replaced(int at, BigInteger value)
        {
            BigInteger?[] copy = [.. values.Select(v => v ?? 0)];
            copy[at] = value;
            return copy;
        }
    }

    private static IArrowArray Binary(byte[]?[] values)
    {
        int[] offsets = new int[values.Length + 1];
        for (int i = 0; i < values.Length; i++) offsets[i + 1] = offsets[i] + (values[i]?.Length ?? 0);
        byte[] data = [.. values.SelectMany(v => v ?? [])];
        int nulls = values.Count(v => v is null);
        return ArrowArrayFactory.BuildArray(new ArrayData(BinaryType.Default, values.Length, nulls, 0,
            [nulls == 0 ? ArrowBuffer.Empty : Validity([.. values.Select(v => v is not null)]),
             new ArrowBuffer(System.Runtime.InteropServices.MemoryMarshal.AsBytes(offsets.AsSpan()).ToArray()), new ArrowBuffer(data)]));
    }

    [Fact]
    public void ByteBounds_FromPrefixes_AreTheBoundsASortFinds()
    {
        // Values alike in their first 8 bytes and apart after, shorter than 8 (their prefixes padded with zeros, as
        // values with zero bytes are), empty, high bytes; a page's bounds and the chunk's, dictionary pages (mapped,
        // bounds from the entries) and plain ones.
        byte[][] pool =
        [
            [], [0], [0, 0], [1], "ab"u8.ToArray(), [.. "ab"u8, 0], [.. "ab"u8, 0, 0], [.. "ab"u8, 1], "abc"u8.ToArray(),
            "prefix__"u8.ToArray(), "prefix__a"u8.ToArray(), "prefix__b"u8.ToArray(), [.. "prefix__"u8, 0], [.. "prefix__"u8, 0xFF],
            "prefix_"u8.ToArray(), "prefix_~"u8.ToArray(), [0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF], [0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0],
            [0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFE, 0xFF], [0x80], [0x7F, 0xFF], "zzzzzzzzzzzzzzzzzzzzzzzz"u8.ToArray(), "zzzzzzzz"u8.ToArray(),
        ];
        var random = new Random(41);
        const int rows = 4000, pageRows = 50;
        // Pages drawing from a few values of the pool each (their bounds vary page by page), now and then a null.
        byte[]?[] values = [.. Enumerable.Range(0, rows).Select(i =>
        {
            int page = i / pageRows;
            return random.Next(20) == 0 ? null : pool[(page * 7 + random.Next(1 + page % 5)) % pool.Length];
        })];
        RecordBatch batch = Batch(("mapped", Binary(values), true), ("plain", Binary(values), true));
        var options = new ParquetWriteOptions
        {
            DataPageRows = pageRows,
            StatisticsTruncateLength = null,
            Columns = new Dictionary<string, ParquetColumnOptions> { ["plain"] = new() { Dictionary = false } },
        };
        var (_, bytes, chunks) = Write(batch, options);
        Assert.Contains(chunks[0].MetaData!.Encodings, e => e == ParquetEncoding.RleDictionary);
        Assert.DoesNotContain(chunks[1].MetaData!.Encodings, e => e == ParquetEncoding.RleDictionary);
        foreach (ColumnChunk chunk in chunks)
        {
            ColumnIndex index = PageBounds(bytes, chunk);
            for (int page = 0; page < index.NullPages.Length; page++)
            {
                byte[][] present = [.. values.Skip(page * pageRows).Take(pageRows).OfType<byte[]>().Order(ByteOrder.Instance)];
                Assert.Equal(present.Length == 0, index.NullPages[page]);
                if (present.Length == 0) continue;
                Assert.Equal(Convert.ToHexString(present[0]), Convert.ToHexString(index.MinValues[page]));
                Assert.Equal(Convert.ToHexString(present[^1]), Convert.ToHexString(index.MaxValues[page]));
            }
            byte[][] all = [.. values.OfType<byte[]>().Order(ByteOrder.Instance)];
            Assert.Equal(Convert.ToHexString(all[0]), Convert.ToHexString(chunk.MetaData!.Statistics!.MinValue!));
            Assert.Equal(Convert.ToHexString(all[^1]), Convert.ToHexString(chunk.MetaData!.Statistics!.MaxValue!));
        }
    }

    private sealed class ByteOrder : IComparer<byte[]>
    {
        public static readonly ByteOrder Instance = new();

        public int Compare(byte[]? a, byte[]? b) => a.AsSpan().SequenceCompareTo(b);
    }
}
