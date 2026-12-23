using System.Buffers;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Encodings;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Reading;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// Dictionary-encoded pages of every leaf reader that keeps a dictionary (fixed-width, boolean, fixed-length bytes,
/// decimals in bytes, strings and binaries in both layouts) read as the same values PLAIN pages hold, with nulls
/// between them and batches that end inside a page.
/// </summary>
public class ParquetDictionaryPageTests
{
    private static readonly byte[] Present = [1, 0, 1, 1, 1, 0, 1];

    public static TheoryData<string, bool> Cases => new()
    {
        { "int32", true }, { "int64", true }, { "double", true }, { "boolean", true }, { "flba", true }, { "decimal-int32", true },
        { "decimal-bytes", true }, { "decimal-flba", true }, { "string", true }, { "string", false }, { "binary", true }, { "binary", false },
    };

    [Theory]
    [MemberData(nameof(Cases))]
    public void DictionaryPages_ReadAsThePlainValues(string kind, bool viewTypes)
    {
        Leaf leaf = Of(kind);
        int[] indices = [.. Enumerable.Range(0, Present.Count(p => p == 1)).Select(i => (i * 2 + 1) % leaf.Entries.Length)];
        byte[] plain = [.. indices.SelectMany(i => leaf.Entries[i])];
        byte[] entries = leaf.Type == ParquetType.Boolean ? Bits(leaf.Entries) : [.. leaf.Entries.SelectMany(e => e)];
        int width = Math.Max(1, (int)Math.Ceiling(Math.Log2(leaf.Entries.Length)));

        byte[] encoded = File(leaf, new HandBuiltParquet.Column([leaf.Element.Name], leaf.Type, 1, 0, Present, [], HandBuiltParquet.Indices(width, indices),
            Encoding: ParquetEncoding.RleDictionary, Dictionary: new(leaf.Entries.Length, entries)));
        byte[] plainFile = File(leaf, new HandBuiltParquet.Column([leaf.Element.Name], leaf.Type, 1, 0, Present, [],
            leaf.Type == ParquetType.Boolean ? Bits([.. indices.Select(i => leaf.Entries[i])]) : plain));

        string[] expected = Read(plainFile, viewTypes);
        Assert.Equal(Present.Length, expected.Length);
        Assert.Equal(Present.Count(p => p == 0), expected.Count(v => v == "null"));
        Assert.Equal(expected, Read(encoded, viewTypes));
    }

    /// <summary>
    /// A column the file's Arrow schema marks dictionary-encoded reads as dictionaries: each batch's holds every value
    /// its rows use once, from dictionary pages and PLAIN pages alike, across batches that end inside pages.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void DictionaryColumns_HoldEachValueOncePerBatch(bool dictionaryPages)
    {
        string[] entries = ["red", "green", "a long entry, not inline in a view", "", "blue", "another long entry past twelve bytes"];
        var indices = new Int32Array.Builder();
        for (int row = 0; row < 1000; row++)
        {
            if (row % 11 == 0) indices.AppendNull();
            else indices.Append(row * 7 % entries.Length);
        }
        var type = new DictionaryType(Int32Type.Default, StringType.Default, false);
        var schema = new Schema([new Field("d", type, true)], null);
        using var written = new RecordBatch(schema, [new DictionaryArray(type, indices.Build(PooledArrowAllocator.Instance),
            new StringArray.Builder().AppendRange(entries).Build(PooledArrowAllocator.Instance))], 1000);
        using var stream = new MemoryStream();
        ParquetWriter.Write(stream, schema, [written], new ParquetWriteOptions
        {
            Compression = NoCompression.Instance,
            DataPageRows = 100,
            Dictionary = dictionaryPages,
            LeaveOpen = true,
        });
        stream.Position = 0;

        using var parquet = ParquetFile.Open(stream);
        using var reader = parquet.OpenReader(new ParquetReadOptions { BatchSize = 250 });
        List<RecordBatch> batches = [.. reader.ReadBatches()];
        try
        {
            Assert.Equal(4, batches.Count);
            foreach (RecordBatch batch in batches)
            {
                var column = Assert.IsType<DictionaryArray>(batch.Column(0));
                string[] dictionary = [.. Enumerable.Range(0, column.Dictionary.Length).Select(k => CanonicalRender.Value(column.Dictionary, k))];
                Assert.Equal(dictionary.Length, dictionary.Distinct().Count());
            }
            Assert.Equal(CanonicalRender.Column([written], 0), CanonicalRender.Column(batches, 0));
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    /// <summary>
    /// A page of many rows whose indices are decoded as they are read: the same values whatever the batches, and
    /// whichever rows are selected (one, short runs near each other, far apart, across the indices decoded at once).
    /// </summary>
    [Theory]
    [InlineData("int64")]
    [InlineData("string")]
    public void IndicesOfAPage_ReadInAnyPieces(string kind)
    {
        const int Rows = 20_000;
        var random = new Random(23);
        Leaf leaf = Of(kind);
        // Long and short runs of one entry, and entries at random: the encoder makes runs of both kinds.
        List<uint> picks = [];
        while (picks.Count < Rows)
        {
            uint entry = (uint)random.Next(leaf.Entries.Length);
            picks.AddRange(random.Next(3) == 0 ? Enumerable.Repeat(entry, random.Next(1, 3000)) : Enumerable.Range(0, random.Next(1, 900)).Select(_ => (uint)random.Next(leaf.Entries.Length)));
        }
        byte[] present = [.. Enumerable.Range(0, Rows).Select(_ => (byte)(random.Next(8) == 0 ? 0 : 1))];
        uint[] indices = [.. picks.Take(present.Count(p => p == 1))];
        var values = new ArrayBufferWriter<byte>();
        values.Write([(byte)3]);
        RleBitPackedEncoder.Encode<uint>(indices, 3, values);
        byte[] file = HandBuiltParquet.Build([HandBuiltParquet.Group("schema", 1, repetition: null), leaf.Element], Rows,
            new HandBuiltParquet.Column(["v"], leaf.Type, 1, 0, present, [], values.WrittenSpan.ToArray(), Encoding: ParquetEncoding.RleDictionary,
                Dictionary: new(leaf.Entries.Length, [.. leaf.Entries.SelectMany(e => e)])));
        byte[] plain = HandBuiltParquet.Build([HandBuiltParquet.Group("schema", 1, repetition: null), leaf.Element], Rows,
            new HandBuiltParquet.Column(["v"], leaf.Type, 1, 0, present, [], [.. indices.SelectMany(i => leaf.Entries[i])]));

        string[] expected = Read(plain, new ParquetReadOptions());
        foreach (int batch in (int[])[1, 7, LeafReader.IndicesAtOnce - 1, LeafReader.IndicesAtOnce, LeafReader.IndicesAtOnce + 1, 5000, Rows])
            Assert.Equal(expected, Read(file, new ParquetReadOptions { BatchSize = batch }));

        // A few rows, then more than are decoded at once: those decoded and left come first.
        Assert.Equal([.. expected[..10], .. expected[20..15_000]], Read(file, new ParquetReadOptions { Rows = RowRanges.Of([(0, 10), (20, 14_980)]) }));

        foreach (int gap in (int[])[2, 5, 100, 4000])
        {
            for (int round = 0; round < 10; round++)
            {
                List<(long Start, long Count)> ranges = [];
                for (long at = random.Next(gap); at < Rows;)
                {
                    long count = Math.Min(Rows - at, random.Next(1, 1 + random.Next(1, 2 * gap)));
                    ranges.Add((at, count));
                    at += count + random.Next(1, 2 * gap);
                }
                string[] selected = [.. ranges.SelectMany(r => expected.Skip((int)r.Start).Take((int)r.Count))];
                Assert.Equal(selected, Read(file, new ParquetReadOptions { Rows = RowRanges.Of([.. ranges]), BatchSize = random.Next(1, 3000) }));
            }
        }
    }

    /// <summary>
    /// Damaged indices fail a read that comes to them; one beyond the dictionary among rows skipped goes unseen, as in a
    /// page skipped whole, but indices missing do not.
    /// </summary>
    [Fact]
    public void DamagedIndices_FailWhereTheyAreRead()
    {
        const int Rows = 5000;
        Leaf leaf = Of("int32");
        RowRanges around = RowRanges.Of([(0, 10), (Rows - 10, 10)]);
        int[] good = [.. Enumerable.Range(0, Rows).Select(i => i % 3)];

        byte[] beyond = Encoded(HandBuiltParquet.Indices(2, [.. good.Select((v, i) => i == 2500 ? 3 : v)]));
        Assert.Contains("a dictionary index 3 is beyond the 3 entries", Failure(beyond, null));
        Assert.Contains("a dictionary index 3 is beyond the 3 entries", Failure(beyond, RowRanges.Of([(0, 1), (2500, 1)])));
        string[] whole = Read(Encoded(HandBuiltParquet.Indices(2, good)), new ParquetReadOptions());
        Assert.Equal([.. whole[..10], .. whole[^10..]], Read(beyond, new ParquetReadOptions { Rows = around }));

        byte[] fewer = Encoded(HandBuiltParquet.Indices(2, good[..^5]));
        Assert.Contains("fewer dictionary indices", Failure(fewer, null));
        Assert.Contains("fewer dictionary indices", Failure(fewer, around));
        // Missing where they are skipped, and nothing read of the page after: seen by the skip alone.
        byte[] twoPages = Encoded(HandBuiltParquet.Indices(2, good[..3000]), HandBuiltParquet.Indices(2, good));
        Assert.Contains("fewer dictionary indices", Failure(twoPages, RowRanges.Of([(0, 10), (Rows + 10, 10)])));

        Assert.Contains("no bit width", Failure(Encoded([]), null));
        Assert.Contains("bit width 33", Failure(Encoded([33, .. HandBuiltParquet.Indices(2, good)[1..]]), RowRanges.Of([(0, 1)])));

        // A page of Rows values each.
        byte[] Encoded(byte[] indices, params byte[][] more)
        {
            byte[] present = [.. Enumerable.Repeat((byte)1, Rows)];
            return HandBuiltParquet.Build([HandBuiltParquet.Group("schema", 1, repetition: null), leaf.Element], Rows * (1 + more.Length),
                new HandBuiltParquet.Column(["v"], leaf.Type, 1, 0, present, [], indices, Encoding: ParquetEncoding.RleDictionary,
                    Dictionary: new(leaf.Entries.Length, [.. leaf.Entries.SelectMany(e => e)]),
                    MorePages: [.. more.Select(m => new HandBuiltParquet.DataPage(present, [], m, ParquetEncoding.RleDictionary))]));
        }

        static string Failure(byte[] file, RowRanges? rows) =>
            Assert.Throws<ParquetFormatException>(() => Read(file, new ParquetReadOptions { Rows = rows })).Message;
    }

    private static string[] Read(byte[] file, ParquetReadOptions options)
    {
        using var parquet = ParquetFile.Open(new MemoryStream(file));
        using var reader = parquet.OpenReader(options);
        List<RecordBatch> batches = [.. reader.ReadBatches()];
        try
        {
            return [.. CanonicalRender.Column(batches, 0)];
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    private sealed record Leaf(SchemaElement Element, ParquetType Type, byte[][] Entries);

    private static Leaf Of(string kind) => kind switch
    {
        "int32" => Fixed(new() { Name = "v", Repetition = FieldRepetition.Optional, Type = ParquetType.Int32 }, [.. ((int[])[7, -3, 1 << 30]).Select(BitConverter.GetBytes)]),
        "int64" => Fixed(new() { Name = "v", Repetition = FieldRepetition.Optional, Type = ParquetType.Int64 }, [.. ((long[])[7L, -3L, 1L << 50]).Select(BitConverter.GetBytes)]),
        "double" => Fixed(new() { Name = "v", Repetition = FieldRepetition.Optional, Type = ParquetType.Double }, [.. ((double[])[1.5, -0.25, 1e300]).Select(BitConverter.GetBytes)]),
        "boolean" => Fixed(new() { Name = "v", Repetition = FieldRepetition.Optional, Type = ParquetType.Boolean }, [[1], [0]]),
        "flba" => Fixed(new() { Name = "v", Repetition = FieldRepetition.Optional, Type = ParquetType.FixedLenByteArray, TypeLength = 3 }, ["abc"u8.ToArray(), "def"u8.ToArray(), "ghi"u8.ToArray()]),
        "decimal-int32" => Fixed(new() { Name = "v", Repetition = FieldRepetition.Optional, Type = ParquetType.Int32, ConvertedType = ConvertedType.Decimal, Precision = 9, Scale = 2 },
            [.. ((int[])[12345, -1, 0]).Select(BitConverter.GetBytes)]),
        "decimal-bytes" => ByteArrays(new() { Name = "v", Repetition = FieldRepetition.Optional, Type = ParquetType.ByteArray, ConvertedType = ConvertedType.Decimal, Precision = 20, Scale = 3 },
            [[0x01, 0x00], [0xFF], [0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]]),
        "decimal-flba" => Fixed(new() { Name = "v", Repetition = FieldRepetition.Optional, Type = ParquetType.FixedLenByteArray, TypeLength = 4, ConvertedType = ConvertedType.Decimal, Precision = 9, Scale = 1 },
            [[0, 0, 1, 0], [0xFF, 0xFF, 0xFF, 0xFE], [0x10, 0, 0, 0]]),
        "string" => ByteArrays(new() { Name = "v", Repetition = FieldRepetition.Optional, Type = ParquetType.ByteArray, ConvertedType = ConvertedType.Utf8 },
            ["short"u8.ToArray(), "a long entry, not inline in a view"u8.ToArray(), "héllo"u8.ToArray(), [], "another long entry past twelve bytes"u8.ToArray()]),
        "binary" => ByteArrays(new() { Name = "v", Repetition = FieldRepetition.Optional, Type = ParquetType.ByteArray },
            [[0, 1, 2], [.. Enumerable.Range(0, 40).Select(i => (byte)i)], [0xFF], [.. Enumerable.Range(0, 13).Select(i => (byte)(255 - i))]]),
        _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, null),
    };

    private static Leaf Fixed(SchemaElement element, byte[][] entries) =>
        new(element, element.Type!.Value, entries);

    // BYTE_ARRAY entries as PLAIN holds them: a 4-byte length, then the bytes.
    private static Leaf ByteArrays(SchemaElement element, byte[][] values) =>
        new(element, ParquetType.ByteArray, [.. values.Select(v => (byte[])[.. BitConverter.GetBytes(v.Length), .. v])]);

    // PLAIN booleans: one bit each, LSB first.
    private static byte[] Bits(byte[][] values)
    {
        var bits = new byte[(values.Length + 7) / 8];
        for (int i = 0; i < values.Length; i++) bits[i / 8] |= (byte)(values[i][0] << (i % 8));
        return bits;
    }

    private static byte[] File(Leaf leaf, HandBuiltParquet.Column column) =>
        HandBuiltParquet.Build([HandBuiltParquet.Group("schema", 1, repetition: null), leaf.Element], Present.Length, column);

    // Batches of 3 rows: they end inside the page, so a dictionary serves several batches.
    private static string[] Read(byte[] file, bool viewTypes)
    {
        using var parquet = ParquetFile.Open(new MemoryStream(file));
        using var reader = parquet.OpenReader(new ParquetReadOptions { ViewTypes = viewTypes, BatchSize = 3 });
        List<RecordBatch> batches = [.. reader.ReadBatches()];
        try
        {
            Assert.True(batches.Count > 1);
            return [.. CanonicalRender.Column(batches, 0)];
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }
}
