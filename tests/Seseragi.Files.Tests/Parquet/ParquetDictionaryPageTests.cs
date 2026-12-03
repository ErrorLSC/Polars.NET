using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Metadata;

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
